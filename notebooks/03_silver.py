# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03_silver · da Bronze para `clima.silver.clima_diario`
# MAGIC
# MAGIC A Silver cumpre quatro promessas, mais as regras de qualidade:
# MAGIC
# MAGIC | Promessa | Aqui |
# MAGIC |---|---|
# MAGIC | **Grão** | 1 linha por (cidade, data). A resposta vem em colunas paralelas, e o `posexplode(daily.time)` dá a posição `i` de cada dia em todos os arrays |
# MAGIC | **Tipo** | Schema explícito no `CREATE TABLE`, `COMMENT` em cada coluna, nomes em português com a unidade no nome |
# MAGIC | **Escopo** | Decisão escrita, com contagem de linhas: todas as cidades e dias ficam; `rain_sum` e os metadados técnicos ficam só na Bronze |
# MAGIC | **Versão** | MERGE por (cidade, data), com a condição `s.atualizado_em > t.atualizado_em`. A versão velha nunca sobrescreve a nova, e rodar de novo sem nada novo não faz MERGE |
# MAGIC | **Qualidade** | Regras tiradas do dado, cada uma com contagem e ação escrita: **falha**, **remove** ou **marca** |
# MAGIC
# MAGIC Lê as tabelas `clima.bronze.*_raw` numa execução só e faz **um** MERGE. Assim, o Job tem uma task de Silver, e não cinco em fila (`ConcurrentAppendException`).
# MAGIC
# MAGIC **Incremental:** de cada cidade, só entram as linhas da Bronze com `_ingested_at` **depois** da última carga, que é o maior `atualizado_em` daquela cidade na Silver. Sem nada novo, a Silver não lê dado nenhum e não faz MERGE. Com a Silver vazia (1ª carga, ou depois de um `DROP` para reaplicar regras), lê a Bronze inteira.
# MAGIC
# MAGIC | Célula | O que faz |
# MAGIC |---|---|
# MAGIC | 1 | Parâmetros e `CREATE TABLE` com o contrato |
# MAGIC | 2 | Só o que é novo na Bronze; grão e tipo: posexplode e tradução de cada coluna |
# MAGIC | 3 | Data quality: regras, contagens (numa passada só) e ações |
# MAGIC | 4 | Uma linha por (cidade, data) e MERGE. **Rode de novo: nada novo, nenhum MERGE** |
# MAGIC | 5 | Simular uma revisão, ver o antes e o depois no Change Data Feed e desfazer |
# MAGIC | 6 | Conferências: a carga desta execução está na Silver, e a Silver por cidade |

# COMMAND ----------

# CÉLULA 1 · parâmetros e o contrato da Silver

from functools import reduce

from pyspark.sql import Window
from pyspark.sql import functions as F

CATALOGO = "clima"
SILVER = f"{CATALOGO}.silver.clima_diario"

# Só para a demonstração da célula 5. O Job nunca liga.
dbutils.widgets.dropdown("simular_revisao", "nao", ["sim", "nao"], "simular_revisao")
SIMULAR = dbutils.widgets.get("simular_revisao") == "sim"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.silver")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER} (
  cidade          STRING    NOT NULL COMMENT 'Chave da cidade, igual ao parâmetro da Bronze: manaus, recife, brasilia, sao_paulo, porto_alegre',
  data            DATE      NOT NULL COMMENT 'Dia no fuso LOCAL da cidade (timezone=auto na API). Não é UTC: o dia de chuva é o do calendário de quem mora lá',
  temp_max_c      DOUBLE             COMMENT 'Temperatura máxima do dia a 2 m, em °C (temperature_2m_max)',
  temp_min_c      DOUBLE             COMMENT 'Temperatura mínima do dia a 2 m, em °C (temperature_2m_min)',
  temp_media_c    DOUBLE             COMMENT 'Temperatura média do dia a 2 m, em °C (temperature_2m_mean)',
  chuva_mm        DOUBLE             COMMENT 'Precipitação total do dia, em mm (precipitation_sum). rain_sum fica só na Bronze: foi idêntica em 1.825 de 1.825 dias de 2025',
  horas_com_chuva DOUBLE             COMMENT 'Horas do dia com precipitação, de 0 a 24 (precipitation_hours)',
  vento_max_kmh   DOUBLE             COMMENT 'Maior velocidade do vento médio a 10 m no dia, em km/h (wind_speed_10m_max)',
  rajada_max_kmh  DOUBLE             COMMENT 'Maior rajada a 10 m no dia, em km/h (wind_gusts_10m_max)',
  latitude_grade  DOUBLE             COMMENT 'Latitude da célula da grade do modelo devolvida pela API, e não a coordenada pedida',
  longitude_grade DOUBLE             COMMENT 'Longitude da célula da grade do modelo devolvida pela API',
  elevacao_m      DOUBLE             COMMENT 'Elevação da célula da grade usada pela API, em metros',
  fuso            STRING             COMMENT 'Fuso IANA em que o dia foi agregado, por exemplo America/Manaus (UTC-4)',
  dq_alertas      ARRAY<STRING>      COMMENT 'Regras de qualidade de ação "marca" que a linha viola. Array vazio = nenhuma. Ver célula 3 do 03_silver',
  atualizado_em   TIMESTAMP NOT NULL COMMENT 'Versão da linha: o _ingested_at da linha da Bronze de onde o dia veio. Decide o MERGE',
  _source_file    STRING             COMMENT 'Arquivo da landing de onde o dia veio',
  CONSTRAINT clima_diario_pk PRIMARY KEY (cidade, data)
)
COMMENT 'Clima diário de capitais brasileiras (Open-Meteo, reanálise). 1 linha por (cidade, data). Atualizada por MERGE pela versão mais nova'
TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")

COLUNAS = spark.table(SILVER).columns   # o contrato, lido da própria tabela
print(f"{SILVER}: {len(COLUNAS)} colunas · simular_revisao={SIMULAR}")

# COMMAND ----------

# CÉLULA 2 · só o que é novo na Bronze; grão e tipo: uma linha por dia, cada coluna com nome, tipo e unidade

tabelas_bronze = sorted(
    r.tableName for r in spark.sql(f"SHOW TABLES IN {CATALOGO}.bronze LIKE '*_raw'").collect()
)
assert tabelas_bronze, "nenhuma tabela *_raw na Bronze: rode o bronze_ingestao antes"

# Marca d'água por cidade: atualizado_em é o _ingested_at da Bronze, então o maior valor
# na Silver diz até onde a Bronze daquela cidade já foi carregada.
ultima_carga = {
    r["cidade"]: r["ate"]
    for r in spark.table(SILVER).groupBy("cidade").agg(F.max("atualizado_em").alias("ate")).collect()
}


def normalizar(tabela: str, depois_de=None):
    """Bronze de uma cidade → um dia por linha, já no contrato (menos dq_alertas).
    Com depois_de, só as linhas ingeridas depois dessa marca."""
    cidade = tabela.removesuffix("_raw")   # a tabela saiu do parâmetro cidade
    b = spark.table(f"{CATALOGO}.bronze.{tabela}")
    if depois_de is not None:
        b = b.where(F.col("_ingested_at") > F.lit(depois_de))
    # posexplode: i é a posição do dia. Em colunas paralelas, daily.X[i] é o valor X do dia i.
    dias = b.selectExpr("*", "posexplode(daily.time) AS (i, dia)")
    valor = lambda campo: F.expr(f"daily.{campo}[i]").cast("double")
    return dias.select(
        F.lit(cidade).alias("cidade"),
        F.to_date("dia").alias("data"),
        valor("temperature_2m_max").alias("temp_max_c"),
        valor("temperature_2m_min").alias("temp_min_c"),
        valor("temperature_2m_mean").alias("temp_media_c"),
        valor("precipitation_sum").alias("chuva_mm"),
        valor("precipitation_hours").alias("horas_com_chuva"),
        valor("wind_speed_10m_max").alias("vento_max_kmh"),
        valor("wind_gusts_10m_max").alias("rajada_max_kmh"),
        F.col("latitude").cast("double").alias("latitude_grade"),
        F.col("longitude").cast("double").alias("longitude_grade"),
        F.col("elevation").cast("double").alias("elevacao_m"),
        F.col("timezone").alias("fuso"),
        F.col("_ingested_at").alias("atualizado_em"),
        F.col("_source_file"),
        # auxiliares para as regras de qualidade; não entram na Silver
        F.col("ano").cast("int").alias("_ano_arquivo"),
        F.regexp_extract("_source_file", r"mes=(\d+)", 1).cast("int").alias("_mes_arquivo"),
        F.size("daily.time").alias("_dias_no_arquivo"),
    )


eventos_brutos = reduce(
    lambda a, b: a.unionByName(b),
    [normalizar(t, ultima_carga.get(t.removesuffix("_raw"))) for t in tabelas_bronze],
)

# Uma passada só: dias novos por cidade
novos_por_cidade = {r["cidade"]: r["dias"] for r in eventos_brutos.groupBy("cidade")
                    .agg(F.count("*").alias("dias")).collect()}
print(f"{'tabela Bronze':<20}{'última carga na Silver':<28}{'dias novos':>10}")
for t in tabelas_bronze:
    cidade = t.removesuffix("_raw")
    marca = ultima_carga.get(cidade)
    print(f"{t:<20}{str(marca) if marca else '(nenhuma: lê tudo)':<28}{novos_por_cidade.get(cidade, 0):>10}")
NADA_NOVO = not novos_por_cidade

# COMMAND ----------

# CÉLULA 3 · data quality: regras escritas a partir do dado, cada uma com uma ação
#
# Perfil de 2025 antes de escrever as regras (5 cidades, 1.825 dias):
#   nulos: 0 em todas as variáveis · temp_max 9,3 a 38,5 °C · temp_min 2,4 a 26,8 °C
#   chuva 0 a 81,7 mm · horas de chuva 0 a 24 · rajada 13 a 91,4 km/h · rain_sum = precipitation_sum em 100%
#
# Ações:  falha  = o Job para (é bug do pipeline, não do clima)
#         remove = a linha não entra na Silver (continua na Bronze)
#         marca  = a linha entra, com o nome da regra em dq_alertas

REGRAS = [
    # (regra, condição que VIOLA, ação, por quê)
    ("chave_completa",
     "cidade IS NULL OR cidade = '' OR data IS NULL",
     "falha", "Sem (cidade, data) não há como fazer o MERGE"),
    ("data_dentro_do_arquivo",
     "year(data) <> _ano_arquivo OR month(data) <> _mes_arquivo",
     "falha", "Um dia fora do mês do arquivo quer dizer que a janela pedida à API está errada"),
    ("mes_completo",
     "_dias_no_arquivo <> day(last_day(make_date(_ano_arquivo, _mes_arquivo, 1)))",
     "falha", "A extração só grava mês completo. Se faltar dia, a landing foi alterada por fora"),
    ("data_no_futuro",
     "data >= current_date()",
     "falha", "Só meses fechados são extraídos. Dia futuro é previsão, não histórico"),
    ("fisicamente_impossivel",
     "chuva_mm < 0 OR horas_com_chuva < 0 OR horas_com_chuva > 24 "
     "OR temp_min_c > temp_max_c OR temp_media_c < temp_min_c OR temp_media_c > temp_max_c "
     "OR rajada_max_kmh < vento_max_kmh",
     "remove", "Não existe na natureza. Contaminaria médias e somas da Gold"),
    ("medida_nula",
     "temp_max_c IS NULL OR temp_min_c IS NULL OR temp_media_c IS NULL OR chuva_mm IS NULL "
     "OR horas_com_chuva IS NULL OR vento_max_kmh IS NULL OR rajada_max_kmh IS NULL",
     "marca", "Dia sem medida é diferente de dia sem chuva. Fica, mas a Gold sabe"),
    ("fora_da_faixa_plausivel",
     "temp_max_c > 45 OR temp_min_c < -10 OR chuva_mm > 250 OR rajada_max_kmh > 150",
     "marca", "Recorde oficial no Brasil é 44,8 °C. Acima disso, pode ser real, mas merece olho humano"),
]

viola = lambda condicao: F.coalesce(F.expr(condicao), F.lit(False))   # NULL não conta como violação

# Todas as contagens numa agregação só: uma leitura dos dados novos, e não uma por regra
contagens = eventos_brutos.agg(
    F.count("*").alias("_linhas"),
    F.count_distinct("cidade", "data").alias("_chaves"),
    *[F.count_if(viola(cond)).alias(regra) for regra, cond, _, _ in REGRAS],
).first()

relatorio = [(regra, contagens[regra], acao, porque) for regra, _, acao, porque in REGRAS]
relatorio.append(("chave_unica", contagens["_linhas"] - contagens["_chaves"], "deduplica",
                  "O mesmo dia em dois arquivos: fica a versão mais nova (célula 4)"))

display(spark.createDataFrame(
    relatorio, "regra STRING, linhas_violando LONG, acao STRING, por_que STRING"))

falharam = {r: n for r, n, acao, _ in relatorio if acao == "falha" and n > 0}
assert not falharam, f"regras de falha violadas: {falharam}. Veja as linhas antes de continuar"

# remove: fora da Silver
eventos = eventos_brutos
for regra, cond, acao, _ in REGRAS:
    if acao == "remove":
        eventos = eventos.where(~viola(cond))

# marca: o nome de cada regra violada vai para dq_alertas
marcas = [F.when(viola(cond), F.lit(regra)) for regra, cond, acao, _ in REGRAS if acao == "marca"]
eventos = eventos.withColumn("dq_alertas", F.filter(F.array(*marcas), lambda x: x.isNotNull()))

escopo = eventos.agg(F.count("*").alias("entram"),
                     F.count_if(F.size("dq_alertas") > 0).alias("marcados")).first()
print(f"Escopo: {escopo['entram']} dias entram na Silver · "
      f"{contagens['_linhas'] - escopo['entram']} removidos · {escopo['marcados']} marcados")

# COMMAND ----------

# CÉLULA 4 · uma linha por (cidade, data) e MERGE  (rode de novo: nada novo, nenhum MERGE)

mais_nova = (Window.partitionBy("cidade", "data")
                   .orderBy(F.col("atualizado_em").desc(), F.col("_source_file").desc()))

origem = (eventos
          .withColumn("_ordem", F.row_number().over(mais_nova))
          .where("_ordem = 1")
          .select(*COLUNAS))   # exatamente as colunas da tabela, na ordem dela


def merge_silver(df):
    """Upsert: dia novo entra, versão mais nova atualiza, versão igual ou velha é ignorada."""
    df.createOrReplaceTempView("origem")
    return spark.sql(f"""
        MERGE INTO {SILVER} AS t
        USING origem AS s
        ON t.cidade = s.cidade AND t.data = s.data
        WHEN MATCHED AND s.atualizado_em > t.atualizado_em THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


if NADA_NOVO:
    # Nada chegou na Bronze desde a última carga: nenhum MERGE, nenhuma versão nova na Silver
    print("nada novo na Bronze desde a última carga: a Silver não muda")
else:
    display(merge_silver(origem))

# COMMAND ----------

# CÉLULA 5 · uma revisão chegando (só com simular_revisao = sim)
#
# A reanálise revisa os dias recentes depois de publicar. Para ver o MERGE funcionando sem esperar,
# o dia mais chuvoso de Porto Alegre "chega revisado" com +10 mm. Depois, tudo é desfeito.

CIDADE_DEMO, DIA_DEMO = "porto_alegre", "2025-07-27"   # 81,7 mm: o dia mais chuvoso de 2025

if not SIMULAR:
    print("simulação desligada: troque o widget simular_revisao para sim e rode esta célula")
else:
    versao_antes = spark.sql(f"DESCRIBE HISTORY {SILVER} LIMIT 1").first()["version"]
    filtro = f"cidade = '{CIDADE_DEMO}' AND data = DATE'{DIA_DEMO}'"
    print(f"versão anotada para desfazer: {versao_antes}")

    # 1 · a revisão: mesma chave, valor novo, versão mais nova → num_updated_rows = 1
    revisao = (spark.table(SILVER).where(filtro)
               .withColumn("chuva_mm", F.col("chuva_mm") + 10)
               .withColumn("atualizado_em", F.current_timestamp())
               .select(*COLUNAS))
    display(merge_silver(revisao))

    # 2 · o Change Data Feed guardou o antes e o depois
    display(spark.sql(f"""
        SELECT _change_type, _commit_version, cidade, data, chuva_mm, atualizado_em
        FROM table_changes('{SILVER}', {versao_antes + 1})
        ORDER BY _commit_version, _change_type DESC
    """))

    # 3 · a versão velha do mesmo dia chega de novo da Bronze: NÃO sobrescreve a revisão → 0 linhas
    versao_velha = (normalizar(f"{CIDADE_DEMO}_raw").where(filtro)
                    .withColumn("dq_alertas", F.array().cast("array<string>"))
                    .select(*COLUNAS))
    display(merge_silver(versao_velha))
    display(spark.table(SILVER).where(filtro).select("cidade", "data", "chuva_mm", "atualizado_em"))

    # 4 · desfazer: RESTORE cria uma versão nova com o conteúdo antigo
    spark.sql(f"RESTORE TABLE {SILVER} TO VERSION AS OF {versao_antes}")
    display(spark.table(SILVER).where(filtro).select("cidade", "data", "chuva_mm", "atualizado_em"))

# COMMAND ----------

# CÉLULA 6 · conferências

# 6a · cada dia desta carga está na Silver, com a mesma versão ou uma mais nova (esperado: 0)
if not NADA_NOVO:
    t = spark.table(SILVER).select("cidade", "data", F.col("atualizado_em").alias("_versao_silver"))
    faltando = (origem.join(t, ["cidade", "data"], "left")
                .where(F.col("_versao_silver").isNull() | (F.col("_versao_silver") < F.col("atualizado_em")))
                .count())
    print(f"dias desta carga que não chegaram à Silver: {faltando}")
    assert faltando == 0, "o MERGE não gravou todos os dias desta carga"

# 6b · a Silver por cidade: uma linha por chave (bate = true). Na 1ª carga, compare com a Bronze:
#      dias = 365 por cidade em 2025, menos os removidos da célula 3.
display(
    spark.table(SILVER).groupBy("cidade").agg(
        F.count("*").alias("linhas_na_silver"),
        F.count_distinct("cidade", "data").alias("chaves_distintas"),
        F.count_if(F.size("dq_alertas") > 0).alias("com_alerta"),
        F.min("data").alias("primeiro_dia"),
        F.max("data").alias("ultimo_dia"),
        F.max("atualizado_em").alias("ultima_carga"),
    )
    .withColumn("bate", F.col("linhas_na_silver") == F.col("chaves_distintas"))
    .orderBy("cidade")
)

# 6c · o histórico: uma execução sem nada novo não cria versão
display(spark.sql(f"DESCRIBE HISTORY {SILVER}")
        .select("version", "timestamp", "operation",
                "operationMetrics.numTargetRowsInserted", "operationMetrics.numTargetRowsUpdated"))
