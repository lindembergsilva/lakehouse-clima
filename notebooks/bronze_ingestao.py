# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # bronze_ingestao · da Open-Meteo até a Bronze
# MAGIC
# MAGIC Um notebook só para todas as cidades. A **cidade é parâmetro**, e dela saem a landing, o checkpoint e a tabela. Ninguém escolhe esses caminhos à mão.
# MAGIC
# MAGIC | Widget | Para quê | No Job (aula 4) |
# MAGIC |---|---|---|
# MAGIC | `cidade` | qual fatia da API: coordenadas, landing, checkpoint e tabela | parâmetro da **task** |
# MAGIC | `ano` | a janela pedida à API e a pasta `ano=AAAA/` | parâmetro do **Job** |
# MAGIC | `extrair` | `sim` chama a API **só para os meses fechados que ainda não estão na landing**; `nao` não chama a API | parâmetro do **Job** |
# MAGIC
# MAGIC | Célula | O que faz |
# MAGIC |---|---|
# MAGIC | 1 | Garante a estrutura, lê os parâmetros e monta os caminhos |
# MAGIC | 2 | Extração incremental: 1 chamada por mês que falta, conferida **antes** de gravar, byte a byte na landing |
# MAGIC | 3 | Auto Loader: lê só arquivo novo e grava em Delta, com placar |
# MAGIC | 4 | Conferências: dias por arquivo contra o calendário, e o histórico do Delta |
# MAGIC
# MAGIC **Momento da aula:** rode a célula 3 de novo. O placar deve mostrar `nesta execução: 0 linhas`.

# COMMAND ----------

# CÉLULA 1 · estrutura, parâmetros e caminhos

import calendar
import os
import time
from datetime import date

import requests
from pyspark.sql import functions as F

CATALOGO = "clima"
TOPICO = "clima"
API = "https://archive-api.open-meteo.com/v1/archive"

# A fatia da API. Para acrescentar uma cidade, basta uma linha aqui.
CIDADES = {
    "manaus":       {"nome": "Manaus",       "regiao": "Norte",        "lat": -3.12,  "lon": -60.02},
    "recife":       {"nome": "Recife",       "regiao": "Nordeste",     "lat": -8.05,  "lon": -34.88},
    "brasilia":     {"nome": "Brasília",     "regiao": "Centro-Oeste", "lat": -15.78, "lon": -47.93},
    "sao_paulo":    {"nome": "São Paulo",    "regiao": "Sudeste",      "lat": -23.55, "lon": -46.63},
    "porto_alegre": {"nome": "Porto Alegre", "regiao": "Sul",          "lat": -30.03, "lon": -51.23},
}

VARIAVEIS = [
    "temperature_2m_max", "temperature_2m_min", "temperature_2m_mean",
    "precipitation_sum", "rain_sum", "precipitation_hours",
    "wind_speed_10m_max", "wind_gusts_10m_max",
]

# Parâmetros: widget na mão, base_parameters / parameters no Job
dbutils.widgets.dropdown("cidade", "sao_paulo", list(CIDADES), "cidade")
dbutils.widgets.text("ano", "2025", "ano")
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"], "extrair")

CIDADE = dbutils.widgets.get("cidade")
ANO = int(dbutils.widgets.get("ano"))          # parâmetro chega sempre como texto
EXTRAIR = dbutils.widgets.get("extrair") == "sim"
assert CIDADE in CIDADES, f"cidade desconhecida: {CIDADE}. Opções: {list(CIDADES)}"

# Tudo sai do parâmetro. Um checkpoint por cidade, NUNCA compartilhado (LOCATION_OVERLAP).
LANDING_RAIZ = f"/Volumes/{CATALOGO}/bronze/landing/{TOPICO}"
LANDING_CIDADE = f"{LANDING_RAIZ}/{CIDADE}"
CKPT = f"/Volumes/{CATALOGO}/bronze/checkpoints/{TOPICO}/{CIDADE}"
TABELA = f"{CATALOGO}.bronze.{CIDADE}_raw"

def caminho_arquivo(cidade: str, ano: int, mes: int) -> str:
    """Caminho determinístico: depende só da janela pedida, nunca da hora da execução."""
    return f"{LANDING_RAIZ}/{cidade}/ano={ano}/mes={mes:02d}.json"


def arquivos_em(pasta: str) -> list:
    """Arquivos de uma pasta do volume, em ordem; lista vazia se a pasta ainda não existe.
    O volume é montado como pasta comum, então os.scandir basta (sem try/except)."""
    if not os.path.isdir(pasta):
        return []
    return sorted((e for e in os.scandir(pasta) if e.is_file()), key=lambda e: e.name)

# Garante a estrutura: o notebook funciona num workspace novo e como 1ª task do Job
for comando in [
    f"CREATE CATALOG IF NOT EXISTS {CATALOGO}",
    f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.bronze",
    f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.landing",
    f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.checkpoints",
]:
    spark.sql(comando)

print(f"cidade={CIDADE} ano={ANO} extrair={EXTRAIR}")
print(f"landing:    {LANDING_CIDADE}/ano={ANO}/")
print(f"checkpoint: {CKPT}")
print(f"tabela:     {TABELA}")

# COMMAND ----------

# CÉLULA 2 · extração: API → landing (pulada quando extrair = nao)
#
# Regras da landing (aula 2):
#   1. byte a byte: grava r.content, não um JSON reprocessado
#   2. caminho determinístico: rodar de novo sobrescreve o mesmo arquivo
#   3. só grava o que foi conferido: arquivo pela metade é pior que nenhum
#   4. incremental: mês fechado que já está na landing não é pedido de novo.
#      O arquivo só existe se passou na conferência, então ele já está completo.
#      (Reescrever o mesmo caminho também não adiantaria: o Auto Loader não relê
#      um arquivo que já está no checkpoint.)

TENTA_DE_NOVO = {429, 500, 502, 503, 504}


class ErroExtracao(Exception):
    """Falha esperada da extração: HTTP sem sucesso ou resposta que não passou na conferência."""


def chamar(params: dict, tentativas: int = 5) -> requests.Response:
    """GET com backoff exponencial (1, 2, 4, 8, 16 s) só em 429, 5xx e erro de rede.
    4xx (ex.: 400 Invalid date) falha na hora: repetir dá o mesmo erro."""
    erro = None
    for i in range(tentativas):
        try:
            r = requests.get(API, params=params, timeout=60)
        except requests.RequestException as e:   # rede: conexão, timeout, DNS
            erro = e
        else:
            if r.status_code == 200:
                return r
            if r.status_code not in TENTA_DE_NOVO:
                raise ErroExtracao(f"HTTP {r.status_code}, sem retry: {r.text[:300]}")
            erro = f"HTTP {r.status_code}"
        espera = 2 ** i
        print(f"    tentativa {i + 1} falhou ({erro}); esperando {espera}s")
        time.sleep(espera)
    raise ErroExtracao(f"desisti depois de {tentativas} tentativas: {erro}")


def janela(ano: int, mes: int) -> tuple:
    """Primeiro e último dia do mês. Na Open-Meteo, end_date é INCLUSIVO."""
    return date(ano, mes, 1), date(ano, mes, calendar.monthrange(ano, mes)[1])


def extrair_mes(cidade: str, ano: int, mes: int) -> tuple:
    """Pede um mês, confere e só então grava. Devolve (esperado, recebidos)."""
    inicio, fim = janela(ano, mes)
    c = CIDADES[cidade]
    r = chamar({
        "latitude": c["lat"], "longitude": c["lon"],
        "start_date": inicio.isoformat(), "end_date": fim.isoformat(),
        "daily": ",".join(VARIAVEIS),
        "timezone": "auto",   # dia no fuso local de cada cidade
    })
    try:
        d = r.json()["daily"]
    except (ValueError, KeyError) as e:   # corpo não é JSON, ou JSON sem "daily"
        raise ErroExtracao(f"resposta sem daily: {type(e).__name__}: {e}") from e

    # Conferências ANTES de gravar. A API não tem /count: o calendário é o contador.
    esperado = (fim - inicio).days + 1
    recebidos = len(d.get("time") or [])
    if recebidos != esperado:
        raise ErroExtracao(f"esperava {esperado} dias, vieram {recebidos}")
    if d["time"][0] != inicio.isoformat() or d["time"][-1] != fim.isoformat():
        raise ErroExtracao(f"janela errada: {d['time'][0]} a {d['time'][-1]}")
    tortas = [v for v in VARIAVEIS if len(d.get(v) or []) != recebidos]
    if tortas:
        raise ErroExtracao(f"variáveis com tamanho diferente de time: {tortas}")

    destino = caminho_arquivo(cidade, ano, mes)
    os.makedirs(os.path.dirname(destino), exist_ok=True)   # o volume é uma pasta comum
    with open(destino, "wb") as f:
        f.write(r.content)                                  # byte a byte
    return esperado, recebidos


if not EXTRAIR:
    print("extrair = nao: a API não é chamada, a Bronze usa o que já está na landing")
else:
    hoje = date.today()
    falhas, total, ja_na_landing, abertos = {}, 0, [], []
    print(f"  {'mês':<9}{'esperado':>9}{'recebidos':>11}")
    for mes in range(1, 13):
        inicio, fim = janela(ANO, mes)
        if fim >= hoje:   # mês aberto: o arquivo ficaria incompleto com nome definitivo
            abertos.append(mes)
            continue
        if os.path.exists(caminho_arquivo(CIDADE, ANO, mes)):   # já conferido e gravado
            ja_na_landing.append(mes)
            continue
        try:
            esperado, recebidos = extrair_mes(CIDADE, ANO, mes)
            total += recebidos
            print(f"✓ {ANO}-{mes:02d}{esperado:>9}{recebidos:>11}")
        except ErroExtracao as e:   # um mês que falha não para os outros...
            falhas[mes] = str(e)
            print(f"✗ {ANO}-{mes:02d}   {e}")
        time.sleep(1)               # gentileza com a API
    print(f"  baixados agora: {total} dias · já na landing: {len(ja_na_landing)} meses"
          f" · ainda abertos: {len(abertos)} meses")
    if falhas:                      # ...mas o notebook termina vermelho
        raise RuntimeError(f"meses com falha: {falhas}")

# Conferir a landing: arquivos e tamanhos
arquivos = arquivos_em(f"{LANDING_CIDADE}/ano={ANO}")
if not arquivos:
    print(f"\nlanding vazia para {CIDADE}/{ANO}: rode com extrair = sim")
else:
    print(f"\n{len(arquivos)} arquivos em {LANDING_CIDADE}/ano={ANO}/")
    for a in arquivos:
        print(f"  {a.name:<14}{a.stat().st_size / 1024:>7.1f} KB")

# COMMAND ----------

# CÉLULA 3 · Auto Loader: landing → Bronze (rode duas vezes: a 2ª grava 0 linhas)

tem_arquivo = os.path.isdir(LANDING_CIDADE) and any(os.scandir(LANDING_CIDADE))
assert tem_arquivo, f"nenhum arquivo em {LANDING_CIDADE}: rode a célula 2 com extrair = sim"

antes = spark.table(TABELA).count() if spark.catalog.tableExists(TABELA) else 0

bruto = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("multiLine", "true")                    # 1 arquivo = 1 objeto JSON em várias linhas
    .option("cloudFiles.inferColumnTypes", "true")  # array continua array, número continua número
    .option("cloudFiles.schemaLocation", CKPT)      # schema inferido guardado em _schemas
    .option("cloudFiles.partitionColumns", "ano")   # a pasta ano=2025 vira coluna
    .load(LANDING_CIDADE)
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.col("_metadata.file_path"))
)

(
    bruto.writeStream
    .option("checkpointLocation", CKPT)             # a memória: um por cidade
    .trigger(availableNow=True)                     # processa o que existe e para
    .toTable(TABELA)
    .awaitTermination()                             # segura a célula até gravar
)

tabela = spark.table(TABELA)
total_linhas = tabela.count()
total_dias = tabela.select(F.sum(F.size("daily.time"))).first()[0]
print(TABELA)
print(f"  nesta execução: {total_linhas - antes:>6} linhas")
print(f"  total na tabela:{total_linhas:>6} linhas")
print(f"  dias (daily.time): {total_dias}")

# COMMAND ----------

# CÉLULA 4 · conferências da Bronze

# 4a · cada arquivo tem os dias do calendário? (esperado: bate = true em todas)
display(spark.sql(f"""
    SELECT ano,
           int(regexp_extract(_source_file, 'mes=([0-9]+)', 1))       AS mes,
           daily.time[0]                                             AS primeiro_dia,
           element_at(daily.time, -1)                                AS ultimo_dia,
           size(daily.time)                                          AS dias_na_bronze,
           day(last_day(make_date(int(ano), int(regexp_extract(_source_file, 'mes=([0-9]+)', 1)), 1)))
                                                                     AS dias_no_calendario,
           size(daily.time) = dias_no_calendario                     AS bate,
           timezone, latitude, longitude, _ingested_at
    FROM {TABELA}
    ORDER BY ano, mes
"""))

# 4b · nenhum arquivo entrou duas vezes? (esperado: zero linhas)
display(spark.sql(f"""
    SELECT _source_file, count(*) AS vezes
    FROM {TABELA}
    GROUP BY _source_file
    HAVING count(*) > 1
"""))

# 4c · o que o Delta registrou: a 2ª execução sem arquivo novo não cria versão
display(spark.sql(f"DESCRIBE HISTORY {TABELA}")
        .select("version", "timestamp", "operation", "operationMetrics.numOutputRows"))

# COMMAND ----------

# RECOMEÇAR DO ZERO · só em emergência. Apaga tabela E checkpoint JUNTOS.
# Só a tabela: o checkpoint acha que já leu tudo e nada volta.
# Só o checkpoint: tudo é relido e a tabela duplica.

# spark.sql(f"DROP TABLE IF EXISTS {TABELA}")
# dbutils.fs.rm(CKPT, recurse=True)
