# lakehouse-clima

Pipeline medalhão de clima diário de 5 capitais brasileiras, no Databricks Free Edition: Open-Meteo → Bronze (Auto Loader) → Silver (MERGE com data quality) → Gold, num Job declarado em Databricks Asset Bundle. Projeto final da trilha *Lakehouse Sísmico*.

## A pergunta

> Uma seguradora agrícola e a defesa civil querem saber **em quais capitais e em quais meses houve mais dias de chuva extrema e de calor extremo**.

Extremo: chuva ≥ 50 mm/dia, máxima ≥ 35 °C ou rajada ≥ 60 km/h. Chuva e vento seguem o nível "perigo" do INMET. O dado é de reanálise em grade, que suaviza picos, então as contagens são conservadoras.

## A resposta (2025, `gold.extremos_por_cidade`)

| # | Cidade | Dias extremos | Chuva ≥ 50 mm | Máx ≥ 35 °C | Rajada ≥ 60 km/h | Chuva no ano |
|---|---|---|---|---|---|---|
| 1 | Porto Alegre | 32 | 3 | 19 | 11 | 1.454,7 mm |
| 2 | São Paulo | 13 | 1 | 2 | 10 | 1.285,3 mm |
| 3 | Manaus | 3 | 0 | 3 | 0 | 2.317,9 mm |
| 4 | Recife | 1 | 1 | 0 | 0 | 1.459,5 mm |
| 5 | Brasília | 0 | 0 | 0 | 0 | 1.000,9 mm |

Manaus é a capital que mais chove no ano, mas a chuva vem distribuída e quase não há dia extremo. Porto Alegre concentra os três tipos de extremo. Volume no ano e risco de dia extremo são perguntas diferentes, por isso há duas Gold: `extremos_por_cidade` (quais capitais) e `clima_por_mes` (quais meses).

Extração de 13/12/2026. A reanálise pode ser revisada depois, então os decimais podem mudar.

## Decisões

| Decisão | Escolha | Por quê |
|---|---|---|
| Fatia da API | 1 chamada por **cidade e mês fechado**, conferida antes de gravar (dias = calendário, primeiro e último dia, arrays do mesmo tamanho) | A API não tem `/count`: o calendário é o contador. Mês aberto não é extraído, porque o Auto Loader nunca relê um caminho que já está no checkpoint |
| Extração incremental | `extrair=sim` só pede os meses que **faltam** na landing | Um arquivo só existe se passou na conferência. Sem mês novo, a execução não chama a API |
| Bronze | Um notebook (`bronze_ingestao`), com a cidade como parâmetro. Tabela e checkpoint saem dela | Um checkpoint por cidade evita `LOCATION_OVERLAP`. As 5 cidades rodam em paralelo no Job |
| Silver incremental | De cada cidade, lê só as linhas da Bronze com `_ingested_at` depois do maior `atualizado_em` na Silver | Sem nada novo, não há leitura nem MERGE. Com a Silver vazia, lê tudo |
| Grão e chave | 1 linha por (cidade, data local), com `posexplode(daily.time)` | A resposta vem em colunas paralelas, e a pergunta é sobre dias |
| Versão | MERGE com `s.atualizado_em > t.atualizado_em` e Change Data Feed ligado | A reanálise revisa dias recentes: a extração mais nova vence, e a velha nunca sobrescreve a nova |
| Uma task de Silver | Um MERGE para as 5 cidades | Cinco MERGE na mesma tabela teriam que rodar em fila (`ConcurrentAppendException`) |
| Gold | SQL, `CREATE OR REPLACE`, uma pergunta por tabela | É pequena e se refaz da Silver em segundos |
| Escopo | `rain_sum` e os metadados técnicos ficam só na Bronze | `rain_sum` foi igual a `precipitation_sum` em 1.825 de 1.825 dias |
| Erros | Retry com backoff só em 429, 5xx e rede; só os erros esperados são capturados | Repetir um `400` dá o mesmo erro, e um erro inesperado é bug e deve parar o Job |

## Evidências

| Conferência | Esperado (2025) | Onde |
|---|---|---|
| Arquivos na landing e linhas na Bronze | 12 por cidade, 60 no total | `bronze_ingestao`, células 2 e 4 |
| Dias na Bronze (`size(daily.time)`) e linhas na Silver | 365 por cidade, 1.825 no total | `bronze_ingestao` célula 4, `03_silver` célula 6 |
| 1ª carga da Silver | 1.825 inseridas, 0 atualizadas | `03_silver`, célula 4 |
| 2ª execução do Job | 0 chamadas à API, 0 linhas novas na Bronze, nenhum MERGE na Silver | placares das células e `DESCRIBE HISTORY` |
| Data quality em 2025 | 0 violações nas 8 regras | `03_silver`, célula 3 |
| `sum(dias)` em cada Gold | 1.825 | `04_gold`, parte 5 |

### Regras de data quality (Silver)

| Regra | Ação | Por quê |
|---|---|---|
| `chave_completa`, `data_dentro_do_arquivo`, `mes_completo`, `data_no_futuro` | **falha** | Indicam bug no pipeline, não no clima: o Job para |
| `fisicamente_impossivel` (chuva < 0, mínima > máxima, rajada < vento…) | **remove** | Contaminaria a Gold. A linha continua na Bronze |
| `medida_nula`, `fora_da_faixa_plausivel` (máx > 45 °C, chuva > 250 mm…) | **marca** em `dq_alertas` | Pode ser real, mas a Gold precisa saber |
| `chave_unica` | **deduplica** | Fica a versão mais nova |

As regras valem para os dias que chegam. Para reaplicar uma regra nova a tudo, apague a Silver e rode o `03_silver`, que então lê a Bronze inteira.

## Como funciona

```
Open-Meteo ─► landing/clima/<cidade>/ano=AAAA/mes=MM.json ─► bronze.<cidade>_raw ─► silver.clima_diario ─► gold.clima_por_mes
              (volume, byte a byte, conferido)                (Auto Loader)          (MERGE + DQ)            gold.extremos_por_cidade
```

Job `clima_pipeline` ([resources/clima_job.yml](resources/clima_job.yml)), em serverless, todo dia às 06:00 (America/Sao_Paulo), com `max_concurrent_runs: 1`:

```
estrutura ─► bronze (for each: manaus, recife, brasilia, sao_paulo, porto_alegre · concurrency 5) ─► silver ─► gold
```

| Parâmetro | Onde | Para quê |
|---|---|---|
| `cidade` | cada iteração do for each | a fatia: coordenadas, landing, checkpoint e tabela |
| `ano` | variável do bundle → parâmetro do Job | o ano pedido à API (padrão 2025) |
| `extrair` | variável do bundle → parâmetro do Job | `sim` busca só os meses que faltam; `nao` não chama a API |

Targets: `dev` (prefixo `[dev <usuario>]`, agendamento pausado) e `prod` (agendamento ativo, `run_as` do próprio usuário).

## Como rodar

Pré-requisito: [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) 0.218 ou mais nova. O endereço do workspace fica no perfil da CLI, e não no `databricks.yml`, porque o repositório é público.

```bash
databricks auth login --host https://<seu-workspace>.cloud.databricks.com
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run clima_pipeline -t dev                                # 1ª vez: carga completa; depois: só o que falta
databricks bundle run clima_pipeline -t dev --params ano=2024              # outro ano
```

Para adicionar uma cidade: uma linha em `CIDADES` no `bronze_ingestao.py` e um item em `inputs` no `resources/clima_job.yml`.

## Requisitos do projeto final

| # | Requisito | Onde |
|---|---|---|
| 1 | Catálogo, schemas e volume | `notebooks/00_estrutura.sql` |
| 2 | Landing conferida contra a API | `bronze_ingestao`, célula 2 (teste prévio: `00_teste_api`) |
| 3 | Bronze parametrizada, notebook único | `bronze_ingestao` |
| 4 | Silver com contrato e gravação idempotente | `03_silver`, células 1 e 4 |
| 5 | ≥ 3 regras de DQ, com contagem e tratamento | `03_silver`, célula 3 (8 regras) |
| 6 | ≥ 2 Gold, uma pergunta cada | `notebooks/04_gold.sql` |
| 7 | Git folder, `databricks.yml`, commits por etapa | histórico do repositório |
| 8 | Job no bundle com parâmetros e `depends_on` | `databricks.yml`, `resources/clima_job.yml` |
| 9 | README | este arquivo |
| 10 | Chave fora do repositório | a Open-Meteo não usa chave; `.gitignore` bloqueia `.env` e `.databrickscfg` |

Dados: [Open-Meteo](https://open-meteo.com/) Historical Weather API (CC BY 4.0), reanálise ERA5 do Copernicus/ECMWF.
