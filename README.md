# lakehouse-clima

Pipeline medalhão (Bronze → Silver → Gold) de dados climáticos históricos de capitais brasileiras, no **Databricks Free Edition**, com Unity Catalog, Delta Lake, Auto Loader, MERGE e um Job declarado num Databricks Asset Bundle.

Projeto final da trilha *Lakehouse Sísmico* (Engenheiro de Dados Pleno). O caminho é o mesmo das aulas, mas com outra API e outra pergunta de negócio.

---

## A pergunta de negócio

> Uma seguradora agrícola e a defesa civil querem saber **em quais capitais e em quais meses houve mais dias de chuva extrema e de calor extremo**, e como o clima de cada capital se comporta ao longo do ano.

## A API

**Open-Meteo: Historical Weather API**, endpoint `https://archive-api.open-meteo.com/v1/archive`

| Item | Valor |
|---|---|
| Chave | Não precisa, a API é pública |
| Formato | JSON |
| Fatia natural | **cidade** (latitude e longitude) |
| Recorte | 2025, dados **diários** |
| Variáveis | `temperature_2m_max`, `temperature_2m_min`, `temperature_2m_mean`, `precipitation_sum`, `rain_sum`, `precipitation_hours`, `wind_speed_10m_max`, `wind_gusts_10m_max` |
| Fuso | `timezone=auto`: cada cidade recebe os dias no próprio fuso local |
| Limite de uso | Uso não comercial, cerca de 10 mil chamadas por dia. O projeto faz 5 chamadas por execução |

Na resposta, os dados vêm **em colunas paralelas**, e não numa lista de registros:

```json
{
  "latitude": -23.5, "longitude": -46.6,
  "timezone": "America/Sao_Paulo", "utc_offset_seconds": -10800,
  "daily_units": { "time": "iso8601", "temperature_2m_max": "°C", ... },
  "daily": {
    "time":               ["2025-01-01", "2025-01-02", ...],
    "temperature_2m_max": [29.1, 30.4, ...],
    "precipitation_sum":  [12.3, 0.0, ...]
  }
}
```

### As cidades (uma por região)

| Chave (`cidade`) | Cidade | Região | Latitude | Longitude |
|---|---|---|---|---|
| `manaus` | Manaus | Norte | -3.12 | -60.02 |
| `recife` | Recife | Nordeste | -8.05 | -34.88 |
| `brasilia` | Brasília | Centro-Oeste | -15.78 | -47.93 |
| `sao_paulo` | São Paulo | Sudeste | -23.55 | -46.63 |
| `porto_alegre` | Porto Alegre | Sul | -30.03 | -51.23 |

A API devolve a latitude e a longitude da **célula da grade** do modelo mais próxima, e não a coordenada pedida: para São Paulo, pede -23.55 e volta -23.51. Por isso a chave do projeto é o nome da `cidade`, e nunca a coordenada.

São cinco cidades, uma por região, porque o Free Edition roda no máximo 5 tasks de Job ao mesmo tempo.

---

## Desenho das camadas

```
Open-Meteo (archive API)
   │  bronze_ingestao · 1 chamada por cidade e mês, conferida antes de gravar
   ▼
landing/clima/<cidade>/ano=2025/mes=MM.json     ← volume clima.bronze.landing
   │  bronze_ingestao · Auto Loader, checkpoint por cidade
   ▼
clima.bronze.<cidade>_raw                       ← 1 linha = 1 resposta da API (1 mês)
   │  03_silver · posexplode, tipos, data quality, MERGE por (cidade, data)
   ▼
clima.silver.clima_diario                       ← 1 linha = 1 dia de 1 cidade
   │  04_gold · SQL, CREATE OR REPLACE
   ▼
clima.gold.clima_por_mes                        ← em quais meses?
clima.gold.extremos_por_cidade                  ← quais capitais?
```

| Objeto no Unity Catalog | O que é |
|---|---|
| `clima` | Catálogo do projeto |
| `clima.bronze`, `clima.silver`, `clima.gold` | As três camadas |
| `clima.bronze.landing` (volume) | Respostas da API, byte a byte |
| `clima.bronze.checkpoints` (volume) | Memória do Auto Loader, uma pasta por cidade |

## O Job: `clima_pipeline` (Databricks Asset Bundle)

O Job é declarado como código num Databricks Asset Bundle, configurado pelo VS Code. Ele não foi montado clicando: o deploy faz o workspace ficar igual aos arquivos.

| Arquivo | Conteúdo |
|---|---|
| `databricks.yml` | O bundle, as variáveis (`ano`, `extrair`) e os targets `dev` e `prod` |
| `resources/clima_job.yml` | O Job: `estrutura` → `bronze` (for each cidade) → `silver` → `gold`, em serverless |

```
estrutura ──► bronze (for each: manaus, recife, brasilia, sao_paulo, porto_alegre) ──► silver ──► gold
```

| Task | Notebook | Parâmetro | Depende de |
|---|---|---|---|
| `estrutura` | `00_estrutura` | nenhum | nenhuma |
| `bronze` | `bronze_ingestao`, uma iteração por cidade, `concurrency: 5` | `cidade: "{{input}}"`, com cada item da lista `inputs` | `estrutura` |
| `silver` | `03_silver` | `simular_revisao: "nao"`: a demonstração nunca roda no Job | `bronze`: todas as iterações |
| `gold` | `04_gold` | nenhum | `silver` |

**Por que for each, e não uma task por cidade.** Com cinco tasks iguais, o notebook, o compute e o parâmetro eram repetidos cinco vezes no YAML. No *for each*, a task é declarada uma vez só e a lista de cidades vira um dado (`inputs`). É a mesma lição do desafio 2 aplicada ao Job: a fatia é um parâmetro, e não uma cópia.

| Parâmetro | Onde mora | Por quê |
|---|---|---|
| `cidade` | em cada **iteração** do for each | Muda entre as iterações. Se fosse parâmetro do Job, todas as iterações carregariam a mesma cidade |
| `ano` | **variável** do bundle, que vira parâmetro do Job | Muda entre execuções, e para todas as tasks juntas |
| `extrair` | **variável** do bundle, que vira parâmetro do Job | `sim` chama a API, o que só é preciso na carga inicial ou num ano novo. `nao` só carrega a landing |

**Por que a Silver é uma task só.** O `03_silver` lê todas as tabelas `bronze.*_raw` e faz **um** MERGE. Cinco MERGE na mesma tabela teriam que rodar em fila para evitar `ConcurrentAppendException`.

**Por que `concurrency: 5`.** Cada cidade tem a sua landing, o seu checkpoint e a sua tabela, então as iterações não disputam nada e rodam em paralelo. Cinco é também o limite de tasks simultâneas do Free Edition.

**Agendamento e concorrência.** O Job roda todo dia às 06:00, no fuso `America/Sao_Paulo` (`quartz_cron_expression: "0 0 6 * * ?"`). Com `max_concurrent_runs: 1`, o run de hoje não começa por cima do de ontem. No target `dev`, o `mode: development` pausa o agendamento automaticamente. Ele só fica ativo em `prod`.

**Targets.** `dev` publica o Job com o prefixo `[dev <usuario>]`, isolado em `~/.bundle/lakehouse-clima/dev`. `prod` usa `mode: production` e `run_as` com o próprio usuário. Nenhuma task declara cluster, então todas rodam em serverless, que é o que o Free Edition oferece.

### Como rodar

Pré-requisito: [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) 0.218 ou mais nova.

```bash
databricks auth login --host https://<seu-workspace>.cloud.databricks.com
databricks bundle validate            # confere o databricks.yml
databricks bundle deploy -t dev       # envia os notebooks e cria o job "[dev <usuario>] clima_pipeline"
databricks bundle run clima_pipeline -t dev
databricks bundle run clima_pipeline -t dev --params ano=2025,extrair=nao   # prova da idempotência: 0 linhas novas
databricks bundle run clima_pipeline -t dev --params ano=2024,extrair=sim   # carga inicial de outro ano
```

O endereço do workspace fica no perfil da CLI, e não no `databricks.yml`, porque o repositório é público.

**Para adicionar uma cidade:** inclua-a em `CIDADES` no `bronze_ingestao.py` e na lista `inputs` do Job, em `resources/clima_job.yml`.

## Decisões

| Decisão | Escolha | Por quê |
|---|---|---|
| Um notebook de Bronze | O `bronze_ingestao` junta o `01_extract` e o `02_bronze` do curso, como foi feito na correção do desafio 2 | Um par de notebooks por fatia não escala: a mesma lógica fica em vários lugares, e o checkpoint acaba sendo copiado junto. Extração e carga são funções genéricas, a cidade entra como parâmetro e o widget `extrair` decide se a API é chamada |
| Fatia da extração | 1 chamada por **cidade e mês** | Mesma lógica das aulas: arquivos pequenos e conferíveis. Também permite carregar o ano corrente mês a mês |
| Conferência da landing | dias recebidos = dias do mês no calendário, primeiro e último dia corretos, todas as variáveis com o tamanho de `time` | A API não tem um `/count`, então o calendário faz o papel de contador. Se a conferência falhar, nada é gravado |
| Mês em aberto | Não é extraído | Um arquivo com nome definitivo e conteúdo incompleto seria ignorado depois pelo Auto Loader, porque o caminho já estaria no checkpoint |
| Retry | Backoff de 1, 2, 4, 8 e 16 s em 429, 5xx e erro de rede. Um `400` falha na hora | Repetir um pedido errado dá o mesmo erro. A API devolve o motivo em `reason` |
| Bronze por cidade | `clima.bronze.<cidade>_raw`, checkpoint `checkpoints/clima/<cidade>` | A tabela e o checkpoint saem do parâmetro. Checkpoint compartilhado entre cidades gera `LOCATION_OVERLAP` |
| Grão da Silver | 1 linha por (cidade, data) | A pergunta é sobre dias extremos |
| Como explodir | `posexplode(daily.time)` e `daily.<variável>[i]` | A resposta vem em colunas paralelas: a posição `i` liga o dia ao valor de cada variável |
| Chave do MERGE | `(cidade, data)` | O dia local identifica o registro. A API não tem um id próprio |
| Versão | `atualizado_em` = `_ingested_at` da linha da Bronze | A API não tem um campo de "última atualização". Os dias recentes são preliminares e são revisados depois. A extração mais nova vence, e a condição `s.atualizado_em > t.atualizado_em` impede que uma versão velha sobrescreva a nova |
| Fuso | `data` é o dia **local** (`timezone=auto`), com o fuso na coluna `fuso` | Para dado diário, o dia que importa é o do calendário de quem mora na cidade. Manaus é UTC-4 e as outras capitais, UTC-3 |
| Escopo | Todas as 5 cidades e todos os dias entram. `rain_sum`, `generationtime_ms`, `timezone_abbreviation` e `daily_units` ficam só na Bronze | `rain_sum` foi idêntica a `precipitation_sum` em 1.825 de 1.825 dias (não há neve nessas capitais). As unidades foram para o nome e o `COMMENT` das colunas |
| Uma Silver para todas as cidades | O `03_silver` lê todas as `bronze.*_raw` e faz **um** MERGE | Cinco MERGE na mesma tabela teriam que rodar em fila para evitar `ConcurrentAppendException` |
| Gold | `CREATE OR REPLACE`, uma pergunta por tabela | A Gold é pequena e derivada: dá para refazer da Silver em segundos |
| Limiares de extremo | chuva ≥ 50 mm/dia, máxima ≥ 35 °C, rajada ≥ 60 km/h | Chuva e vento inspirados no nível "perigo" dos avisos do INMET. O dado é de reanálise em grade, que suaviza extremos pontuais, então as contagens são **conservadoras** |

### Do curso para este projeto: a Bronze num notebook só

No curso, a Bronze começa em dois notebooks na aula 2 e vira um só na correção do desafio 2, na aula 3. Este projeto já começa com a versão final:

| No curso (aula 2) | No `bronze_ingestao` |
|---|---|
| `01_extract` · estrutura e parâmetros | Célula 1: estrutura e widgets `cidade`, `ano` e `extrair` |
| `01_extract` · `chamar`, `extrair_mes`, o loop do ano e a conferência da landing | Célula 2: extração API → landing, pulada com `extrair = nao` |
| `02_bronze` · Auto Loader e placar | Célula 3: Auto Loader landing → Bronze. A 2ª execução grava 0 linhas |
| `02_bronze` · `DESCRIBE HISTORY` e conferências | Célula 4: dias contra o calendário, arquivo duplicado e histórico do Delta |
| `02_bronze` · recomeçar do zero | Célula 5, comentada: apaga a tabela e o checkpoint juntos |

### Data quality (Silver)

Antes de escrever as regras, olhei o dado de 2025 (5 cidades, 1.825 dias): **nenhum nulo**, máxima de 9,3 a 38,5 °C, mínima de 2,4 a 26,8 °C, chuva de 0 a 81,7 mm, rajada de 13 a 91,4 km/h e nenhuma inconsistência entre as variáveis.

| Regra | Viola quando | Ação | Por quê | 2025 |
|---|---|---|---|---|
| `chave_completa` | `cidade` ou `data` nula | **falha** | Sem chave não há MERGE | 0 |
| `data_dentro_do_arquivo` | o dia não é do mês ou do ano do arquivo | **falha** | Indica que a janela pedida à API está errada | 0 |
| `mes_completo` | o arquivo não tem todos os dias do mês | **falha** | A extração só grava mês completo | 0 |
| `data_no_futuro` | `data >= hoje` | **falha** | Dia futuro é previsão, não histórico | 0 |
| `fisicamente_impossivel` | chuva < 0, horas fora de 0 a 24, mínima > máxima, média fora de [mínima, máxima], rajada < vento | **remove** | Não existe na natureza e contaminaria a Gold. A linha continua na Bronze | 0 |
| `medida_nula` | alguma medida nula | **marca** | Dia sem medida é diferente de dia sem chuva | 0 |
| `fora_da_faixa_plausivel` | máxima > 45 °C, mínima < −10 °C, chuva > 250 mm, rajada > 150 km/h | **marca** | O recorde oficial no Brasil é 44,8 °C. Pode ser real, mas merece olho humano | 0 |
| `chave_unica` | o mesmo (cidade, data) em mais de um arquivo | **deduplica** | Fica a versão mais nova | 0 |

As marcas ficam na coluna `dq_alertas`, e a Gold conta quantos dias têm alerta. Se uma regra mudar, as linhas já gravadas não são reavaliadas, porque o MERGE só atualiza versão mais nova. Para reaplicar todas as regras, apague a Silver e rode o `03_silver` de novo.

---

## Andamento, aula por aula

| Aula | Entrega | Arquivos |
|---|---|---|
| 1 · Estrutura | Catálogo, schemas, volumes e teste da API | `notebooks/00_estrutura.sql`, `notebooks/00_teste_api.py` |
| 2 · API → Bronze | Extração conferida para a landing e Auto Loader com a cidade como parâmetro. A 2ª execução grava 0 linhas | `notebooks/bronze_ingestao.py` |
| 3 · Silver e Gold | Silver com contrato, data quality e MERGE (o 2º mexe em 0 linhas). Duas Gold com conferência | `notebooks/03_silver.py`, `notebooks/04_gold.sql` |
| 4 · Git, bundle e Job | Repositório pelo Git folder e Job `clima_pipeline` num Asset Bundle (estrutura → bronze for each → silver → gold), com targets dev e prod. Um run completo com extrair=nao não duplica nada | `databricks.yml`, `resources/clima_job.yml` |

## Contagens esperadas (2025)

| Onde | Por cidade | 5 cidades |
|---|---|---|
| Arquivos em `landing/clima/<cidade>/ano=2025/` | 12 | 60 |
| `count(*)` em `bronze.<cidade>_raw` | 12 | 60 |
| `sum(size(daily.time))` | 365 | 1.825 |
| Linhas novas na 2ª execução da Bronze | 0 | 0 |
| Linhas em `silver.clima_diario` | 365 | 1.825 |
| 1º MERGE: inseridas / atualizadas | | 1.825 / 0 |
| 2º MERGE: linhas mexidas | | 0 |
| `sum(dias)` em cada Gold | 365 | 1.825 |

### O ranking de 2025 (`gold.extremos_por_cidade`)

| # | Cidade | Dias extremos | Chuva ≥ 50 mm | Máx ≥ 35 °C | Rajada ≥ 60 km/h | Maior chuva no dia | Chuva no ano |
|---|---|---|---|---|---|---|---|
| 1 | Porto Alegre | 32 | 3 | 19 | 11 | 81,7 mm (27/07) | 1.454,7 mm |
| 2 | São Paulo | 13 | 1 | 2 | 10 | 51,8 mm (29/01) | 1.285,3 mm |
| 3 | Manaus | 3 | 0 | 3 | 0 | 49,3 mm (20/12) | 2.317,9 mm |
| 4 | Recife | 1 | 1 | 0 | 0 | 63,2 mm (15/05) | 1.459,5 mm |
| 5 | Brasília | 0 | 0 | 0 | 0 | 47,0 mm (06/12) | 1.000,9 mm |

**Leitura:** Manaus é a capital que mais chove no ano, mas quase não tem dia extremo, porque a chuva vem distribuída. Porto Alegre concentra os extremos dos três tipos: calor no verão, rajada nas frentes frias e as maiores chuvas de um dia só. Para a seguradora, o volume total do ano e o risco de dia extremo são perguntas diferentes, e é por isso que existem as duas Gold.

Extração de 13/12/2026. A reanálise pode ser revisada, então uma extração nova pode diferir em algumas casas decimais.

---

## Requisitos do projeto final

| # | Requisito | Onde está |
|---|---|---|
| 1 | Catálogo, schemas e volume landing | `00_estrutura`, e também a célula 1 do `bronze_ingestao` |
| 2 | Extração para a landing, em pastas e conferida | `bronze_ingestao`, célula 2: dias recebidos contra o calendário |
| 3 | Bronze parametrizada, um notebook só | `bronze_ingestao`: landing, checkpoint e tabela saem de `cidade` |
| 4 | Silver com contrato e MERGE com versão; o 2º MERGE mexe em 0 linhas | `03_silver`, células 1 e 4 |
| 5 | Pelo menos 3 regras de data quality, com contagem e ação | `03_silver`, célula 3: 8 regras e ações falha, remove, marca e deduplica |
| 6 | Pelo menos 2 Gold com COMMENT e conferência contra a Silver | `04_gold`: `clima_por_mes` e `extremos_por_cidade`, com conferência na parte 5 |
| 7 | Repositório pelo Git folder, com commits ao longo do trabalho | Um commit por aula, no histórico do git |
| 8 | Job no bundle, com parâmetros do Job e da task e `depends_on` | `databricks.yml` (variáveis `ano` e `extrair`) e `resources/clima_job.yml` (`cidade` por iteração do for each, `depends_on` entre as camadas) |
| 9 | README com API, pergunta, camadas e decisões | Este arquivo |
| 10 | Chave de API fora do repositório | Não se aplica: a Open-Meteo não usa chave. O `.gitignore` bloqueia `.env` e `.databrickscfg` |

### Próximos passos possíveis

- **Carga incremental:** hoje, um mês já gravado não é relido, porque o Auto Loader reconhece o arquivo pelo caminho. Para trazer as revisões da reanálise, cada execução gravaria um arquivo novo (`mes=MM/extraido=AAAA-MM-DD.json`) só com os dias recentes. O MERGE por versão já está pronto para receber isso.
- **Mais cidades:** é uma linha no dicionário `CIDADES` e um item na lista `inputs` do for each. O Free Edition roda no máximo 5 tasks ao mesmo tempo, então iterações a mais esperam a vez.
- **Dimensão de cidades:** nome, UF e região numa tabela própria, em vez de só a chave `cidade`.

Dados: [Open-Meteo](https://open-meteo.com/) (CC BY 4.0), com reanálises ERA5 do Copernicus/ECMWF.
