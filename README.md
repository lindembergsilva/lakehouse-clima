# lakehouse-clima
Pipeline medalhão de climas no Databricks

## Deploy com Databricks Asset Bundles

Pré-requisito: [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) >= 0.218.

```bash
databricks auth login --host https://<seu-workspace>.cloud.databricks.com
databricks bundle validate            # confere o databricks.yml
databricks bundle deploy -t dev       # envia notebooks e cria o job "[dev <usuario>] clima_pipeline"
databricks bundle run clima_pipeline -t dev
databricks bundle run clima_pipeline -t dev --params ano=2024,extrair=nao
```

| Arquivo | Conteúdo |
|---|---|
| `databricks.yml` | Bundle, variáveis (`ano`, `extrair`) e targets `dev` / `prod` |
| `resources/clima_job.yml` | Job: `estrutura` → `bronze` (for each cidade) → `silver` → `gold`, em serverless |

Para adicionar uma cidade: inclua-a em `CIDADES` no `bronze_ingestao.py` e na lista `inputs` do job.
