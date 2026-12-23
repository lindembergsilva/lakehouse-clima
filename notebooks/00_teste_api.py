# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 00_teste_api · o Free Edition alcança a Open-Meteo?
# MAGIC
# MAGIC O Free Edition só deixa sair para alguns domínios. Antes de escrever a extração,
# MAGIC este teste confirma três coisas:
# MAGIC
# MAGIC 1. O domínio `archive-api.open-meteo.com` responde **200**.
# MAGIC 2. Cada cidade devolve **31 dias** para julho de 2025. Essa é a conferência que substitui o `/count` do USGS.
# MAGIC 3. Todas as variáveis de `daily` têm o **mesmo tamanho** de `daily.time`, porque a resposta vem em colunas paralelas.
# MAGIC
# MAGIC Se aparecer `ConnectionError`, `Max retries exceeded` ou `timed out`, o problema é bloqueio do Free Edition e não do código.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Parâmetros

# COMMAND ----------

import json
import time
from datetime import date

import requests

API = "https://archive-api.open-meteo.com/v1/archive"

VARIAVEIS = [
    "temperature_2m_max",
    "temperature_2m_min",
    "temperature_2m_mean",
    "precipitation_sum",
    "rain_sum",
    "precipitation_hours",
    "wind_speed_10m_max",
    "wind_gusts_10m_max",
]

# Uma capital por região. Este dicionário vai para o bronze_ingestao na aula 2.
CIDADES = {
    "manaus":       {"nome": "Manaus",       "regiao": "Norte",        "lat": -3.12,  "lon": -60.02},
    "recife":       {"nome": "Recife",       "regiao": "Nordeste",     "lat": -8.05,  "lon": -34.88},
    "brasilia":     {"nome": "Brasília",     "regiao": "Centro-Oeste", "lat": -15.78, "lon": -47.93},
    "sao_paulo":    {"nome": "São Paulo",    "regiao": "Sudeste",      "lat": -23.55, "lon": -46.63},
    "porto_alegre": {"nome": "Porto Alegre", "regiao": "Sul",          "lat": -30.03, "lon": -51.23},
}

INICIO, FIM = date(2025, 7, 1), date(2025, 7, 31)   # na Open-Meteo, end_date é INCLUSIVO
DIAS_ESPERADOS = (FIM - INICIO).days + 1            # 31

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Uma chamada, para ver a resposta

# COMMAND ----------

def pedir(cidade: str, inicio: date, fim: date) -> requests.Response:
    c = CIDADES[cidade]
    return requests.get(
        API,
        params={
            "latitude": c["lat"],
            "longitude": c["lon"],
            "start_date": inicio.isoformat(),
            "end_date": fim.isoformat(),
            "daily": ",".join(VARIAVEIS),
            "timezone": "auto",
        },
        timeout=30,
    )

r = pedir("sao_paulo", INICIO, FIM)
print(r.status_code)

corpo = r.json()
# Tudo menos os arrays, para ver o cabeçalho da resposta
print(json.dumps({k: v for k, v in corpo.items() if k != "daily"}, indent=2, ensure_ascii=False))
print("chaves de daily:", list(corpo["daily"]))
print("primeiros dias:", corpo["daily"]["time"][:3])
print("máximas:      ", corpo["daily"]["temperature_2m_max"][:3])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · As cinco cidades, conferidas

# COMMAND ----------

falhas = []
print(f"{'cidade':<14}{'status':>7}{'dias':>6}{'esperado':>10}  fuso")
for cidade in CIDADES:
    try:
        r = pedir(cidade, INICIO, FIM)
        r.raise_for_status()
        d = r.json()["daily"]
        dias = len(d["time"])
        tamanhos_ok = all(len(d[v]) == dias for v in VARIAVEIS)
        ok = dias == DIAS_ESPERADOS and tamanhos_ok
        print(f"{'✓' if ok else '✗'} {cidade:<12}{r.status_code:>7}{dias:>6}{DIAS_ESPERADOS:>10}  {r.json()['timezone']}")
        if not ok:
            falhas.append(cidade)
    # Só os erros esperados: rede/HTTP (RequestException), corpo que não é JSON (ValueError)
    # e JSON sem o campo pedido (KeyError). Qualquer outro erro é bug e deve parar a célula.
    except (requests.RequestException, ValueError, KeyError) as e:
        print(f"✗ {cidade:<12} {type(e).__name__}: {e}")
        falhas.append(cidade)
    time.sleep(1)   # gentileza com a API

assert not falhas, f"Falharam: {falhas}"
print("\nTudo certo: a conta fala com a Open-Meteo.")
