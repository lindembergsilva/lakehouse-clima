# 00_teste_api ·  Alcança a Open-Meteo?
# Confere: status 200, 31 dias por cidade em julho/2025 e todas as
# variáveis com o mesmo tamanho de daily.time (a resposta vem em colunas paralelas).
# ConnectionError / Max retries / timed out = bloqueio do Free Edition, não erro de código.

import time
from datetime import date
import requests

API = "https://archive-api.open-meteo.com/v1/archive"
VARIAVEIS = [
    "temperature_2m_max", "temperature_2m_min", "temperature_2m_mean",
    "precipitation_sum", "rain_sum", "precipitation_hours",
    "wind_speed_10m_max", "wind_gusts_10m_max",
]
# Uma capital por região. Vai para o bronze_ingestao na aula 2.
CIDADES = {
    "manaus":       {"nome": "Manaus",       "regiao": "Norte",        "lat": -3.12,  "lon": -60.02},
    "recife":       {"nome": "Recife",       "regiao": "Nordeste",     "lat": -8.05,  "lon": -34.88},
    "brasilia":     {"nome": "Brasília",     "regiao": "Centro-Oeste", "lat": -15.78, "lon": -47.93},
    "sao_paulo":    {"nome": "São Paulo",    "regiao": "Sudeste",      "lat": -23.55, "lon": -46.63},
    "porto_alegre": {"nome": "Porto Alegre", "regiao": "Sul",          "lat": -30.03, "lon": -51.23},
}
INICIO, FIM = date(2025, 7, 1), date(2025, 7, 31)   # end_date é INCLUSIVO na Open-Meteo
DIAS_ESPERADOS = (FIM - INICIO).days + 1            # 31

def pedir(cidade, inicio, fim):
    c = CIDADES[cidade]
    return requests.get(API, params={
        "latitude": c["lat"], "longitude": c["lon"],
        "start_date": inicio.isoformat(), "end_date": fim.isoformat(),
        "daily": ",".join(VARIAVEIS), "timezone": "auto",
    }, timeout=30)

falhas = []
print(f"{'cidade':<14}{'status':>7}{'dias':>6}{'esperado':>10}  fuso / coordenada devolvida")
for cidade in CIDADES:
    try:
        r = pedir(cidade, INICIO, FIM)
        r.raise_for_status()
        corpo = r.json()
        d = corpo["daily"]
        dias = len(d["time"])
        ok = dias == DIAS_ESPERADOS and all(len(d[v]) == dias for v in VARIAVEIS)
        print(f"{'✓' if ok else '✗'} {cidade:<12}{r.status_code:>7}{dias:>6}{DIAS_ESPERADOS:>10}"
              f"  {corpo['timezone']} ({corpo['latitude']:.2f}, {corpo['longitude']:.2f})")
        if not ok:
            falhas.append(cidade)
    except Exception as e:
        print(f"✗ {cidade:<12} {type(e).__name__}: {e}")
        falhas.append(cidade)
    time.sleep(1)   # gentileza com a API

assert not falhas, f"Falharam: {falhas}"
print("\nTudo certo: a conta fala com a Open-Meteo.")