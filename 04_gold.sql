-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 04_gold · as respostas para a seguradora e a defesa civil
-- MAGIC
-- MAGIC | Pergunta | Tabela | Grão |
-- MAGIC |---|---|---|
-- MAGIC | **Em quais meses** cada capital chove mais e tem mais dias extremos? | `clima.gold.clima_por_mes` | 1 linha por cidade e mês |
-- MAGIC | **Quais capitais** concentram os dias extremos do ano? | `clima.gold.extremos_por_cidade` | 1 linha por cidade e ano |
-- MAGIC
-- MAGIC **Limiares de dia extremo**, os mesmos nas duas tabelas:
-- MAGIC - chuva extrema: `chuva_mm >= 50`, inspirado no nível "perigo" dos avisos de chuva do INMET (50 a 100 mm/dia);
-- MAGIC - calor extremo: `temp_max_c >= 35`;
-- MAGIC - rajada forte: `rajada_max_kmh >= 60`, inspirado no nível "perigo" dos avisos de vento do INMET (60 a 100 km/h).
-- MAGIC
-- MAGIC **Leitura com cuidado:** o dado é de reanálise (modelo em grade de km), e não de estação. A grade suaviza o extremo pontual: o maior dia de chuva de 2025 nas 5 capitais foi de 81,7 mm. As contagens são **conservadoras**, ou seja, o número real de dias extremos é igual ou maior.
-- MAGIC
-- MAGIC Toda Gold é `CREATE OR REPLACE`: é pequena, derivada da Silver em segundos, e o Delta guarda as versões anteriores.

-- COMMAND ----------

-- PARTE 1 · clima_por_mes: chuva, temperatura e dias extremos por cidade e mês

CREATE OR REPLACE TABLE clima.gold.clima_por_mes
COMMENT 'Clima mensal por capital (Open-Meteo, reanálise). 1 linha por cidade e mês, com o dia no fuso local. Extremos: chuva >= 50 mm, máxima >= 35 °C, rajada >= 60 km/h. Contagens conservadoras: a grade suaviza extremos pontuais'
AS
SELECT cidade,
       make_date(year(data), month(data), 1)   AS mes,
       count(*)                                AS dias,
       round(sum(chuva_mm), 1)                 AS chuva_total_mm,
       count_if(chuva_mm >= 1)                 AS dias_com_chuva,
       max(chuva_mm)                           AS maior_chuva_dia_mm,
       round(avg(temp_max_c), 1)               AS media_temp_max_c,
       round(avg(temp_min_c), 1)               AS media_temp_min_c,
       max(temp_max_c)                         AS maior_temp_c,
       min(temp_min_c)                         AS menor_temp_c,
       max(rajada_max_kmh)                     AS maior_rajada_kmh,
       count_if(chuva_mm >= 50)                AS dias_chuva_extrema,
       count_if(temp_max_c >= 35)              AS dias_calor_extremo,
       count_if(rajada_max_kmh >= 60)          AS dias_rajada_forte,
       count_if(size(dq_alertas) > 0)          AS dias_com_alerta_dq
FROM clima.silver.clima_diario
GROUP BY ALL
ORDER BY cidade, mes;

-- COMMAND ----------

-- PARTE 2 · leitura lado a lado: chuva do mês, uma coluna por cidade (sem PIVOT)

SELECT mes,
       sum(chuva_total_mm) FILTER (WHERE cidade = 'manaus')       AS manaus,
       sum(chuva_total_mm) FILTER (WHERE cidade = 'recife')       AS recife,
       sum(chuva_total_mm) FILTER (WHERE cidade = 'brasilia')     AS brasilia,
       sum(chuva_total_mm) FILTER (WHERE cidade = 'sao_paulo')    AS sao_paulo,
       sum(chuva_total_mm) FILTER (WHERE cidade = 'porto_alegre') AS porto_alegre
FROM clima.gold.clima_por_mes
GROUP BY mes
ORDER BY mes;

-- COMMAND ----------

-- PARTE 3 · extremos_por_cidade: o ranking de capitais por dias extremos no ano

CREATE OR REPLACE TABLE clima.gold.extremos_por_cidade
COMMENT 'Dias extremos por capital e ano (Open-Meteo, reanálise). Extremo: chuva >= 50 mm, máxima >= 35 °C ou rajada >= 60 km/h. dias_extremos conta o dia uma vez, mesmo com mais de um extremo. Contagens conservadoras'
AS
SELECT cidade,
       year(data)                                                        AS ano,
       count(*)                                                          AS dias,
       count_if(chuva_mm >= 50 OR temp_max_c >= 35 OR rajada_max_kmh >= 60) AS dias_extremos,
       count_if(chuva_mm >= 50)                                          AS dias_chuva_extrema,
       max(chuva_mm)                                                     AS maior_chuva_dia_mm,
       max_by(data, chuva_mm)                                            AS dia_maior_chuva,
       count_if(temp_max_c >= 35)                                        AS dias_calor_extremo,
       max(temp_max_c)                                                   AS maior_temp_c,
       max_by(data, temp_max_c)                                          AS dia_maior_temp,
       count_if(rajada_max_kmh >= 60)                                    AS dias_rajada_forte,
       max(rajada_max_kmh)                                               AS maior_rajada_kmh,
       max_by(data, rajada_max_kmh)                                      AS dia_maior_rajada,
       round(sum(chuva_mm), 1)                                           AS chuva_total_mm,
       count_if(size(dq_alertas) > 0)                                    AS dias_com_alerta_dq
FROM clima.silver.clima_diario
GROUP BY ALL
ORDER BY ano, dias_extremos DESC;

-- COMMAND ----------

-- PARTE 4 · o ranking, com a posição de cada capital no ano

SELECT row_number() OVER (PARTITION BY ano ORDER BY dias_extremos DESC, maior_chuva_dia_mm DESC) AS posicao,
       cidade, ano, dias_extremos, dias_chuva_extrema, dias_calor_extremo, dias_rajada_forte,
       maior_chuva_dia_mm, dia_maior_chuva, maior_temp_c, maior_rajada_kmh
FROM clima.gold.extremos_por_cidade
ORDER BY ano, posicao;

-- COMMAND ----------

-- PARTE 5 · conferências: por cidade, as duas Gold somam o mesmo que a Silver (bate = true)

SELECT s.cidade,
       s.na_silver,
       m.dias            AS por_mes,
       e.dias            AS por_cidade,
       s.chuva_extrema   AS chuva_extrema_silver,
       m.chuva_extrema   AS chuva_extrema_por_mes,
       e.chuva_extrema   AS chuva_extrema_por_cidade,
       s.na_silver = m.dias AND s.na_silver = e.dias
         AND s.chuva_extrema = m.chuva_extrema AND s.chuva_extrema = e.chuva_extrema AS bate
FROM (SELECT cidade, count(*) AS na_silver, count_if(chuva_mm >= 50) AS chuva_extrema
      FROM clima.silver.clima_diario GROUP BY cidade) AS s
LEFT JOIN (SELECT cidade, sum(dias) AS dias, sum(dias_chuva_extrema) AS chuva_extrema
           FROM clima.gold.clima_por_mes GROUP BY cidade) AS m USING (cidade)
LEFT JOIN (SELECT cidade, sum(dias) AS dias, sum(dias_chuva_extrema) AS chuva_extrema
           FROM clima.gold.extremos_por_cidade GROUP BY cidade) AS e USING (cidade)
ORDER BY s.cidade;
