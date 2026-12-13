-- Databricks notebook source
CREATE CATALOG IF NOT EXISTS clima
COMMENT 'Projeto final: lakehouse de clima histórico diário de capitais brasileiras (Open-Meteo)';

CREATE SCHEMA IF NOT EXISTS clima.bronze
COMMENT 'O que a API respondeu, do jeito que respondeu, com colunas de auditoria. Nada é corrigido aqui';

CREATE SCHEMA IF NOT EXISTS clima.silver
COMMENT 'Dado confiável e granular: 1 linha por (cidade, data), tipado, deduplicado, com regras de qualidade';

CREATE SCHEMA IF NOT EXISTS clima.gold
COMMENT 'Tabelas de consumo: uma pergunta de negócio por tabela';

CREATE VOLUME IF NOT EXISTS clima.bronze.landing
COMMENT 'Respostas da Open-Meteo como vieram: clima/<cidade>/ano=AAAA/dados.json';

CREATE VOLUME IF NOT EXISTS clima.bronze.checkpoints
COMMENT 'Checkpoints do Auto Loader: clima/<cidade>. Nunca compartilhar entre cidades';

SHOW VOLUMES IN clima.bronze;

-- COMMAND ----------


