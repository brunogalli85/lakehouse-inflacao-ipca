-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 00_setup · a estrutura do lakehouse no Unity Catalog
-- MAGIC
-- MAGIC **Inflação (IPCA) do Brasil · requisito 1**
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | **Cria** | catálogo `inflacao` · schemas `bronze`, `silver`, `gold` · volumes `bronze.landing` e `bronze.checkpoints` |
-- MAGIC | **Regra** | só `IF NOT EXISTS`: rodar de novo não muda nada |
-- MAGIC
-- MAGIC Fica numa task própria, antes das Bronze, para as duas Bronze (que rodam em paralelo) não tentarem criar o
-- MAGIC mesmo catálogo ao mesmo tempo.

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS inflacao
COMMENT 'Lakehouse de séries econômicas do Banco Central (SGS): IPCA e meta Selic';

CREATE SCHEMA IF NOT EXISTS inflacao.bronze COMMENT 'Dado como veio da API do SGS, uma tabela por série';
CREATE SCHEMA IF NOT EXISTS inflacao.silver COMMENT 'Observações tipadas, uma linha por (série, data), com regras de qualidade';
CREATE SCHEMA IF NOT EXISTS inflacao.gold   COMMENT 'Tabelas que respondem às perguntas de negócio';

CREATE VOLUME IF NOT EXISTS inflacao.bronze.landing     COMMENT 'Arquivos JSON da API: sgs/<serie>/ano=AAAA/extraido_em=<UTC>.json';
CREATE VOLUME IF NOT EXISTS inflacao.bronze.checkpoints COMMENT 'Checkpoints do Auto Loader, um por série';

-- COMMAND ----------

SHOW SCHEMAS IN inflacao
