-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 03_gold · inflação, juro e juro real
-- MAGIC
-- MAGIC **Inflação (IPCA) do Brasil · requisito 6**
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | **Entra** | `inflacao.silver.observacoes` · séries 433 (IPCA) e 432 (meta Selic), só `dq_fora_da_faixa = false` |
-- MAGIC | **Sai** | `inflacao.gold.ipca_anual` · 1 linha por ano |
-- MAGIC | | `inflacao.gold.selic_mensal` · 1 linha por mês |
-- MAGIC | | `inflacao.gold.juro_real_12m` · 1 linha por mês, a partir de 2000 |
-- MAGIC | **Regra** | `CREATE OR REPLACE`: a Gold é pequena e derivada, recalculada inteira a cada run |
-- MAGIC | **Conferência** | cada tabela soma o mesmo que a Silver; se não bater, `assert_true` derruba o Job |
-- MAGIC
-- MAGIC **A pergunta de negócio:** *o juro básico da economia (a meta Selic do Copom) ficou acima da inflação? Em que
-- MAGIC períodos o juro real foi negativo, e em que anos a inflação estourou?*
-- MAGIC
-- MAGIC Quem pergunta: alguém decidindo entre deixar dinheiro num investimento pós-fixado (que rende perto da Selic)
-- MAGIC ou se proteger da inflação. O que importa para essa pessoa é o **juro real**: quanto o dinheiro cresceu
-- MAGIC **acima** da inflação.
-- MAGIC
-- MAGIC Linguagem padrão SQL: nenhuma célula em Python.

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS inflacao.gold;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1 · Em que anos a inflação estourou: `ipca_anual`
-- MAGIC
-- MAGIC A inflação do ano **não é a soma** dos meses: é o produto dos fatores. 1% e 1% dão 2,01%, e não 2%. Em SQL não
-- MAGIC existe `product()`, então o truque é `exp(sum(ln(1 + x)))`: somar logaritmos é multiplicar. Funciona com IPCA
-- MAGIC negativo (`ln(1 - 0,0068)` existe) e com os 82% de março de 1990.
-- MAGIC
-- MAGIC `max_by(month(data), valor)` devolve o mês em que o IPCA foi máximo, sem `JOIN` nem janela.
-- MAGIC `ano_completo` avisa que o ano corrente ainda não tem os 12 meses: o acumulado dele é **até agora**.

-- COMMAND ----------

CREATE OR REPLACE TABLE inflacao.gold.ipca_anual
COMMENT 'IPCA por ano: acumulado no ano (produto dos meses, em %), maior alta mensal, meses de deflação. ano_completo = false no ano corrente: o acumulado é até o último mês divulgado. Origem: inflacao.silver.observacoes, serie_codigo = 433, sem dq_fora_da_faixa'
AS
SELECT year(data)                                               AS ano,
       count(*)                                                 AS meses,
       count(*) = 12                                            AS ano_completo,
       round((exp(sum(ln(1 + valor / 100))) - 1) * 100, 2)      AS ipca_acumulado_pct,
       max(valor)                                               AS maior_alta_mensal_pct,
       max_by(month(data), valor)                               AS mes_da_maior_alta,
       count_if(valor < 0)                                      AS meses_de_deflacao,
       sum(valor)                                               AS soma_dos_meses_pct
FROM inflacao.silver.observacoes
WHERE serie_codigo = 433 AND NOT dq_fora_da_faixa
GROUP BY year(data);

SELECT * FROM inflacao.gold.ipca_anual ORDER BY ano;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC `soma_dos_meses_pct` não serve para ler (soma de variação não é variação acumulada). Está lá para a
-- MAGIC conferência: a soma dela na Gold tem que ser igual à soma do `valor` na Silver.
-- MAGIC
-- MAGIC ### Conferência · `ipca_anual` contra a Silver

-- COMMAND ----------

WITH s AS (SELECT count(*) AS meses, sum(valor) AS soma FROM inflacao.silver.observacoes
           WHERE serie_codigo = 433 AND NOT dq_fora_da_faixa),
     g AS (SELECT sum(meses) AS meses, sum(soma_dos_meses_pct) AS soma FROM inflacao.gold.ipca_anual)
SELECT s.meses AS meses_na_silver, g.meses AS meses_na_gold,
       s.soma  AS soma_na_silver,  g.soma  AS soma_na_gold,
       s.meses = g.meses AND s.soma = g.soma AS bate,
       assert_true(s.meses = g.meses AND s.soma = g.soma, 'ipca_anual não bate com a Silver') AS falha_se_nao_bater
FROM s CROSS JOIN g

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2 · O juro, mês a mês: `selic_mensal`
-- MAGIC
-- MAGIC A meta Selic é uma taxa **anual** que vale num dia. Para comparar com o IPCA (variação **no mês**), cada dia
-- MAGIC vira um fator diário e os dias do mês são multiplicados:
-- MAGIC
-- MAGIC `selic_no_mes = exp( sum( ln(1 + meta/100) ) / 365 ) - 1`
-- MAGIC
-- MAGIC **Decisão e limite, por escrito:** é o rendimento de quem ganhasse a **meta** todo dia, em **dias corridos com
-- MAGIC base 365**. Não é a Selic efetiva (série 11 do SGS), que usa dias úteis (base 252) e fica um pouco abaixo da meta.
-- MAGIC Para a pergunta (o juro ficou acima da inflação?), a diferença é de décimos, e a série 432 é a que o Copom decide.
-- MAGIC
-- MAGIC `mudancas_de_meta` conta os dias em que a meta mudou em relação ao dia anterior: as decisões do Copom.
-- MAGIC `mes_completo` é falso no primeiro mês (a série começa em 05/03/1999) e no mês corrente.

-- COMMAND ----------

CREATE OR REPLACE TABLE inflacao.gold.selic_mensal
COMMENT 'Meta Selic por mês: dias com meta, meta média e no fim do mês (% a.a.), rendimento da meta no mês (% a.m., dias corridos, base 365) e quantas vezes o Copom mudou a meta. Origem: inflacao.silver.observacoes, serie_codigo = 432, sem dq_fora_da_faixa'
AS
WITH dias AS (
  SELECT data, valor, lag(valor) OVER (ORDER BY data) AS anterior
  FROM inflacao.silver.observacoes
  WHERE serie_codigo = 432 AND NOT dq_fora_da_faixa
)
SELECT CAST(date_trunc('MONTH', data) AS DATE)                         AS mes,
       count(*)                                                        AS dias,
       count(*) = day(last_day(min(data)))                             AS mes_completo,
       round(avg(valor), 4)                                            AS meta_media_aa_pct,
       max_by(valor, data)                                             AS meta_fim_do_mes_aa_pct,
       round((exp(sum(ln(1 + valor / 100)) / 365) - 1) * 100, 6)       AS rendimento_no_mes_pct,
       count_if(anterior IS NOT NULL AND valor <> anterior)            AS mudancas_de_meta,
       sum(valor)                                                      AS soma_das_metas
FROM dias
GROUP BY ALL;

SELECT * FROM inflacao.gold.selic_mensal ORDER BY mes DESC LIMIT 24;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Conferência · `selic_mensal` contra a Silver
-- MAGIC Dias somados na Gold = linhas na Silver; soma das metas = soma do `valor`; mudanças de meta na Gold = mudanças
-- MAGIC contadas direto na Silver.

-- COMMAND ----------

WITH s AS (
  SELECT count(*) AS dias, sum(valor) AS soma,
         count_if(valor <> lag_valor) AS mudancas
  FROM (SELECT valor, lag(valor) OVER (ORDER BY data) AS lag_valor
        FROM inflacao.silver.observacoes WHERE serie_codigo = 432 AND NOT dq_fora_da_faixa)
),
g AS (SELECT sum(dias) AS dias, sum(soma_das_metas) AS soma, sum(mudancas_de_meta) AS mudancas
      FROM inflacao.gold.selic_mensal)
SELECT s.dias AS dias_na_silver, g.dias AS dias_na_gold,
       s.soma AS soma_na_silver, g.soma AS soma_na_gold,
       s.mudancas AS mudancas_na_silver, g.mudancas AS mudancas_na_gold,
       s.dias = g.dias AND s.soma = g.soma AND s.mudancas = g.mudancas AS bate,
       assert_true(s.dias = g.dias AND s.soma = g.soma AND s.mudancas = g.mudancas,
                   'selic_mensal não bate com a Silver') AS falha_se_nao_bater
FROM s CROSS JOIN g

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3 · A resposta: `juro_real_12m`
-- MAGIC
-- MAGIC Para cada mês, os **últimos 12 meses**: quanto a meta Selic rendeu, quanto foi a inflação, e o juro real:
-- MAGIC
-- MAGIC `juro_real = (1 + selic_12m) / (1 + ipca_12m) - 1`
-- MAGIC
-- MAGIC Divisão, e não subtração: Selic de 13% com inflação de 5% dá 7,6% real, e não 8%.
-- MAGIC
-- MAGIC Decisões:
-- MAGIC - Só entram meses **completos** da Selic **e** com IPCA divulgado. O primeiro é abril de 1999; com a janela de
-- MAGIC   12 meses, a tabela começa em março de 2000. O mês corrente fica de fora até fechar.
-- MAGIC - A janela é `ROWS BETWEEN 11 PRECEDING AND CURRENT ROW`: 12 **linhas**. Só é igual a 12 **meses** porque a regra
-- MAGIC   R5 da Silver garante que não há buraco no calendário. A coluna `meses_na_janela` deixa isso visível e o `WHERE`
-- MAGIC   descarta janelas incompletas.
-- MAGIC - É juro real **ex-post** (o que aconteceu), e não o juro real que o mercado esperava.

-- COMMAND ----------

CREATE OR REPLACE TABLE inflacao.gold.juro_real_12m
COMMENT 'Juro real ex-post em 12 meses, mês a mês: rendimento da meta Selic (dias corridos, base 365) contra o IPCA, ambos acumulados nos 12 meses até o mês. juro_real_12m_pct = (1 + selic_12m) / (1 + ipca_12m) - 1. Só meses completos da Selic com IPCA divulgado. Origem: inflacao.gold.selic_mensal e inflacao.silver.observacoes (433)'
AS
WITH mensal AS (
  SELECT s.mes, s.rendimento_no_mes_pct AS selic_mes_pct, s.meta_fim_do_mes_aa_pct, i.valor AS ipca_mes_pct
  FROM inflacao.gold.selic_mensal AS s
  JOIN inflacao.silver.observacoes AS i
    ON i.serie_codigo = 433 AND NOT i.dq_fora_da_faixa AND i.data = s.mes
  WHERE s.mes_completo
),
janela AS (
  SELECT *,
         count(*)                               OVER w AS meses_na_janela,
         exp(sum(ln(1 + selic_mes_pct / 100))  OVER w) AS fator_selic,
         exp(sum(ln(1 + ipca_mes_pct / 100))   OVER w) AS fator_ipca
  FROM mensal
  WINDOW w AS (ORDER BY mes ROWS BETWEEN 11 PRECEDING AND CURRENT ROW)
)
SELECT mes,
       meses_na_janela,
       meta_fim_do_mes_aa_pct,
       round(selic_mes_pct, 4)                             AS selic_no_mes_pct,
       ipca_mes_pct,
       round((fator_selic - 1) * 100, 2)                   AS selic_12m_pct,
       round((fator_ipca - 1) * 100, 2)                    AS ipca_12m_pct,
       round((fator_selic / fator_ipca - 1) * 100, 2)      AS juro_real_12m_pct,
       fator_selic > fator_ipca                            AS juro_real_positivo
FROM janela
WHERE meses_na_janela = 12;

SELECT * FROM inflacao.gold.juro_real_12m ORDER BY mes DESC LIMIT 24;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Conferência · `juro_real_12m` contra a Silver
-- MAGIC No período coberto pela Gold: um mês por linha, sem buraco, e a soma do IPCA mensal igual à da Silver no
-- MAGIC mesmo período.

-- COMMAND ----------

WITH g AS (SELECT min(mes) AS de, max(mes) AS ate, count(*) AS meses, sum(ipca_mes_pct) AS soma_ipca
           FROM inflacao.gold.juro_real_12m),
     s AS (SELECT sum(o.valor) AS soma_ipca, count(*) AS meses
           FROM inflacao.silver.observacoes AS o CROSS JOIN g
           WHERE o.serie_codigo = 433 AND NOT o.dq_fora_da_faixa AND o.data BETWEEN g.de AND g.ate)
SELECT g.de, g.ate,
       timestampdiff(MONTH, g.de, g.ate) + 1 AS meses_no_calendario,
       g.meses AS meses_na_gold, s.meses AS meses_na_silver,
       g.soma_ipca AS soma_ipca_na_gold, s.soma_ipca AS soma_ipca_na_silver,
       g.meses = s.meses AND g.meses = timestampdiff(MONTH, g.de, g.ate) + 1 AND g.soma_ipca = s.soma_ipca AS bate,
       assert_true(g.meses = s.meses AND g.meses = timestampdiff(MONTH, g.de, g.ate) + 1 AND g.soma_ipca = s.soma_ipca,
                   'juro_real_12m não bate com a Silver') AS falha_se_nao_bater
FROM g CROSS JOIN s

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4 · Lendo a resposta
-- MAGIC ### Os anos em que a inflação estourou
-- MAGIC Desde o Plano Real (julho de 1994), para comparar com a mesma moeda.

-- COMMAND ----------

SELECT ano, ipca_acumulado_pct, maior_alta_mensal_pct, mes_da_maior_alta, meses_de_deflacao, ano_completo
FROM inflacao.gold.ipca_anual
WHERE ano >= 1995
ORDER BY ipca_acumulado_pct DESC
LIMIT 10

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### O juro real, ano a ano (posição de dezembro, ou do último mês fechado)

-- COMMAND ----------

SELECT year(mes)                              AS ano,
       max_by(meta_fim_do_mes_aa_pct, mes)    AS meta_selic_fim_aa_pct,
       max_by(selic_12m_pct, mes)             AS selic_12m_pct,
       max_by(ipca_12m_pct, mes)              AS ipca_12m_pct,
       max_by(juro_real_12m_pct, mes)         AS juro_real_12m_pct,
       count_if(NOT juro_real_positivo)       AS meses_com_juro_real_negativo
FROM inflacao.gold.juro_real_12m
GROUP BY ALL
ORDER BY ano

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Quando o juro real foi negativo
-- MAGIC Meses seguidos com juro real em 12 meses abaixo de zero, agrupados em períodos (a diferença entre o número da
-- MAGIC linha geral e o número da linha dentro do grupo é constante enquanto a sequência não quebra).

-- COMMAND ----------

WITH marcado AS (
  SELECT mes, juro_real_12m_pct, juro_real_positivo,
         row_number() OVER (ORDER BY mes) - row_number() OVER (PARTITION BY juro_real_positivo ORDER BY mes) AS grupo
  FROM inflacao.gold.juro_real_12m
)
SELECT min(mes) AS de, max(mes) AS ate, count(*) AS meses, min(juro_real_12m_pct) AS pior_juro_real_12m_pct
FROM marcado
WHERE NOT juro_real_positivo
GROUP BY grupo
ORDER BY de

-- COMMAND ----------

DESCRIBE HISTORY inflacao.gold.juro_real_12m
