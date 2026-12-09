# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02_silver · da Bronze para a Silver, todas as séries no mesmo contrato
# MAGIC
# MAGIC **Inflação (IPCA) do Brasil · requisitos 4 e 5**
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetros** | `serie` (`433` IPCA ou `432` meta Selic) · `simular_revisao` (`nao` ou `sim`, só para demonstrar a versão) |
# MAGIC | **Entra** | `inflacao.bronze.<nome>_raw` · 1 linha = 1 observação de 1 extração, tudo texto |
# MAGIC | **Sai** | `inflacao.silver.observacoes` · 1 linha = 1 série em 1 data, na extração mais nova |
# MAGIC | **Chave** | `(serie_codigo, data)` |
# MAGIC | **Versão** | `_extraido_em` (o SGS não publica data de revisão) **e** valor diferente |
# MAGIC | **Regra** | o Job roda o `MERGE` duas vezes e **falha** se a segunda mexer em alguma linha |
# MAGIC
# MAGIC As promessas da Silver:
# MAGIC 1. **Grão.** Uma linha por série e por data. A Bronze tem a mesma data várias vezes (uma por extração do ano aberto); aqui, uma.
# MAGIC 2. **Tipo.** `dd/mm/aaaa` vira `DATE`, `"13.75"` vira `DECIMAL(10,4)`. Nada de `DOUBLE` para taxa.
# MAGIC 3. **Escopo.** Toda a história das duas séries fica (escrito na seção 3, com as contagens).
# MAGIC 4. **Qualidade.** Quatro regras escritas a partir do dado observado, cada uma com uma ação decidida (seção 4).
# MAGIC 5. **Versão.** `MERGE` por chave com condição de versão (seção 6).

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 · O contrato
# MAGIC Schema **explícito**: quem consome sabe nomes, tipos e significado (os `COMMENT` aparecem no Catalog Explorer).
# MAGIC `PRIMARY KEY` no Unity Catalog é informativa: quem garante unicidade é o `MERGE`. As colunas `NOT NULL`, essas
# MAGIC sim, o Delta garante: uma linha com chave ou valor nulo faz o `MERGE` falhar.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS inflacao.silver.observacoes (
# MAGIC   serie_codigo          INT           NOT NULL COMMENT 'Código da série no SGS do Banco Central: 433 = IPCA, 432 = meta Selic',
# MAGIC   serie_nome            STRING        NOT NULL COMMENT 'Nome curto da série: ipca, selic_meta',
# MAGIC   periodicidade         STRING        NOT NULL COMMENT 'mensal (data = dia 01 do mês de referência) ou diaria (dia corrido, inclui fim de semana)',
# MAGIC   unidade               STRING        NOT NULL COMMENT '% a.m. (IPCA: variação no mês) ou % a.a. (Selic: taxa anual vigente no dia)',
# MAGIC   data                  DATE          NOT NULL COMMENT 'Data de referência. IPCA: o mês, gravado como dia 01. Selic: o dia de vigência da meta',
# MAGIC   valor                 DECIMAL(10,4) NOT NULL COMMENT 'Valor publicado, na unidade da coluna unidade. IPCA pode ser negativo (deflação)',
# MAGIC   dq_fora_da_faixa      BOOLEAN       NOT NULL COMMENT 'Regra R4: valor fora da faixa plausível da série. Fica na Silver, a Gold ignora',
# MAGIC   _extraido_em          TIMESTAMP     NOT NULL COMMENT 'Quando o arquivo de origem foi baixado da API, em UTC. É a versão que decide o MERGE',
# MAGIC   _arquivo_origem       STRING        NOT NULL COMMENT 'Arquivo da landing de onde a versão atual veio',
# MAGIC   _atualizado_na_silver TIMESTAMP     NOT NULL COMMENT 'Quando o MERGE gravou esta versão',
# MAGIC   CONSTRAINT observacoes_pk PRIMARY KEY (serie_codigo, data)
# MAGIC )
# MAGIC COMMENT 'Uma observação por série do SGS e por data, na extração mais nova. Séries: 433 (IPCA mensal, desde 1980) e 432 (meta Selic diária, desde 05/03/1999)'
# MAGIC TBLPROPERTIES (delta.enableChangeDataFeed = true);

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from config_series import CATALOGO, SERIES

dbutils.widgets.dropdown("serie", "433", list(SERIES))
dbutils.widgets.dropdown("simular_revisao", "nao", ["nao", "sim"])

SERIE   = dbutils.widgets.get("serie")
SIMULAR = dbutils.widgets.get("simular_revisao") == "sim"
cfg     = SERIES[SERIE]
BRONZE  = f"{CATALOGO}.bronze.{cfg['nome']}_raw"
SILVER  = f"{CATALOGO}.silver.observacoes"
COLUNAS = spark.table(SILVER).columns             # o contrato, lido da própria tabela
FAIXA_MIN, FAIXA_MAX = cfg["faixa"]

print(f"serie={SERIE} ({cfg['descricao']})  {BRONZE} -> {SILVER}  faixa=[{FAIXA_MIN}, {FAIXA_MAX}]  simular_revisao={SIMULAR}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Tipo: a tradução
# MAGIC
# MAGIC | Bronze (texto) | Silver | Decisão |
# MAGIC |---|---|---|
# MAGIC | `data` = `"09/12/2026"` | `DATE` | formato brasileiro `dd/MM/yyyy`. Com `try_to_timestamp`: texto inválido vira nulo (e cai na regra R1), em vez de derrubar a leitura |
# MAGIC | `valor` = `"13.75"` | `DECIMAL(10,4)` | a API usa **ponto** decimal. Decimal, e não double: `0.1 + 0.2` tem que dar `0.3`. `try_cast`: texto não numérico vira nulo (regra R2) |
# MAGIC | `_extraido_em` | `TIMESTAMP` | já vem da Bronze, tirado do nome do arquivo |
# MAGIC
# MAGIC Série, periodicidade e unidade vêm da configuração (`config_series`), e não da API: o SGS não as manda na resposta.

# COMMAND ----------

bronze = spark.table(BRONZE)

tipado = bronze.select(
    F.lit(int(SERIE)).alias("serie_codigo"),
    F.lit(cfg["nome"]).alias("serie_nome"),
    F.lit(cfg["periodicidade"]).alias("periodicidade"),
    F.lit(cfg["unidade"]).alias("unidade"),
    F.expr("CAST(try_to_timestamp(data, 'dd/MM/yyyy') AS DATE)").alias("data"),
    F.expr("try_cast(valor AS DECIMAL(10,4))").alias("valor"),
    F.col("_extraido_em"),
    F.col("_source_file").alias("_arquivo_origem"),
    F.col("data").alias("_data_texto"),         # só para mostrar a violação como veio; não vai para a Silver
    F.col("valor").alias("_valor_texto"),
)

print(f"Bronze: {bronze.count():>7,} linhas  ·  {bronze.select('_source_file').distinct().count()} arquivos".replace(",", "."))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · O dado, antes de qualquer regra
# MAGIC Olhar antes de escrever regra. O que o dado mostra:

# COMMAND ----------

display(tipado.groupBy(F.year("data").alias("ano"))
              .agg(F.countDistinct("data").alias("datas"),
                   F.min("valor").alias("minimo"), F.max("valor").alias("maximo"),
                   F.count_if(F.col("valor") < 0).alias("negativos"))
              .orderBy("ano"))

# COMMAND ----------

# MAGIC %md
# MAGIC O que se vê (e que vira decisão):
# MAGIC - **IPCA negativo não é erro.** São 21 meses de **deflação** entre 1997 e 2026. O menor é -0,68% em julho de 2022
# MAGIC   (corte de imposto dos combustíveis); abril e maio de 2020 (pandemia) também. Uma regra "valor >= 0" pareceria
# MAGIC   óbvia e jogaria fora dado bom, igual à profundidade negativa dos terremotos.
# MAGIC - **IPCA de 82% num mês não é erro.** É março de 1990, a hiperinflação. A faixa plausível tem que caber esse mês.
# MAGIC - **A meta Selic tem um valor por dia corrido**, sábado e domingo inclusive: a meta vale até o Copom mudar.
# MAGIC   Por isso dá para exigir calendário completo (regra R5).
# MAGIC - A meta Selic foi de 45% a.a. (março de 1999) a 2% a.a. (06/08/2020 a 17/03/2021).

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Escopo: o que fica
# MAGIC **Fica toda a história das duas séries**: o IPCA desde 1980 (inclusive a hiperinflação e as trocas de moeda) e a
# MAGIC meta Selic desde 05/03/1999 (o começo do regime de metas). A Silver é o registro limpo do que o Banco Central
# MAGIC publicou. Cortar o período "esquisito" aqui decidiria por todo mundo que vier depois; quem precisa só de uma
# MAGIC janela filtra na Gold (o juro real, por exemplo, só existe a partir de 1999, quando as duas séries se encontram).
# MAGIC
# MAGIC Só saem da Silver as linhas que as regras R2 e R3 tiram, contadas abaixo.

# COMMAND ----------

display(tipado.groupBy((F.floor(F.year("data") / 10) * 10).cast("int").alias("decada"))
              .agg(F.countDistinct("data").alias("datas_distintas"), F.count("*").alias("linhas_na_bronze"))
              .orderBy("decada"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Data quality: quatro regras, quatro ações
# MAGIC
# MAGIC | Regra | O que testa | Ação | Por quê |
# MAGIC |---|---|---|---|
# MAGIC | **R1 · chave** | `data` nula (não converteu) ou repetida **dentro do mesmo arquivo** | **o Job falha** | chave quebrada é contrato quebrado: o `MERGE` gravaria qualquer uma das duas. Repetição *entre* arquivos é normal (cada extração do ano aberto traz o ano de novo) e é resolvida na seção 5 |
# MAGIC | **R2 · valor** | `valor` nulo ou não numérico | **sai da Silver** | sem número não há observação; não tem o que marcar. A coluna é `NOT NULL` |
# MAGIC | **R3 · data futura** | `data` depois de hoje | **sai da Silver** | o SGS publica o que já aconteceu; data no futuro é erro de carga e entraria nas médias como se fosse fato |
# MAGIC | **R4 · faixa** | `valor` fora de `config_series.faixa` (IPCA `[-5, 100]` % a.m., Selic `[0, 100]` % a.a.) | **marca** `dq_fora_da_faixa = true`, fica na Silver | o dado pode ser verdade (como foi a hiperinflação); quem decide é quem lê. A Gold ignora as marcadas |
# MAGIC | **R5 · calendário** | buraco entre a primeira e a última data (dia corrido na Selic, mês no IPCA) | **o Job falha** | a Gold acumula 12 linhas para ter 12 meses: com um buraco, a janela pegaria 13 |
# MAGIC
# MAGIC As faixas vêm do observado com folga: IPCA de -0,68 a 82,39; Selic de 2 a 45.

# COMMAND ----------

hoje = F.current_date()

r1_chave = (tipado
            .withColumn("_rep", F.count("*").over(Window.partitionBy("_arquivo_origem", "data")))
            .where("data IS NULL OR _rep > 1"))
r2_valor  = tipado.where("data IS NOT NULL AND valor IS NULL")
r3_futuro = tipado.where(F.col("data") > hoje)
r4_faixa  = tipado.where(F.col("valor").isNotNull() & ~F.col("valor").between(FAIXA_MIN, FAIXA_MAX))

qualidade = spark.createDataFrame([
    ("R1 · chave nula ou repetida no arquivo", r1_chave.count(),  "falha o Job"),
    ("R2 · valor nulo ou não numérico",        r2_valor.count(),  "sai da Silver"),
    ("R3 · data no futuro",                    r3_futuro.count(), "sai da Silver"),
    ("R4 · valor fora da faixa plausível",     r4_faixa.count(),  "marca dq_fora_da_faixa"),
], "regra STRING, linhas_violando LONG, acao STRING")
display(qualidade)

# COMMAND ----------

# MAGIC %md
# MAGIC As linhas que violam, como vieram da Bronze (vazio = nenhuma violação):

# COMMAND ----------

violacoes = (r1_chave.select(F.lit("R1").alias("regra"), "_arquivo_origem", "_data_texto", "_valor_texto")
             .unionByName(r2_valor.select(F.lit("R2").alias("regra"), "_arquivo_origem", "_data_texto", "_valor_texto"))
             .unionByName(r3_futuro.select(F.lit("R3").alias("regra"), "_arquivo_origem", "_data_texto", "_valor_texto"))
             .unionByName(r4_faixa.select(F.lit("R4").alias("regra"), "_arquivo_origem", "_data_texto", "_valor_texto")))
display(violacoes.limit(100))

# COMMAND ----------

n_r1 = qualidade.where("regra LIKE 'R1%'").first().linhas_violando
if n_r1:
    raise ValueError(f"R1: {n_r1} linha(s) com data nula ou repetida no mesmo arquivo. Veja a tabela acima. O Job para aqui.")

aplicado = (tipado
            .where(F.col("valor").isNotNull())                                   # R2: sai
            .where(F.col("data") <= hoje)                                         # R3: sai
            .withColumn("dq_fora_da_faixa", ~F.col("valor").between(FAIXA_MIN, FAIXA_MAX)))  # R4: marca

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Versão: uma linha por data antes do MERGE
# MAGIC O ano aberto é baixado de novo a cada dia em que muda (a Selic ganha um dia novo todo dia), então a Bronze tem a
# MAGIC mesma `data` em vários arquivos. O `MERGE` exige no máximo uma linha de origem por chave, senão falha com
# MAGIC `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE`. Fica a da **extração mais nova**.

# COMMAND ----------

mais_nova = Window.partitionBy("serie_codigo", "data").orderBy(F.col("_extraido_em").desc(), F.col("_arquivo_origem").desc())

origem = (aplicado
          .withColumn("_ordem", F.row_number().over(mais_nova))
          .where("_ordem = 1")
          .withColumn("_atualizado_na_silver", F.current_timestamp())
          .select(*COLUNAS))                    # mesmos nomes e ordem da tabela, ou erro aqui

print(f"depois das regras: {aplicado.count():>7,} linhas".replace(",", "."))
print(f"uma por data:      {origem.count():>7,} linhas".replace(",", "."))

# COMMAND ----------

# MAGIC %md
# MAGIC **R5 · calendário completo.** Com uma linha por data, a quantidade tem que ser exatamente o que o calendário
# MAGIC promete entre a primeira e a última data.

# COMMAND ----------

unidade_cal = "DAY" if cfg["periodicidade"] == "diaria" else "MONTH"
cal = origem.agg(F.min("data").alias("primeira"), F.max("data").alias("ultima"), F.count("*").alias("linhas")).first()
esperado = spark.sql(f"SELECT timestampdiff({unidade_cal}, DATE'{cal.primeira}', DATE'{cal.ultima}') + 1 AS n").first().n
print(f"R5 · {cal.primeira} a {cal.ultima}: calendário promete {esperado}, a origem tem {cal.linhas}, buracos: {esperado - cal.linhas}")
if esperado != cal.linhas:
    raise ValueError(f"R5: faltam {esperado - cal.linhas} período(s) no calendário da série {SERIE}. O Job para aqui.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · MERGE
# MAGIC
# MAGIC O SGS **não tem campo de última atualização**. O critério escolhido (e escrito no README):
# MAGIC **a versão é o momento da extração (`_extraido_em`), e só conta como revisão se o valor mudou.**
# MAGIC
# MAGIC | A origem traz | A Silver tem | O que acontece |
# MAGIC |---|---|---|
# MAGIC | uma `(serie, data)` nova | nada | `WHEN NOT MATCHED` → **INSERT** (o dia novo da Selic, o mês novo do IPCA) |
# MAGIC | a mesma chave, extraída depois, com **outro valor** | a versão anterior | `WHEN MATCHED AND s._extraido_em > t._extraido_em AND valor mudou` → **UPDATE** (o BC corrigiu) |
# MAGIC | a mesma chave, extraída depois, **mesmo valor** | a versão anterior | casa, condição falsa → **nada** |
# MAGIC | a mesma chave, extração **mais velha** | a versão nova | casa, condição falsa → **nada**: reler a landing não desfaz revisão |
# MAGIC
# MAGIC Por que não só `_extraido_em`? Porque o ano aberto é rebaixado todo dia: só com a data, todo dia o Job
# MAGIC reescreveria as ~340 linhas do ano sem nada ter mudado. Por que não só o valor? Porque aí uma extração velha
# MAGIC relida da landing desfaria uma correção nova.

# COMMAND ----------

def merge_observacoes(df):
    df.createOrReplaceTempView("origem")
    return spark.sql(f"""
        MERGE INTO {SILVER} AS t
        USING origem AS s
        ON t.serie_codigo = {int(SERIE)} AND t.serie_codigo = s.serie_codigo AND t.data = s.data
        WHEN MATCHED AND s._extraido_em > t._extraido_em
                     AND (s.valor <> t.valor OR s.dq_fora_da_faixa <> t.dq_fora_da_faixa)
          THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


primeiro = merge_observacoes(origem)
display(primeiro)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · Idempotência: o segundo MERGE tem que mexer em 0 linhas
# MAGIC Não fica para o aluno rodar a célula de novo: o notebook roda o mesmo `MERGE`, com a mesma origem, e **falha**
# MAGIC se alguma linha for inserida ou atualizada. Então todo run verde do Job é também a prova da idempotência.

# COMMAND ----------

segundo = merge_observacoes(origem).first()
print(f"segundo MERGE: afetadas={segundo.num_affected_rows}  inseridas={segundo.num_inserted_rows}  atualizadas={segundo.num_updated_rows}")
assert segundo.num_affected_rows == 0, f"MERGE não é idempotente: o segundo mexeu em {segundo.num_affected_rows} linha(s)"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8 · Uma revisão chegando (só com `simular_revisao = sim`)
# MAGIC O Banco Central raramente corrige um valor publicado, então não dá para esperar acontecer. Simulação: o último
# MAGIC valor da série chega revisado (+0,01) numa extração de agora. Depois, a origem verdadeira (mais velha) é relida.
# MAGIC No fim, `RESTORE` desfaz tudo.

# COMMAND ----------

if SIMULAR:
    versao_antes = spark.sql(f"DESCRIBE HISTORY {SILVER} LIMIT 1").first().version
    ultima = spark.table(SILVER).where(f"serie_codigo = {SERIE}").agg(F.max("data")).first()[0]
    revisao = (spark.table(SILVER)
               .where(f"serie_codigo = {SERIE} AND data = DATE'{ultima}'")
               .withColumn("valor", (F.col("valor") + F.lit(0.01)).cast("decimal(10,4)"))
               .withColumn("_extraido_em", F.current_timestamp())
               .withColumn("_arquivo_origem", F.lit("simulacao_de_revisao"))
               .withColumn("_atualizado_na_silver", F.current_timestamp())
               .select(*COLUNAS))
    print(f"versão antes: {versao_antes}  ·  revisando {ultima}")
    display(merge_observacoes(revisao))           # esperado: 1 atualizada
    display(merge_observacoes(origem))            # esperado: 0. A origem é mais velha que a revisão
    display(spark.table(SILVER).where(f"serie_codigo = {SERIE} AND data = DATE'{ultima}'"))
    display(spark.sql(f"SELECT * FROM table_changes('{SILVER}', {versao_antes + 1})")
            .select("_change_type", "_commit_version", "serie_codigo", "data", "valor", "_extraido_em", "_arquivo_origem"))
    display(spark.sql(f"RESTORE TABLE {SILVER} TO VERSION AS OF {versao_antes}"))
else:
    print("simulação desligada (simular_revisao = nao)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9 · Conferências: Silver contra Bronze
# MAGIC Para a série deste run, a Silver tem que ter exatamente uma linha por data distinta válida da Bronze, nenhuma
# MAGIC chave repetida, e a última data igual à da Bronze. Se não bater, a task falha.

# COMMAND ----------

conf = spark.sql(f"""
    WITH bronze AS (
      SELECT count(DISTINCT CAST(try_to_timestamp(data, 'dd/MM/yyyy') AS DATE))                    AS datas_na_bronze,
             count(DISTINCT CASE WHEN try_cast(valor AS DECIMAL(10,4)) IS NULL
                                   OR CAST(try_to_timestamp(data, 'dd/MM/yyyy') AS DATE) > current_date()
                                 THEN data END)                                                    AS datas_removidas_r2_r3,
             max(CAST(try_to_timestamp(data, 'dd/MM/yyyy') AS DATE))                               AS ultima_na_bronze
      FROM {BRONZE}
    ),
    silver AS (
      SELECT count(*)                       AS linhas_na_silver,
             count(DISTINCT data)           AS datas_distintas,
             count_if(dq_fora_da_faixa)     AS marcadas_r4,
             max(data)                      AS ultima_na_silver
      FROM {SILVER} WHERE serie_codigo = {int(SERIE)}
    )
    SELECT {int(SERIE)} AS serie, b.*, s.*,
           b.datas_na_bronze - b.datas_removidas_r2_r3 = s.linhas_na_silver
             AND s.linhas_na_silver = s.datas_distintas
             AND b.ultima_na_bronze = s.ultima_na_silver                     AS bate
    FROM bronze b CROSS JOIN silver s
""")
display(conf)
assert conf.first().bate, "Silver não bate com a Bronze: veja a tabela acima"

# COMMAND ----------

# MAGIC %sql
# MAGIC -- o escopo, por escrito, das duas séries: quantas linhas, de quando a quando, quantas marcadas
# MAGIC SELECT serie_codigo, serie_nome, periodicidade, count(*) AS linhas, min(data) AS desde, max(data) AS ate,
# MAGIC        count_if(dq_fora_da_faixa) AS marcadas_r4, count_if(valor < 0) AS negativos
# MAGIC FROM inflacao.silver.observacoes
# MAGIC GROUP BY ALL
# MAGIC ORDER BY serie_codigo

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {SILVER}")
        .select("version", "timestamp", "operation",
                F.col("operationMetrics")["numTargetRowsInserted"].alias("inseridas"),
                F.col("operationMetrics")["numTargetRowsUpdated"].alias("atualizadas")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Recomeçar do zero (só se precisar)
# MAGIC A Silver não tem checkpoint: é derivada da Bronze inteira a cada run. Apagar e rodar de novo (uma vez por série)
# MAGIC reconstrói tudo. Tire o `#` para rodar.

# COMMAND ----------

# spark.sql(f"DROP TABLE IF EXISTS {SILVER}")
