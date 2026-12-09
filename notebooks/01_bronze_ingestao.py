# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01_bronze_ingestao · qualquer série do SGS, da API até a Bronze
# MAGIC
# MAGIC **Inflação (IPCA) do Brasil · requisitos 2 e 3**
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetros** | `serie` (código SGS: `433` IPCA ou `432` meta Selic) · `extrair` (`sim` ou `nao`, plano B) · `ano_inicio` (vazio = início da série) |
# MAGIC | **Entra** | API do SGS: `bcdata.sgs.<codigo>/dados?formato=json&dataInicial=...&dataFinal=...` |
# MAGIC | **Sai** | `landing/sgs/<nome>/ano=AAAA/extraido_em=<UTC>.json` e `inflacao.bronze.<nome>_raw` |
# MAGIC | **Memória** | `checkpoints/sgs/<nome>`: um checkpoint por série |
# MAGIC | **Regra** | **um notebook de Bronze para o SGS inteiro.** Série nova = nova entrada em `config_series.SERIES` |
# MAGIC
# MAGIC Landing, tabela e checkpoint saem do parâmetro `serie`: ninguém escolhe caminho à mão.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · O contrato da API (lido na documentação e testado antes de codificar)
# MAGIC
# MAGIC | | Meta Selic (432) | IPCA (433) |
# MAGIC |---|---|---|
# MAGIC | periodicidade | **diária, dia corrido** (sábado e domingo também têm valor) | mensal, `data` sempre dia 01 |
# MAGIC | primeira data | 05/03/1999 | 01/01/1980 |
# MAGIC | sem `dataInicial` | **`406`**: série diária aceita janela de no máximo **10 anos** | funciona, mas pedimos por ano igual |
# MAGIC | janela sem dado (ex.: 2030) | **`404`** `Value(s) not found` | `404` (acontece em janeiro do ano corrente: o IPCA de janeiro só é divulgado em fevereiro) |
# MAGIC | formato | `[{"data": "dd/mm/aaaa", "valor": "13.75"}]`: **tudo texto**, data brasileira, ponto decimal | igual |
# MAGIC | total informado pela API | **não existe** (não há `/count` como no USGS) | idem |
# MAGIC | última atualização | **não existe** campo de revisão | idem |
# MAGIC
# MAGIC Consequências:
# MAGIC - **Extração por ano**: uma chamada por série e por ano. Respeita os 10 anos e organiza a landing em `ano=AAAA`.
# MAGIC - **Conferência contra a API sem `/count`**: a própria periodicidade é o contrato. Um ano fechado da Selic tem que
# MAGIC   ter um registro por dia corrido; um ano fechado do IPCA, 12. Checado em todos os anos (1980 a 2026) antes de virar regra.
# MAGIC - **Versão = momento da extração**, gravado no nome do arquivo (`extraido_em=...`). Detalhe no README e na Silver.

# COMMAND ----------

import datetime as dt
import json
import os
import time

import requests
from pyspark.sql import functions as F

from config_series import API, CATALOGO, SERIES

dbutils.widgets.dropdown("serie", "433", list(SERIES))
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"])
dbutils.widgets.text("ano_inicio", "")

SERIE   = dbutils.widgets.get("serie")
EXTRAIR = dbutils.widgets.get("extrair") == "sim"
cfg     = SERIES[SERIE]
NOME    = cfg["nome"]

PRIMEIRA_DATA = dt.date.fromisoformat(cfg["primeira_data"])
HOJE          = dt.datetime.now(dt.timezone.utc).date()
ANO_INICIO    = int(dbutils.widgets.get("ano_inicio") or PRIMEIRA_DATA.year)
ANOS          = range(max(ANO_INICIO, PRIMEIRA_DATA.year), HOJE.year + 1)

LANDING = f"/Volumes/{CATALOGO}/bronze/landing/sgs/{NOME}"       # sgs/ipca, sgs/selic_meta
CKPT    = f"/Volumes/{CATALOGO}/bronze/checkpoints/sgs/{NOME}"   # um checkpoint POR SÉRIE
TABELA  = f"{CATALOGO}.bronze.{NOME}_raw"                        # ipca_raw, selic_meta_raw

print(f"serie={SERIE} ({cfg['descricao']}, {cfg['periodicidade']})  extrair={EXTRAIR}  anos={ANOS.start}..{ANOS.stop - 1}")
print(f"  {API.format(codigo=SERIE)}\n  -> {LANDING}/ano=AAAA/\n  -> {TABELA}\n  ckpt {CKPT}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Extração: API → landing
# MAGIC
# MAGIC Três decisões para o Job poder rodar todo dia sem duplicar nada na landing:
# MAGIC 1. **Ano fechado não é baixado de novo.** Um ano é "fechado" se é anterior ao ano passado e já tem arquivo.
# MAGIC    O ano atual e o anterior ficam sempre abertos: o IPCA de dezembro só sai em janeiro.
# MAGIC 2. **Arquivo só é gravado se a resposta mudou.** Se o conteúdo for igual ao último arquivo daquele ano, nada é
# MAGIC    gravado. Rodar duas vezes no mesmo dia não cria arquivo novo.
# MAGIC 3. **Nada entra na landing sem passar pela conferência** (`conferir_resposta`): quantidade igual à do calendário,
# MAGIC    sem data repetida, sem data fora do ano pedido. Se falhar, o ano não é gravado e a task termina com erro.

# COMMAND ----------

SESSAO = requests.Session()
SESSAO.headers["User-Agent"] = "lakehouse-inflacao-estudo"


def chamar(ano, tentativas=5):
    """Uma chamada por ano. Devolve (bytes, lista) ou (None, []) quando a API responde 404 (ano sem dado)."""
    # A data final nunca fica no futuro: no ano corrente, o SGS responde 304 sem corpo quando ela passa de hoje
    # (visto no IPCA em dez/2026). "Hoje" no fuso de Brasília, o mesmo da API.
    hoje_brasilia = dt.datetime.now(dt.timezone(dt.timedelta(hours=-3))).date()
    fim = min(dt.date(ano, 12, 31), hoje_brasilia)
    params = {"formato": "json", "dataInicial": f"01/01/{ano}", "dataFinal": fim.strftime("%d/%m/%Y")}
    for i in range(tentativas):
        try:
            r = SESSAO.get(API.format(codigo=SERIE), params=params, timeout=60)
        except requests.RequestException as erro:
            print(f"  {ano}: {type(erro).__name__}, nova tentativa em {2 ** i}s")
            time.sleep(2 ** i)
            continue
        if r.status_code == 404:
            return None, []
        if r.status_code == 429 or r.status_code >= 500:
            print(f"  {ano}: HTTP {r.status_code}, nova tentativa em {2 ** i}s")
            time.sleep(2 ** i)
            continue
        r.raise_for_status()                 # 400/406 e outros 4xx: o pedido está errado, não adianta repetir
        try:
            return r.content, r.json()
        except ValueError:                   # o SGS às vezes responde 200 com uma página HTML de erro
            print(f"  {ano}: resposta não é JSON, nova tentativa em {2 ** i}s")
            time.sleep(2 ** i)
    raise RuntimeError(f"{ano}: API não respondeu depois de {tentativas} tentativas")


def periodos(inicio, fim):
    """Quantos registros o calendário da série promete entre duas datas (inclusive)."""
    if cfg["periodicidade"] == "diaria":
        return (fim - inicio).days + 1
    return (fim.year - inicio.year) * 12 + fim.month - inicio.month + 1


def conferir_resposta(ano, registros):
    """A conferência contra a API: sem /count, o calendário da série é o total esperado."""
    datas = [dt.datetime.strptime(r["data"], "%d/%m/%Y").date() for r in registros]
    primeira_esperada = max(dt.date(ano, 1, 1), PRIMEIRA_DATA)
    problemas = []
    if len(set(datas)) != len(datas):
        problemas.append("data repetida")
    if any(d.year != ano for d in datas):
        problemas.append("data fora do ano pedido")
    if min(datas) != primeira_esperada:
        problemas.append(f"começa em {min(datas)}, esperado {primeira_esperada}")
    # Ano fechado tem que ir até o fim. O ano passado do IPCA só fecha quando sai o dezembro (~dia 10 de janeiro).
    fechado = ano < HOJE.year - 1 or (ano < HOJE.year and cfg["periodicidade"] == "diaria")
    ultima_esperada = dt.date(ano, 12, 1 if cfg["periodicidade"] == "mensal" else 31)
    if fechado and max(datas) != ultima_esperada:
        problemas.append(f"ano fechado termina em {max(datas)}, esperado {ultima_esperada}")
    esperado = periodos(primeira_esperada, max(datas))
    if len(registros) != esperado:
        problemas.append(f"calendário promete {esperado}, vieram {len(registros)}")
    if problemas:
        raise ValueError(f"{ano}: " + "; ".join(problemas))
    return esperado


def arquivos_do_ano(ano):
    pasta = f"{LANDING}/ano={ano}"
    return sorted(os.listdir(pasta)) if os.path.isdir(pasta) else []


def extrair_ano(ano):
    existentes = arquivos_do_ano(ano)
    if existentes and ano < HOJE.year - 1:
        return "fechado", None, None

    conteudo, registros = chamar(ano)
    if not registros:
        if ano < HOJE.year:              # 404 num ano passado é dado sumindo, não "ainda não divulgado"
            raise ValueError(f"{ano}: API respondeu 404 para um ano que já passou")
        return "sem dado (404)", 0, 0

    esperado = conferir_resposta(ano, registros)
    if existentes:
        with open(f"{LANDING}/ano={ano}/{existentes[-1]}", "rb") as f:
            if f.read() == conteudo:
                return "sem mudança", len(registros), esperado

    carimbo = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    destino = f"{LANDING}/ano={ano}/extraido_em={carimbo}.json"
    os.makedirs(os.path.dirname(destino), exist_ok=True)
    with open(destino, "wb") as f:
        f.write(conteudo)
    return "gravado", len(registros), esperado


def extrair_serie():
    resumo, falhas = [], []
    for ano in ANOS:
        try:
            situacao, recebidos, esperado = extrair_ano(ano)
        except Exception as erro:
            situacao, recebidos, esperado = f"ERRO: {erro}", None, None
            falhas.append((ano, str(erro)))
        resumo.append((ano, situacao, recebidos, esperado))
        if situacao not in ("fechado",):
            print(f"{'✗' if situacao.startswith('ERRO') else '✓'} {ano}  {situacao:<14} {recebidos or '':>4}")
            time.sleep(0.3)
    display(spark.createDataFrame(resumo, "ano INT, situacao STRING, recebidos INT, esperado_pelo_calendario INT"))
    if falhas:
        raise Exception(f"{len(falhas)} ano(s) falharam a conferência ou a chamada. Primeiras: {falhas[:3]}")

# COMMAND ----------

if EXTRAIR:
    extrair_serie()
else:
    print("extrair=nao: usando só o que já está na landing (plano B)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Carga: landing → Bronze (Auto Loader)
# MAGIC
# MAGIC - O arquivo é um **array JSON**: com `multiLine`, cada elemento vira uma linha. A Bronze fica com
# MAGIC   1 linha = 1 observação, **como veio**: `data` e `valor` continuam texto (`inferColumnTypes = false`).
# MAGIC   Converter é trabalho da Silver.
# MAGIC - O Auto Loader lembra, no checkpoint, quais arquivos já leu. Rodar de novo sem arquivo novo grava **0 linhas**.
# MAGIC - Colunas de controle: `_source_file` (de onde veio), `_extraido_em` (o carimbo do nome do arquivo: é a
# MAGIC   **versão** usada no `MERGE` da Silver) e `_ingested_at`.
# MAGIC - **Um checkpoint por série**: dividir checkpoint entre duas fontes faz uma herdar a memória da outra
# MAGIC   (o `LOCATION_OVERLAP` da aula 3).

# COMMAND ----------

def carregar_bronze():
    if not os.path.isdir(LANDING):
        raise FileNotFoundError(f"{LANDING} não existe: rode com extrair=sim ou copie os arquivos do plano B")
    antes = spark.table(TABELA).count() if spark.catalog.tableExists(TABELA) else 0
    (
        spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("multiLine", "true")
            .option("cloudFiles.inferColumnTypes", "false")
            .option("cloudFiles.schemaLocation", f"{CKPT}/_schema")
            .option("cloudFiles.partitionColumns", "ano")
            .load(LANDING + "/")
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_extraido_em", F.to_timestamp(
                F.regexp_extract("_source_file", r"extraido_em=([0-9]{8}T[0-9]{6})Z", 1), "yyyyMMdd'T'HHmmss"))
            .withColumn("_ingested_at", F.current_timestamp())
        .writeStream
            .option("checkpointLocation", CKPT)
            .trigger(availableNow=True)
            .toTable(TABELA)
    ).awaitTermination()

    depois = spark.table(TABELA).count()
    print(f"{TABELA}\n  nesta execução:  {depois - antes:>7,} linhas\n  total na tabela: {depois:>7,} linhas".replace(",", "."))


carregar_bronze()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Conferências
# MAGIC **Landing contra Bronze**: cada arquivo da landing tem que ter na Bronze exatamente as linhas que tem no JSON.
# MAGIC Se o Auto Loader pular um arquivo ou ler um pela metade, `bate` vira `false` e a task falha.

# COMMAND ----------

na_landing = []
for pasta_ano in sorted(os.listdir(LANDING)):
    for nome in sorted(os.listdir(f"{LANDING}/{pasta_ano}")):
        with open(f"{LANDING}/{pasta_ano}/{nome}") as f:
            na_landing.append((f"{pasta_ano}/{nome}", len(json.load(f))))

landing_df = spark.createDataFrame(na_landing, "arquivo STRING, na_landing INT")
bronze_df = (spark.table(TABELA)
             .withColumn("arquivo", F.regexp_extract("_source_file", r"(ano=[0-9]{4}/[^/]+)$", 1))
             .groupBy("arquivo").agg(F.count("*").alias("na_bronze")))

conferencia = (landing_df.join(bronze_df, "arquivo", "full")
               .withColumn("bate", F.coalesce(F.col("na_landing") == F.col("na_bronze"), F.lit(False)))
               .orderBy("arquivo"))
display(conferencia)

divergentes = conferencia.where("NOT bate").count()
totais = conferencia.agg(F.sum("na_landing"), F.sum("na_bronze")).first()
print(f"arquivos: {conferencia.count()}  ·  linhas na landing: {totais[0]}  ·  na Bronze: {totais[1]}  ·  divergentes: {divergentes}")
assert divergentes == 0, f"{divergentes} arquivo(s) da landing não batem com a Bronze"

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {TABELA}")
        .select("version", "timestamp", "operation",
                F.col("operationMetrics")["numOutputRows"].alias("linhas_gravadas")))
