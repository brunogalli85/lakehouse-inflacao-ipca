# Lakehouse Inflação (IPCA) do Brasil

Pipeline medalhão no **Databricks Free Edition** que leva duas séries do Banco Central (SGS), o **IPCA** e a
**meta Selic**, da API até a camada Gold. Tudo é descrito num Databricks Asset Bundle e roda como um Job serverless.

## A API

**SGS · Sistema Gerenciador de Séries Temporais do Banco Central**, sem chave:

```
https://api.bcb.gov.br/dados/serie/bcdata.sgs.<codigo>/dados?formato=json&dataInicial=dd/mm/aaaa&dataFinal=dd/mm/aaaa
```

| Código | Série | Periodicidade | Desde | Unidade |
|---|---|---|---|---|
| `433` | IPCA, variação mensal | mensal (data = dia 01) | 01/01/1980 | % a.m. |
| `432` | Meta Selic definida pelo Copom | diária, **dia corrido** | 05/03/1999 | % a.a. |

O que foi testado na API antes de escrever código:
- **Série diária sem `dataInicial` responde `406`**: a janela máxima é de 10 anos. Por isso a extração é **por ano**.
- **Janela sem dado responde `404`** (`Value(s) not found`). Isso acontece no ano corrente do IPCA em janeiro, antes
  da divulgação. Num ano que já passou, o `404` é tratado como erro.
- Resposta: `[{"data": "dd/mm/aaaa", "valor": "13.75"}]`. É **tudo texto**, a data vem no formato brasileiro e o
  separador decimal é ponto.
- **Não existe total informado** (nada parecido com o `/count` do USGS) e **não existe campo de última atualização**.
- Antes de virar regra, foi checado em todos os anos (1980–2026): não há buraco no calendário, data repetida nem
  valor vazio. A Selic tem um valor para cada dia corrido, inclusive sábados e domingos.

## A pergunta de negócio

> **O juro básico da economia ficou acima da inflação? Em que períodos o juro real foi negativo, e em que anos a
> inflação estourou?**

Quem pergunta: alguém decidindo entre um investimento pós-fixado (que rende perto da Selic) e uma proteção contra a
inflação. O número que interessa é o **juro real**: a meta Selic acumulada em 12 meses, descontado o IPCA dos
mesmos 12 meses.

O que a Gold respondeu (run de 09/12/2026):
- **Juro real negativo** de **out/2020 a jul/2022**, 22 meses seguidos, com o pior ponto em **-6,51%** em 12 meses.
  É o único período negativo desde 2000.
- **Maior juro real** em mar/2004: **14,45%** (Selic em 12 meses de 21,19% contra IPCA de 5,89%).
- Hoje (out/2026): meta de **13,75% a.a.**, IPCA 12 meses de **4,63%**, juro real de **9,47%**.
- **Inflação mais alta desde o Real**: 1995 (22,41%), 2002 (12,53%), 2015 (10,67%), 2021 (10,06%).
  Antes do Real: 2.477% em 1993.

## O desenho das camadas

```
                       ┌─► bronze_ipca  (serie=433) ─► silver_ipca  (433) ─┐
API SGS ─► setup ──────┤                                                   ├─► silver_selic (432) ─► gold
                       └─► bronze_selic (serie=432) ───────────────────────┘
```

| Camada | Objeto | Grão | Como é escrito |
|---|---|---|---|
| Landing | volume `inflacao.bronze.landing`, `sgs/<nome>/ano=AAAA/extraido_em=<UTC>.json` | 1 arquivo = 1 série × 1 ano × 1 extração | só se a resposta mudou |
| Bronze | `inflacao.bronze.ipca_raw`, `inflacao.bronze.selic_meta_raw` | 1 linha = 1 observação de 1 arquivo, **texto, como veio** | Auto Loader, `availableNow`, um checkpoint por série |
| Silver | `inflacao.silver.observacoes` | 1 linha = 1 série × 1 data | `MERGE` por chave com condição de versão |
| Gold | `inflacao.gold.ipca_anual` | 1 linha por ano | `CREATE OR REPLACE` |
| Gold | `inflacao.gold.selic_mensal` | 1 linha por mês | `CREATE OR REPLACE` |
| Gold | `inflacao.gold.juro_real_12m` | 1 linha por mês, a partir de mar/2000 | `CREATE OR REPLACE` |

| Arquivo | Conteúdo |
|---|---|
| [`notebooks/config_series.py`](notebooks/config_series.py) | catálogo e séries: nome, periodicidade, unidade, primeira data e faixa plausível. **Série nova = entrada nova aqui** |
| [`notebooks/00_setup.sql`](notebooks/00_setup.sql) | catálogo `inflacao`, schemas `bronze`/`silver`/`gold`, volumes `landing` e `checkpoints` |
| [`notebooks/01_bronze_ingestao.py`](notebooks/01_bronze_ingestao.py) | **um só notebook de Bronze**; a fatia da API (`serie`) é widget, e landing, tabela e checkpoint saem dela |
| [`notebooks/02_silver.py`](notebooks/02_silver.py) | contrato, tipos, escopo, data quality, versão, MERGE, prova de idempotência, conferências |
| [`notebooks/03_gold.sql`](notebooks/03_gold.sql) | as três Gold com `COMMENT` e conferência contra a Silver, e as consultas que respondem à pergunta |
| [`databricks.yml`](databricks.yml) | bundle, variáveis (`extrair`, `ano_inicio`), targets `dev` / `prod` |
| [`resources/inflacao_pipeline.job.yml`](resources/inflacao_pipeline.job.yml) | Job `pipeline_inflacao`: parâmetros de Job e de task, `depends_on`, agendamento diário |
| [`scripts/baixar_landing_local.py`](scripts/baixar_landing_local.py) | plano B: baixa a landing no seu computador, caso a API não responda de dentro do Databricks |

## As decisões

| Decisão | Escolha | Por quê |
|---|---|---|
| **Fatia (parâmetro da Bronze)** | código da série no SGS (`serie`) | é como a API é organizada; série nova não pede notebook novo |
| **Grão da Silver** | uma linha por `(série, data)` | é o que o Banco Central publica: um valor por data de referência |
| **Chave** | `(serie_codigo, data)` | a `data` sozinha não basta: o dia 01/10/2026 existe nas duas séries |
| **Versão** | `_extraido_em`, o carimbo UTC do nome do arquivo, **e** valor diferente | o SGS não publica data de revisão. Só a data reescreveria o ano aberto inteiro todo dia; só o valor deixaria uma extração velha desfazer uma correção nova |
| **Escopo** | **toda** a história: IPCA desde 1980 (hiperinflação inclusive), Selic desde 1999 | a Silver é o registro do que o BC publicou; quem precisa de uma janela filtra na Gold |
| **Tipos** | `DATE` e `DECIMAL(10,4)` | taxa não pode ser `DOUBLE`; texto inválido vira nulo (`try_*`) e cai numa regra, em vez de derrubar a leitura |
| **Ano fechado** | não é baixado de novo | só o ano atual e o anterior ficam abertos (o IPCA de dezembro sai em janeiro) |
| **Selic no mês** | `exp(sum(ln(1+meta)))/365` em dias corridos | rendimento de quem ganhasse a meta todo dia. **Não** é a Selic efetiva (série 11, base 252), que fica um pouco abaixo |
| **Juro real** | `(1 + selic_12m) / (1 + ipca_12m) - 1`, ex-post | divisão, e não subtração; é o que de fato aconteceu, e não a expectativa |

## Conferências de cada camada

Todas **fazem a task falhar** se não baterem (`raise`, `assert` ou `assert_true` no SQL). Por isso um run verde já
prova cada uma delas.

| Onde | O que confere | Resultado no run |
|---|---|---|
| **Landing × API** | sem `/count`, o calendário é o total: ano fechado = 1 registro por dia corrido (Selic) ou 12 (IPCA); sem data repetida; primeira data certa | 47 anos de IPCA, 28 de Selic, todos batendo |
| **Bronze × landing** | linhas por arquivo na Bronze = elementos do JSON | IPCA 562 em 47 arquivos · Selic 10.142 em 28 arquivos |
| **Silver × Bronze** | datas válidas distintas da Bronze = linhas da Silver, sem chave repetida, mesma última data | IPCA 562 · Selic 10.142 |
| **Gold × Silver** | `ipca_anual`: meses e soma do IPCA · `selic_mensal`: dias, soma das metas e mudanças de meta · `juro_real_12m`: meses sem buraco e soma do IPCA no período | todas `bate = true` |

## Idempotência

O notebook da Silver roda o `MERGE` **duas vezes** com a mesma origem e **falha** se a segunda mexer em qualquer
linha. `DESCRIBE HISTORY inflacao.silver.observacoes` no primeiro run:

| versão | operação | inseridas | atualizadas |
|---|---|---|---|
| 1 | MERGE (IPCA) | 562 | 0 |
| 2 | MERGE (IPCA, de novo) | **0** | **0** |
| 3 | MERGE (Selic) | 10.142 | 0 |
| 4 | MERGE (Selic, de novo) | **0** | **0** |

Rodar o Job de novo também não duplica nada: os anos fechados não são baixados, a resposta igual à anterior não
vira arquivo, o Auto Loader não relê arquivo visto e o MERGE não reescreve valor igual. No segundo run completo
(mesmo dia), a Bronze continuou com 562 + 10.142 linhas e 47 + 28 arquivos, e as versões 5 a 8 da Silver são
MERGEs com **0 inseridas e 0 atualizadas**.

## Execução do Job

Run completo com todas as tasks verdes (09/12/2026):

![Run do Job com todas as tasks verdes](docs/run_job.png)

## Data quality (Silver)

Regras escritas **depois de olhar o dado**. O dado mostrou duas armadilhas: **IPCA negativo é deflação** (21 meses
entre 1997 e 2026, o menor sendo -0,68% em jul/2022) e **82,39% num mês é março de 1990**. As duas coisas são
verdade. Uma regra `valor >= 0` ou `valor < 50` jogaria fora dado bom.

| Regra | Testa | Ação | Linhas violando |
|---|---|---|---|
| R1 · chave | `data` nula ou repetida no mesmo arquivo | **o Job falha** | 0 |
| R2 · valor | `valor` nulo ou não numérico | **sai da Silver** | 0 |
| R3 · data futura | `data` > hoje | **sai da Silver** | 0 |
| R4 · faixa | IPCA fora de [-5, 100] % a.m. · Selic fora de [0, 100] % a.a. | **marca** `dq_fora_da_faixa`, fica; a Gold ignora | 0 |
| R5 · calendário | buraco entre a primeira e a última data | **o Job falha** (a janela de 12 linhas da Gold precisa de 12 meses) | 0 |

Zero violações é o resultado esperado para uma fonte oficial, mas as regras continuam lá: protegem o Job do dia em
que a API mandar algo diferente.

## Como rodar

O repositório não traz host, token nem senha. Cada pessoa roda no próprio workspace, e o CLI descobre qual é pelo
perfil criado no login (passo 3).

### 1 · Crie um workspace Databricks

Qualquer workspace com **Unity Catalog** e **compute serverless** serve. Para estudo, o
[Databricks Free Edition](https://www.databricks.com/learn/free-edition) é gratuito e basta.

Depois de entrar, copie a URL do navegador até o `.com`, por exemplo `https://dbc-xxxxxxxx-xxxx.cloud.databricks.com`.
Esse é o **host** do seu workspace.

> O Job cria o catálogo `inflacao`. Seu usuário precisa poder criar catálogos; no Free Edition você já é admin.

### 2 · Instale o Databricks CLI (versão 0.218 ou mais nova)

| Sistema | Comando |
|---|---|
| Windows | `winget install Databricks.DatabricksCLI` |
| macOS / Linux | `brew tap databricks/tap && brew install databricks` |

Feche e abra o terminal e confira:

```bash
databricks --version          # Databricks CLI v0.218.0 ou acima
```

### 3 · Faça login e crie um perfil

```bash
databricks auth login --profile lakehouse --host https://<seu-workspace>.cloud.databricks.com
```

O navegador abre para você autorizar. O CLI salva o perfil `lakehouse` em `~/.databrickscfg`, fora do repositório.
Para conferir:

```bash
databricks auth profiles      # o perfil lakehouse aparece com Valid = YES
```

### 4 · Diga ao CLI qual perfil usar

Escolha uma das opções:

```bash
export DATABRICKS_CONFIG_PROFILE=lakehouse        # bash / zsh (vale até fechar o terminal)
```

```powershell
$env:DATABRICKS_CONFIG_PROFILE="lakehouse"        # PowerShell (vale até fechar o terminal)
```

Ou passe `-p lakehouse` no fim de cada comando `databricks`.

### 5 · Clone o repositório

```bash
git clone https://github.com/brunogalli85/lakehouse-inflacao-ipca.git
cd lakehouse-inflacao-ipca
```

### 6 · Valide o bundle

```bash
databricks bundle validate
```

Esperado: o nome `lakehouse_inflacao`, o target `dev`, o seu usuário e **`Validation OK!`**.

### 7 · Faça o deploy

```bash
databricks bundle deploy
```

Envia os notebooks para `/Workspace/Users/<você>/.bundle/lakehouse_inflacao/dev` e cria o Job
**`[dev <você>] pipeline_inflacao`**. No target `dev`, o agendamento fica pausado.

### 8 · Rode o pipeline

```bash
databricks bundle run pipeline_inflacao
```

O terminal mostra o link do run. O primeiro run completo leva alguns minutos e passa pelas tasks nesta ordem:

```
setup ─┬─► bronze_ipca  ─► silver_ipca ─┐
       └─► bronze_selic ────────────────┴─► silver_selic ─► gold
```

O `setup` cria o catálogo `inflacao`, os schemas `bronze`, `silver` e `gold` e os volumes. Não precisa criar nada à
mão.

Variações:

```bash
databricks bundle run pipeline_inflacao --params ano_inicio=2020   # extrai só a partir de 2020
databricks bundle run pipeline_inflacao --params extrair=nao       # não chama a API: usa só o que já está na landing
```

### 9 · Confira o resultado

No **SQL Editor** do workspace:

```sql
SELECT * FROM inflacao.gold.juro_real_12m ORDER BY mes DESC LIMIT 12;   -- juro real dos últimos 12 meses
SELECT * FROM inflacao.gold.ipca_anual    ORDER BY ano DESC;            -- inflação de cada ano
SELECT * FROM inflacao.gold.selic_mensal  ORDER BY mes DESC LIMIT 12;   -- Selic composta em cada mês
```

Os números devem bater com a seção [Conferências de cada camada](#conferências-de-cada-camada). Os meses mais recentes
podem ser diferentes, porque a API ganha dado novo todo mês.

Para ver a idempotência, rode o passo 8 de novo. A Bronze não muda e o MERGE da Silver insere e atualiza 0 linhas.

### 10 · (Opcional) Veja uma revisão de dado acontecendo

1. No workspace, abra o notebook `02_silver` dentro da pasta do bundle (passo 7).
2. Conecte ao compute **Serverless**.
3. Nos widgets do topo, escolha `serie = 433` e `simular_revisao = sim`.
4. Clique em **Run all**.

O último valor chega revisado e o MERGE atualiza 1 linha. A origem verdadeira, mais velha, não desfaz a revisão. No
fim, o `RESTORE` volta a tabela ao estado anterior.

### 11 · (Opcional) Produção com agendamento

```bash
databricks bundle deploy -t prod
```

Cria o Job sem o prefixo `[dev]`, com agendamento diário às 10:00 (Brasília).

### 12 · Limpe tudo quando terminar

```bash
databricks bundle destroy               # remove o Job e os arquivos do bundle (use -t prod se fez o passo 11)
```

O `destroy` não apaga dados. Para apagar as tabelas e os volumes, rode no SQL Editor:

```sql
DROP CATALOG inflacao CASCADE;
```

### Plano B: a API não responde de dentro do Databricks

Às vezes a API do Banco Central recusa chamadas vindas da nuvem. Nesse caso, baixe pelo seu computador e envie para
o volume. Só precisa de Python 3, sem bibliotecas extras.

```bash
python scripts/baixar_landing_local.py                                    # grava em landing_local/ (fora do git)
databricks fs cp -r landing_local/sgs dbfs:/Volumes/inflacao/bronze/landing/sgs
databricks bundle run pipeline_inflacao --params extrair=nao
```

Se o volume ainda não existir, rode antes o passo 8 uma vez; a task `setup` o cria mesmo que a extração falhe.

## Chave de API

O SGS não usa chave. O repositório não tem segredo nenhum; o `.gitignore` bloqueia `.env` e `*.secret` por garantia.
