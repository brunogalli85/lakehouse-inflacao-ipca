"""Plano B: baixa a landing no computador local, no mesmo layout que o 01_bronze_ingestao grava.

Uso:   python scripts/baixar_landing_local.py
Saída: landing_local/sgs/<nome>/ano=AAAA/extraido_em=<UTC>.json   (pasta ignorada pelo git)
Depois copie para o volume e rode o Job com extrair=nao (ver README).

Só biblioteca padrão. A conferência do calendário é a mesma do notebook, de forma resumida.
"""
import datetime as dt
import json
import pathlib
import sys
import time
import urllib.error
import urllib.request

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "notebooks"))
from config_series import API, SERIES  # noqa: E402

DESTINO = pathlib.Path(__file__).resolve().parent.parent / "landing_local" / "sgs"
HOJE = dt.datetime.now(dt.timezone.utc).date()
CARIMBO = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def baixar(codigo, ano, tentativas=5):
    # Data final nunca no futuro: no ano corrente o SGS responde 304 sem corpo quando ela passa de hoje.
    hoje_brasilia = dt.datetime.now(dt.timezone(dt.timedelta(hours=-3))).date()
    fim = min(dt.date(ano, 12, 31), hoje_brasilia)
    url = API.format(codigo=codigo) + f"?formato=json&dataInicial=01/01/{ano}&dataFinal={fim:%d/%m/%Y}"
    pedido = urllib.request.Request(url, headers={"User-Agent": "lakehouse-inflacao-estudo"})
    for i in range(tentativas):
        try:
            with urllib.request.urlopen(pedido, timeout=60) as r:
                return r.read()
        except urllib.error.HTTPError as erro:
            if erro.code == 404 and ano == HOJE.year:
                return None
            if erro.code != 429 and erro.code < 500:
                raise
            print(f"  {ano}: HTTP {erro.code}, nova tentativa em {2 ** i}s")
        except (urllib.error.URLError, TimeoutError) as erro:
            print(f"  {ano}: {erro}, nova tentativa em {2 ** i}s")
        time.sleep(2 ** i)
    raise SystemExit(f"{codigo} {ano}: API não respondeu depois de {tentativas} tentativas")


for codigo, cfg in SERIES.items():
    primeira = dt.date.fromisoformat(cfg["primeira_data"])
    for ano in range(primeira.year, HOJE.year + 1):
        conteudo = baixar(codigo, ano)
        if conteudo is None:
            print(f"{cfg['nome']} {ano}: sem dado ainda")
            continue
        datas = [dt.datetime.strptime(r["data"], "%d/%m/%Y").date() for r in json.loads(conteudo)]
        inicio, fim = min(datas), max(datas)
        if cfg["periodicidade"] == "diaria":
            esperado = (fim - inicio).days + 1
        else:
            esperado = (fim.year - inicio.year) * 12 + fim.month - inicio.month + 1
        if len(set(datas)) != len(datas) or len(datas) != esperado:
            raise SystemExit(f"{cfg['nome']} {ano}: calendário promete {esperado}, vieram {len(datas)}")
        arquivo = DESTINO / cfg["nome"] / f"ano={ano}" / f"extraido_em={CARIMBO}.json"
        arquivo.parent.mkdir(parents=True, exist_ok=True)
        arquivo.write_bytes(conteudo)
        print(f"{cfg['nome']} {ano}: {len(datas)} registros")
        time.sleep(0.3)
