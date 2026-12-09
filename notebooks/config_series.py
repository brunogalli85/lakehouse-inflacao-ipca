"""Configuração das séries do SGS (Banco Central) usadas no lakehouse.

Módulo Python comum (sem o cabeçalho "# Databricks notebook source"): o bundle o envia como
arquivo do workspace e os notebooks da mesma pasta fazem `from config_series import ...`.

Nova série = nova entrada em SERIES, nunca um notebook copiado.
"""

CATALOGO = "inflacao"
API = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados"

SERIES = {
    "433": {
        "nome":          "ipca",
        "descricao":     "IPCA · variação mensal",
        "periodicidade": "mensal",        # 1 registro por mês, data = dia 01
        "unidade":       "% a.m.",
        "primeira_data": "1980-01-01",    # observado na API
        # Faixa plausível, a partir do dado observado (-0,68 a 82,39):
        # deflação existe (21 meses negativos) e a hiperinflação de 1990 passou de 80% ao mês.
        "faixa":         (-5.0, 100.0),
    },
    "432": {
        "nome":          "selic_meta",
        "descricao":     "Meta Selic definida pelo Copom",
        "periodicidade": "diaria",        # 1 registro por dia CORRIDO (inclui fim de semana)
        "unidade":       "% a.a.",
        "primeira_data": "1999-03-05",    # observado na API
        # Observado: 2,00 a 45,00. Meta negativa ou acima de 100% a.a. seria erro de carga.
        "faixa":         (0.0, 100.0),
    },
}
