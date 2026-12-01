"""
As 10 consultas analíticas nas três tecnologias: leitura dos arquivos SQL, execução e comparação.

    warehouse/consultas.sql   Spark SQL sobre a Gold (Hive Metastore)
    supabase/consultas.sql    PostgreSQL no Supabase
    mongodb/pipelines.py      pipelines de agregação no MongoDB Atlas

Usado no notebook 04 (validação: os números devem ser iguais) e nos testes de desempenho (Etapa 5).
"""
from __future__ import annotations

import datetime as dt
import re
from decimal import Decimal
from pathlib import Path

import pandas as pd

RAIZ = Path(__file__).resolve().parents[1]
ARQ_SPARK = RAIZ / "warehouse" / "consultas.sql"
ARQ_POSTGRES = RAIZ / "supabase" / "consultas.sql"

# Colunas que identificam cada linha do resultado (para comparar sem depender da ordenação de textos,
# que muda com a collation de cada banco)
CHAVES = {"C1": ["ano"], "C2": ["ano"], "C3": ["ano"], "C4": ["uf"], "C5": ["faixa_etaria_ampla"],
          "C6": ["regiao"], "C7": ["ano_mes"], "C8": ["ano", "regiao"], "C9": ["periodo", "local_ocorrencia"],
          "C10": ["dimensao", "categoria"],
          # consultas do painel (benchmarks/consultas_painel.py)
          "P1": ["ano", "mes"], "P2": ["ano", "mes"], "P3": ["uf"]}
ARREDONDADAS_INTEIRO = {"esperado", "excesso", "esperado_2023", "media_movel_12m"}
# Consultas que leem a fato (no Supabase e no MongoDB ela tem só o recorte)
NA_FATO = ["C2", "C3", "C7", "C9", "C10"]


def ler(arquivo: Path, todas: bool = True) -> dict[str, dict]:
    """Separa o arquivo em blocos '-- Cn | título | origem' e devolve {Cn: {titulo, origem, sql}}.
    todas=False aceita um subconjunto das 10 (por exemplo, benchmarks/consultas_silver.sql)."""
    texto = arquivo.read_text(encoding="utf-8")
    consultas = {}
    for bloco in re.split(r"\n(?=-- C\d+ \|)", texto)[1:]:
        cab, corpo = bloco.split("\n", 1)
        num, titulo, origem = [p.strip() for p in cab[3:].split("|")]
        consultas[num] = {"titulo": titulo, "origem": origem, "sql": corpo.strip().rstrip(";")}
    assert not todas or list(consultas) == [f"C{i}" for i in range(1, 11)], arquivo
    return consultas


def sql_recorte_spark(ufs) -> str:
    """Visão temporária com o mesmo recorte da fato carregado nos bancos. Como visões temporárias têm
    precedência sobre as tabelas do catálogo, as consultas de warehouse/consultas.sql rodam sem mudança."""
    lista = ", ".join(f"'{u}'" for u in ufs)
    return f"""CREATE OR REPLACE TEMP VIEW fato_obito AS
               SELECT f.* FROM dw_mortalidade.fato_obito f
               JOIN dw_mortalidade.dim_local l ON l.sk_local = f.sk_local_residencia
               WHERE l.uf IN ({lista})"""


def rodar_postgres(conn, sql: str) -> pd.DataFrame:
    with conn.cursor() as cur:
        cur.execute("SET search_path TO dw")
        cur.execute(sql)
        colunas = [d.name for d in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=colunas)


def normalizar(df: pd.DataFrame, numero: str) -> pd.DataFrame:
    """Tipos comuns às três fontes: Decimal vira float, datas viram texto AAAA-MM-DD, linhas em ordem das chaves."""
    d = df.copy()
    for c in d.columns:
        amostra = d[c].dropna()
        if amostra.empty:
            continue
        v = amostra.iloc[0]
        if isinstance(v, Decimal):
            d[c] = d[c].map(lambda x: None if x is None else float(x)).astype(float)
        elif isinstance(v, (dt.date, dt.datetime, pd.Timestamp)):
            d[c] = d[c].map(lambda x: None if x is None else str(x)[:10])
        elif isinstance(v, (int, float)) and not isinstance(v, bool):
            d[c] = pd.to_numeric(d[c])
    return d.sort_values(CHAVES[numero]).reset_index(drop=True)


def comparar(a: pd.DataFrame, b: pd.DataFrame, numero: str) -> dict:
    """Compara dois resultados já normalizados: mesmas linhas, mesmos textos e números iguais até o
    arredondamento da consulta (0,01 nas colunas com casas decimais, 1 nas arredondadas para inteiro)."""
    if list(a.columns) != list(b.columns):
        return {"iguais": False, "motivo": f"colunas diferentes: {list(a.columns)} x {list(b.columns)}"}
    if len(a) != len(b):
        return {"iguais": False, "motivo": f"linhas: {len(a)} x {len(b)}"}
    maior = 0.0
    for c in a.columns:
        if pd.api.types.is_numeric_dtype(a[c]) and pd.api.types.is_numeric_dtype(b[c]):
            x, y = a[c].astype(float), b[c].astype(float)
            ambos_nulos = x.isna() & y.isna()
            dif = (x - y).abs().where(~ambos_nulos, 0.0)
            if dif.isna().any():
                return {"iguais": False, "motivo": f"nulo só de um lado em {c}"}
            if c in ARREDONDADAS_INTEIRO:
                tolerancia = 1.0        # valores contínuos arredondados para inteiro
            elif ((x.dropna() % 1) == 0).all() and ((y.dropna() % 1) == 0).all():
                tolerancia = 0.0        # contagens e posições: iguais
            else:
                tolerancia = 0.0101     # arredondados com casas decimais
            if (dif > tolerancia).any():
                return {"iguais": False, "motivo": f"{c}: diferença máxima {dif.max()}"}
            maior = max(maior, float(dif.max()))
        else:
            if not (a[c].fillna("").astype(str) == b[c].fillna("").astype(str)).all():
                return {"iguais": False, "motivo": f"textos diferentes em {c}"}
    return {"iguais": True, "motivo": "", "maior_diferenca": maior}
