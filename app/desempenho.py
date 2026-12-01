"""
Preparação dos resultados dos testes de desempenho (benchmarks/resultados.csv) para os gráficos.

Usado pelo painel (aba Desempenho, gráficos Plotly) e pelo notebook 06 (gráficos estáticos). Cada função
devolve a mediana das repetições 1 a 5 (a repetição 0 é a execução fria, fora da mediana).
"""
from __future__ import annotations

from pathlib import Path

import pandas as pd

ARQUIVO = Path(__file__).resolve().parents[1] / "benchmarks" / "resultados.csv"

# Cor fixa por tecnologia (a cor segue a entidade em todos os gráficos; paleta validada para daltonismo)
CORES = {"pandas": "#2a78d6", "polars": "#eb6834", "duckdb": "#1baf7a", "pyspark_local": "#eda100",
         "pyspark_cluster": "#e87ba4", "supabase": "#008300", "mongodb_atlas": "#6250d6"}
NOMES = {"pandas": "pandas", "polars": "Polars", "duckdb": "DuckDB", "pyspark_local": "Spark local",
         "pyspark_cluster": "Spark no cluster", "supabase": "Supabase (PostgreSQL)", "mongodb_atlas": "MongoDB Atlas"}
ORDEM_VOLUME = ["pandas", "polars", "duckdb", "pyspark_local", "pyspark_cluster"]
ORDEM_BANCOS = ["pyspark_cluster", "supabase", "mongodb_atlas"]
CAMADAS = {"Silver": "#2a78d6", "Gold": "#eb6834"}
FONTE = "Fonte: benchmarks/resultados.csv (mediana de 5 execuções, sem a fria). Elaboração própria."


def carregar(caminho: Path = ARQUIVO) -> pd.DataFrame:
    df = pd.read_csv(caminho)
    df["tempo"] = pd.to_numeric(df["Tempo_s"], errors="coerce")
    df["fracao"] = pd.to_numeric(df["Fração_dados"], errors="coerce")
    return df


def _medidas(df: pd.DataFrame) -> pd.DataFrame:
    return df[(df["Repetição"] >= 1) & df["tempo"].notna()]


def volume(df: pd.DataFrame) -> pd.DataFrame:
    """E1 e E2: mediana do tempo por tarefa, tecnologia e volume (linhas processadas)."""
    d = _medidas(df[df["Experimento"].isin(["E1", "E2"])])
    t = (d.groupby(["Experimento", "Tecnologia", "fracao"], as_index=False)
          .agg(tempo_s=("tempo", "median"), linhas=("linhas_processadas", "first"), memoria_mb=("memoria_mb", "median")))
    t["tarefa"] = t["Experimento"].map({"E1": "T1: leve (agregação, 58,5 milhões de linhas)",
                                         "E2": "T2: pesada (agrupamento e janela, 18,9 milhões)"})
    t["nome"] = t["Tecnologia"].map(NOMES)
    return t


def speedup(df: pd.DataFrame) -> pd.DataFrame:
    """E3: tempo, speedup e eficiência por número de executores."""
    d = _medidas(df[df["Experimento"] == "E3"])
    t = d.groupby(["consulta", "Executores"], as_index=False)["tempo"].median()
    t["tarefa"] = t["consulta"].str.split(":").str[0]
    base = t[t["Executores"] == 1].set_index("tarefa")["tempo"]
    t["speedup"] = t["tarefa"].map(base) / t["tempo"]
    t["eficiencia"] = t["speedup"] / t["Executores"]
    return t


NOMES_FORMATO = {"json": "JSON", "csv": "CSV", "dbc_original": "DBC original (DATASUS)", "csv_gzip": "CSV com gzip",
                 "parquet_snappy": "Parquet (snappy)", "parquet_bronze": "Bronze (Parquet, tudo em texto)",
                 "parquet_zstd": "Parquet (zstd)", "parquet_zstd_silver_ordenada": "Silver (Parquet zstd, ordenada)",
                 "orc_zstd": "ORC (zstd)", "parquet_zstd_gold_fato": "Gold: fato (só chaves e medidas)"}


def formatos(df: pd.DataFrame) -> pd.DataFrame:
    """E4: tamanho no HDFS (sem réplicas) e mediana do tempo de leitura por formato."""
    d = df[df["Experimento"] == "E4"]
    tam = d.groupby("Formato")["tamanho_mb"].max()
    leitura = _medidas(d[d["consulta"].str.startswith("óbitos", na=False)]).groupby("Formato")["tempo"].median()
    t = pd.concat([tam.rename("tamanho_mb"), leitura.rename("leitura_s")], axis=1).reset_index()
    t["nome"] = t["Formato"].map(NOMES_FORMATO).fillna(t["Formato"])
    return t.sort_values("tamanho_mb", ascending=False)


def silver_gold(df: pd.DataFrame) -> pd.DataFrame:
    """E5: mediana do tempo de cada consulta na Silver e na Gold."""
    d = _medidas(df[(df["Experimento"] == "E5") & ~df["consulta"].str.endswith("conferência", na=False)])
    t = d.groupby(["consulta", "Formato"], as_index=False).agg(tempo_s=("tempo", "median"), entrada_mb=("entrada_mb", "median"))
    t["camada"] = t["Formato"].str.contains("Silver").map({True: "Silver", False: "Gold"})
    t["num"] = t["consulta"].str.split(" ").str[0]
    return t


def bancos(df: pd.DataFrame) -> pd.DataFrame:
    """E10 a E12: por consulta e tecnologia, mediana do tempo no cliente, no servidor e da latência."""
    d = _medidas(df[df["Experimento"].isin(["E10", "E11", "E12"])])
    t = (d.groupby(["Experimento", "consulta", "Tecnologia"], as_index=False)
          .agg(cliente_s=("tempo", "median"), servidor_ms=("tempo_servidor_ms", "median"),
               latencia_ms=("latencia_rede_ms", "median")))
    t["num"] = t["consulta"].str.split(" ").str[0]
    t["grupo"] = t["Experimento"].map({"E10": "Agregadas (E10)", "E11": "Fato no recorte (E11)", "E12": "Painel (E12)"})
    t["nome"] = t["Tecnologia"].map(NOMES)
    return t


def bancos_resumo(df: pd.DataFrame) -> pd.DataFrame:
    """Mediana entre as consultas de cada experimento, por tecnologia."""
    t = bancos(df)
    r = t.groupby(["grupo", "Tecnologia"], as_index=False)[["cliente_s", "servidor_ms", "latencia_ms"]].median()
    r["latencia_ms"] = r["latencia_ms"].fillna(0)
    r["nome"] = r["Tecnologia"].map(NOMES)
    return r
