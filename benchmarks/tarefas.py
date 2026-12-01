"""
As duas tarefas dos testes de volume (E1, E2 e E3), implementadas em cada tecnologia.

T1 (leve, dominada pela leitura): para os anos escolhidos, conta os óbitos (SIM) e os nascidos vivos
   (SINASC) por ano e UF de residência, junta com a população do IBGE e calcula as taxas brutas de
   mortalidade e de natalidade por mil habitantes. Lê as duas tabelas grandes (até 58,5 milhões de linhas).
T2 (pesada, dominada pelo agrupamento e pela janela): as 3 causas básicas mais frequentes em cada
   município de residência e ano. Agrupa os óbitos por ano, município e causa (milhões de grupos) e
   numera as causas dentro de cada município e ano (função de janela), com desempate pelo código.

Todas as implementações devolvem o mesmo resultado; a assinatura (linhas, total e hash das linhas
ordenadas) permite conferir que as tecnologias chegaram à mesma resposta.
"""
from __future__ import annotations

import hashlib

import pandas as pd

COLS_T1_OBITOS = ["ano", "uf_residencia"]
COLS_T2 = ["ano", "cod_mun_residencia", "causa_basica"]


def assinatura(df: pd.DataFrame, tarefa: str) -> str:
    """Hash do resultado normalizado (colunas, tipos e ordem fixos; taxas com 4 casas)."""
    if tarefa == "T1":
        d = df[["ano", "uf", "obitos", "nascidos", "populacao", "taxa_mortalidade", "taxa_natalidade"]].copy()
        for c in ("taxa_mortalidade", "taxa_natalidade"):
            d[c] = d[c].astype(float).round(4)
        d = d.astype({"obitos": "int64", "nascidos": "int64", "populacao": "int64"}).sort_values(["ano", "uf"])
    else:
        d = (df[["ano", "cod_mun_residencia", "posicao", "causa_basica", "obitos"]]
             .astype({"posicao": "int64", "obitos": "int64"}).sort_values(["ano", "cod_mun_residencia", "posicao"]))
    d = d.astype({"ano": "int64"}).reset_index(drop=True)
    texto = d.to_csv(index=False, header=False)
    return f"{len(d)}|{int(d['obitos'].sum())}|{hashlib.md5(texto.encode()).hexdigest()[:12]}"


# ---------------------------------------------------------------------------
# pandas (a ferramenta da Parte 1)
# ---------------------------------------------------------------------------
def pandas_ler(caminho: str, colunas: list[str], anos: list[int]) -> pd.DataFrame:
    df = pd.read_parquet(caminho, columns=colunas, filters=[("ano", "in", anos)], engine="pyarrow")
    df["ano"] = df["ano"].astype("int64")
    return df


def t1_pandas(raiz: str, anos: list[int]) -> pd.DataFrame:
    chave = ["ano", "uf_residencia"]
    o = pandas_ler(f"{raiz}/obitos", COLS_T1_OBITOS, anos).groupby(chave).size().rename("obitos").reset_index()
    n = pandas_ler(f"{raiz}/nascimentos", COLS_T1_OBITOS, anos).groupby(chave).size().rename("nascidos").reset_index()
    p = pd.read_parquet(f"{raiz}/populacao")
    p = p[(p["sexo"] == "Ambos") & p["ano"].isin(anos)].groupby(["ano", "uf"], as_index=False)["populacao"].sum()
    p["ano"] = p["ano"].astype("int64")
    r = o.merge(n, on=chave).rename(columns={"uf_residencia": "uf"}).merge(p, on=["ano", "uf"])
    r["taxa_mortalidade"] = 1000 * r["obitos"] / r["populacao"]
    r["taxa_natalidade"] = 1000 * r["nascidos"] / r["populacao"]
    return r


def t2_pandas(raiz: str, anos: list[int]) -> pd.DataFrame:
    o = pandas_ler(f"{raiz}/obitos", COLS_T2, anos).dropna(subset=["cod_mun_residencia"])
    g = o.groupby(["ano", "cod_mun_residencia", "causa_basica"]).size().rename("obitos").reset_index()
    g = g.sort_values(["ano", "cod_mun_residencia", "obitos", "causa_basica"], ascending=[True, True, False, True])
    g["posicao"] = g.groupby(["ano", "cod_mun_residencia"]).cumcount() + 1
    return g[g["posicao"] <= 3]


# ---------------------------------------------------------------------------
# Polars (DataFrames em Rust, execução preguiçosa e multithread)
# ---------------------------------------------------------------------------
def _pl_scan(caminho: str):
    import polars as pl
    return pl.scan_parquet(f"{caminho}/**/*.parquet", hive_partitioning=True)


def t1_polars(raiz: str, anos: list[int]) -> pd.DataFrame:
    import polars as pl
    o = (_pl_scan(f"{raiz}/obitos").filter(pl.col("ano").is_in(anos))
         .group_by("ano", "uf_residencia").agg(pl.len().alias("obitos")))
    n = (_pl_scan(f"{raiz}/nascimentos").filter(pl.col("ano").is_in(anos))
         .group_by("ano", "uf_residencia").agg(pl.len().alias("nascidos")))
    p = (pl.scan_parquet(f"{raiz}/populacao/*.parquet")
         .filter((pl.col("sexo") == "Ambos") & pl.col("ano").is_in(anos))
         .group_by("ano", "uf").agg(pl.col("populacao").sum())
         .with_columns(pl.col("ano").cast(pl.Int64)))
    r = (o.with_columns(pl.col("ano").cast(pl.Int64))
         .join(n.with_columns(pl.col("ano").cast(pl.Int64)), on=["ano", "uf_residencia"], how="inner")
         .rename({"uf_residencia": "uf"})
         .join(p, on=["ano", "uf"], how="inner")
         .with_columns((1000 * pl.col("obitos") / pl.col("populacao")).alias("taxa_mortalidade"),
                       (1000 * pl.col("nascidos") / pl.col("populacao")).alias("taxa_natalidade")))
    return r.collect().to_pandas()


def t2_polars(raiz: str, anos: list[int]) -> pd.DataFrame:
    import polars as pl
    r = (_pl_scan(f"{raiz}/obitos").filter(pl.col("ano").is_in(anos) & pl.col("cod_mun_residencia").is_not_null())
         .group_by("ano", "cod_mun_residencia", "causa_basica").agg(pl.len().alias("obitos"))
         .sort(["ano", "cod_mun_residencia", "obitos", "causa_basica"], descending=[False, False, True, False])
         .with_columns(pl.int_range(1, pl.len() + 1).over(["ano", "cod_mun_residencia"]).alias("posicao"))
         .filter(pl.col("posicao") <= 3))
    return r.collect().to_pandas()


# ---------------------------------------------------------------------------
# DuckDB (banco analítico embutido, a outra ferramenta da Parte 1)
# ---------------------------------------------------------------------------
SQL_T1 = """
WITH o AS (SELECT ano, uf_residencia AS uf, COUNT(*) AS obitos FROM {obitos} WHERE ano IN ({anos}) GROUP BY ALL),
     n AS (SELECT ano, uf_residencia AS uf, COUNT(*) AS nascidos FROM {nascimentos} WHERE ano IN ({anos}) GROUP BY ALL),
     p AS (SELECT ano, uf, SUM(populacao) AS populacao FROM {populacao} WHERE sexo = 'Ambos' AND ano IN ({anos}) GROUP BY ALL)
SELECT o.ano, o.uf, o.obitos, n.nascidos, p.populacao,
       1000.0 * o.obitos / p.populacao AS taxa_mortalidade, 1000.0 * n.nascidos / p.populacao AS taxa_natalidade
FROM o JOIN n ON n.ano = o.ano AND n.uf = o.uf JOIN p ON p.ano = o.ano AND p.uf = o.uf
"""
SQL_T2 = """
SELECT * FROM (
    SELECT ano, cod_mun_residencia, causa_basica, obitos,
           ROW_NUMBER() OVER (PARTITION BY ano, cod_mun_residencia ORDER BY obitos DESC, causa_basica) AS posicao
    FROM (SELECT ano, cod_mun_residencia, causa_basica, COUNT(*) AS obitos FROM {obitos}
          WHERE ano IN ({anos}) AND cod_mun_residencia IS NOT NULL
          GROUP BY ano, cod_mun_residencia, causa_basica) g
) r WHERE posicao <= 3
"""


def _duck(nucleos: int):
    import duckdb
    con = duckdb.connect()
    con.execute(f"SET threads = {nucleos}")
    con.execute("SET memory_limit = '5GB'")            # abaixo do vigia de 6 GB: o DuckDB grava em disco
    con.execute("SET temp_directory = '/tmp/bench/duckdb_tmp'")
    return con


def t1_duckdb(raiz: str, anos: list[int], nucleos: int = 6) -> pd.DataFrame:
    con = _duck(nucleos)
    sql = SQL_T1.format(obitos=f"read_parquet('{raiz}/obitos/*/*.parquet', hive_partitioning = true)",
                        nascimentos=f"read_parquet('{raiz}/nascimentos/*/*.parquet', hive_partitioning = true)",
                        populacao=f"read_parquet('{raiz}/populacao/*.parquet')", anos=", ".join(map(str, anos)))
    return con.execute(sql).df()


def t2_duckdb(raiz: str, anos: list[int], nucleos: int = 6) -> pd.DataFrame:
    con = _duck(nucleos)
    sql = SQL_T2.format(obitos=f"read_parquet('{raiz}/obitos/*/*.parquet', hive_partitioning = true)",
                        anos=", ".join(map(str, anos)))
    return con.execute(sql).df()


# ---------------------------------------------------------------------------
# Spark (local ou no cluster): Spark SQL sobre visões temporárias
# ---------------------------------------------------------------------------
def spark_visoes(spark, raiz: str, sufixo: str = "") -> None:
    """Visões temporárias das tabelas da Silver (relidas a cada chamada: nenhum cache entre execuções)."""
    spark.read.parquet(f"{raiz}/obitos").createOrReplaceTempView(f"obitos{sufixo}")
    spark.read.parquet(f"{raiz}/nascimentos").createOrReplaceTempView(f"nascimentos{sufixo}")
    spark.read.parquet(f"{raiz}/populacao").createOrReplaceTempView(f"populacao{sufixo}")


def t1_spark(spark, raiz: str, anos: list[int]) -> pd.DataFrame:
    spark_visoes(spark, raiz)
    sql = (SQL_T1.replace("GROUP BY ALL", "GROUP BY 1, 2")
           .format(obitos="obitos", nascimentos="nascimentos", populacao="populacao", anos=", ".join(map(str, anos))))
    return spark.sql(sql).toPandas()


def t2_spark(spark, raiz: str, anos: list[int]) -> pd.DataFrame:
    spark_visoes(spark, raiz)
    return spark.sql(SQL_T2.format(obitos="obitos", anos=", ".join(map(str, anos)))).toPandas()


TAREFAS_LOCAIS = {("T1", "pandas"): t1_pandas, ("T2", "pandas"): t2_pandas,
                  ("T1", "polars"): t1_polars, ("T2", "polars"): t2_polars,
                  ("T1", "duckdb"): t1_duckdb, ("T2", "duckdb"): t2_duckdb}
TAREFAS_SPARK = {"T1": t1_spark, "T2": t2_spark}
