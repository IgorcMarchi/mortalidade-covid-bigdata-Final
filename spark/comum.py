"""
Funções comuns aos jobs e notebooks da Parte 2 (rodam dentro do contêiner jupyter).

    from spark.comum import iniciar_spark, sh, HDFS
    spark = iniciar_spark("02_silver")
"""
from __future__ import annotations

import subprocess
import time
from contextlib import contextmanager

# Caminhos da arquitetura medalhão no HDFS
HDFS = "hdfs://namenode:9000"
BRONZE = f"{HDFS}/datalake/bronze"
SILVER = f"{HDFS}/datalake/silver"
GOLD = f"{HDFS}/datalake/gold"

ANOS_PARTE2 = list(range(2010, 2024))


def sh(cmd: str, mostrar: bool = True, checar: bool = True) -> str:
    """Roda um comando do shell (hdfs, yarn, java...) e devolve a saída como texto."""
    r = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    saida = (r.stdout or "") + ("" if r.returncode == 0 else r.stderr)
    # Remove as linhas de log do cliente Hadoop (INFO/WARN), que poluem a saída
    saida = "\n".join(l for l in saida.splitlines()
                      if not any(t in l for t in (" INFO ", " WARN ", "SLF4J")))
    if checar and r.returncode != 0:
        raise RuntimeError(f"Falhou ({r.returncode}): {cmd}\n{r.stderr[-2000:]}")
    if mostrar:
        print(saida)
    return saida


def iniciar_spark(app: str, executores: int | None = None, nucleos: int | None = None,
                  memoria: str | None = None, **conf):
    """Abre (ou reaproveita) uma SparkSession no YARN. Os padrões vêm de docker/spark-defaults.conf."""
    from pyspark.sql import SparkSession

    b = SparkSession.builder.appName(app)
    if executores is not None:
        b = b.config("spark.executor.instances", str(executores))
    if nucleos is not None:
        b = b.config("spark.executor.cores", str(nucleos))
    if memoria is not None:
        b = b.config("spark.executor.memory", memoria)
    for chave, valor in conf.items():
        b = b.config(chave.replace("__", "."), str(valor))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


@contextmanager
def cronometro(rotulo: str, resultados: dict | None = None):
    """Mede o tempo de um bloco com time.perf_counter."""
    t0 = time.perf_counter()
    yield
    dt = time.perf_counter() - t0
    if resultados is not None:
        resultados[rotulo] = dt
    print(f"{rotulo}: {dt:.2f} s")
