"""
Uma execução de uma tarefa (T1 ou T2) numa ferramenta de nó único, num processo novo.

Chamado por benchmarks/comum.py (rodar_vigiado), que mede a memória e a CPU de fora e interrompe o
processo acima dos limites. Aqui só se mede o tempo da tarefa (sem a importação das bibliotecas nem a
criação da sessão do Spark) e imprime-se o resultado em JSON na última linha.

    python benchmarks/processo_local.py --tecnologia duckdb --tarefa T2 --anos 2021,2022,2023
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
NUCLEOS = int(os.environ.get("BENCH_NUCLEOS", "6"))
# Número de threads fixado antes de importar as bibliotecas
os.environ.setdefault("POLARS_MAX_THREADS", str(NUCLEOS))
os.environ.setdefault("OMP_NUM_THREADS", str(NUCLEOS))
sys.path.insert(0, str(RAIZ))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--tecnologia", required=True, choices=["pandas", "polars", "duckdb", "spark_local"])
    ap.add_argument("--tarefa", required=True, choices=["T1", "T2"])
    ap.add_argument("--anos", required=True)
    ap.add_argument("--raiz", default="/tmp/bench/silver")
    a = ap.parse_args()
    anos = [int(x) for x in a.anos.split(",")]

    import pyarrow as pa
    pa.set_cpu_count(NUCLEOS)
    pa.set_io_thread_count(NUCLEOS)
    from benchmarks import tarefas

    extra = {}
    if a.tecnologia == "spark_local":
        from pyspark.sql import SparkSession
        from benchmarks.comum import medir_spark
        spark = (SparkSession.builder.appName(f"bench_local_{a.tarefa}").master(f"local[{NUCLEOS}]")
                 .config("spark.driver.memory", "4g").config("spark.eventLog.enabled", "false")
                 .config("spark.ui.showConsoleProgress", "false").getOrCreate())
        spark.sparkContext.setLogLevel("ERROR")
        funcao = tarefas.TAREFAS_SPARK[a.tarefa]
        resultado, dt, metricas = medir_spark(spark, "tarefa", lambda: funcao(spark, f"file://{a.raiz}", anos))
        extra = {k: metricas[k] for k in ("tarefas", "shuffle_mb", "entrada_mb")}
        spark.stop()
    else:
        funcao = tarefas.TAREFAS_LOCAIS[(a.tarefa, a.tecnologia)]
        t0 = time.perf_counter()
        resultado = funcao(a.raiz, anos)
        dt = time.perf_counter() - t0

    print(json.dumps({"tempo_s": round(dt, 4), "linhas_resultado": len(resultado),
                      "assinatura": tarefas.assinatura(resultado, a.tarefa), **extra}))


if __name__ == "__main__":
    main()
