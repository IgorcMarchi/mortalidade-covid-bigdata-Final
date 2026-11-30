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


# Catálogo da Gold: Hive Metastore embutido do Spark (Derby) no volume /metastore do contêiner jupyter.
# O Derby embutido aceita uma sessão por vez: feche a sessão do notebook antes de rodar spark-submit.
BANCO_DW = "dw_mortalidade"
METASTORE = "/metastore"
CONF_CATALOGO = {
    "spark.sql.catalogImplementation": "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL":
        f"jdbc:derby:;databaseName={METASTORE}/metastore_db;create=true",
    "spark.sql.warehouse.dir": f"{HDFS}/datalake/gold",
    "spark.driver.extraJavaOptions": f"-Dderby.system.home={METASTORE}",
}


def iniciar_spark(app: str, executores: int | None = None, nucleos: int | None = None,
                  memoria: str | None = None, catalogo: bool = False, **conf):
    """Abre (ou reaproveita) uma SparkSession no YARN. Os padrões vêm de docker/spark-defaults.conf.

    catalogo=True liga o Hive Metastore (tabelas da Gold registradas no banco dw_mortalidade).
    """
    from pyspark.sql import SparkSession

    b = SparkSession.builder.appName(app)
    if catalogo:
        for chave, valor in CONF_CATALOGO.items():
            b = b.config(chave, valor)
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
    if catalogo:
        # No spark-submit a JVM do driver já existe antes desta função, e a opção -D acima não vale; o Derby só
        # é carregado no primeiro acesso ao catálogo, então definir a propriedade aqui ainda leva o derby.log
        # para o volume do metastore (e não para a pasta do projeto).
        spark._jvm.java.lang.System.setProperty("derby.system.home", METASTORE)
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
