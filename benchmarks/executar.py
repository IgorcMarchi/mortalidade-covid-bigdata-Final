"""
Executor dos testes de desempenho (Parte 2, Etapa 5): experimentos E1 a E12.

    E1   volume, tarefa leve (T1)    pandas, Polars, DuckDB, Spark local e Spark no cluster; 1, 4, 7 e 14 anos
    E2   volume, tarefa pesada (T2)  as mesmas tecnologias e frações
    E3   speedup                     Spark no cluster com 1, 2, 3 e 4 executores (T1 e T2, base inteira)
    E4   formatos                    óbitos em CSV, CSV gzip, JSON, Parquet (snappy, zstd) e ORC: tamanho e leitura
    E5   Silver contra Gold          as 5 consultas da fato nas duas camadas (Spark no cluster)
    E6   partição                    filtros por ano e por UF com e sem partição e ordenação
    E7   cache                       a mesma consulta com e sem cache da fato
    E8   broadcast                   broadcast join contra sort-merge join
    E9   latência de rede            SELECT 1 (Supabase) e ping (MongoDB Atlas), e abertura de conexão
    E10  consultas nas agregadas     C1, C4, C5, C6 e C8: Spark SQL, Supabase e MongoDB Atlas
    E11  consultas na fato (recorte) C2, C3, C7, C9 e C10: Spark SQL, Supabase e MongoDB Atlas
    E12  consultas do painel         P1, P2 e P3 (filtros seletivos): Spark SQL, Supabase e MongoDB Atlas

Uso (dentro do contêiner jupyter; o .env precisa estar preenchido para E9 a E12):
    python benchmarks/executar.py                 # todos
    python benchmarks/executar.py E1 E2 --refazer # só estes, apagando as linhas antigas deles
    BENCH_REPETICOES=1 BENCH_RESULTADOS=/tmp/teste.csv python benchmarks/executar.py   # teste rápido
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
if str(RAIZ) not in sys.path:
    sys.path.insert(0, str(RAIZ))

import pyarrow.dataset as ds  # noqa: E402
import requests  # noqa: E402

from benchmarks import comum, consultas_painel, tarefas  # noqa: E402
from benchmarks.comum import NUCLEOS, REPETICOES, registrar  # noqa: E402
from src import consultas as cq  # noqa: E402
from src import servico  # noqa: E402
from spark.comum import GOLD, HDFS, SILVER, iniciar_spark, sh  # noqa: E402

ANOS = list(range(2010, 2024))
FRACOES = {1: [2023], 4: list(range(2020, 2024)), 7: list(range(2017, 2024)), 14: ANOS}
TECNOLOGIAS_LOCAIS = ["pandas", "polars", "duckdb", "spark_local"]
NOME_TEC = {"pandas": "pandas", "polars": "polars", "duckdb": "duckdb", "spark_local": "pyspark_local"}
CONFIG_TEC = {"pandas": "pandas: 1 núcleo (leitura Arrow com 6), cópia local da Silver",
              "polars": f"Polars: {NUCLEOS} threads, cópia local da Silver",
              "duckdb": f"DuckDB: {NUCLEOS} threads, memory_limit 5 GB, cópia local da Silver",
              "spark_local": f"Spark local[{NUCLEOS}], driver de 4 GB, cópia local da Silver"}
DESC_TAREFA = {"T1": "T1: óbitos e nascimentos por ano e UF, com população e taxas",
               "T2": "T2: 3 causas mais frequentes por município e ano (agrupamento e janela)"}
BENCH = f"{HDFS}/bench"
TABELAS_GOLD = ["dim_tempo", "dim_local", "dim_causa", "dim_perfil", "dim_ocorrencia", "fato_obito",
                "agg_populacao", "agg_mensal_uf", "agg_excesso", "agg_taxa_padronizada", "agg_nascimentos_uf_ano"]


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def obs_rep(rep: int, extra: str = "") -> str:
    base = "execução fria (aquecimento, fora da mediana)" if rep == 0 else ""
    return "; ".join(x for x in (base, extra) if x)


# ---------------------------------------------------------------------------
# Preparação
# ---------------------------------------------------------------------------
def preparar_local() -> dict:
    """Cópia local da Silver (disco do contêiner) para as ferramentas de nó único, e linhas por ano."""
    destino = comum.DADOS_LOCAIS / "silver"
    destino.mkdir(parents=True, exist_ok=True)
    (comum.DADOS_LOCAIS / "duckdb_tmp").mkdir(exist_ok=True)
    for t in ("obitos", "nascimentos", "populacao"):
        if not (destino / t).exists():
            log("copiando", t, "do HDFS para", destino)
            sh(f"cd {destino} && hdfs dfs -get /datalake/silver/{t} .", mostrar=False)
    contagens = {}
    for t in ("obitos", "nascimentos"):
        d = ds.dataset(str(destino / t), format="parquet", partitioning="hive")
        contagens[t] = {a: d.count_rows(filter=ds.field("ano") == a) for a in ANOS}
    return contagens


def linhas_da_fracao(contagens: dict, tarefa: str, anos: list[int]) -> tuple[int, float]:
    tabelas = ("obitos", "nascimentos") if tarefa == "T1" else ("obitos",)
    linhas = sum(contagens[t][a] for t in tabelas for a in anos)
    total = sum(contagens[t][a] for t in tabelas for a in ANOS)
    return linhas, round(linhas / total, 3)


# ---------------------------------------------------------------------------
# Sessão do Spark no cluster
# ---------------------------------------------------------------------------
_spark = None


def parar_cluster() -> None:
    global _spark
    if _spark is not None:
        _spark.stop()
        _spark = None
        time.sleep(3)


def sessao_cluster(executores: int = 3, nucleos: int = 2, memoria: str = "1g"):
    """Sessão no YARN com a configuração pedida (recria se for diferente) e espera os executores."""
    global _spark
    alvo = (str(executores), str(nucleos), memoria)
    if _spark is not None:
        atual = tuple(_spark.conf.get(k) for k in ("spark.executor.instances", "spark.executor.cores", "spark.executor.memory"))
        if atual == alvo:
            return _spark
        parar_cluster()
    # Datas de nascimento anteriores a 1582 (mantidas pela regra da Parte 1): gravar e ler sem conversão de calendário
    _spark = iniciar_spark(f"bench_cluster_{executores}x{nucleos}", executores=executores, nucleos=nucleos,
                           memoria=memoria, spark__ui__showConsoleProgress="false",
                           spark__sql__parquet__datetimeRebaseModeInWrite="CORRECTED",
                           spark__sql__parquet__int96RebaseModeInWrite="CORRECTED",
                           spark__sql__parquet__datetimeRebaseModeInRead="CORRECTED",
                           spark__sql__legacy__timeParserPolicy="CORRECTED",
                           # métricas de memória dos executores chegam a cada heartbeat (padrão: 10 s)
                           spark__executor__heartbeatInterval="2s")
    _spark.sparkContext.setLogLevel("ERROR")
    t0 = time.time()
    while executores_ativos(_spark) < executores and time.time() - t0 < 180:
        time.sleep(1)
    ativos = executores_ativos(_spark)
    log(f"sessão no cluster: {ativos} de {executores} executores x ({nucleos} núcleos, {memoria})"
        + ("" if ativos == executores else "  ATENÇÃO: o YARN não alocou todos"))
    return _spark


def executores_ativos(spark) -> int:
    """Executores registrados de fato (sem contar o driver): o que vai para a coluna Executores."""
    return spark.sparkContext._jsc.sc().getExecutorMemoryStatus().size() - 1


def config_cluster(spark) -> str:
    c = lambda k: spark.conf.get(k)  # noqa: E731
    return (f"YARN: {executores_ativos(spark)} executores x ({c('spark.executor.cores')} núcleos, "
            f"{c('spark.executor.memory')}), lendo do HDFS")


def memoria_executores(spark) -> float:
    """Pico de memória da JVM (heap + fora do heap) somado nos executores desta aplicação, em MB."""
    try:
        execs = requests.get(f"{comum.url_api(spark)}/executors", timeout=30).json()
        total = 0
        for e in execs:
            if e["id"] != "driver":
                pm = e.get("peakMemoryMetrics", {})
                total += pm.get("JVMHeapMemory", 0) + pm.get("JVMOffHeapMemory", 0)
        return round(total / 2**20, 1) if total > 0 else None   # 0 = ainda sem heartbeat com métricas
    except Exception:
        return None


def gold_visoes(spark, recorte: bool = False) -> None:
    """Visões temporárias das tabelas da Gold (sem o Hive Metastore). Com recorte, fato_obito vira o recorte."""
    for t in TABELAS_GOLD:
        spark.read.parquet(f"{GOLD}/{t}").createOrReplaceTempView(t)
    if recorte:
        spark.read.parquet(f"{GOLD}/fato_obito").createOrReplaceTempView("fato_completa")
        ufs = ", ".join(f"'{u}'" for u in servico.UFS_RECORTE)
        spark.sql(f"""CREATE OR REPLACE TEMP VIEW fato_obito AS SELECT f.* FROM fato_completa f
                      JOIN dim_local l ON l.sk_local = f.sk_local_residencia WHERE l.uf IN ({ufs})""")


def rodar_spark(exp, spark, rotulo, funcao, rep, **campos):
    grupo = f"{exp}|{rotulo}|{rep}|{time.time():.0f}"
    resultado, dt, m = comum.medir_spark(spark, grupo, funcao)
    registrar(Experimento=exp, Tecnologia="pyspark_cluster", Executores=executores_ativos(spark),
              Repetição=rep, Tempo_s=round(dt, 4), tarefas=m["tarefas"], shuffle_mb=m["shuffle_mb"],
              entrada_mb=m["entrada_mb"], cpu_s=m["cpu_s"], tempo_servidor_ms=round(1000 * m["tempo_jobs_s"], 1),
              memoria_mb=memoria_executores(spark), configuracao=config_cluster(spark), **campos)
    return resultado, dt, m


# ---------------------------------------------------------------------------
# E1 e E2: volume
# ---------------------------------------------------------------------------
def exp_volume(exp: str, tarefa: str, contagens: dict) -> None:
    parar_cluster()       # as ferramentas locais rodam sem executores ocupando memória
    falhou: dict[str, str] = {}
    for n_anos, anos in FRACOES.items():
        linhas, frac = linhas_da_fracao(contagens, tarefa, anos)
        for tec in TECNOLOGIAS_LOCAIS:
            comuns = dict(Experimento=exp, Tecnologia=NOME_TEC[tec], Formato="parquet", Fração_dados=frac, Executores=1,
                          consulta=DESC_TAREFA[tarefa], linhas_processadas=linhas, configuracao=CONFIG_TEC[tec])
            if tec in falhou:
                registrar(**comuns, Repetição=0, Tempo_s=falhou[tec], observacao="não executado: falhou com uma fração menor")
                continue
            for rep in range(REPETICOES):
                r = comum.rodar_vigiado(["--tecnologia", tec, "--tarefa", tarefa, "--anos", ",".join(map(str, anos))])
                if "falha" in r:
                    registrar(**comuns, Repetição=rep, Tempo_s=r["falha"], memoria_mb=r["memoria_mb"], cpu_s=r["cpu_s"],
                              observacao=obs_rep(rep, r.get("erro", f"interrompido pelo vigia ({comum.LIMITE_MEMORIA_MB} MB)")))
                    falhou[tec] = r["falha"]
                    log(exp, tec, n_anos, "anos: FALHA", r["falha"])
                    break
                registrar(**comuns, Repetição=rep, Tempo_s=r["tempo_s"], memoria_mb=r["memoria_mb"], cpu_s=r["cpu_s"],
                          linhas_resultado=r["linhas_resultado"], assinatura=r["assinatura"], tarefas=r.get("tarefas"),
                          shuffle_mb=r.get("shuffle_mb"), entrada_mb=r.get("entrada_mb"), observacao=obs_rep(rep))
            log(exp, tec, n_anos, "anos ok")
    spark = sessao_cluster(3)
    for n_anos, anos in FRACOES.items():
        linhas, frac = linhas_da_fracao(contagens, tarefa, anos)
        for rep in range(REPETICOES):
            res, dt, m = rodar_spark(exp, spark, f"{tarefa}_{n_anos}", lambda: tarefas.TAREFAS_SPARK[tarefa](spark, SILVER, anos),
                                     rep, Formato="parquet", Fração_dados=frac, consulta=DESC_TAREFA[tarefa],
                                     linhas_processadas=linhas, observacao=obs_rep(rep))
            if rep == 0:
                registro_assinatura = tarefas.assinatura(res, tarefa)
        _corrigir_assinatura(exp, frac, registro_assinatura)
        log(exp, "pyspark_cluster", n_anos, "anos ok")


def _corrigir_assinatura(exp, frac, assinatura):
    """Grava a assinatura do resultado do Spark no cluster nas linhas da fração (calculada uma vez)."""
    import csv
    with open(comum.RESULTADOS, encoding="utf-8") as f:
        linhas = list(csv.DictReader(f))
    for l in linhas:
        if l["Experimento"] == exp and l["Tecnologia"] == "pyspark_cluster" and l["Fração_dados"] == str(frac):
            l["assinatura"] = assinatura
    with open(comum.RESULTADOS, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=comum.COLUNAS)
        w.writeheader()
        w.writerows(linhas)


# ---------------------------------------------------------------------------
# E3: speedup
# ---------------------------------------------------------------------------
MEMORIA_E3 = "896m"   # com 1 GB, 4 executores e o processo mestre não cabem nos 2 x 3,5 GB do YARN


def exp_speedup(contagens: dict) -> None:
    """Mesma memória por executor em todos os casos (896 MB, que permite até 4 executores)."""
    for n in (1, 2, 3, 4):
        spark = sessao_cluster(n, memoria=MEMORIA_E3)
        for tarefa in ("T1", "T2"):
            linhas, _ = linhas_da_fracao(contagens, tarefa, ANOS)
            for rep in range(REPETICOES):
                rodar_spark("E3", spark, f"{tarefa}_{n}ex", lambda: tarefas.TAREFAS_SPARK[tarefa](spark, SILVER, ANOS), rep,
                            Formato="parquet", Fração_dados=1.0, consulta=DESC_TAREFA[tarefa], linhas_processadas=linhas,
                            observacao=obs_rep(rep, f"{2 * n} núcleos no total"))
            log("E3", n, "executores", tarefa, "ok")


# ---------------------------------------------------------------------------
# E4: formatos
# ---------------------------------------------------------------------------
FORMATOS = {
    "csv": ("csv", {"header": "true"}),
    "csv_gzip": ("csv", {"header": "true", "compression": "gzip"}),
    "json": ("json", {}),
    "parquet_snappy": ("parquet", {"compression": "snappy"}),
    "parquet_zstd": ("parquet", {"compression": "zstd"}),
    "orc_zstd": ("orc", {"compression": "zstd"}),
}
CONSULTA_E4 = "óbitos por ano, UF e sexo (lê 3 das 47 colunas)"


def tamanho_hdfs(caminho: str) -> float:
    return int(sh(f"hdfs dfs -du -s {caminho}", mostrar=False).split()[0]) / 2**20


def exp_formatos(refazer: bool) -> None:
    spark = sessao_cluster(3)
    silver = spark.read.parquet(f"{SILVER}/obitos")
    esquema = silver.schema
    n = silver.count()
    # Tamanhos de referência: o DBC original, a Bronze em Parquet e a fato da Gold
    total_bronze = tamanho_hdfs("/datalake/bronze/sim")
    originais = tamanho_hdfs("/datalake/bronze/sim/_originais")
    for nome, mb, obs in [("dbc_original", originais, "arquivos .dbc do DATASUS (Bronze, _originais), todas as colunas como vieram"),
                          ("parquet_bronze", total_bronze - originais, "Bronze: todas as colunas como texto, um arquivo por UF e ano"),
                          ("parquet_zstd_gold_fato", tamanho_hdfs(f"{GOLD}/fato_obito"), "fato da Gold: só chaves inteiras e medidas (12 colunas)")]:
        registrar(Experimento="E4", Tecnologia="hdfs", Formato=nome, Fração_dados=1.0, consulta="tamanho", tamanho_mb=round(mb, 1),
                  linhas_processadas=n, observacao=obs)
    caminhos = {"parquet_zstd_silver_ordenada": f"{SILVER}/obitos"}
    for nome, (fmt, opcoes) in FORMATOS.items():
        destino = f"{BENCH}/formatos/{nome}"
        existe = sh(f"hdfs dfs -test -d {destino} && echo s || echo n", mostrar=False, checar=False).strip().endswith("s")
        if refazer or not existe:
            spark.sparkContext.setJobGroup(f"E4_escrita_{nome}", f"E4_escrita_{nome}")
            t0 = time.perf_counter()
            silver.write.mode("overwrite").options(**opcoes).partitionBy("ano").format(fmt).save(destino)
            dt = time.perf_counter() - t0
            registrar(Experimento="E4", Tecnologia="pyspark_cluster", Formato=nome, Fração_dados=1.0, Executores=3, Repetição=0,
                      Tempo_s=round(dt, 2), consulta="escrita (uma execução)", linhas_processadas=n, configuracao=config_cluster(spark))
            log("E4 escrita", nome, f"{dt:.0f} s")
        caminhos[nome] = destino
    for nome, caminho in caminhos.items():
        fmt, opcoes = FORMATOS.get(nome, ("parquet", {}))
        mb = tamanho_hdfs(caminho)
        for rep in range(REPETICOES):
            def ler():
                leitor = spark.read.options(**({"header": "true"} if fmt == "csv" else {}))
                df = leitor.schema(esquema).format(fmt).load(caminho) if fmt in ("csv", "json") else leitor.format(fmt).load(caminho)
                return df.groupBy("ano", "uf_residencia", "sexo").count().collect()
            res, dt, m = rodar_spark("E4", spark, f"leitura_{nome}", ler, rep, Formato=nome, Fração_dados=1.0,
                                     consulta=CONSULTA_E4, tamanho_mb=round(mb, 1), linhas_processadas=n,
                                     linhas_resultado=None, observacao=obs_rep(rep))
        log("E4 leitura", nome, f"{mb:.0f} MB")


# ---------------------------------------------------------------------------
# E5: Silver contra Gold
# ---------------------------------------------------------------------------
def exp_silver_gold() -> None:
    spark = sessao_cluster(3)
    gold_visoes(spark)
    spark.read.parquet(f"{SILVER}/obitos").createOrReplaceTempView("obitos")
    spark.read.parquet(f"{SILVER}/municipios").createOrReplaceTempView("municipios")
    sql_silver = cq.ler(RAIZ / "benchmarks" / "consultas_silver.sql", todas=False)
    sql_gold = cq.ler(cq.ARQ_SPARK)
    for num in sql_silver:
        resultados = {}
        for camada, sql, formato in [("Silver", sql_silver[num]["sql"], "parquet (Silver: tabela larga, 47 colunas)"),
                                     ("Gold", sql_gold[num]["sql"], "parquet (Gold: estrela)")]:
            for rep in range(REPETICOES):
                res, dt, m = rodar_spark("E5", spark, f"{num}_{camada}", lambda: spark.sql(sql).toPandas(), rep,
                                         Formato=formato, Fração_dados=1.0, consulta=f"{num} | {sql_gold[num]['titulo']}",
                                         observacao=obs_rep(rep))
                if rep == 0:
                    resultados[camada] = res
        igual = cq.comparar(cq.normalizar(resultados["Silver"], num), cq.normalizar(resultados["Gold"], num), num)
        log("E5", num, "resultados iguais nas duas camadas:", igual["iguais"], igual.get("motivo", ""))
        registrar(Experimento="E5", Tecnologia="pyspark_cluster", consulta=f"{num} | conferência",
                  observacao="resultados iguais na Silver e na Gold" if igual["iguais"] else "DIFERENTES: " + igual["motivo"])


# ---------------------------------------------------------------------------
# E6: partição; E7: cache; E8: broadcast
# ---------------------------------------------------------------------------
def exp_particao(refazer: bool) -> None:
    spark = sessao_cluster(3)
    sem = f"{BENCH}/silver_sem_particao/obitos"
    existe = sh(f"hdfs dfs -test -d {sem} && echo s || echo n", mostrar=False, checar=False).strip().endswith("s")
    if refazer or not existe:
        spark.read.parquet(f"{SILVER}/obitos").repartition(14).write.mode("overwrite").parquet(sem)
    layouts = {"particionada por ano e ordenada por UF (Silver)": f"{SILVER}/obitos", "sem partição e sem ordenação": sem}
    consultas = {"filtro por ano (2021): óbitos por UF": "SELECT uf_residencia, COUNT(*) AS n FROM v WHERE ano = 2021 GROUP BY 1",
                 "filtro por UF (AC): óbitos por ano": "SELECT ano, COUNT(*) AS n FROM v WHERE uf_residencia = 'AC' GROUP BY 1"}
    for layout, caminho in layouts.items():
        for nome, sql in consultas.items():
            for rep in range(REPETICOES):
                def rodar():
                    spark.read.parquet(caminho).createOrReplaceTempView("v")
                    return spark.sql(sql).collect()
                rodar_spark("E6", spark, f"{nome}_{layout}", rodar, rep, Formato=f"parquet ({layout})", Fração_dados=1.0,
                            consulta=nome, tamanho_mb=round(tamanho_hdfs(caminho), 1), observacao=obs_rep(rep))
            log("E6", layout, nome, "ok")


def exp_cache() -> None:
    spark = sessao_cluster(3)
    gold_visoes(spark)
    sql = cq.ler(cq.ARQ_SPARK)["C9"]["sql"]
    for modo in ("sem cache", "com cache da fato"):
        if modo == "com cache da fato":
            spark.catalog.cacheTable("fato_obito")
        for rep in range(REPETICOES):
            obs = obs_rep(rep, "a execução fria materializa o cache" if (modo != "sem cache" and rep == 0) else "")
            rodar_spark("E7", spark, f"C9_{modo}", lambda: spark.sql(sql).toPandas(), rep, Formato=f"parquet (Gold, {modo})",
                        Fração_dados=1.0, consulta="C9 | local do óbito por período (fato inteira)", observacao=obs)
        if modo == "com cache da fato":
            try:
                rdds = requests.get(f"{comum.url_api(spark)}/storage/rdd", timeout=30).json()
                info = "; ".join(f"{r['name'][:40]}: {r['numCachedPartitions']}/{r['numPartitions']} partições em cache, "
                                 f"{r['memoryUsed'] / 2**20:.0f} MB na memória, {r['diskUsed'] / 2**20:.0f} MB em disco" for r in rdds)
            except Exception as e:  # pragma: no cover
                info = f"(sem informação de armazenamento: {e})"
            registrar(Experimento="E7", Tecnologia="pyspark_cluster", consulta="estado do cache", observacao=info)
            spark.catalog.uncacheTable("fato_obito")
        log("E7", modo, "ok")


def exp_broadcast() -> None:
    spark = sessao_cluster(3)
    spark.read.parquet(f"{SILVER}/obitos").createOrReplaceTempView("obitos")
    spark.read.parquet(f"{SILVER}/municipios").createOrReplaceTempView("municipios")
    base = """SELECT /*+ {dica}(m) */ m.regiao, COUNT(*) AS obitos FROM obitos o
              JOIN municipios m ON m.cod_municipio = substring(o.cod_mun_residencia, 1, 6) GROUP BY m.regiao"""
    for nome, dica, esperado in [("broadcast hash join", "BROADCAST", "BroadcastHashJoin"),
                                 ("sort-merge join", "MERGE", "SortMergeJoin")]:
        sql = base.format(dica=dica)
        plano = spark.sql(sql)._jdf.queryExecution().executedPlan().toString()
        for rep in range(REPETICOES):
            rodar_spark("E8", spark, nome, lambda: spark.sql(sql).collect(), rep, Formato="parquet (Silver)", Fração_dados=1.0,
                        consulta=f"óbitos por região: join com municípios ({nome})",
                        observacao=obs_rep(rep, f"plano com {esperado}: {'sim' if esperado in plano else 'NÃO'}"))
        log("E8", nome, "ok")


# ---------------------------------------------------------------------------
# E9 a E12: Spark SQL, Supabase e MongoDB Atlas
# ---------------------------------------------------------------------------
def conexoes():
    pg = servico.conectar_supabase(leitura=True, autocommit=True)
    pg.execute("SET search_path TO dw")
    cli, db = servico.conectar_mongo(leitura=True)
    return pg, cli, db


def latencia_pg(pg) -> float:
    t0 = time.perf_counter()
    pg.execute("SELECT 1").fetchone()
    return 1000 * (time.perf_counter() - t0)


def latencia_mongo(cli) -> float:
    t0 = time.perf_counter()
    cli.admin.command("ping")
    return 1000 * (time.perf_counter() - t0)


def tempo_servidor_mongo(explicacao: dict):
    """Tempo no servidor de um pipeline: executionTimeMillis (plano todo no motor de consulta) ou a maior
    estimativa acumulada entre os estágios."""
    if "executionStats" in explicacao:
        return explicacao["executionStats"].get("executionTimeMillis")
    tempos = []
    for st in explicacao.get("stages", []):
        if "$cursor" in st:
            tempos.append(st["$cursor"].get("executionStats", {}).get("executionTimeMillis", 0))
        if "executionTimeMillisEstimate" in st:
            tempos.append(st["executionTimeMillisEstimate"])
    return max(tempos) if tempos else None


def exp_latencia() -> None:
    pg, cli, db = conexoes()
    for rep in range(11):
        ms = latencia_pg(pg)
        registrar(Experimento="E9", Tecnologia="supabase", Formato="postgres", Repetição=rep, Tempo_s=round(ms / 1000, 5),
                  latencia_rede_ms=round(ms, 2), consulta="SELECT 1", configuracao="Supabase Free, pooler de sessão, us-west-2",
                  observacao=obs_rep(rep))
        ms = latencia_mongo(cli)
        registrar(Experimento="E9", Tecnologia="mongodb_atlas", Formato="documento", Repetição=rep, Tempo_s=round(ms / 1000, 5),
                  latencia_rede_ms=round(ms, 2), consulta="ping", configuracao="Atlas M0, sa-east-1", observacao=obs_rep(rep))
    pg.close()
    cli.close()
    for rep in range(REPETICOES):         # abrir conexão (TLS e autenticação), sem reaproveitar
        t0 = time.perf_counter()
        c = servico.conectar_supabase(leitura=True)
        c.execute("SELECT 1").fetchone()
        dt = time.perf_counter() - t0
        c.close()
        registrar(Experimento="E9", Tecnologia="supabase", Formato="postgres", Repetição=rep, Tempo_s=round(dt, 4),
                  consulta="abrir conexão e SELECT 1", observacao=obs_rep(rep))
        t0 = time.perf_counter()
        c, _ = servico.conectar_mongo(leitura=True)
        c.admin.command("ping")
        dt = time.perf_counter() - t0
        c.close()
        registrar(Experimento="E9", Tecnologia="mongodb_atlas", Formato="documento", Repetição=rep, Tempo_s=round(dt, 4),
                  consulta="abrir conexão e ping", observacao=obs_rep(rep))
    log("E9 ok")


def rodar_tres(exp, num, titulo, sql_spark, sql_pg, mongo, spark, pg, cli, db, fracao):
    """A mesma consulta nas três tecnologias, 6 vezes cada; confere que os resultados são iguais."""
    res = {}
    rotulo = f"{num} | {titulo}"
    for rep in range(REPETICOES):
        r, _, _ = rodar_spark(exp, spark, num, lambda: spark.sql(sql_spark).toPandas(), rep, Formato="parquet (Gold)",
                              Fração_dados=fracao, consulta=rotulo, observacao=obs_rep(rep))
        if rep == 0:
            res["spark"] = r
    for rep in range(REPETICOES):
        lat = latencia_pg(pg)
        t0 = time.perf_counter()
        with pg.cursor() as cur:
            cur.execute(sql_pg)
            linhas = cur.fetchall()
            colunas = [d.name for d in cur.description]
        dt = time.perf_counter() - t0
        plano = pg.execute("EXPLAIN (ANALYZE, FORMAT JSON) " + sql_pg).fetchone()[0][0]
        registrar(Experimento=exp, Tecnologia="supabase", Formato="postgres", Fração_dados=fracao, Repetição=rep,
                  Tempo_s=round(dt, 4), consulta=rotulo, linhas_resultado=len(linhas), latencia_rede_ms=round(lat, 2),
                  tempo_servidor_ms=round(plano["Execution Time"], 2), configuracao="Supabase Free, us-west-2, usuário de leitura",
                  observacao=obs_rep(rep))
        if rep == 0:
            import pandas as pd
            res["pg"] = pd.DataFrame(linhas, columns=colunas)
    colecao, pipeline, colunas_m = mongo
    for rep in range(REPETICOES):
        lat = latencia_mongo(cli)
        t0 = time.perf_counter()
        docs = list(db[colecao].aggregate(pipeline, allowDiskUse=True))
        dt = time.perf_counter() - t0
        explicacao = db.command("explain", {"aggregate": colecao, "pipeline": pipeline, "cursor": {}}, verbosity="executionStats")
        registrar(Experimento=exp, Tecnologia="mongodb_atlas", Formato="documento", Fração_dados=fracao, Repetição=rep,
                  Tempo_s=round(dt, 4), consulta=rotulo, linhas_resultado=len(docs), latencia_rede_ms=round(lat, 2),
                  tempo_servidor_ms=tempo_servidor_mongo(explicacao), configuracao="Atlas M0, sa-east-1, usuário de leitura",
                  observacao=obs_rep(rep))
        if rep == 0:
            import pandas as pd
            res["mongo"] = pd.DataFrame(docs, columns=colunas_m)
    base = cq.normalizar(res["spark"], num)
    iguais = [cq.comparar(base, cq.normalizar(res[k], num), num)["iguais"] for k in ("pg", "mongo")]
    registrar(Experimento=exp, Tecnologia="todas", consulta=f"{num} | conferência",
              observacao="resultados iguais nas três tecnologias" if all(iguais) else f"DIFERENTES (supabase, mongo): {iguais}")
    log(exp, num, "ok; resultados iguais:", all(iguais))


def exp_bancos(exp: str) -> None:
    spark = sessao_cluster(3)
    pg, cli, db = conexoes()
    from mongodb import pipelines
    sql_spark, sql_pg = cq.ler(cq.ARQ_SPARK), cq.ler(cq.ARQ_POSTGRES)
    if exp == "E10":
        gold_visoes(spark)
        for num in ("C1", "C4", "C5", "C6", "C8"):
            rodar_tres(exp, num, sql_spark[num]["titulo"], sql_spark[num]["sql"], sql_pg[num]["sql"],
                       pipelines.CONSULTAS[num], spark, pg, cli, db, "agregadas completas")
    elif exp == "E11":
        gold_visoes(spark, recorte=True)
        for num in cq.NA_FATO:
            rodar_tres(exp, num, sql_spark[num]["titulo"], sql_spark[num]["sql"], sql_pg[num]["sql"],
                       pipelines.CONSULTAS[num], spark, pg, cli, db, "recorte")
    else:
        gold_visoes(spark, recorte=True)
        cp = consultas_painel
        for num in ("P1", "P2", "P3"):
            rodar_tres(exp, num, cp.TITULOS[num], cp.SPARK[num], cp.POSTGRES[num], cp.MONGO[num], spark, pg, cli, db,
                       "recorte" if num == "P1" else "agregadas completas")
    pg.close()
    cli.close()


# ---------------------------------------------------------------------------
def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("experimentos", nargs="*", default=[f"E{i}" for i in range(1, 13)])
    ap.add_argument("--refazer", action="store_true", help="apaga as linhas antigas dos experimentos pedidos")
    ap.add_argument("--reescrever-dados", action="store_true", help="regrava as cópias de E4 (formatos) e E6 (sem partição)")
    a = ap.parse_args()
    if a.refazer:
        comum.apagar_experimentos(a.experimentos)
    servico.carregar_env()
    comum.registrar_hardware()
    contagens = preparar_local()
    inicio = time.perf_counter()
    acoes = {"E1": lambda: exp_volume("E1", "T1", contagens), "E2": lambda: exp_volume("E2", "T2", contagens),
             "E3": lambda: exp_speedup(contagens), "E4": lambda: exp_formatos(a.reescrever_dados), "E5": exp_silver_gold,
             "E6": lambda: exp_particao(a.reescrever_dados), "E7": exp_cache, "E8": exp_broadcast, "E9": exp_latencia,
             "E10": lambda: exp_bancos("E10"), "E11": lambda: exp_bancos("E11"), "E12": lambda: exp_bancos("E12")}
    for e in a.experimentos:
        t0 = time.perf_counter()
        log(f"===== {e} =====")
        acoes[e]()
        log(f"{e} concluído em {time.perf_counter() - t0:.0f} s")
    parar_cluster()
    log(f"Todos concluídos em {time.perf_counter() - inicio:.0f} s")


if __name__ == "__main__":
    main()
