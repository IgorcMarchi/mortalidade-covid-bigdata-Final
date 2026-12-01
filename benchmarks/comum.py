"""
Infraestrutura comum dos testes de desempenho (Parte 2, Etapa 5).

- Resultados: uma linha por execução em benchmarks/resultados.csv, com as colunas do enunciado
  (Experimento, Tecnologia, Formato, Fração_dados, Executores, Repetição, Tempo_s) e as recomendadas.
- Protocolo: 6 execuções por configuração; a repetição 0 é a execução fria (aquecimento, analisada à
  parte) e as repetições 1 a 5 entram na mediana e no desvio-padrão.
- Processos locais: cada execução de pandas, DuckDB, Polars e Spark local roda num processo novo (sem
  cache entre execuções), vigiado: memória do processo e dos filhos amostrada a cada 50 ms; acima do
  limite (6 GB) o processo é interrompido e o resultado é "falha_memoria"; acima de 30 min, "falha_tempo".
- Spark no cluster: métricas de tarefas, shuffle, entrada e CPU pela API REST da Spark UI.
"""
from __future__ import annotations

import csv
import json
import os
import platform
import subprocess
import sys
import threading
import time
from datetime import datetime
from pathlib import Path

import psutil

RAIZ = Path(__file__).resolve().parents[1]
RESULTADOS = Path(os.environ.get("BENCH_RESULTADOS", RAIZ / "benchmarks" / "resultados.csv"))
HARDWARE = RAIZ / "benchmarks" / "hardware.json"
REPETICOES = int(os.environ.get("BENCH_REPETICOES", "6"))   # 0 = fria (aquecimento) + 5 medidas
LIMITE_MEMORIA_MB = 6 * 1024      # vigia das ferramentas de nó único
LIMITE_TEMPO_S = 30 * 60          # tempo-limite do enunciado
NUCLEOS = 6                       # o mesmo total de núcleos dos 3 executores do cluster (3 x 2)
DADOS_LOCAIS = Path("/tmp/bench")  # cópia local da Silver para as ferramentas de nó único

COLUNAS = ["Experimento", "Tecnologia", "Formato", "Fração_dados", "Executores", "Repetição", "Tempo_s",
           "consulta", "memoria_mb", "shuffle_mb", "linhas_resultado", "latencia_rede_ms", "tempo_servidor_ms",
           "observacao", "linhas_processadas", "cpu_s", "tarefas", "entrada_mb", "tamanho_mb", "configuracao",
           "assinatura", "data_hora"]


def registrar(**campos) -> dict:
    """Acrescenta uma linha ao resultados.csv (cria o arquivo com o cabeçalho na primeira vez)."""
    linha = {c: campos.get(c, "") for c in COLUNAS}
    linha["data_hora"] = datetime.now().isoformat(timespec="seconds")
    novo = not RESULTADOS.exists()
    RESULTADOS.parent.mkdir(exist_ok=True)
    with open(RESULTADOS, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=COLUNAS)
        if novo:
            w.writeheader()
        w.writerow({k: ("" if v is None else v) for k, v in linha.items()})
    return linha


def apagar_experimentos(experimentos: list[str]) -> None:
    """Remove do resultados.csv as linhas dos experimentos que vão ser refeitos."""
    if not RESULTADOS.exists():
        return
    with open(RESULTADOS, encoding="utf-8") as f:
        linhas = [l for l in csv.DictReader(f) if l["Experimento"] not in experimentos]
    with open(RESULTADOS, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=COLUNAS)
        w.writeheader()
        w.writerows(linhas)


def registrar_hardware(extra: dict | None = None) -> dict:
    """Configuração de hardware e software dos testes (benchmarks/hardware.json)."""
    import pyspark
    info = {
        "data": datetime.now().isoformat(timespec="seconds"),
        "maquina": "Intel Core i7-12700 (12 núcleos, 20 threads), 16 GB de RAM, Windows 11 com WSL2",
        "wsl": "12 GB de memória, 16 processadores, 8 GB de swap (.wslconfig)",
        "nucleos_visiveis_no_conteiner": os.cpu_count(),
        "memoria_total_gb_no_conteiner": round(psutil.virtual_memory().total / 2**30, 1),
        "sistema": platform.platform(),
        "python": platform.python_version(),
        "versoes": {"pyspark": pyspark.__version__, **_versoes()},
        "cluster": "YARN com 2 NodeManagers (3,5 GB e 6 núcleos cada), HDFS com replicação 2; Spark 3.5.9, Hadoop 3.4.2, Java 11",
        "spark_cluster_padrao": "3 executores x (2 núcleos, 1 GB), driver de 2 GB no contêiner jupyter (modo cliente)",
        "spark_local": f"local[{NUCLEOS}], driver de 4 GB, lendo a cópia local da Silver",
        "nucleos_ferramentas_locais": f"{NUCLEOS} (DuckDB, Polars, Arrow e Spark local); pandas é de um núcleo",
        "limite_memoria_local_mb": LIMITE_MEMORIA_MB,
        "limite_tempo_s": LIMITE_TEMPO_S,
        "regioes": {"supabase": os.environ.get("SUPABASE_REGIAO", "us-west-2"), "mongodb": os.environ.get("MONGODB_REGIAO", "sa-east-1")},
        "cache_do_sistema": "o cache de páginas do sistema operacional não pode ser limpo dentro do Docker sem modo privilegiado; "
                            "por isso a primeira execução (fria) é analisada à parte e as 5 seguintes são medidas com os arquivos em cache",
        **(extra or {}),
    }
    HARDWARE.write_text(json.dumps(info, indent=2, ensure_ascii=False), encoding="utf-8")
    return info


def _versoes() -> dict:
    v = {}
    for nome in ("pandas", "duckdb", "polars", "pyarrow", "psycopg", "pymongo"):
        try:
            v[nome] = __import__(nome).__version__
        except Exception:  # pragma: no cover
            v[nome] = "?"
    return v


# ---------------------------------------------------------------------------
# Execução vigiada de um processo local
# ---------------------------------------------------------------------------
def rodar_vigiado(argumentos: list[str], env: dict | None = None) -> dict:
    """Roda `python benchmarks/processo_local.py ...` e devolve o JSON que ele imprime, mais a memória máxima
    (processo e filhos, por exemplo a JVM do Spark local) e o tempo de CPU. Interrompe acima dos limites."""
    ambiente = {**os.environ, **(env or {})}
    proc = subprocess.Popen([sys.executable, str(RAIZ / "benchmarks" / "processo_local.py"), *argumentos],
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=ambiente, cwd=str(RAIZ))
    p = psutil.Process(proc.pid)
    pico = {"rss": 0, "cpu": 0.0, "motivo": None}
    t0 = time.perf_counter()

    def vigiar():
        while proc.poll() is None:
            try:
                arvore = [p] + p.children(recursive=True)
                rss, cpu = 0, 0.0
                for q in arvore:
                    try:
                        rss += q.memory_info().rss
                        ct = q.cpu_times()
                        cpu += ct.user + ct.system
                    except psutil.Error:
                        pass
                pico["rss"] = max(pico["rss"], rss)
                pico["cpu"] = max(pico["cpu"], cpu)
                if rss > LIMITE_MEMORIA_MB * 2**20:
                    pico["motivo"] = "falha_memoria"
                elif time.perf_counter() - t0 > LIMITE_TEMPO_S:
                    pico["motivo"] = "falha_tempo"
                if pico["motivo"]:
                    for q in reversed(arvore):
                        try:
                            q.kill()
                        except psutil.Error:
                            pass
                    return
            except psutil.Error:
                return
            time.sleep(0.05)

    vigia = threading.Thread(target=vigiar, daemon=True)
    vigia.start()
    saida, erro = proc.communicate()
    vigia.join(timeout=2)
    resultado = {"memoria_mb": round(pico["rss"] / 2**20, 1), "cpu_s": round(pico["cpu"], 2)}
    if pico["motivo"]:
        resultado["falha"] = pico["motivo"]
    elif proc.returncode != 0:
        ultima = (erro.strip().splitlines() or ["?"])[-1]
        resultado["falha"] = "falha_memoria" if "MemoryError" in erro or "OutOfMemory" in erro else "falha_erro"
        resultado["erro"] = ultima[:200]
    else:
        resultado.update(json.loads(saida.strip().splitlines()[-1]))
    return resultado


# ---------------------------------------------------------------------------
# Métricas do Spark (API REST da Spark UI)
# ---------------------------------------------------------------------------
def url_api(spark) -> str:
    app = spark.sparkContext.applicationId
    if spark.sparkContext.master.startswith("yarn"):
        return f"http://resourcemanager:8088/proxy/{app}/api/v1/applications/{app}"
    return f"{spark.sparkContext.uiWebUrl}/api/v1/applications/{app}"


def metricas_spark(spark, grupo: str) -> dict:
    """Soma, nos jobs do grupo, tarefas, entrada, shuffle (escrita) e CPU dos executores; e a duração dos jobs."""
    import requests
    api = url_api(spark)
    for _ in range(20):        # a UI demora um pouco para registrar os jobs que acabaram de terminar
        jobs = [j for j in requests.get(f"{api}/jobs", timeout=30).json() if j.get("jobGroup") == grupo]
        if jobs and all(j["status"] != "RUNNING" for j in jobs):
            break
        time.sleep(0.25)
    estagios = {s for j in jobs for s in j["stageIds"]}
    tarefas = entrada = shuffle = cpu_ns = 0
    for s in requests.get(f"{api}/stages", timeout=30).json():
        if s["stageId"] in estagios and s["status"] == "COMPLETE":
            tarefas += s["numCompleteTasks"]
            entrada += s["inputBytes"]
            shuffle += s["shuffleWriteBytes"]
            cpu_ns += s.get("executorCpuTime", 0)

    def dur(j):
        if "completionTime" not in j:
            return 0.0
        f = lambda t: datetime.strptime(t.replace("GMT", ""), "%Y-%m-%dT%H:%M:%S.%f")  # noqa: E731
        return (f(j["completionTime"]) - f(j["submissionTime"])).total_seconds()
    return {"tarefas": tarefas, "entrada_mb": round(entrada / 2**20, 2), "shuffle_mb": round(shuffle / 2**20, 2),
            "cpu_s": round(cpu_ns / 1e9, 2), "tempo_jobs_s": round(sum(dur(j) for j in jobs), 3), "jobs": len(jobs)}


def medir_spark(spark, grupo: str, funcao):
    """Executa funcao() (que dispara uma ação) num grupo de jobs próprio e devolve (resultado, tempo, métricas)."""
    sc = spark.sparkContext
    sc.setJobGroup(grupo, grupo)
    t0 = time.perf_counter()
    resultado = funcao()
    dt = time.perf_counter() - t0
    sc.setLocalProperty("spark.jobGroup.id", None)
    sc.setLocalProperty("spark.job.description", None)
    return resultado, dt, metricas_spark(spark, grupo)
