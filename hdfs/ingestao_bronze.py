"""
Ingestão da camada Bronze no HDFS (Parte 2, Etapa 1).

Adapta a coleta da Parte 1 (src/coleta_sim.py) em três pontos:
  1. Dois sistemas do DATASUS com o mesmo formato (um .dbc por UF e ano):
     SIM (declarações de óbito, pasta DORES) e SINASC (declarações de nascido vivo, pasta DNRES).
  2. Recorte ampliado para 2010 a 2023, para passar de 50 milhões de linhas.
  3. Destino no HDFS, organizado por ano:
        /datalake/bronze/<sistema>/ano=AAAA/<ARQUIVO>.parquet       (DBC convertido, colunas como texto)
        /datalake/bronze/<sistema>/_originais/ano=AAAA/<ARQUIVO>.dbc (arquivo original, intocado)
     O Spark ignora pastas que começam com "_", então ler /datalake/bronze/sim traz só os Parquet.

A Bronze nunca é alterada: cada Parquet guarda os valores exatamente como estão no DBF
(texto, sem interpretação) e ganha apenas quatro colunas de rastreabilidade:
ARQUIVO_ORIGEM, UF_ARQUIVO, ANO_ARQUIVO e DATA_INGESTAO.

Comandos:
    python hdfs/ingestao_bronze.py baixar     # só baixa os .dbc para o cache local (Windows ou contêiner)
    python hdfs/ingestao_bronze.py enviar     # converte e grava no HDFS (dentro do contêiner, com o cluster no ar)
    python hdfs/ingestao_bronze.py tudo       # baixar + enviar
Opções: --sistemas sim sinasc  --anos 2010 2011  --ufs SP RJ  --workers 4  --forcar
"""
from __future__ import annotations

import argparse
import csv
import json
import logging
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

from src import config  # noqa: E402
from src.coleta_sim import baixar_arquivo, listar_remoto  # noqa: E402
from src.dbf_reader import ler_dbf  # noqa: E402

# ---------------------------------------------------------------------------
# Recorte e fontes da Parte 2
# ---------------------------------------------------------------------------
ANOS_PARTE2 = list(range(2010, 2024))

SISTEMAS = {
    "sim": {
        "descricao": "SIM: declarações de óbito por UF de residência (CID-10)",
        "ftp_dir": "/dissemin/publicos/SIM/CID10/DORES",
        "prefixo": "DO",
        "cache": config.BRONZE / "sim_dbc",
    },
    "sinasc": {
        "descricao": "SINASC: declarações de nascido vivo por UF de residência",
        "ftp_dir": "/dissemin/publicos/SINASC/1996_/Dados/DNRES",
        "prefixo": "DN",
        "cache": config.BRONZE / "sinasc_dbc",
    },
}

# Tabelas de apoio (arquivos únicos, sem partição por ano)
FTP_DIR_TABELAS = "/dissemin/publicos/SIM/CID10/TABELAS"
TABELAS_FTP = ["CID10.DBF", "CIDCAP10.DBF", "TABUF.DBF", "CADMUN.DBF"]
URL_MUNICIPIOS_IBGE = "https://servicodados.ibge.gov.br/api/v1/localidades/municipios"

HDFS_BRONZE = "/datalake/bronze"
MANIFESTO = ROOT / "hdfs" / "manifesto_ingestao.csv"
CAMPOS_MANIFESTO = [
    "sistema", "arquivo", "uf", "ano", "url", "bytes_dbc", "bytes_parquet", "linhas", "colunas",
    "caminho_hdfs", "data_ingestao", "status", "segundos",
]

log = logging.getLogger("ingestao_bronze")


def configurar_log() -> None:
    raiz = logging.getLogger()
    if getattr(raiz, "_ingestao_configurado", False):
        return
    raiz._ingestao_configurado = True
    config.LOGS.mkdir(parents=True, exist_ok=True)
    fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
    raiz.setLevel(logging.INFO)
    for h in (logging.FileHandler(config.LOGS / "ingestao_bronze.log", encoding="utf-8"),
              logging.StreamHandler()):
        h.setFormatter(fmt)
        raiz.addHandler(h)


# ---------------------------------------------------------------------------
# 1. Download para o cache local
# ---------------------------------------------------------------------------
def nome_arquivo(sistema: str, uf: str, ano: int) -> str:
    return f"{SISTEMAS[sistema]['prefixo']}{uf}{ano}.dbc"


def arquivos_no_hdfs(caminho: str) -> set[str]:
    """Nomes (sem extensão, em maiúsculas) dos arquivos sob um caminho do HDFS.

    Devolve vazio se o HDFS não estiver acessível (por exemplo, rodando no Windows, fora do contêiner).
    """
    try:
        from pyarrow import fs

        hdfs = conectar_hdfs()
        seletor = fs.FileSelector(caminho, recursive=True, allow_not_found=True)
        return {Path(i.path).stem.upper() for i in hdfs.get_file_info(seletor) if i.type == fs.FileType.File}
    except Exception:  # noqa: BLE001
        return set()


def baixar(sistemas, anos, ufs, workers: int = 4) -> None:
    configurar_log()
    for sistema in sistemas:
        cfg = SISTEMAS[sistema]
        cfg["cache"].mkdir(parents=True, exist_ok=True)
        no_hdfs = arquivos_no_hdfs(f"{HDFS_BRONZE}/{sistema}")
        locais = {nome_arquivo(sistema, uf, ano) for ano in anos for uf in ufs}
        # Não baixa de novo o que já está no cache local ou já foi gravado na Bronze do HDFS
        pendentes = {n for n in locais
                     if not (cfg["cache"] / n).exists() and Path(n).stem.upper() not in no_hdfs}
        if not pendentes:
            log.info("%s: os %d arquivos já estão no cache local ou na Bronze do HDFS, nada a baixar",
                     sistema.upper(), len(locais))
            continue
        log.info("Listando %s%s", config.FTP_HOST, cfg["ftp_dir"])
        try:
            remoto = listar_remoto(cfg["ftp_dir"])
        except Exception as erro:  # noqa: BLE001
            log.error("FTP indisponível (%s); seguindo só com o cache local", erro)
            continue
        tarefas = []
        for ano in anos:
            for uf in ufs:
                if nome_arquivo(sistema, uf, ano) not in pendentes:
                    continue
                chave = nome_arquivo(sistema, uf, ano).upper()
                if chave not in remoto:
                    log.error("%s não está no FTP", chave)
                    continue
                nome_real, tamanho = remoto[chave]
                tarefas.append((nome_real, tamanho, cfg["cache"] / nome_arquivo(sistema, uf, ano)))
        total_mb = sum(t[1] for t in tarefas) / 1e6
        log.info("%s: %d arquivos, %.0f MB no FTP", sistema.upper(), len(tarefas), total_mb)
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futuros = {pool.submit(baixar_arquivo, cfg["ftp_dir"], n, d, t): n for n, t, d in tarefas}
            feitos = 0
            for futuro in as_completed(futuros):
                feitos += 1
                try:
                    status, tentativas = futuro.result()
                    if status != "ja_existia" or feitos % 50 == 0:
                        log.info("[%s %d/%d] %s: %s (%d tentativa(s))", sistema, feitos, len(tarefas),
                                 futuros[futuro], status, tentativas)
                except Exception as erro:  # noqa: BLE001
                    log.error("Falha definitiva em %s: %s", futuros[futuro], erro)
    baixar_tabelas()


def baixar_tabelas() -> None:
    """Tabelas do SIM (CID-10, capítulos, UF, municípios), Projeção da População do IBGE e municípios do IBGE."""
    if "MUNICIPIOS_IBGE" in arquivos_no_hdfs(f"{HDFS_BRONZE}/ibge"):
        log.info("Tabelas de apoio e IBGE já estão na Bronze do HDFS, nada a baixar")
        return
    if not all((config.BRONZE_TAB / n).exists() for n in TABELAS_FTP):
        remoto = listar_remoto(FTP_DIR_TABELAS)
        for nome in TABELAS_FTP:
            nome_real, tamanho = remoto[nome.upper()]
            baixar_arquivo(FTP_DIR_TABELAS, nome_real, config.BRONZE_TAB / nome, tamanho)
    destino = config.BRONZE_IBGE / "municipios_ibge.json"
    if not destino.exists():
        with urllib.request.urlopen(URL_MUNICIPIOS_IBGE, timeout=120) as resp:
            destino.write_bytes(resp.read())
    if not (config.BRONZE_IBGE / "projecao_populacao_2024.parquet").exists():
        from src.coleta_ibge import coletar_projecao  # coleta da Parte 1: planilha do IBGE em formato longo

        coletar_projecao()
    log.info("Tabelas de apoio prontas: %s, Projeção 2024 do IBGE e municipios_ibge.json", ", ".join(TABELAS_FTP))


# ---------------------------------------------------------------------------
# 2. Conversão e gravação no HDFS
# ---------------------------------------------------------------------------
def replicacao_configurada() -> int:
    """Lê dfs.replication do hdfs-site.xml do cluster."""
    import xml.etree.ElementTree as ET

    arquivo = Path(os.environ.get("HADOOP_CONF_DIR", "/opt/hadoop/etc/hadoop")) / "hdfs-site.xml"
    for p in ET.parse(arquivo).getroot().iter("property"):
        if p.findtext("name") == "dfs.replication":
            return int(p.findtext("value"))
    return 3


def conectar_hdfs():
    """Abre o HDFS pelo libhdfs (vem com o Hadoop do contêiner) usando o fs.defaultFS do core-site.xml.

    O pyarrow grava com 3 réplicas por padrão, ignorando o dfs.replication do cluster; por isso o
    fator é lido do hdfs-site.xml e passado explicitamente (com 2 DataNodes, 3 réplicas nunca se completam).
    """
    from pyarrow import fs

    if "CLASSPATH" not in os.environ or "hadoop" not in os.environ["CLASSPATH"]:
        os.environ["CLASSPATH"] = subprocess.check_output(
            ["hadoop", "classpath", "--glob"], text=True).strip()
    os.environ.setdefault("ARROW_LIBHDFS_DIR", str(Path(os.environ["HADOOP_HOME"]) / "lib" / "native"))
    return fs.HadoopFileSystem("default", replication=replicacao_configurada())


def dbc_para_tabela(dbc: Path, uf: str, ano: int, ingestao: datetime) -> tuple[pa.Table, int]:
    import datasus_dbc

    with tempfile.TemporaryDirectory() as tmp:
        # Copia o .dbc para o disco local antes de descompactar: o descompactador faz muitas
        # leituras pequenas, que ficam muito lentas sobre a pasta compartilhada Windows/contêiner.
        copia = Path(tmp) / dbc.name
        shutil.copyfile(dbc, copia)
        dbf = Path(tmp) / (dbc.stem + ".dbf")
        datasus_dbc.decompress(str(copia), str(dbf))
        tabela = ler_dbf(dbf)
    n, colunas_originais = tabela.num_rows, tabela.num_columns
    tabela = tabela.append_column("ARQUIVO_ORIGEM", pa.array([dbc.name.upper()] * n))
    tabela = tabela.append_column("UF_ARQUIVO", pa.array([uf] * n))
    tabela = tabela.append_column("ANO_ARQUIVO", pa.array([ano] * n, pa.int16()))
    tabela = tabela.append_column(
        "DATA_INGESTAO", pa.array([ingestao] * n, pa.timestamp("us", tz="UTC")))
    return tabela, colunas_originais


def enviar_arquivo(hdfs, sistema: str, uf: str, ano: int, forcar: bool) -> dict:
    from pyarrow import fs

    cfg = SISTEMAS[sistema]
    nome = nome_arquivo(sistema, uf, ano)
    dbc = cfg["cache"] / nome
    destino_pq = f"{HDFS_BRONZE}/{sistema}/ano={ano}/{Path(nome).stem.upper()}.parquet"
    destino_dbc = f"{HDFS_BRONZE}/{sistema}/_originais/ano={ano}/{nome.upper()}"
    registro = {"sistema": sistema, "arquivo": nome.upper(), "uf": uf, "ano": ano,
                "url": f"ftp://{config.FTP_HOST}{cfg['ftp_dir']}/{nome.upper()}",
                "caminho_hdfs": destino_pq}

    # Já está na Bronze: só registra no manifesto (não depende do cache local)
    info = hdfs.get_file_info(destino_pq)
    if info.type == fs.FileType.File and not forcar:
        meta = pq.read_metadata(destino_pq, filesystem=hdfs)
        tabela_ingestao = pq.read_table(destino_pq, filesystem=hdfs, columns=["DATA_INGESTAO"]).slice(0, 1)
        registro.update(status="ja_existia", linhas=meta.num_rows, colunas=meta.num_columns - 4,
                        bytes_dbc=hdfs.get_file_info(destino_dbc).size, bytes_parquet=info.size, segundos=0.0,
                        data_ingestao=tabela_ingestao.column(0)[0].as_py().isoformat(timespec="seconds"))
        return registro

    if not dbc.exists():
        registro["status"] = "dbc_ausente_no_cache"
        return registro
    registro["bytes_dbc"] = dbc.stat().st_size

    inicio = time.time()
    ingestao = datetime.now(timezone.utc).replace(microsecond=0)
    tabela, n_col = dbc_para_tabela(dbc, uf, ano, ingestao)
    hdfs.create_dir(str(Path(destino_pq).parent.as_posix()), recursive=True)
    hdfs.create_dir(str(Path(destino_dbc).parent.as_posix()), recursive=True)
    pq.write_table(tabela, destino_pq, filesystem=hdfs, compression="zstd")
    fs.copy_files(str(dbc), destino_dbc, source_filesystem=fs.LocalFileSystem(),
                  destination_filesystem=hdfs)
    registro.update(status="enviado", linhas=tabela.num_rows, colunas=n_col,
                    bytes_parquet=hdfs.get_file_info(destino_pq).size,
                    data_ingestao=ingestao.isoformat(timespec="seconds"),
                    segundos=round(time.time() - inicio, 1))
    log.info("%s -> %s | %d linhas x %d colunas | %.1fs", nome.upper(), destino_pq,
             registro["linhas"], n_col, registro["segundos"])
    return registro


def enviar_tabelas(hdfs, forcar: bool = False) -> None:
    """Tabelas de apoio e população: originais + versões convertidas, em pastas próprias da Bronze."""
    from pyarrow import fs

    if not forcar and hdfs.get_file_info(f"{HDFS_BRONZE}/ibge/municipios_ibge.parquet").type == fs.FileType.File:
        log.info("Tabelas de apoio e IBGE já estão no HDFS (use --forcar para regravar)")
        return
    necessarios = [config.BRONZE_TAB / n for n in TABELAS_FTP] + [
        config.BRONZE_IBGE / n for n in ("projecoes_2024_tab2.xlsx", "projecao_populacao_2024.parquet",
                                         "municipios_ibge.json")]
    faltando = [p.name for p in necessarios if not p.exists()]
    if faltando:
        log.warning("Tabelas de apoio não enviadas (faltam %s): rode o comando baixar antes", faltando)
        return
    ingestao = datetime.now(timezone.utc).replace(microsecond=0)
    local = fs.LocalFileSystem()
    # Tabelas do SIM: DBF original + Parquet convertido (texto)
    hdfs.create_dir(f"{HDFS_BRONZE}/tabelas_sim/_originais", recursive=True)
    for nome in TABELAS_FTP:
        dbf = config.BRONZE_TAB / nome
        fs.copy_files(str(dbf), f"{HDFS_BRONZE}/tabelas_sim/_originais/{nome}",
                      source_filesystem=local, destination_filesystem=hdfs)
        tabela = ler_dbf(dbf)
        n = tabela.num_rows
        tabela = tabela.append_column("ARQUIVO_ORIGEM", pa.array([nome] * n))
        tabela = tabela.append_column("DATA_INGESTAO", pa.array([ingestao] * n, pa.timestamp("us", tz="UTC")))
        pq.write_table(tabela, f"{HDFS_BRONZE}/tabelas_sim/{Path(nome).stem.lower()}.parquet",
                       filesystem=hdfs, compression="zstd")
    # IBGE: planilha original da Projeção 2024, a versão longa gerada na Parte 1 e a lista de municípios
    hdfs.create_dir(f"{HDFS_BRONZE}/ibge/_originais", recursive=True)
    for nome in ("projecoes_2024_tab2.xlsx", "municipios_ibge.json"):
        fs.copy_files(str(config.BRONZE_IBGE / nome), f"{HDFS_BRONZE}/ibge/_originais/{nome}",
                      source_filesystem=local, destination_filesystem=hdfs)
    proj = pq.read_table(config.BRONZE_IBGE / "projecao_populacao_2024.parquet")
    n = proj.num_rows
    proj = proj.append_column("ARQUIVO_ORIGEM", pa.array(["projecoes_2024_tab2.xlsx"] * n))
    proj = proj.append_column("DATA_INGESTAO", pa.array([ingestao] * n, pa.timestamp("us", tz="UTC")))
    pq.write_table(proj, f"{HDFS_BRONZE}/ibge/projecao_populacao_2024.parquet", filesystem=hdfs,
                   compression="zstd")
    municipios = json.loads((config.BRONZE_IBGE / "municipios_ibge.json").read_text(encoding="utf-8"))
    linhas = []
    for m in municipios:
        micro = m.get("microrregiao") or {}
        meso = micro.get("mesorregiao") or {}
        uf = meso.get("UF") or (m.get("regiao-imediata") or {}).get("regiao-intermediaria", {}).get("UF") or {}
        linhas.append({"id": str(m["id"]), "nome": m["nome"], "microrregiao": micro.get("nome"),
                       "mesorregiao": meso.get("nome"), "uf_id": str(uf.get("id", "")),
                       "uf_sigla": uf.get("sigla"), "regiao": (uf.get("regiao") or {}).get("nome")})
    tab = pa.Table.from_pylist(linhas)
    n = tab.num_rows
    tab = tab.append_column("ARQUIVO_ORIGEM", pa.array(["municipios_ibge.json"] * n))
    tab = tab.append_column("DATA_INGESTAO", pa.array([ingestao] * n, pa.timestamp("us", tz="UTC")))
    pq.write_table(tab, f"{HDFS_BRONZE}/ibge/municipios_ibge.parquet", filesystem=hdfs, compression="zstd")
    log.info("Tabelas de apoio e IBGE gravadas em %s/tabelas_sim e %s/ibge", HDFS_BRONZE, HDFS_BRONZE)


def enviar(sistemas, anos, ufs, workers: int = 2, forcar: bool = False) -> list[dict]:
    configurar_log()
    hdfs = conectar_hdfs()
    tarefas = [(s, uf, ano) for s in sistemas for ano in anos for uf in ufs]
    registros = []
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futuros = {pool.submit(enviar_arquivo, hdfs, s, uf, ano, forcar): (s, uf, ano)
                   for s, uf, ano in tarefas}
        for futuro in as_completed(futuros):
            s, uf, ano = futuros[futuro]
            try:
                registros.append(futuro.result())
            except Exception as erro:  # noqa: BLE001
                log.error("Erro em %s %s %s: %s", s, uf, ano, erro)
                registros.append({"sistema": s, "arquivo": nome_arquivo(s, uf, ano).upper(), "uf": uf,
                                  "ano": ano, "status": f"erro: {erro}"})
    enviar_tabelas(hdfs, forcar)

    # Manifesto: junta com o existente (chave sistema + arquivo) para permitir execuções parciais
    antigos = {}
    if MANIFESTO.exists():
        with open(MANIFESTO, encoding="utf-8") as f:
            antigos = {(r["sistema"], r["arquivo"]): r for r in csv.DictReader(f)}
    for r in registros:
        antigos[(r["sistema"], r["arquivo"])] = r
    finais = sorted(antigos.values(), key=lambda r: (r["sistema"], int(r["ano"]), r["uf"]))
    with open(MANIFESTO, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=CAMPOS_MANIFESTO, extrasaction="ignore")
        w.writeheader()
        w.writerows(finais)

    ok = [r for r in finais if r.get("status") in ("enviado", "ja_existia")]
    for s in sistemas:
        linhas = sum(int(r["linhas"]) for r in ok if r["sistema"] == s)
        log.info("%s: %d arquivos no HDFS, %d linhas", s.upper(), sum(r["sistema"] == s for r in ok), linhas)
    log.info("TOTAL: %d linhas na Bronze (SIM + SINASC)", sum(int(r["linhas"]) for r in ok))
    return finais


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Ingestão da Bronze (SIM + SINASC) no HDFS")
    p.add_argument("comando", choices=["baixar", "enviar", "tudo"])
    p.add_argument("--sistemas", nargs="*", default=list(SISTEMAS), choices=list(SISTEMAS))
    p.add_argument("--anos", nargs="*", type=int, default=ANOS_PARTE2)
    p.add_argument("--ufs", nargs="*", default=config.SIGLAS_UF)
    p.add_argument("--workers", type=int, default=None)
    p.add_argument("--forcar", action="store_true", help="regrava no HDFS arquivos que já existem")
    a = p.parse_args()
    ufs = [u.upper() for u in a.ufs]
    if a.comando in ("baixar", "tudo"):
        baixar(a.sistemas, a.anos, ufs, a.workers or 4)
    if a.comando in ("enviar", "tudo"):
        enviar(a.sistemas, a.anos, ufs, a.workers or 2, a.forcar)
