"""
Coleta automatizada do SIM (Sistema de Informações sobre Mortalidade) - DATASUS.

Fluxo para cada par (UF, ano):
  1. Lista o diretório FTP oficial e localiza DO{UF}{ANO}.dbc (o servidor mistura
     extensões .dbc/.DBC, por isso a busca ignora maiúsculas/minúsculas).
  2. Se o .dbc local já existir com o mesmo tamanho do remoto, não baixa de novo.
  3. Baixa com até N tentativas e espera crescente (backoff) em caso de erro.
  4. Descompacta DBC -> DBF (biblioteca datasus-dbc, algoritmo PKWare "blast").
  5. Lê o DBF (leitor vetorizado em src/dbf_reader.py) e grava Parquet (zstd)
     em data/bronze/sim/ano=AAAA/DO{UF}{AAAA}.parquet, com todas as colunas
     como texto (camada bronze = dado bruto, sem interpretação).
  6. Registra no manifesto: arquivo, linhas, colunas, tamanhos e status.

Uso (linha de comando):
    python -m src.coleta_sim                 # todos os anos e UFs do config
    python -m src.coleta_sim --anos 2020 2021 --ufs SP RJ
"""
from __future__ import annotations

import argparse
import csv
import ftplib
import logging
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path

import datasus_dbc
import pyarrow as pa
import pyarrow.parquet as pq

from src import config
from src.dbf_reader import ler_dbf

MANIFESTO = config.BRONZE / "manifesto_coleta_sim.csv"
CAMPOS_MANIFESTO = [
    "arquivo", "uf", "ano", "url", "bytes_dbc", "bytes_parquet", "linhas", "colunas",
    "status", "tentativas", "segundos", "registrado_em",
]

log = logging.getLogger("coleta_sim")


def configurar_log() -> None:
    if log.handlers:
        return
    log.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
    for h in (logging.FileHandler(config.LOGS / "coleta_sim.log", encoding="utf-8"),
              logging.StreamHandler()):
        h.setFormatter(fmt)
        log.addHandler(h)


# ---------------------------------------------------------------------------
# FTP
# ---------------------------------------------------------------------------
def conectar_ftp(timeout: int = 120) -> ftplib.FTP:
    ftp = ftplib.FTP(config.FTP_HOST, timeout=timeout)
    ftp.login()  # acesso anônimo
    return ftp


def listar_remoto(diretorio: str) -> dict[str, tuple[str, int]]:
    """Mapa {nome_em_maiusculas: (nome_real, tamanho_bytes)} do diretório FTP."""
    ftp = conectar_ftp()
    try:
        ftp.cwd(diretorio)
        linhas: list[str] = []
        ftp.retrlines("LIST", linhas.append)
    finally:
        ftp.quit()
    mapa = {}
    for linha in linhas:
        partes = linha.split()
        # Formato IIS/DOS: "01-24-25  02:11PM   28228660 DOBR1996.dbc"
        if len(partes) >= 4 and partes[2].isdigit():
            mapa[partes[3].upper()] = (partes[3], int(partes[2]))
    return mapa


def baixar_arquivo(diretorio: str, nome_remoto: str, destino: Path, tamanho_remoto: int,
                   tentativas: int = 5) -> tuple[str, int]:
    """Baixa um arquivo com retentativas. Retorna (status, tentativas_usadas)."""
    if destino.exists() and destino.stat().st_size == tamanho_remoto:
        return "ja_existia", 0

    temporario = destino.with_suffix(destino.suffix + ".part")
    for tentativa in range(1, tentativas + 1):
        try:
            ftp = conectar_ftp()
            try:
                ftp.cwd(diretorio)
                with open(temporario, "wb") as f:
                    ftp.retrbinary(f"RETR {nome_remoto}", f.write, blocksize=1 << 16)
            finally:
                try:
                    ftp.quit()
                except Exception:
                    ftp.close()
            if temporario.stat().st_size != tamanho_remoto:
                raise IOError(
                    f"tamanho divergente ({temporario.stat().st_size} != {tamanho_remoto})"
                )
            temporario.replace(destino)
            return "baixado", tentativa
        except Exception as erro:  # noqa: BLE001 - qualquer falha de rede leva a nova tentativa
            espera = 5 * tentativa
            log.warning("Falha em %s (tentativa %d/%d): %s. Nova tentativa em %ds",
                        nome_remoto, tentativa, tentativas, erro, espera)
            time.sleep(espera)
    temporario.unlink(missing_ok=True)
    raise RuntimeError(f"Não foi possível baixar {nome_remoto} após {tentativas} tentativas")


# ---------------------------------------------------------------------------
# Conversão DBC -> DBF -> Parquet
# ---------------------------------------------------------------------------
def dbc_para_parquet(dbc: Path, parquet: Path, uf: str, ano: int) -> tuple[int, int]:
    """Converte um .dbc em Parquet e devolve (linhas, colunas originais)."""
    with tempfile.TemporaryDirectory() as tmp:
        dbf = Path(tmp) / (dbc.stem + ".dbf")
        datasus_dbc.decompress(str(dbc), str(dbf))
        tabela = ler_dbf(dbf)
    n_linhas, n_colunas = tabela.num_rows, tabela.num_columns
    # Metadados de rastreabilidade (de qual arquivo veio cada linha)
    tabela = tabela.append_column("ARQUIVO_ORIGEM", pa.array([dbc.name] * n_linhas))
    tabela = tabela.append_column("UF_ARQUIVO", pa.array([uf] * n_linhas))
    tabela = tabela.append_column("ANO_ARQUIVO", pa.array([ano] * n_linhas, pa.int16()))
    parquet.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(tabela, parquet, compression="zstd")
    return n_linhas, n_colunas


def processar(uf: str, ano: int, remoto: dict, forcar: bool = False) -> dict:
    nome_padrao = f"DO{uf}{ano}.DBC"
    inicio = time.time()
    registro = {"arquivo": nome_padrao, "uf": uf, "ano": ano, "status": "", "tentativas": 0}
    if nome_padrao not in remoto:
        registro["status"] = "nao_encontrado_no_ftp"
        log.error("%s não está disponível no FTP", nome_padrao)
        return registro

    nome_real, tamanho = remoto[nome_padrao]
    registro["arquivo"] = nome_real
    registro["url"] = f"ftp://{config.FTP_HOST}{config.FTP_DIR_SIM}/{nome_real}"
    dbc = config.BRONZE_DBC / f"DO{uf}{ano}.dbc"
    parquet = config.BRONZE_SIM / f"ano={ano}" / f"DO{uf}{ano}.parquet"

    status, tentativas = baixar_arquivo(config.FTP_DIR_SIM, nome_real, dbc, tamanho)
    registro.update(status=status, tentativas=tentativas, bytes_dbc=dbc.stat().st_size)

    if parquet.exists() and not forcar and status == "ja_existia":
        meta = pq.read_metadata(parquet)
        linhas, colunas = meta.num_rows, meta.num_columns - 3
    else:
        linhas, colunas = dbc_para_parquet(dbc, parquet, uf, ano)
    registro.update(
        linhas=linhas, colunas=colunas, bytes_parquet=parquet.stat().st_size,
        segundos=round(time.time() - inicio, 1),
        registrado_em=datetime.now().isoformat(timespec="seconds"),
    )
    log.info("%s | %s | %d linhas x %d colunas | dbc=%.1f MB parquet=%.1f MB",
             nome_real, status, linhas, colunas, registro["bytes_dbc"] / 1e6,
             registro["bytes_parquet"] / 1e6)
    return registro


def coletar(anos=None, ufs=None, workers: int = 4, forcar: bool = False) -> list[dict]:
    """Coleta todos os pares (UF, ano) e grava o manifesto. Retorna os registros."""
    configurar_log()
    anos = anos or config.ANOS
    ufs = ufs or config.SIGLAS_UF
    log.info("Listando %s%s", config.FTP_HOST, config.FTP_DIR_SIM)
    remoto = listar_remoto(config.FTP_DIR_SIM)

    tarefas = [(uf, ano) for ano in anos for uf in ufs]
    registros = []
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futuros = {pool.submit(processar, uf, ano, remoto, forcar): (uf, ano) for uf, ano in tarefas}
        for futuro in as_completed(futuros):
            uf, ano = futuros[futuro]
            try:
                registros.append(futuro.result())
            except Exception as erro:  # noqa: BLE001
                log.error("Erro em %s/%s: %s", uf, ano, erro)
                registros.append({"arquivo": f"DO{uf}{ano}.dbc", "uf": uf, "ano": ano,
                                  "status": f"erro: {erro}"})

    registros.sort(key=lambda r: (r["ano"], r["uf"]))
    with open(MANIFESTO, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=CAMPOS_MANIFESTO, extrasaction="ignore")
        w.writeheader()
        w.writerows(registros)

    ok = [r for r in registros if "linhas" in r]
    log.info("Resumo: %d/%d arquivos OK | %d linhas | dbc=%.1f MB | parquet=%.1f MB",
             len(ok), len(tarefas), sum(r["linhas"] for r in ok),
             sum(r["bytes_dbc"] for r in ok) / 1e6, sum(r["bytes_parquet"] for r in ok) / 1e6)
    return registros


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Coleta do SIM/DATASUS por UF e ano")
    parser.add_argument("--anos", nargs="*", type=int)
    parser.add_argument("--ufs", nargs="*")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--forcar", action="store_true", help="reconverte Parquet existentes")
    a = parser.parse_args()
    coletar(a.anos, [u.upper() for u in a.ufs] if a.ufs else None, a.workers, a.forcar)
