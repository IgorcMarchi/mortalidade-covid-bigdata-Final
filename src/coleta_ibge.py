"""
Coleta das fontes complementares:

1. IBGE - Projeções da População, Revisão 2024 (tabela 2: população por UF,
   sexo e grupo etário quinquenal, 2000-2070). É o DENOMINADOR principal das
   taxas, pois é a única série oficial que cobre 2018-2023 sem lacunas, já
   compatibilizada com o Censo 2022 e desagregada por idade e sexo.
2. IBGE - Estimativas anuais da população (SIDRA, tabela 6579). Coletadas
   para comparação: não existem estimativas para 2022 e 2023 (anos do Censo e
   pós-Censo), e as de 2018-2021 foram calculadas antes do Censo 2022.
3. DATASUS - tabelas auxiliares do SIM (CID10.DBF, CIDCAP10.DBF, TABUF.DBF),
   usadas para decodificar a causa básica do óbito.

Tudo é gravado em Parquet na camada bronze, sem transformação de conteúdo
(apenas a planilha do IBGE é "derretida" do formato largo para o longo).

Uso:  python -m src.coleta_ibge
"""
from __future__ import annotations

import ftplib
import logging
import time
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import requests

from src import config
from src.dbf_reader import ler_dbf

log = logging.getLogger("coleta_ibge")


def configurar_log() -> None:
    if log.handlers:
        return
    log.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
    for h in (logging.FileHandler(config.LOGS / "coleta_ibge.log", encoding="utf-8"),
              logging.StreamHandler()):
        h.setFormatter(fmt)
        log.addHandler(h)


def baixar_http(url: str, destino: Path, tentativas: int = 5) -> Path:
    """Download HTTP com cache local e retentativas."""
    if destino.exists() and destino.stat().st_size > 0:
        log.info("Já existe: %s", destino.name)
        return destino
    for t in range(1, tentativas + 1):
        try:
            r = requests.get(url, timeout=120)
            r.raise_for_status()
            destino.write_bytes(r.content)
            log.info("Baixado: %s (%.1f KB)", destino.name, len(r.content) / 1e3)
            return destino
        except requests.RequestException as erro:
            log.warning("Falha %s (tentativa %d/%d): %s", url, t, tentativas, erro)
            time.sleep(5 * t)
    raise RuntimeError(f"Falha ao baixar {url}")


# ---------------------------------------------------------------------------
# 1. Projeções da população (Revisão 2024)
# ---------------------------------------------------------------------------
def coletar_projecao() -> pd.DataFrame:
    xlsx = baixar_http(config.URL_IBGE_PROJECAO, config.BRONZE_IBGE / "projecoes_2024_tab2.xlsx")
    # A planilha tem 5 linhas de título; a 6ª (índice 5) contém os cabeçalhos
    bruto = pd.read_excel(xlsx, header=5)
    bruto = bruto.rename(columns={
        bruto.columns[0]: "grupo_etario", bruto.columns[1]: "sexo",
        bruto.columns[2]: "cod_local", bruto.columns[3]: "sigla", bruto.columns[4]: "local",
    })
    bruto = bruto.dropna(subset=["grupo_etario", "sexo"])  # remove notas de rodapé
    colunas_ano = [c for c in bruto.columns[5:] if str(c).replace(".0", "").isdigit()]
    longo = bruto.melt(
        id_vars=["grupo_etario", "sexo", "cod_local", "sigla", "local"],
        value_vars=colunas_ano, var_name="ano", value_name="populacao",
    )
    longo["ano"] = longo["ano"].astype(str).str.replace(".0", "", regex=False).astype(int)
    longo["cod_local"] = longo["cod_local"].astype(int)
    longo["populacao"] = pd.to_numeric(longo["populacao"], errors="coerce")
    longo["grupo_etario"] = longo["grupo_etario"].astype(str).str.strip()
    longo["sexo"] = longo["sexo"].astype(str).str.strip()
    destino = config.BRONZE_IBGE / "projecao_populacao_2024.parquet"
    longo.to_parquet(destino, index=False)
    log.info("Projeção IBGE: %d linhas x %d colunas -> %s", *longo.shape, destino.name)
    return longo


# ---------------------------------------------------------------------------
# 2. Estimativas anuais (SIDRA 6579)
# ---------------------------------------------------------------------------
def coletar_estimativas() -> pd.DataFrame:
    destino_json = config.BRONZE_IBGE / "sidra_6579.json"
    baixar_http(config.URL_SIDRA_ESTIMATIVAS, destino_json)
    dados = pd.read_json(destino_json)
    dados = dados.iloc[1:]  # primeira linha da API SIDRA é o dicionário de campos
    df = pd.DataFrame({
        "cod_uf": dados["D1C"].astype(int),
        "uf_nome": dados["D1N"],
        "ano": dados["D3C"].astype(int),
        "populacao_estimada": pd.to_numeric(dados["V"], errors="coerce"),
    })
    destino = config.BRONZE_IBGE / "estimativas_populacao_sidra6579.parquet"
    df.to_parquet(destino, index=False)
    log.info("Estimativas SIDRA 6579: %d linhas, anos %s", len(df), sorted(df["ano"].unique()))
    return df


# ---------------------------------------------------------------------------
# 3. Tabelas auxiliares do SIM (CID-10)
# ---------------------------------------------------------------------------
def coletar_tabelas_sim(arquivos=("CID10.DBF", "CIDCAP10.DBF", "TABUF.DBF")) -> None:
    for nome in arquivos:
        dbf = config.BRONZE_TAB / nome
        if not dbf.exists():
            for t in range(1, 6):
                try:
                    ftp = ftplib.FTP(config.FTP_HOST, timeout=120)
                    ftp.login()
                    ftp.cwd(config.FTP_DIR_TABELAS)
                    with open(dbf, "wb") as f:
                        ftp.retrbinary(f"RETR {nome}", f.write)
                    ftp.quit()
                    break
                except Exception as erro:  # noqa: BLE001
                    log.warning("Falha %s (tentativa %d): %s", nome, t, erro)
                    dbf.unlink(missing_ok=True)
                    time.sleep(5 * t)
        tabela: pa.Table = ler_dbf(dbf)
        destino = dbf.with_suffix(".parquet")
        pq.write_table(tabela, destino)
        log.info("%s: %d linhas x %d colunas", nome, tabela.num_rows, tabela.num_columns)


def coletar_tudo() -> None:
    configurar_log()
    coletar_projecao()
    coletar_estimativas()
    coletar_tabelas_sim()


if __name__ == "__main__":
    coletar_tudo()
