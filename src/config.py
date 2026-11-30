"""
Configurações centrais do projeto: caminhos, recorte temporal, UFs, regiões e URLs.

Módulo reaproveitado da Parte 1 (repositório IgorcMarchi/mortalidade-covid-brasil).
Ajustes da Parte 2: recorte ampliado para 2010 a 2023 e pastas locais só para o
cache de download (as camadas Bronze, Silver e Gold ficam no HDFS).
"""
from pathlib import Path

# ---------------------------------------------------------------------------
# Caminhos (arquitetura medalhão: bronze -> silver -> gold)
# ---------------------------------------------------------------------------
ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
BRONZE = DATA / "bronze"
SILVER = DATA / "silver"
GOLD = DATA / "gold"
LOGS = ROOT / "logs"
REPORTS = ROOT / "reports"
FIGURES = REPORTS / "figures"
TABLES = REPORTS / "tables"

# Cache local de download (a Bronze oficial fica no HDFS, em /datalake/bronze)
BRONZE_DBC = BRONZE / "sim_dbc"          # arquivos .dbc originais do SIM (não versionados)
BRONZE_SIM = BRONZE / "sim"              # usado só pela coleta da Parte 1 (src/coleta_sim.py)
BRONZE_TAB = BRONZE / "tabelas_sim"      # tabelas auxiliares do SIM (CID-10, UF, municípios)
BRONZE_IBGE = BRONZE / "ibge"            # população (projeções) e lista de municípios

for _p in (BRONZE_DBC, BRONZE_TAB, BRONZE_IBGE, LOGS, FIGURES, TABLES):
    _p.mkdir(parents=True, exist_ok=True)

# ---------------------------------------------------------------------------
# Recorte temporal e períodos de análise
# ---------------------------------------------------------------------------
ANOS = list(range(2010, 2024))           # Parte 2: 2010 a 2023 (SIM + SINASC, dados definitivos)
ANOS_PARTE1 = list(range(2018, 2024))    # recorte da Parte 1, usado nas validações

PERIODOS = {
    "Pré-pandemia": range(2010, 2020),   # Parte 2: 2010-2019 (na Parte 1 era 2018-2019)
    "Pandemia": range(2020, 2023),       # 2020-2022
    "Pós-período crítico": range(2023, 2024),  # 2023
}


def periodo_do_ano(ano: int) -> str:
    for nome, anos in PERIODOS.items():
        if ano in anos:
            return nome
    return "Fora do recorte"


# ---------------------------------------------------------------------------
# Unidades da Federação: código IBGE, sigla, nome e região
# ---------------------------------------------------------------------------
UFS = {
    11: ("RO", "Rondônia", "Norte"),
    12: ("AC", "Acre", "Norte"),
    13: ("AM", "Amazonas", "Norte"),
    14: ("RR", "Roraima", "Norte"),
    15: ("PA", "Pará", "Norte"),
    16: ("AP", "Amapá", "Norte"),
    17: ("TO", "Tocantins", "Norte"),
    21: ("MA", "Maranhão", "Nordeste"),
    22: ("PI", "Piauí", "Nordeste"),
    23: ("CE", "Ceará", "Nordeste"),
    24: ("RN", "Rio Grande do Norte", "Nordeste"),
    25: ("PB", "Paraíba", "Nordeste"),
    26: ("PE", "Pernambuco", "Nordeste"),
    27: ("AL", "Alagoas", "Nordeste"),
    28: ("SE", "Sergipe", "Nordeste"),
    29: ("BA", "Bahia", "Nordeste"),
    31: ("MG", "Minas Gerais", "Sudeste"),
    32: ("ES", "Espírito Santo", "Sudeste"),
    33: ("RJ", "Rio de Janeiro", "Sudeste"),
    35: ("SP", "São Paulo", "Sudeste"),
    41: ("PR", "Paraná", "Sul"),
    42: ("SC", "Santa Catarina", "Sul"),
    43: ("RS", "Rio Grande do Sul", "Sul"),
    50: ("MS", "Mato Grosso do Sul", "Centro-Oeste"),
    51: ("MT", "Mato Grosso", "Centro-Oeste"),
    52: ("GO", "Goiás", "Centro-Oeste"),
    53: ("DF", "Distrito Federal", "Centro-Oeste"),
}
SIGLAS_UF = [v[0] for v in UFS.values()]

# ---------------------------------------------------------------------------
# Fontes oficiais
# ---------------------------------------------------------------------------
# SIM - Declarações de óbito por UF de RESIDÊNCIA (pasta DORES), CID-10
FTP_HOST = "ftp.datasus.gov.br"
FTP_DIR_SIM = "/dissemin/publicos/SIM/CID10/DORES"
FTP_DIR_TABELAS = "/dissemin/publicos/SIM/CID10/TABELAS"

# IBGE - Projeções da População, Revisão 2024 (UF x sexo x grupo quinquenal, 2000-2070)
URL_IBGE_PROJECAO = (
    "https://ftp.ibge.gov.br/Projecao_da_Populacao/Projecao_da_Populacao_2024/"
    "projecoes_2024_tab2_grupo_quinquenal.xlsx"
)
# IBGE - Estimativas anuais da população (SIDRA, tabela 6579), usadas para comparação
URL_SIDRA_ESTIMATIVAS = "https://apisidra.ibge.gov.br/values/t/6579/n3/all/v/9324/p/all"

# ---------------------------------------------------------------------------
# Faixas etárias (compatíveis com os grupos quinquenais do IBGE)
# ---------------------------------------------------------------------------
FAIXAS_ETARIAS = [
    (0, 4, "00-04"), (5, 9, "05-09"), (10, 14, "10-14"), (15, 19, "15-19"),
    (20, 24, "20-24"), (25, 29, "25-29"), (30, 34, "30-34"), (35, 39, "35-39"),
    (40, 44, "40-44"), (45, 49, "45-49"), (50, 54, "50-54"), (55, 59, "55-59"),
    (60, 64, "60-64"), (65, 69, "65-69"), (70, 74, "70-74"), (75, 79, "75-79"),
    (80, 84, "80-84"), (85, 89, "85-89"), (90, 200, "90+"),
]
# Agrupamento mais largo, usado nas análises/gráficos
FAIXAS_AMPLAS = {
    "00-04": "0-19", "05-09": "0-19", "10-14": "0-19", "15-19": "0-19",
    "20-24": "20-39", "25-29": "20-39", "30-34": "20-39", "35-39": "20-39",
    "40-44": "40-59", "45-49": "40-59", "50-54": "40-59", "55-59": "40-59",
    "60-64": "60-69", "65-69": "60-69",
    "70-74": "70-79", "75-79": "70-79",
    "80-84": "80+", "85-89": "80+", "90+": "80+",
}

# Códigos CID-10 considerados COVID-19 como causa básica (a partir de 2020).
# Na prática o SIM usa B342 na causa básica; U071 aparece só nas linhas da DO
# (ver notebook 02_eda e docs/decisoes_limpeza.md).
CID_COVID = ("B342", "U071", "U072", "U109")
