"""
Schemas explícitos (StructType) da camada Bronze.

Cada arquivo da Bronze guarda as colunas do DBF exatamente como vieram, todas como texto. O leiaute
muda ao longo dos anos (o SIM vai de 59 colunas em 2010 a 88 a partir de 2014; o SINASC de 55 a 61),
e alguns anos gravam "contador" em minúsculas. Os schemas abaixo são a união das colunas de todos
os 756 arquivos (levantada a partir dos rodapés dos Parquet) e são passados ao leitor do Spark
com spark.read.schema(...), sem inferência automática:

- colunas ausentes num arquivo viram nulo (mesmo efeito do union_by_name da Parte 1);
- como o Spark resolve nomes sem diferenciar maiúsculas de minúsculas, "contador" e "CONTADOR"
  caem na mesma coluna;
- nenhum código perde zeros à esquerda (CODMUNRES, IDADE, CAUSABAS continuam texto).
"""
from pyspark.sql.types import IntegerType, ShortType, StringType, StructField, StructType, TimestampType

COLUNAS_SIM = [
    "CONTADOR", "ORIGEM", "TIPOBITO", "DTOBITO", "HORAOBITO", "NATURAL", "DTNASC", "IDADE", "SEXO",
    "RACACOR", "ESTCIV", "ESC", "OCUP", "CODMUNRES", "CODBAIRES", "LOCOCOR", "CODESTAB", "CODMUNOCOR",
    "CODBAIOCOR", "IDADEMAE", "ESCMAE", "OCUPMAE", "QTDFILVIVO", "QTDFILMORT", "GRAVIDEZ", "GESTACAO",
    "PARTO", "OBITOPARTO", "PESO", "NUMERODN", "OBITOGRAV", "OBITOPUERP", "ASSISTMED", "EXAME",
    "CIRURGIA", "NECROPSIA", "LINHAA", "LINHAB", "LINHAC", "LINHAD", "LINHAII", "CAUSABAS",
    "DTATESTADO", "CIRCOBITO", "ACIDTRAB", "FONTE", "TPPOS", "DTINVESTIG", "CAUSABAS_O", "DTCADASTRO",
    "ATESTANTE", "FONTEINV", "DTRECEBIM", "UFINFORM", "CB_PRE", "MORTEPARTO", "DTCADINF", "TPOBITOCOR",
    "DTCADINV", "COMUNSVOIM", "DTRECORIG", "DTRECORIGA", "CAUSAMAT", "ESC2010", "ESCMAE2010",
    "STDOEPIDEM", "STDONOVA", "CODMUNCART", "CODCART", "NUMREGCART", "DTREGCART", "SERIESCFAL",
    "ESCMAEAGR1", "ESCFALAGR1", "SERIESCMAE", "SEMAGESTAC", "TPMORTEOCO", "EXPDIFDATA", "DIFDATA",
    "DTCONINV", "DTCONCASO", "NUDIASOBIN", "CODMUNNATU", "ESTABDESCR", "CRM", "NUMEROLOTE",
    "STCODIFICA", "CODIFICADO", "VERSAOSIST", "VERSAOSCB", "ATESTADO", "NUDIASOBCO", "FONTES",
    "TPRESGINFO", "TPNIVELINV", "NUDIASINF", "FONTESINF", "ALTCAUSA",
]

COLUNAS_SINASC = [
    "CONTADOR", "ORIGEM", "CODCART", "NUMREGCART", "DTREGCART", "CODESTAB", "CODMUNNASC", "LOCNASC",
    "IDADEMAE", "ESTCIVMAE", "ESCMAE", "CODOCUPMAE", "QTDFILVIVO", "QTDFILMORT", "CODMUNRES",
    "CODPAISRES", "GESTACAO", "GRAVIDEZ", "PARTO", "CONSULTAS", "DTNASC", "HORANASC", "SEXO", "APGAR1",
    "APGAR5", "RACACOR", "PESO", "IDANOMAL", "DTCADASTRO", "CODANOMAL", "NUMEROLOTE", "VERSAOSIST",
    "DTRECEBIM", "DIFDATA", "DTRECORIG", "NATURALMAE", "CODMUNNATU", "SERIESCMAE", "DTNASCMAE",
    "RACACORMAE", "QTDGESTANT", "QTDPARTNOR", "QTDPARTCES", "IDADEPAI", "DTULTMENST", "SEMAGESTAC",
    "TPMETESTIM", "CONSPRENAT", "MESPRENAT", "TPAPRESENT", "STTRABPART", "STCESPARTO", "TPROBSON",
    "STDNEPIDEM", "STDNNOVA", "RACACOR_RN", "RACACORN", "ESCMAE2010", "CODMUNCART", "CODUFNATU",
    "TPNASCASSI", "ESCMAEAGR1", "DTRECORIGA", "TPFUNCRESP", "TPDOCRESP", "DTDECLARAC", "PARIDADE",
    "KOTELCHUCK",
]

# Colunas de rastreabilidade acrescentadas na ingestão + coluna de partição (pasta ano=AAAA)
CAMPOS_META = [
    StructField("ARQUIVO_ORIGEM", StringType()),
    StructField("UF_ARQUIVO", StringType()),
    StructField("ANO_ARQUIVO", ShortType()),
    StructField("DATA_INGESTAO", TimestampType()),
    StructField("ano", IntegerType()),
]
COLUNAS_META = [c.name for c in CAMPOS_META]


def _esquema(colunas):
    return StructType([StructField(c, StringType(), nullable=True) for c in colunas] + CAMPOS_META)


ESQUEMA_SIM = _esquema(COLUNAS_SIM)
ESQUEMA_SINASC = _esquema(COLUNAS_SINASC)
ESQUEMAS = {"sim": ESQUEMA_SIM, "sinasc": ESQUEMA_SINASC}
COLUNAS = {"sim": COLUNAS_SIM, "sinasc": COLUNAS_SINASC}
