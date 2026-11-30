"""
Camada Silver (Parte 2, Etapa 2): Bronze -> Silver no HDFS, em PySpark.

Tabelas gravadas em /datalake/silver:
  obitos/ano=AAAA       um registro por óbito (SIM), regras do log de limpeza da Parte 1 (DataFrame API)
  nascimentos/ano=AAAA  um registro por nascido vivo (SINASC), regras novas aprovadas (Spark SQL)
  populacao             Projeção da População do IBGE (Revisão 2024), UF x sexo x faixa, 2010 a 2023
  municipios            municípios do DATASUS (CADMUN, códigos de 6 dígitos) completados com o IBGE

Partição: por ano, com os registros ordenados por UF dentro de cada arquivo (estatísticas min/max
do Parquet permitem pular blocos em filtros por UF). Cada decisão vai para logs/silver_log.csv,
no mesmo formato do log da Parte 1, com uma coluna extra restrita a 2018-2023 para comparação.

Uso:  spark-submit spark/silver.py            (ou importar e chamar executar(spark) num notebook)
"""
from __future__ import annotations

import csv
import sys
import time
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import pandas as pd  # noqa: E402
from pyspark import StorageLevel  # noqa: E402
from pyspark.sql import DataFrame, SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from spark.comum import BRONZE, SILVER, iniciar_spark  # noqa: E402
from spark.esquemas import COLUNAS, ESQUEMAS  # noqa: E402
from src import config  # noqa: E402

LOG_CSV = config.LOGS / "silver_log.csv"
ANO_INICIO_COVID = 2020
IDADE_MAX_PLAUSIVEL = 115
P1_INI, P1_FIM = min(config.ANOS_PARTE1), max(config.ANOS_PARTE1)   # 2018-2023

# ---------------------------------------------------------------------------
# Dicionários (SIM: os mesmos da Parte 1; SINASC: dicionário de dados do SINASC)
# ---------------------------------------------------------------------------
MAP_SEXO = {"1": "Masculino", "M": "Masculino", "2": "Feminino", "F": "Feminino"}
MAP_RACACOR = {"1": "Branca", "2": "Preta", "3": "Amarela", "4": "Parda", "5": "Indígena"}
MAP_ESTCIV = {"1": "Solteiro", "2": "Casado", "3": "Viúvo", "4": "Separado/divorciado", "5": "União estável"}
MAP_ESC2010 = {"0": "Sem escolaridade", "1": "Fundamental I", "2": "Fundamental II",
               "3": "Médio", "4": "Superior incompleto", "5": "Superior completo"}
MAP_ESC_ANOS = {"1": "Nenhuma", "2": "1 a 3 anos", "3": "4 a 7 anos", "4": "8 a 11 anos", "5": "12 anos ou mais"}
MAP_LOCOCOR = {"1": "Hospital", "2": "Outro estab. de saúde", "3": "Domicílio",
               "4": "Via pública", "5": "Outros", "6": "Aldeia indígena"}
MAP_CIRCOBITO = {"1": "Acidente", "2": "Suicídio", "3": "Homicídio", "4": "Outros"}
MAP_SIM_NAO = {"1": "Sim", "2": "Não"}

MAP_GESTACAO = {"1": "Menos de 22 semanas", "2": "22 a 27 semanas", "3": "28 a 31 semanas",
                "4": "32 a 36 semanas", "5": "37 a 41 semanas", "6": "42 semanas ou mais"}
MAP_PARTO = {"1": "Vaginal", "2": "Cesáreo"}
MAP_CONSULTAS = {"1": "Nenhuma", "2": "1 a 3", "3": "4 a 6", "4": "7 ou mais"}
MAP_LOCNASC = {"1": "Hospital", "2": "Outro estab. de saúde", "3": "Domicílio", "4": "Outros",
               "5": "Aldeia indígena"}
MAP_GRAVIDEZ = {"1": "Única", "2": "Dupla", "3": "Tripla ou mais"}
MAP_ESTCIVMAE = {"1": "Solteira", "2": "Casada", "3": "Viúva", "4": "Separada/divorciada", "5": "União estável"}

# SIM: colunas administrativas ignoradas nas duplicatas de conteúdo (as mesmas da Parte 1)
COLS_ADMIN_SIM = {
    "CONTADOR", "NUMEROLOTE", "DTCADASTRO", "DTRECEBIM", "DTRECORIGA", "VERSAOSIST",
    "VERSAOSCB", "ORIGEM", "STCODIFICA", "CODIFICADO", "DTCADINV", "DTCONINV", "DTCADINF",
    "DTCONCASO", "DTINVESTIG",
}
# SINASC: identificador, lote, versão do sistema, datas de cadastro/recebimento/declaração e cartório
COLS_ADMIN_SINASC = {
    "CONTADOR", "ORIGEM", "NUMEROLOTE", "VERSAOSIST", "DTCADASTRO", "DTRECEBIM", "DTRECORIG",
    "DTRECORIGA", "DIFDATA", "DTDECLARAC", "STDNEPIDEM", "STDNNOVA", "CODCART", "NUMREGCART",
    "DTREGCART", "CODMUNCART",
}
# Colunas do SIM usadas na Silver (as da Parte 1 + ESC, anos de estudo, que existe em todos os anos)
COLS_USADAS_SIM = [
    "CONTADOR", "TIPOBITO", "DTOBITO", "HORAOBITO", "DTNASC", "IDADE", "SEXO", "RACACOR", "ESTCIV",
    "ESC2010", "ESC", "OCUP", "CODMUNRES", "CODMUNOCOR", "LOCOCOR", "CODESTAB", "CAUSABAS", "LINHAA",
    "LINHAB", "LINHAC", "LINHAD", "LINHAII", "CIRCOBITO", "ASSISTMED", "NECROPSIA",
]
COLS_USADAS_SINASC = [
    "DTNASC", "HORANASC", "SEXO", "RACACOR", "PESO", "GESTACAO", "SEMAGESTAC", "PARTO", "CONSULTAS",
    "LOCNASC", "GRAVIDEZ", "IDANOMAL", "APGAR1", "APGAR5", "IDADEMAE", "ESCMAE", "ESTCIVMAE",
    "RACACORMAE", "CODMUNRES", "CODMUNNASC", "CODESTAB",
]
META = ["ARQUIVO_ORIGEM", "UF_ARQUIVO", "ANO_ARQUIVO"]


# ---------------------------------------------------------------------------
# Log de decisões
# ---------------------------------------------------------------------------
class LogSilver:
    """Acumula as decisões de limpeza (mesmo formato do log da Parte 1) e grava em CSV."""

    def __init__(self):
        self.linhas: list[dict] = []

    def registrar(self, base, passo, decisao, justificativa, afetados=None, afetados_p1=None,
                  antes=None, depois=None):
        self.linhas.append({
            "base": base, "ordem": len(self.linhas) + 1, "passo": passo, "decisao": decisao,
            "justificativa": justificativa, "registros_afetados": afetados,
            "afetados_2018_2023": afetados_p1, "linhas_antes": antes, "linhas_depois": depois,
            "registrado_em": datetime.now().isoformat(timespec="seconds"),
        })
        extra = "" if afetados_p1 is None else f" | 2018-2023: {afetados_p1}"
        print(f"[{base} {len(self.linhas):02d}] {passo}: afetados={afetados}{extra}")

    def salvar(self, caminho: Path = LOG_CSV) -> pd.DataFrame:
        caminho.parent.mkdir(parents=True, exist_ok=True)
        with open(caminho, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=list(self.linhas[0].keys()))
            w.writeheader()
            w.writerows(self.linhas)
        return pd.DataFrame(self.linhas)


# ---------------------------------------------------------------------------
# Utilidades
# ---------------------------------------------------------------------------
# Destino e filtro de anos (o modo de teste grava em outro caminho e lê só alguns anos)
RAIZ = SILVER
ANOS_FILTRO: list[int] | None = None


def ler_bronze(spark: SparkSession, sistema: str) -> DataFrame:
    """Lê a Bronze com o schema explícito (sem inferência)."""
    df = spark.read.schema(ESQUEMAS[sistema]).parquet(f"{BRONZE}/{sistema}")
    return df.filter(F.col("ano").isin(ANOS_FILTRO)) if ANOS_FILTRO else df


def texto_da_linha(colunas):
    """Concatena as colunas com separador e marcador de nulo: duas linhas só geram o mesmo texto se
    forem idênticas coluna a coluna (as funções de hash do Spark ignoram nulos, por isso o marcador)."""
    return F.concat_ws("\u0001", *[F.coalesce(F.col(c), F.lit("\u0000")) for c in colunas])


def decodificar(coluna: str, mapa: dict, padrao: str = "Ignorado"):
    """CASE coluna WHEN código THEN rótulo ... ELSE 'Ignorado' (DataFrame API)."""
    pares = F.create_map(*[F.lit(x) for kv in mapa.items() for x in kv])
    return F.coalesce(pares[F.col(coluna)], F.lit(padrao))


def case_sql(coluna: str, mapa: dict, padrao: str = "Ignorado") -> str:
    """O mesmo CASE, em texto, para as consultas Spark SQL."""
    whens = " ".join(f"WHEN '{k}' THEN '{v}'" for k, v in mapa.items())
    return f"CASE {coluna} {whens} ELSE '{padrao}' END"


def periodo_col(ano_col):
    expr = None
    for nome, anos in config.PERIODOS.items():
        cond = ano_col.between(min(anos), max(anos))
        expr = F.when(cond, nome) if expr is None else expr.when(cond, nome)
    return expr.otherwise("Fora do recorte")


def periodo_sql(ano: str) -> str:
    whens = " ".join(f"WHEN {ano} BETWEEN {min(a)} AND {max(a)} THEN '{n}'" for n, a in config.PERIODOS.items())
    return f"CASE {whens} ELSE 'Fora do recorte' END"


def contar(df: DataFrame, condicoes: dict, ano_col: str = "ANO_ARQUIVO") -> dict:
    """Conta várias condições numa única passada: total e restrito a 2018-2023."""
    p1 = F.col(ano_col).between(P1_INI, P1_FIM)
    exprs = []
    for nome, cond in condicoes.items():
        c = F.coalesce(cond, F.lit(False))
        exprs += [F.sum(c.cast("long")).alias(nome), F.sum((c & p1).cast("long")).alias(f"{nome}__p1")]
    linha = df.agg(*exprs).collect()[0].asDict()
    return {k: (int(linha[k] or 0), int(linha[f"{k}__p1"] or 0)) for k in condicoes}


def referencias(spark: SparkSession):
    ufs = spark.createDataFrame(
        [(cod, s, n, r) for cod, (s, n, r) in config.UFS.items()],
        "cod_uf int, uf string, uf_nome string, regiao string")
    cid = (spark.read.parquet(f"{BRONZE}/tabelas_sim/cid10.parquet")
           .select(F.col("CID10").alias("cid"),
                   F.trim(F.regexp_replace("DESCR", r"^[A-Z]\d{2}(\.\d)?\s+", "")).alias("descricao")))
    cap = (spark.read.parquet(f"{BRONZE}/tabelas_sim/cidcap10.parquet")
           .select(F.trim("DESCRICAO").alias("capitulo"),
                   F.split("CAUSAS", "-")[0].alias("ini"), F.split("CAUSAS", "-")[1].alias("fim")))
    return ufs, cid, cap


def faixa_etaria_col(idade):
    expr = F.when(idade.isNull(), "Ignorada")
    for ini, fim, rot in config.FAIXAS_ETARIAS:
        expr = expr.when(idade.between(ini, fim), rot)
    return expr.otherwise("Ignorada")


def faixa_ampla_col(faixa):
    expr = None
    for fq, fa in config.FAIXAS_AMPLAS.items():
        expr = F.when(faixa == fq, fa) if expr is None else expr.when(faixa == fq, fa)
    return expr.otherwise("Ignorada")


def grupo_causa_col():
    c = F.col("causa_basica")
    return (F.when(F.col("covid_causa_basica"), "COVID-19")
            .when(c.between("I00", "I99Z"), "Aparelho circulatório")
            .when(c.between("C00", "D48Z"), "Neoplasias")
            .when(c.between("J00", "J99Z"), "Aparelho respiratório")
            .when(c.between("V01", "Y98Z"), "Causas externas")
            .when(c.between("E00", "E90Z"), "Endócrinas e metabólicas")
            .when(c.between("R00", "R99Z"), "Mal definidas")
            .when(c.isNull(), "Não informada")
            .otherwise("Demais causas"))


ROW_GROUP_BYTES = 16 * 1024 * 1024


def gravar_particionado(df: DataFrame, destino: str, ordem: list[str]) -> None:
    """Uma tarefa por ano (repartition) e registros ordenados por UF dentro do arquivo.

    Row groups de 16 MB (o padrão é 128 MB): cada arquivo anual fica com vários row groups, cada um
    cobrindo poucas UFs; as estatísticas mínimo/máximo de cada row group permitem ao leitor pular os que
    não contêm a UF filtrada. Com um único row group por arquivo, o filtro por UF não pularia nada.

    A ordenação começa por "ano": ao gravar com partitionBy("ano"), o Spark exige que os dados estejam
    ordenados pela coluna de partição; se a ordenação pedida não começar por ela, ele acrescenta uma
    ordenação só por "ano" e desfaz a ordem por UF.
    """
    (df.repartition("ano").sortWithinPartitions("ano", *ordem)
       .write.mode("overwrite").option("parquet.block.size", ROW_GROUP_BYTES)
       .partitionBy("ano").parquet(destino))


# ---------------------------------------------------------------------------
# Tabelas de apoio: municípios e população
# ---------------------------------------------------------------------------
def silver_municipios(spark: SparkSession, log: LogSilver) -> DataFrame:
    spark.sparkContext.setJobDescription("silver_municipios")
    cad = spark.read.parquet(f"{BRONZE}/tabelas_sim/cadmun.parquet")
    ibge = spark.read.parquet(f"{BRONZE}/ibge/municipios_ibge.parquet")
    ufs, _, _ = referencias(spark)
    # União das duas fontes (full outer join pelo código de 6 dígitos): a CADMUN traz os códigos de
    # 'município ignorado', extintos e transferidos; o IBGE traz os municípios criados depois da última
    # atualização da CADMUN publicada no FTP (ex.: Balneário Rincão, Pescaria Brava e Pinto Bandeira, de 2013)
    ibge6 = ibge.withColumn("_cod6", F.substring("id", 1, 6))
    chave = F.coalesce(F.col("c.MUNCOD"), F.col("i._cod6"))
    cod_uf = F.coalesce(F.col("c.UFCOD").cast("int"), F.col("i.uf_id").cast("int"))
    m = (cad.alias("c")
         .join(ibge6.alias("i"), F.col("i._cod6") == F.col("c.MUNCOD"), "full_outer")
         .withColumn("_cod_uf", cod_uf)
         .join(F.broadcast(ufs).alias("u"), F.col("u.cod_uf") == F.col("_cod_uf"), "left")
         .select(
             chave.alias("cod_municipio"),
             F.coalesce(F.col("i.id"), F.col("c.MUNCODDV")).alias("cod_municipio_ibge"),
             # Nome com acentos vem do IBGE; para códigos que o IBGE não tem (ignorado, extinto,
             # transferido) usa-se o nome sem acentos do DATASUS (o DBF usa outra página de código)
             F.coalesce(F.col("i.nome"), F.initcap(F.col("c.MUNNOMEX"))).alias("nome_municipio"),
             F.coalesce(F.col("c.SITUACAO"), F.lit("ATIVO")).alias("situacao"),
             F.when(F.col("c.MUNCOD").isNotNull() & F.col("i.id").isNotNull(), "CADMUN e IBGE")
              .when(F.col("c.MUNCOD").isNotNull(), "só CADMUN").otherwise("só IBGE").alias("fonte"),
             F.col("u.cod_uf"), F.col("u.uf"), F.col("u.uf_nome"), F.col("u.regiao"),
             F.col("i.microrregiao"), F.col("i.mesorregiao"),
             (F.col("c.CAPITAL") == "S").alias("capital"),
             (F.col("c.AMAZONIA") == "S").alias("amazonia_legal"),
             (F.col("c.FRONTEIRA") == "S").alias("faixa_fronteira"),
             F.col("c.LATITUDE").cast("double").alias("latitude"),
             F.col("c.LONGITUDE").cast("double").alias("longitude"),
             F.col("c.AREA").cast("double").alias("area_km2"),
         ))
    m.coalesce(1).write.mode("overwrite").parquet(f"{RAIZ}/municipios")
    m = spark.read.parquet(f"{RAIZ}/municipios")
    n = m.count()
    por_fonte = {r["fonte"]: r["count"] for r in m.groupBy("fonte").count().collect()}
    log.registrar("municipios", "Municípios",
                  "União (full outer join pelo código de 6 dígitos) da CADMUN.DBF do DATASUS com a lista de "
                  f"municípios do IBGE: {por_fonte}",
                  "O DATASUS usa 6 dígitos (sem o dígito verificador) e mantém códigos de 'município ignorado' por "
                  "UF, extintos e transferidos, que o IBGE não tem (ficam com o nome do DATASUS). A CADMUN do FTP "
                  "é anterior a 2013 e não tem os municípios criados naquele ano, que vêm do IBGE.",
                  por_fonte.get("só IBGE", 0), None, n, n)
    return m


def silver_populacao(spark: SparkSession, log: LogSilver) -> DataFrame:
    spark.sparkContext.setJobDescription("silver_populacao")
    proj = spark.read.parquet(f"{BRONZE}/ibge/projecao_populacao_2024.parquet")
    pop = (proj.filter(F.col("ano").between(min(config.ANOS), max(config.ANOS))
                       & F.col("sigla").isin(config.SIGLAS_UF))
           .select(F.col("ano").cast("smallint").alias("ano"), F.col("sigla").alias("uf"),
                   decodificar("sexo", {"Ambos": "Ambos", "Homens": "Masculino", "Mulheres": "Feminino"}).alias("sexo"),
                   F.col("grupo_etario").alias("faixa_etaria"), F.col("populacao").cast("long").alias("populacao")))
    pop.coalesce(1).write.mode("overwrite").parquet(f"{RAIZ}/populacao")
    pop = spark.read.parquet(f"{RAIZ}/populacao")
    n = pop.count()
    log.registrar("populacao", "População (denominador)",
                  f"Projeção da População IBGE Revisão 2024 (UF x sexo x grupo quinquenal), {min(config.ANOS)} a "
                  f"{max(config.ANOS)}",
                  "Mesma decisão da Parte 1: série única, coerente com o Censo 2022 e desagregada por idade e "
                  "sexo, necessária para taxas específicas e padronizadas.", None, None, n, n)
    return pop


# ---------------------------------------------------------------------------
# SIM -> silver/obitos (DataFrame API)
# ---------------------------------------------------------------------------
def silver_obitos(spark: SparkSession, log: LogSilver, municipios: DataFrame) -> dict:
    sc = spark.sparkContext
    ufs, cid, cap = referencias(spark)
    bronze = ler_bronze(spark, "sim")
    originais = COLUNAS["sim"]

    sc.setJobDescription("silver_obitos: contagem da Bronze")
    total = bronze.count()
    total_p1 = bronze.filter(F.col("ANO_ARQUIVO").between(P1_INI, P1_FIM)).count()
    log.registrar("obitos", "Leitura",
                  f"Bronze lida com schema explícito: {total} registros, {len(originais)} colunas (união de todos os anos)",
                  "O leiaute do SIM varia entre anos (59 colunas em 2010, 88 desde 2014); o schema explícito é a "
                  "união das colunas, e as ausentes num ano viram nulo.", total, total_p1, total, total)

    sc.setJobDescription("silver_obitos: óbitos fetais")
    fetais = contar(bronze, {"f": F.col("TIPOBITO") == "1"})["f"]
    log.registrar("obitos", "Óbitos fetais", "Excluir registros com TIPOBITO = 1",
                  "O estudo trata de mortalidade geral (óbitos não fetais). Óbitos fetais são divulgados em "
                  "arquivos próprios (DOFET) e não entram nas taxas por habitante.",
                  fetais[0], fetais[1], total, total - fetais[0])

    # Duplicatas: hashes sobre TODAS as colunas originais (exatas) e sem as administrativas (conteúdo)
    conteudo = [c for c in originais if c not in COLS_ADMIN_SIM]
    texto_exato, texto_conteudo = texto_da_linha(originais), texto_da_linha(conteudo)
    base = (bronze.filter(~F.col("TIPOBITO").eqNullSafe("1"))
            .select(*COLS_USADAS_SIM, *META,
                    F.xxhash64(texto_exato).alias("_he1"), F.hash(texto_exato).alias("_he2"),
                    F.xxhash64(texto_conteudo).alias("_hc1"), F.hash(texto_conteudo).alias("_hc2")))
    # Funções de janela: ordem dentro do grupo de cópias exatas e tamanho dos grupos
    w_exato = Window.partitionBy("_he1", "_he2").orderBy("ARQUIVO_ORIGEM")
    w_conteudo = Window.partitionBy("_hc1", "_hc2")
    chave_parcial = ["DTOBITO", "HORAOBITO", "DTNASC", "SEXO", "CODMUNRES", "CAUSABAS", "CODESTAB", "IDADE"]
    w_parcial = Window.partitionBy(*chave_parcial)
    base = (base
            .withColumn("_ordem_exata", F.row_number().over(w_exato))
            .withColumn("flag_duplicata_conteudo", F.count(F.lit(1)).over(w_conteudo) > 1)
            .withColumn("flag_possivel_duplicata",
                        (F.count(F.lit(1)).over(w_parcial) > 1) & F.col("DTOBITO").isNotNull()
                        & F.col("DTNASC").isNotNull() & F.col("HORAOBITO").isNotNull())
            .persist(StorageLevel.DISK_ONLY))
    persistida = base
    sc.setJobDescription("silver_obitos: duplicatas (funções de janela)")
    exatas = contar(base, {"e": F.col("_ordem_exata") > 1})["e"]
    n_base = total - fetais[0]
    log.registrar("obitos", "Duplicatas exatas",
                  "Remover cópias idênticas em TODAS as colunas originais (inclusive o identificador CONTADOR)",
                  "Linhas 100% idênticas, inclusive no número sequencial do registro, só podem ser erro de carga.",
                  exatas[0], exatas[1], n_base, n_base - exatas[0])
    base = base.filter(F.col("_ordem_exata") == 1)

    # Expressões das regras
    dt_obito = F.to_date("DTOBITO", "ddMMyyyy")
    dt_nasc = F.to_date("DTNASC", "ddMMyyyy")
    d1 = F.substring("IDADE", 1, 1)
    idade_cod = (F.when(~F.coalesce(F.col("IDADE").rlike("^[0-9]{3}$"), F.lit(False)), F.lit(None))
                 .when(d1.isin("0", "1", "2", "3"), F.lit(0))
                 .when(d1 == "4", F.substring("IDADE", 2, 2).cast("int"))
                 .when(d1 == "5", 100 + F.substring("IDADE", 2, 2).cast("int")))
    mun_valido = F.coalesce(F.col("CODMUNRES").rlike("^[0-9]{6,7}$"), F.lit(False))
    uf_mun = F.when(mun_valido, F.substring("CODMUNRES", 1, 2).cast("int"))
    cod_uf_arquivo = F.create_map(*[F.lit(x) for cod, (s, _, _) in config.UFS.items() for x in (s, cod)])[F.col("UF_ARQUIVO")]
    covid_basica = F.col("CAUSABAS").isin(*config.CID_COVID)

    sc.setJobDescription("silver_obitos: contagens das regras")
    n = contar(base, {
        "datas_invalidas": dt_obito.isNull(),
        "ano_div": dt_obito.isNotNull() & (F.year(dt_obito) != F.col("ANO_ARQUIVO")),
        "nasc_post": dt_nasc > dt_obito,
        "idade_ign": idade_cod.isNull(),
        "recuperavel": idade_cod.isNull() & (dt_nasc <= dt_obito),
        "implaus": idade_cod > IDADE_MAX_PLAUSIVEL,
        "sexo_ign": F.col("SEXO").isNull() | ~F.col("SEXO").isin("1", "2", "M", "F"),
        "raca_ign": F.col("RACACOR").isNull() | ~F.col("RACACOR").isin("1", "2", "3", "4", "5"),
        "esc2010_ausente": F.col("ESC2010").isNull(),
        "mun_ausente": ~mun_valido,
        "uf_div": mun_valido & (uf_mun != cod_uf_arquivo),
        "causa_ausente": F.col("CAUSABAS").isNull(),
        "covid": covid_basica & (F.col("ANO_ARQUIVO") >= ANO_INICIO_COVID),
        "covid_pre": covid_basica & (F.col("ANO_ARQUIVO") < ANO_INICIO_COVID),
    })
    L = lambda passo, decisao, just, k: log.registrar("obitos", passo, decisao, just, n[k][0], n[k][1])  # noqa: E731
    L("Data do óbito", "Converter DTOBITO (ddmmaaaa) em DATE; criar ano, mês e ano_mes. Se inválida, usar o ano "
      "do arquivo e deixar mês nulo", "O ano de referência do SIM é o ano do óbito; registros com data inválida "
      "continuam contando no total anual.", "datas_invalidas")
    L("Ano do óbito x ano do arquivo", "Usar o ano da data do óbito como 'ano'; divergências contadas",
      "Verificação de coerência: cada arquivo anual deve conter apenas óbitos daquele ano.", "ano_div")
    L("Data de nascimento", "Converter DTNASC em DATE; anular quando posterior à data do óbito",
      "Nascimento após o óbito é impossível; a idade continua vindo do campo IDADE.", "nasc_post")
    L("Idade", "Decodificar IDADE (1º dígito = unidade; 0-3 = menos de 1 ano -> 0; 4 = anos; 5 = 100 + anos). "
      "Quando ignorada, calcular pela diferença DTNASC-DTOBITO; se impossível, faixa 'Ignorada'",
      "Os dados usam 0=minutos, 1=horas, 2=dias, 3=meses: todos menores de 1 ano. As datas permitem recuperar "
      "parte das idades ignoradas sem inventar valores.", "idade_ign")
    L("Idade (recuperada pelas datas)", "Idades recuperadas a partir de DTNASC e DTOBITO", "Ver passo anterior.",
      "recuperavel")
    L("Idade implausível", f"Manter idades acima de {IDADE_MAX_PLAUSIVEL} anos na faixa 90+ e sinalizar "
      "(flag_idade_implausivel)", "Provável erro de digitação da data de nascimento, mas o óbito é real e pertence "
      "a um idoso: a faixa 90+ não se altera.", "implaus")
    log.registrar("obitos", "Faixa etária", "Criar faixa quinquenal (00-04 ... 90+) e faixa ampla (0-19, 20-39, "
                  "40-59, 60-69, 70-79, 80+)", "Grupos quinquenais coincidem com os da Projeção do IBGE.")
    L("Sexo", "Decodificar 1/M=Masculino, 2/F=Feminino; 0, 9, I e vazio = 'Ignorado'",
      "Registros com sexo ignorado são óbitos válidos: ficam no total e fora das taxas específicas por sexo.",
      "sexo_ign")
    L("Raça/cor e demais categóricas", "Decodificar RACACOR, ESTCIV, ESC2010, LOCOCOR e CIRCOBITO; ausentes e "
      "código 9 viram 'Ignorado'", "Não se imputa raça/cor ou escolaridade; os 'Ignorado' ficam explícitos para "
      "medir a completude.", "raca_ign")
    L("Escolaridade em anos de estudo (novo na Parte 2)", "Decodificar também ESC (anos de estudo: nenhuma, 1 a 3, "
      "4 a 7, 8 a 11, 12 ou mais) em 'escolaridade_anos'; afetados = registros sem ESC2010",
      "ESC2010 só existe a partir de 2011; ESC existe em todos os anos e usa a mesma escala da escolaridade da "
      "mãe no SINASC, o que permite comparar a série inteira.", "esc2010_ausente")
    log.registrar("obitos", "UF de residência", "Derivar a UF dos 2 primeiros dígitos de CODMUNRES (código IBGE); "
                  "se ausente ou inválido, usar a UF do arquivo (pasta DORES = arquivos por residência)",
                  "Taxas por habitante exigem o local de residência, para casar numerador e denominador.",
                  n["mun_ausente"][0] + n["uf_div"][0], n["mun_ausente"][1] + n["uf_div"][1])
    L("UF de residência (divergências)", "Contagem de registros em que a UF do CODMUNRES difere da UF do arquivo",
      "Coerência.", "uf_div")
    L("Causa básica (CID-10)", "Decodificar CAUSABAS com CID10.DBF (subcategoria de 4 caracteres; se ausente, "
      "categoria de 3) e atribuir capítulo (CIDCAP10.DBF) e grande grupo de causa",
      "Permite analisar a participação das causas e separar COVID-19 das demais.", "causa_ausente")
    L("COVID-19", f"Marcar covid_causa_basica quando CAUSABAS em ({', '.join(config.CID_COVID)}); marcar "
      f"covid_mencionada quando algum desses códigos aparece em qualquer linha da DO; ambos só a partir de "
      f"{ANO_INICIO_COVID}", "No SIM a causa básica da COVID-19 é B34.2; U07.1 aparece só nas linhas da DO. A "
      "menção distingue 'morte POR COVID' de 'morte COM COVID'.", "covid")
    L("COVID-19 (anos anteriores)", f"Não marcar como COVID os registros com B34.2 antes de {ANO_INICIO_COVID}",
      "Um B34.2 anterior à pandemia é outra infecção por coronavírus; fica em 'Demais causas'.", "covid_pre")
    log.registrar("obitos", "Período (novo na Parte 2)", "Pré-pandemia 2010-2019, Pandemia 2020-2022, "
                  "Pós-período crítico 2023", "Decisão aprovada para a série ampliada; a linha de base do excesso "
                  "é definida na Gold.")

    # Montagem da Silver (DataFrame API)
    t = (base
         .withColumn("_dt_obito", dt_obito)
         .withColumn("_dt_nasc0", dt_nasc)
         .withColumn("_idade_cod", idade_cod)
         .withColumn("_dt_nasc", F.when(F.col("_dt_nasc0") > F.col("_dt_obito"), F.lit(None)).otherwise(F.col("_dt_nasc0")))
         .withColumn("_idade_datas", F.when(
             F.col("_dt_nasc").isNotNull() & F.col("_dt_obito").isNotNull(),
             F.year("_dt_obito") - F.year("_dt_nasc")
             - F.when(F.date_format("_dt_obito", "MMdd") < F.date_format("_dt_nasc", "MMdd"), 1).otherwise(0)))
         .withColumn("_idade", F.coalesce("_idade_cod", "_idade_datas"))
         .withColumn("_uf_mun", uf_mun)
         .withColumn("ano", F.coalesce(F.year("_dt_obito"), F.col("ANO_ARQUIVO").cast("int")).cast("smallint")))
    u_arq, u_mun = F.broadcast(ufs).alias("ua"), F.broadcast(ufs).alias("um")
    c4, c3 = F.broadcast(cid).alias("c4"), F.broadcast(cid).alias("c3")
    mun = F.broadcast(municipios.select(F.col("cod_municipio").alias("_codmun"),
                                        F.col("nome_municipio").alias("municipio_residencia")))
    regex_covid = "|".join(config.CID_COVID)
    silver = (t.alias("t")
              .join(u_arq, F.col("ua.uf") == F.col("t.UF_ARQUIVO"), "left")
              .join(u_mun, F.col("um.cod_uf") == F.col("t._uf_mun"), "left")
              .join(c4, F.col("c4.cid") == F.col("t.CAUSABAS"), "left")
              .join(c3, F.col("c3.cid") == F.substring(F.col("t.CAUSABAS"), 1, 3), "left")
              .join(F.broadcast(cap).alias("cap"),
                    F.substring(F.col("t.CAUSABAS"), 1, 3).between(F.col("cap.ini"), F.col("cap.fim")), "left")
              .join(mun, mun["_codmun"] == F.substring(F.col("t.CODMUNRES"), 1, 6), "left")
              .select(
                  F.xxhash64("t.ARQUIVO_ORIGEM", "t._he1", "t._he2").alias("id_registro"),
                  F.col("t.ARQUIVO_ORIGEM").alias("arquivo_origem"),
                  F.col("t.ANO_ARQUIVO").cast("smallint").alias("ano_arquivo"),
                  F.col("t._dt_obito").alias("data_obito"),
                  F.col("t.ano"),
                  F.month("t._dt_obito").cast("tinyint").alias("mes"),
                  F.trunc("t._dt_obito", "month").alias("ano_mes"),
                  periodo_col(F.col("t.ano")).alias("periodo"),
                  F.when(F.col("t.HORAOBITO").rlike("^[0-2][0-9]:?[0-5][0-9]$"), F.col("t.HORAOBITO")).alias("hora_obito"),
                  F.col("t._dt_nasc").alias("data_nascimento"),
                  F.col("t._idade").cast("smallint").alias("idade_anos"),
                  F.when(F.col("t._idade_cod").isNotNull(), "campo IDADE")
                   .when(F.col("t._dt_nasc").isNotNull() & F.col("t._dt_obito").isNotNull(), "calculada por datas")
                   .otherwise("ignorada").alias("origem_idade"),
                  faixa_etaria_col(F.col("t._idade")).alias("faixa_etaria"),
                  decodificar("t.SEXO", MAP_SEXO).alias("sexo"),
                  decodificar("t.RACACOR", MAP_RACACOR).alias("raca_cor"),
                  decodificar("t.ESTCIV", MAP_ESTCIV).alias("estado_civil"),
                  decodificar("t.ESC2010", MAP_ESC2010).alias("escolaridade"),
                  decodificar("t.ESC", MAP_ESC_ANOS).alias("escolaridade_anos"),
                  F.col("t.OCUP").alias("ocupacao_cbo"),
                  F.col("t.CODMUNRES").alias("cod_mun_residencia"),
                  F.coalesce("um.cod_uf", "ua.cod_uf").cast("tinyint").alias("cod_uf_residencia"),
                  F.coalesce("um.uf", "ua.uf").alias("uf_residencia"),
                  F.coalesce("um.uf_nome", "ua.uf_nome").alias("uf_nome"),
                  F.coalesce("um.regiao", "ua.regiao").alias("regiao"),
                  F.col("municipio_residencia"),
                  F.col("t.CODMUNOCOR").alias("cod_mun_ocorrencia"),
                  decodificar("t.LOCOCOR", MAP_LOCOCOR).alias("local_ocorrencia"),
                  F.col("t.CODESTAB").alias("cod_estabelecimento"),
                  F.col("t.CAUSABAS").alias("causa_basica"),
                  F.substring("t.CAUSABAS", 1, 3).alias("causa_basica_categoria"),
                  F.coalesce("c4.descricao", "c3.descricao").alias("causa_basica_descricao"),
                  F.col("c3.descricao").alias("categoria_descricao"),
                  F.col("cap.capitulo").alias("capitulo_cid"),
                  (F.col("t.CAUSABAS").isin(*config.CID_COVID) & (F.col("t.ANO_ARQUIVO") >= ANO_INICIO_COVID))
                  .alias("covid_causa_basica"),
                  (F.concat_ws("|", "t.LINHAA", "t.LINHAB", "t.LINHAC", "t.LINHAD", "t.LINHAII", "t.CAUSABAS")
                   .rlike(regex_covid) & (F.col("t.ANO_ARQUIVO") >= ANO_INICIO_COVID)).alias("covid_mencionada"),
                  F.concat_ws(" | ", "t.LINHAA", "t.LINHAB", "t.LINHAC", "t.LINHAD").alias("linhas_parte_i"),
                  F.col("t.LINHAII").alias("linha_parte_ii"),
                  decodificar("t.CIRCOBITO", MAP_CIRCOBITO).alias("circunstancia_obito"),
                  decodificar("t.ASSISTMED", MAP_SIM_NAO).alias("assistencia_medica"),
                  decodificar("t.NECROPSIA", MAP_SIM_NAO).alias("necropsia"),
                  F.col("t.flag_duplicata_conteudo"),
                  F.col("t.flag_possivel_duplicata"),
                  F.col("t._dt_obito").isNull().alias("flag_data_obito_invalida"),
                  F.coalesce(F.col("t._idade") > IDADE_MAX_PLAUSIVEL, F.lit(False)).alias("flag_idade_implausivel"),
                  F.coalesce(F.col("t._uf_mun").isNotNull() & (F.col("t._uf_mun") != F.col("ua.cod_uf")), F.lit(False))
                  .alias("flag_uf_divergente_arquivo"),
              )
              .withColumn("faixa_etaria_ampla", faixa_ampla_col(F.col("faixa_etaria")))
              .withColumn("grupo_causa", grupo_causa_col()))

    sc.setJobDescription("silver_obitos: gravação (repartition por ano, ordenação por UF)")
    t0 = time.perf_counter()
    gravar_particionado(silver, f"{RAIZ}/obitos", ["uf_residencia", "data_obito"])
    segundos = time.perf_counter() - t0
    persistida.unpersist()

    s = spark.read.parquet(f"{RAIZ}/obitos")
    sc.setJobDescription("silver_obitos: conferência")
    m = contar(s, {
        "conteudo": F.col("flag_duplicata_conteudo"), "parcial": F.col("flag_possivel_duplicata"),
        "sem_desc": F.col("causa_basica").isNotNull() & F.col("causa_basica_descricao").isNull(),
        "sem_mun": F.col("municipio_residencia").isNull(), "todos": F.lit(True),
    }, ano_col="ano")
    log.registrar("obitos", "Duplicatas de conteúdo", "MANTER e sinalizar (flag_duplicata_conteudo) registros "
                  "idênticos em todas as variáveis do óbito que diferem só em campos administrativos",
                  "A inspeção da Parte 1 mostrou que são, em sua maioria, declarações distintas (gêmeos siameses, "
                  "corpos não identificados no mesmo dia, vítimas do mesmo acidente).", *m["conteudo"])
    log.registrar("obitos", "Possíveis duplicatas (chave parcial)", "Manter e sinalizar (flag_possivel_duplicata) "
                  "registros que coincidem em data/hora do óbito, nascimento, sexo, município, causa, estabelecimento "
                  "e idade", "Diferem em outras variáveis, o que é compatível com pessoas distintas.", *m["parcial"])
    log.registrar("obitos", "Causa básica sem descrição", "Códigos não encontrados na CID10.DBF ficam com "
                  "descrição nula (código mantido)", "A tabela do DATASUS não incorpora todas as atualizações da "
                  "CID-10.", *m["sem_desc"])
    log.registrar("obitos", "Município de residência (novo na Parte 2)", "Juntar o nome do município (silver/"
                  "municipios) pelos 6 primeiros dígitos de CODMUNRES, com broadcast join",
                  "A tabela de municípios é pequena (5,6 mil linhas) e vai inteira para cada executor; códigos sem "
                  "correspondência ficam com nome nulo.", *m["sem_mun"])
    log.registrar("obitos", "Gravação silver", f"{m['todos'][0]} registros gravados em /datalake/silver/obitos "
                  "(partição por ano, ordenados por UF)", "Ver a justificativa da chave de partição no notebook "
                  "02_silver.", None, m["todos"][1], total, m["todos"][0])
    return {"linhas": m["todos"][0], "segundos_gravacao": segundos}


# ---------------------------------------------------------------------------
# SINASC -> silver/nascimentos (Spark SQL)
# ---------------------------------------------------------------------------
def silver_nascimentos(spark: SparkSession, log: LogSilver, municipios: DataFrame) -> dict:
    sc = spark.sparkContext
    ufs, _, _ = referencias(spark)
    ler_bronze(spark, "sinasc").createOrReplaceTempView("bronze_sinasc")
    ufs.createOrReplaceTempView("ref_uf")
    municipios.createOrReplaceTempView("ref_municipio")
    originais = COLUNAS["sinasc"]
    conteudo = [c for c in originais if c not in COLS_ADMIN_SINASC]

    def texto_sql(cols):
        return "concat_ws(chr(1), " + ", ".join(f"coalesce(`{c}`, chr(0))" for c in cols) + ")"

    sc.setJobDescription("silver_nascimentos: contagem da Bronze")
    total, total_p1 = spark.sql(f"""
        SELECT COUNT(*), SUM(CASE WHEN ANO_ARQUIVO BETWEEN {P1_INI} AND {P1_FIM} THEN 1 ELSE 0 END)
        FROM bronze_sinasc""").collect()[0]
    log.registrar("nascimentos", "Leitura",
                  f"Bronze lida com schema explícito: {total} registros, {len(originais)} colunas (união de todos os anos)",
                  "O leiaute do SINASC varia entre anos (55 a 61 colunas); colunas ausentes num ano viram nulo.",
                  total, total_p1, total, total)

    usadas = ", ".join(COLS_USADAS_SINASC + META)
    base = spark.sql(f"""
        WITH h AS (
            SELECT {usadas},
                   xxhash64({texto_sql(originais)}) AS _he1, hash({texto_sql(originais)}) AS _he2,
                   xxhash64({texto_sql(conteudo)}) AS _hc1, hash({texto_sql(conteudo)}) AS _hc2
            FROM bronze_sinasc
        )
        SELECT *,
               ROW_NUMBER() OVER (PARTITION BY _he1, _he2 ORDER BY ARQUIVO_ORIGEM) AS _ordem_exata,
               COUNT(*) OVER (PARTITION BY _hc1, _hc2) > 1 AS flag_duplicata_conteudo
        FROM h
    """).persist(StorageLevel.DISK_ONLY)
    base.createOrReplaceTempView("base_sinasc")

    sc.setJobDescription("silver_nascimentos: duplicatas (funções de janela)")
    exatas = contar(base, {"e": F.col("_ordem_exata") > 1})["e"]
    log.registrar("nascimentos", "Duplicatas exatas", "Remover cópias idênticas em TODAS as colunas originais "
                  "(inclusive CONTADOR)", "Mesma regra do SIM: linhas 100% idênticas só podem ser erro de carga.",
                  exatas[0], exatas[1], total, total - exatas[0])
    spark.sql("SELECT * FROM base_sinasc WHERE _ordem_exata = 1").createOrReplaceTempView("sinasc_dedup")

    sc.setJobDescription("silver_nascimentos: contagens das regras")
    p1 = f"ANO_ARQUIVO BETWEEN {P1_INI} AND {P1_FIM}"
    regras = {
        "data_invalida": "to_date(DTNASC, 'ddMMyyyy') IS NULL",
        "ano_div": "year(to_date(DTNASC, 'ddMMyyyy')) <> ANO_ARQUIVO",
        "sexo_ign": "SEXO IS NULL OR SEXO NOT IN ('1','2','M','F')",
        "raca_ign": "RACACOR IS NULL OR RACACOR NOT IN ('1','2','3','4','5')",
        "idademae_ign": "IDADEMAE IS NULL OR NOT IDADEMAE RLIKE '^[0-9]{1,2}$' OR IDADEMAE = '99'",
        "idademae_impl": "IDADEMAE RLIKE '^[0-9]{1,2}$' AND IDADEMAE <> '99' AND (int(IDADEMAE) < 10 OR int(IDADEMAE) > 55)",
        "peso_nulo": "PESO IS NULL OR NOT PESO RLIKE '^[0-9]{1,4}$' OR int(PESO) IN (0, 9999)",
        "peso_impl": "PESO RLIKE '^[0-9]{1,4}$' AND int(PESO) NOT IN (0, 9999) AND (int(PESO) < 300 OR int(PESO) > 6000)",
        "gestacao_ign": "GESTACAO IS NULL OR GESTACAO NOT IN ('1','2','3','4','5','6')",
        "parto_ign": "PARTO IS NULL OR PARTO NOT IN ('1','2')",
        "consultas_ign": "CONSULTAS IS NULL OR CONSULTAS NOT IN ('1','2','3','4')",
        "locnasc_ign": "LOCNASC IS NULL OR LOCNASC NOT IN ('1','2','3','4','5')",
        "gravidez_ign": "GRAVIDEZ IS NULL OR GRAVIDEZ NOT IN ('1','2','3')",
        "idanomal_ign": "IDANOMAL IS NULL OR IDANOMAL NOT IN ('1','2')",
        "escmae_ign": "ESCMAE IS NULL OR ESCMAE NOT IN ('1','2','3','4','5')",
        "estcivmae_ign": "ESTCIVMAE IS NULL OR ESTCIVMAE NOT IN ('1','2','3','4','5')",
        "apgar5_ign": "APGAR5 IS NULL OR NOT APGAR5 RLIKE '^[0-9]{1,2}$' OR int(APGAR5) > 10",
        "mun_ausente": "CODMUNRES IS NULL OR NOT CODMUNRES RLIKE '^[0-9]{6,7}$'",
        "uf_div": "CODMUNRES RLIKE '^[0-9]{6,7}$' AND int(substr(CODMUNRES, 1, 2)) <> u.cod_uf",
    }
    sel = ", ".join(f"SUM(CASE WHEN {c} THEN 1 ELSE 0 END) AS {k}, "
                    f"SUM(CASE WHEN ({c}) AND {p1} THEN 1 ELSE 0 END) AS {k}__p1" for k, c in regras.items())
    r = spark.sql(f"SELECT {sel} FROM sinasc_dedup b LEFT JOIN ref_uf u ON u.uf = b.UF_ARQUIVO").collect()[0].asDict()
    n = {k: (int(r[k] or 0), int(r[f"{k}__p1"] or 0)) for k in regras}
    L = lambda passo, decisao, just, k: log.registrar("nascimentos", passo, decisao, just, n[k][0], n[k][1])  # noqa: E731
    L("Data de nascimento", "Converter DTNASC (ddmmaaaa) em DATE; criar ano, mês e ano_mes (ano do arquivo se "
      "inválida)", "O ano de referência do SINASC é o ano do nascimento.", "data_invalida")
    L("Ano do nascimento x ano do arquivo", "Usar o ano da data de nascimento como 'ano'; divergências contadas",
      "Coerência: cada arquivo anual deve conter apenas nascimentos daquele ano.", "ano_div")
    L("Sexo", "Decodificar 1/M=Masculino, 2/F=Feminino; 0, 9, I e vazio = 'Ignorado'", "Mesma regra do SIM.",
      "sexo_ign")
    L("Raça/cor", "Decodificar RACACOR (1 a 5); vazio e 9 = 'Ignorado'", "Não se imputa raça/cor. Os campos "
      "RACACORN e RACACOR_RN (2011 a 2013) não foram usados: só aparecem quando RACACOR já está preenchido.",
      "raca_ign")
    L("Idade da mãe", "Converter IDADEMAE em inteiro; 99 e não numéricos = ignorada (nulo, faixa 'Ignorada')",
      "99 é o código de ignorado no SINASC.", "idademae_ign")
    L("Idade da mãe implausível", "Manter e sinalizar (flag_idade_mae_implausivel) idades fora de 10 a 55 anos; "
      "abaixo de 10 entram na faixa 10-14 e acima de 55 na faixa 45+", "Como no SIM, o nascimento é real; "
      "excluir o registro reduziria o total de nascidos vivos.", "idademae_impl")
    L("Peso ao nascer", "Converter PESO em gramas; 0, 9999 e não numéricos = nulo. Criar baixo_peso (< 2.500 g)",
      "0 e 9999 são códigos de ausência, não pesos.", "peso_nulo")
    L("Peso implausível", "Manter e sinalizar (flag_peso_implausivel) pesos abaixo de 300 g ou acima de 6.000 g",
      "Provável erro de digitação, mas o nascimento é real.", "peso_impl")
    L("Gestação", "Decodificar GESTACAO em faixas de semanas; criar prematuro (< 37 semanas = códigos 1 a 4); "
      "9 e vazio = 'Ignorado' (prematuro nulo)", "Faixas do dicionário do SINASC; SEMAGESTAC, quando existe, "
      "fica como semanas_gestacao.", "gestacao_ign")
    L("Tipo de parto", "Decodificar PARTO: 1 Vaginal, 2 Cesáreo; 9 e vazio = 'Ignorado'", "Dicionário do SINASC.",
      "parto_ign")
    L("Consultas de pré-natal", "Decodificar CONSULTAS: nenhuma, 1 a 3, 4 a 6, 7 ou mais; 9 e vazio = 'Ignorado'",
      "Dicionário do SINASC.", "consultas_ign")
    L("Local de nascimento", "Decodificar LOCNASC (hospital, outro estabelecimento, domicílio, outros, aldeia "
      "indígena); 9 = 'Ignorado'", "Dicionário do SINASC.", "locnasc_ign")
    L("Tipo de gravidez", "Decodificar GRAVIDEZ: única, dupla, tripla ou mais; 9 = 'Ignorado'", "Dicionário do SINASC.",
      "gravidez_ign")
    L("Anomalia congênita", "Decodificar IDANOMAL: 1 Sim, 2 Não; 9 = 'Ignorado'", "Dicionário do SINASC.",
      "idanomal_ign")
    L("Escolaridade da mãe", "Decodificar ESCMAE (anos de estudo); 9, 0 e vazio = 'Ignorado'",
      "ESCMAE existe em todos os anos; ESCMAE2010 só a partir de 2012.", "escmae_ign")
    L("Estado civil da mãe", "Decodificar ESTCIVMAE; 9 e vazio = 'Ignorado'", "Dicionário do SINASC.", "estcivmae_ign")
    L("Apgar", "Converter APGAR1 e APGAR5 em inteiro de 0 a 10; 99 e valores acima de 10 = nulo",
      "99 é o código de ignorado.", "apgar5_ign")
    log.registrar("nascimentos", "UF de residência", "Derivar a UF dos 2 primeiros dígitos de CODMUNRES; se ausente "
                  "ou inválido, usar a UF do arquivo", "Mesma regra do SIM (arquivos por residência).",
                  n["mun_ausente"][0] + n["uf_div"][0], n["mun_ausente"][1] + n["uf_div"][1])

    def faixa_mae(col):
        casos = [("15", "10-14")] + [(str(a + 5), f"{a}-{a + 4}") for a in range(15, 45, 5)]
        whens = " ".join(f"WHEN {col} < {lim} THEN '{rot}'" for lim, rot in casos)
        return f"CASE WHEN {col} IS NULL THEN 'Ignorada' {whens} ELSE '45+' END"

    silver = spark.sql(f"""
        WITH t AS (
            SELECT b.*,
                   to_date(DTNASC, 'ddMMyyyy') AS _dt,
                   CASE WHEN IDADEMAE RLIKE '^[0-9]{{1,2}}$' AND IDADEMAE <> '99' THEN int(IDADEMAE) END AS _idade_mae,
                   CASE WHEN PESO RLIKE '^[0-9]{{1,4}}$' AND int(PESO) NOT IN (0, 9999) THEN int(PESO) END AS _peso,
                   CASE WHEN CODMUNRES RLIKE '^[0-9]{{6,7}}$' THEN int(substr(CODMUNRES, 1, 2)) END AS _uf_mun
            FROM sinasc_dedup b
        )
        SELECT /*+ BROADCAST(ua, um, m) */
            xxhash64(t.ARQUIVO_ORIGEM, t._he1, t._he2)                 AS id_registro,
            t.ARQUIVO_ORIGEM                                           AS arquivo_origem,
            CAST(t.ANO_ARQUIVO AS SMALLINT)                            AS ano_arquivo,
            t._dt                                                      AS data_nascimento,
            CAST(COALESCE(year(t._dt), t.ANO_ARQUIVO) AS SMALLINT)     AS ano,
            CAST(month(t._dt) AS TINYINT)                              AS mes,
            trunc(t._dt, 'month')                                      AS ano_mes,
            {periodo_sql('COALESCE(year(t._dt), t.ANO_ARQUIVO)')}      AS periodo,
            CASE WHEN t.HORANASC RLIKE '^[0-2][0-9][0-5][0-9]$' THEN t.HORANASC END AS hora_nascimento,
            {case_sql('t.SEXO', MAP_SEXO)}                             AS sexo,
            {case_sql('t.RACACOR', MAP_RACACOR)}                       AS raca_cor,
            t._peso                                                    AS peso_g,
            CASE WHEN t._peso IS NOT NULL THEN t._peso < 2500 END      AS baixo_peso,
            {case_sql('t.GESTACAO', MAP_GESTACAO)}                     AS gestacao,
            CASE WHEN t.SEMAGESTAC RLIKE '^[0-9]{{1,2}}$' THEN int(t.SEMAGESTAC) END AS semanas_gestacao,
            CASE WHEN t.GESTACAO IN ('1','2','3','4') THEN true
                 WHEN t.GESTACAO IN ('5','6') THEN false END           AS prematuro,
            {case_sql('t.PARTO', MAP_PARTO)}                           AS tipo_parto,
            {case_sql('t.CONSULTAS', MAP_CONSULTAS)}                   AS consultas_prenatal,
            {case_sql('t.LOCNASC', MAP_LOCNASC)}                       AS local_nascimento,
            {case_sql('t.GRAVIDEZ', MAP_GRAVIDEZ)}                     AS tipo_gravidez,
            {case_sql('t.IDANOMAL', MAP_SIM_NAO)}                      AS anomalia_congenita,
            CASE WHEN t.APGAR1 RLIKE '^[0-9]{{1,2}}$' AND int(t.APGAR1) <= 10 THEN int(t.APGAR1) END AS apgar1,
            CASE WHEN t.APGAR5 RLIKE '^[0-9]{{1,2}}$' AND int(t.APGAR5) <= 10 THEN int(t.APGAR5) END AS apgar5,
            t._idade_mae                                               AS idade_mae,
            {faixa_mae('t._idade_mae')}                                AS faixa_etaria_mae,
            {case_sql('t.ESCMAE', MAP_ESC_ANOS)}                       AS escolaridade_mae,
            {case_sql('t.ESTCIVMAE', MAP_ESTCIVMAE)}                   AS estado_civil_mae,
            {case_sql('t.RACACORMAE', MAP_RACACOR)}                    AS raca_cor_mae,
            t.CODMUNRES                                                AS cod_mun_residencia,
            CAST(COALESCE(um.cod_uf, ua.cod_uf) AS TINYINT)            AS cod_uf_residencia,
            COALESCE(um.uf, ua.uf)                                     AS uf_residencia,
            COALESCE(um.uf_nome, ua.uf_nome)                           AS uf_nome,
            COALESCE(um.regiao, ua.regiao)                             AS regiao,
            m.nome_municipio                                           AS municipio_residencia,
            t.CODMUNNASC                                               AS cod_mun_nascimento,
            t.CODESTAB                                                 AS cod_estabelecimento,
            t.flag_duplicata_conteudo,
            t._dt IS NULL                                              AS flag_data_nascimento_invalida,
            COALESCE(t._idade_mae < 10 OR t._idade_mae > 55, false)   AS flag_idade_mae_implausivel,
            COALESCE(t._peso < 300 OR t._peso > 6000, false)           AS flag_peso_implausivel,
            COALESCE(t._uf_mun IS NOT NULL AND t._uf_mun <> ua.cod_uf, false) AS flag_uf_divergente_arquivo
        FROM t
        LEFT JOIN ref_uf ua ON ua.uf = t.UF_ARQUIVO
        LEFT JOIN ref_uf um ON um.cod_uf = t._uf_mun
        LEFT JOIN ref_municipio m ON m.cod_municipio = substr(t.CODMUNRES, 1, 6)
    """)
    sc.setJobDescription("silver_nascimentos: gravação (repartition por ano, ordenação por UF)")
    t0 = time.perf_counter()
    gravar_particionado(silver, f"{RAIZ}/nascimentos", ["uf_residencia", "data_nascimento"])
    segundos = time.perf_counter() - t0
    base.unpersist()

    s = spark.read.parquet(f"{RAIZ}/nascimentos")
    sc.setJobDescription("silver_nascimentos: conferência")
    m = contar(s, {"conteudo": F.col("flag_duplicata_conteudo"), "sem_mun": F.col("municipio_residencia").isNull(),
                   "todos": F.lit(True)}, ano_col="ano")
    log.registrar("nascimentos", "Duplicatas de conteúdo", "MANTER e sinalizar (flag_duplicata_conteudo) registros "
                  "idênticos em todas as variáveis do nascimento que diferem só em campos administrativos",
                  "Como no SIM, podem ser nascimentos distintos (gêmeos com os mesmos dados); não se apaga "
                  "registro sem prova de erro.", *m["conteudo"])
    log.registrar("nascimentos", "Município de residência", "Juntar o nome do município (silver/municipios) pelos 6 "
                  "primeiros dígitos de CODMUNRES, com broadcast join", "Mesma regra do SIM.", *m["sem_mun"])
    log.registrar("nascimentos", "Gravação silver", f"{m['todos'][0]} registros gravados em "
                  "/datalake/silver/nascimentos (partição por ano, ordenados por UF)",
                  "Ver a justificativa da chave de partição no notebook 02_silver.", None, m["todos"][1],
                  total, m["todos"][0])
    return {"linhas": m["todos"][0], "segundos_gravacao": segundos}


# ---------------------------------------------------------------------------
def executar(spark: SparkSession | None = None, teste_anos: list[int] | None = None) -> dict:
    """Constrói a Silver inteira. Com teste_anos, lê só esses anos e grava em /tmp/silver_teste."""
    global RAIZ, ANOS_FILTRO, LOG_CSV
    if teste_anos:
        RAIZ, ANOS_FILTRO, LOG_CSV = "hdfs://namenode:9000/tmp/silver_teste", teste_anos, config.LOGS / "silver_log_teste.csv"
    else:
        RAIZ, ANOS_FILTRO, LOG_CSV = SILVER, None, config.LOGS / "silver_log.csv"
    spark = spark or iniciar_spark("02_silver")
    # Datas inválidas viram nulo (em vez de erro) com o parser novo do Spark 3
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")
    # Há datas de nascimento digitadas com anos anteriores a 1582 (ex.: 0201); a regra da Parte 1 as mantém
    # (só anula nascimento posterior ao óbito). CORRECTED grava a data como está, sem conversão de calendário.
    spark.conf.set("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
    spark.conf.set("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
    log = LogSilver()
    tempos = {}
    t0 = time.perf_counter()
    municipios = silver_municipios(spark, log)
    silver_populacao(spark, log)
    tempos["apoio"] = time.perf_counter() - t0
    t0 = time.perf_counter()
    r_obitos = silver_obitos(spark, log, municipios)
    tempos["obitos"] = time.perf_counter() - t0
    t0 = time.perf_counter()
    r_nasc = silver_nascimentos(spark, log, municipios)
    tempos["nascimentos"] = time.perf_counter() - t0
    df_log = log.salvar(LOG_CSV)
    spark.sparkContext.setJobDescription(None)
    return {"log": df_log, "tempos_s": tempos, "obitos": r_obitos, "nascimentos": r_nasc}


if __name__ == "__main__":
    anos_teste = [int(a) for a in sys.argv[1:]] or None   # ex.: spark-submit spark/silver.py 2019
    r = executar(teste_anos=anos_teste)
    print("Tempos (s):", {k: round(v, 1) for k, v in r["tempos_s"].items()})
