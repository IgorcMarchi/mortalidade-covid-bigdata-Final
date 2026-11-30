"""
Camada Gold (Parte 2, Etapa 3): data warehouse em esquema estrela, construído a partir da Silver.

Processo de negócio: registro de óbitos no SIM. Grão da fato: um óbito não fetal declarado (uma linha
da Silver de óbitos), 2010 a 2023.

Tabelas gravadas em /datalake/gold e registradas no Hive Metastore (banco dw_mortalidade):
  dim_tempo                    um dia (chave AAAAMMDD)
  dim_local                    um município (papéis: residência e ocorrência na fato)
  dim_causa                    uma subcategoria da CID-10 em cada vigência (B34.2 muda de sentido em 2020)
  dim_perfil                   minidimensão demográfica (sexo, faixa etária, raça/cor, escolaridade, estado civil)
  dim_ocorrencia               minidimensão do atendimento (local, circunstância, assistência, necropsia)
  fato_obito/ano=AAAA          um óbito, com as chaves substitutas e as medidas
  agg_populacao                população do IBGE por ano, UF, sexo e faixa etária (tabela de apoio)
  agg_mensal_uf                óbitos por mês, UF, sexo e grupo de causa
  agg_excesso                  observado e esperado por ano, UF, sexo e faixa etária, para duas linhas de base
  agg_taxa_padronizada         taxas brutas e padronizadas por idade e sexo (Brasil, região e UF)
  agg_nascimentos_uf_ano       nascidos vivos (SINASC), óbitos infantis e maternos, por ano e UF

As agregadas são calculadas a partir da fato e das dimensões (e não da Silver), como num data warehouse.

Uso:  spark-submit spark/gold.py            (ou importar e chamar executar(spark) num notebook)
      spark-submit spark/gold.py catalogo   (só registra no catálogo e regenera o dicionário)
O Hive Metastore embutido (Derby) aceita uma sessão por vez: feche outras sessões com catálogo antes.
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import pandas as pd  # noqa: E402
from pyspark.sql import DataFrame, SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from spark.comum import BANCO_DW, GOLD, SILVER, iniciar_spark  # noqa: E402
from src import config  # noqa: E402

ROW_GROUP_BYTES = 16 * 1024 * 1024
DIR_WAREHOUSE = ROOT / "warehouse"

# Excesso de mortalidade. Principal: taxas de 2015-2019 corrigidas pela tendência anual das taxas por sexo e
# faixa etária (estimada no Brasil em 2010-2019), porque as taxas por idade caem ano a ano e uma média
# simples superestima o esperado nos anos seguintes. As outras duas servem à sensibilidade e à conferência.
#   nome -> (anos da linha de base, com tendência?)
LINHAS_BASE = {
    "2015-2019 com tendência": (list(range(2015, 2020)), True),
    "2015-2019": (list(range(2015, 2020)), False),
    "2018-2019": ([2018, 2019], False),          # a da Parte 1: precisa reproduzir os números dela
}
LINHA_BASE_PRINCIPAL = "2015-2019 com tendência"
ANOS_TENDENCIA = list(range(2010, 2020))        # anos usados para estimar a tendência das taxas
ANO_PADRAO = 2020          # população-padrão das taxas padronizadas (Brasil 2020, como na Parte 1)
ANO_INICIO_COVID = 2020
DATA_INI, DATA_FIM = "2010-01-01", "2023-12-31"
SK_DESCONHECIDO = -1
NAO_INFORMADO = "Não informado"

MESES = ["Janeiro", "Fevereiro", "Março", "Abril", "Maio", "Junho", "Julho", "Agosto", "Setembro",
         "Outubro", "Novembro", "Dezembro"]
DIAS = ["Domingo", "Segunda-feira", "Terça-feira", "Quarta-feira", "Quinta-feira", "Sexta-feira", "Sábado"]

# ---------------------------------------------------------------------------
# Dicionário da Gold: descrição de cada tabela e coluna (gera o catálogo, o .md e o .csv)
# ---------------------------------------------------------------------------
DICIONARIO: dict[str, dict] = {
    "dim_tempo": {
        "tipo": "dimensão", "grao": "um dia de 2010-01-01 a 2023-12-31, mais o membro -1",
        "descricao": "Calendário do óbito. Chave no formato AAAAMMDD.",
        "colunas": {
            "sk_tempo": "Chave substituta (AAAAMMDD); -1 para data não informada",
            "data": "Data do óbito",
            "ano": "Ano civil", "semestre": "Semestre (1 ou 2)", "trimestre": "Trimestre (1 a 4)",
            "mes": "Mês (1 a 12)", "nome_mes": "Nome do mês", "ano_mes": "Primeiro dia do mês (para séries mensais)",
            "dia": "Dia do mês", "dia_semana": "Dia da semana (1 = domingo, 7 = sábado)",
            "nome_dia_semana": "Nome do dia da semana", "fim_de_semana": "Sábado ou domingo",
            "ano_epidemiologico": "Ano epidemiológico (semanas de domingo a sábado)",
            "semana_epidemiologica": "Semana epidemiológica (1 a 53), regra do Ministério da Saúde",
            "periodo": "Pré-pandemia (2010 a 2019), Pandemia (2020 a 2022) ou Pós-período crítico (2023)",
            "linha_base_principal": "Ano da linha de base principal do excesso (2015 a 2019)",
        },
    },
    "dim_local": {
        "tipo": "dimensão", "grao": "um município do DATASUS (código de 6 dígitos), mais o membro -1",
        "descricao": "Geografia: município, UF e região. Usada em dois papéis: residência e ocorrência.",
        "colunas": {
            "sk_local": "Chave substituta (ordem do código do município: as UFs ficam em faixas contíguas)",
            "cod_municipio": "Código do município no DATASUS (6 dígitos)",
            "cod_municipio_ibge": "Código do município no IBGE (7 dígitos)",
            "nome_municipio": "Nome do município",
            "municipio_ignorado": "Código de município ignorado (na UF ou no exterior)",
            "cod_uf": "Código IBGE da UF", "uf": "Sigla da UF", "uf_nome": "Nome da UF", "regiao": "Região",
            "mesorregiao": "Mesorregião do IBGE", "microrregiao": "Microrregião do IBGE",
            "capital": "Capital da UF", "amazonia_legal": "Pertence à Amazônia Legal",
            "faixa_fronteira": "Pertence à faixa de fronteira", "latitude": "Latitude da sede",
            "longitude": "Longitude da sede", "area_km2": "Área em km²",
            "fonte": "Origem do cadastro: CADMUN e IBGE, só CADMUN ou só IBGE",
        },
    },
    "dim_causa": {
        "tipo": "dimensão (mudança lenta do tipo 2)",
        "grao": "um código da CID-10 em cada vigência, mais o membro -1",
        "descricao": "Causa básica do óbito. O código B34.2 tem duas versões: antes de 2020 é outra infecção "
                     "por coronavírus (Demais causas); a partir de 2020 é COVID-19.",
        "colunas": {
            "sk_causa": "Chave substituta", "cid": "Código da causa básica (CID-10, até 4 caracteres)",
            "descricao": "Descrição da subcategoria", "categoria": "Categoria (3 caracteres)",
            "categoria_descricao": "Descrição da categoria", "capitulo": "Capítulo da CID-10",
            "grupo_causa": "Grande grupo de causa da Parte 1",
            "covid": "Causa básica de COVID-19 (B34.2, U07.1, U07.2, U10.9 a partir de 2020)",
            "causa_materna": "Causa obstétrica (capítulo XV, O00 a O99, exceto O96 e O97)",
            "vigencia_inicio": "Início da vigência desta versão do código",
            "vigencia_fim": "Fim da vigência desta versão do código",
        },
    },
    "dim_perfil": {
        "tipo": "minidimensão", "grao": "uma combinação observada dos atributos demográficos, mais o membro -1",
        "descricao": "Perfil demográfico do falecido. Junta atributos de poucos valores, usados juntos nos filtros.",
        "colunas": {
            "sk_perfil": "Chave substituta", "sexo": "Sexo",
            "faixa_etaria": "Faixa etária quinquenal (a mesma da população do IBGE)",
            "faixa_etaria_ampla": "Faixa etária ampla da Parte 1", "raca_cor": "Raça/cor",
            "escolaridade_anos": "Anos de estudo (campo ESC, existe em todos os anos)",
            "estado_civil": "Estado civil",
        },
    },
    "dim_ocorrencia": {
        "tipo": "minidimensão", "grao": "uma combinação observada dos atributos do atendimento, mais o membro -1",
        "descricao": "Circunstâncias do óbito e do atendimento.",
        "colunas": {
            "sk_ocorrencia": "Chave substituta", "local_ocorrencia": "Local de ocorrência do óbito",
            "circunstancia_obito": "Circunstância (mortes por causas externas)",
            "assistencia_medica": "Recebeu assistência médica", "necropsia": "Houve necropsia",
        },
    },
    "fato_obito": {
        "tipo": "fato", "grao": "um óbito não fetal declarado no SIM (2010 a 2023)",
        "descricao": "Fato transacional dos óbitos. Particionada por ano e ordenada por município de residência.",
        "colunas": {
            "id_registro": "Dimensão degenerada: identificador do registro na Silver",
            "sk_tempo": "Chave da data do óbito (dim_tempo)",
            "sk_local_residencia": "Chave do município de residência (dim_local, papel residência)",
            "sk_local_ocorrencia": "Chave do município de ocorrência (dim_local, papel ocorrência)",
            "sk_causa": "Chave da causa básica (dim_causa)",
            "sk_perfil": "Chave do perfil demográfico (dim_perfil)",
            "sk_ocorrencia": "Chave das circunstâncias (dim_ocorrencia)",
            "idade_anos": "Medida não aditiva: idade ao morrer, em anos (média e mediana; nunca somar)",
            "qtd_obitos": "Medida aditiva: 1 por óbito",
            "obito_covid": "Medida aditiva: 1 se a causa básica é COVID-19",
            "covid_mencionada": "Medida aditiva: 1 se a COVID-19 aparece em qualquer linha da declaração",
            "ano": "Ano do óbito (coluna de partição; repete dim_tempo.ano para a poda de partição)",
        },
    },
    "agg_populacao": {
        "tipo": "tabela de apoio", "grao": "ano, UF, sexo e faixa etária quinquenal",
        "descricao": "Projeção da População do IBGE (Revisão 2024). Medida semiaditiva: soma entre UFs, sexos "
                     "e faixas, mas não entre anos.",
        "colunas": {
            "ano": "Ano", "uf": "Sigla da UF", "regiao": "Região", "sexo": "Sexo",
            "faixa_etaria": "Faixa etária quinquenal", "faixa_etaria_ampla": "Faixa etária ampla",
            "populacao": "População projetada em 1º de julho",
        },
    },
    "agg_mensal_uf": {
        "tipo": "agregada", "grao": "ano, mês, UF de residência, sexo e grupo de causa",
        "descricao": "Série mensal de óbitos. Base dos filtros do painel (período, UF ou região, grupo de causa).",
        "colunas": {
            "ano": "Ano", "mes": "Mês", "ano_mes": "Primeiro dia do mês", "uf": "Sigla da UF de residência",
            "regiao": "Região de residência", "sexo": "Sexo", "grupo_causa": "Grande grupo de causa",
            "obitos": "Óbitos (aditiva)", "obitos_covid": "Óbitos com COVID-19 como causa básica (aditiva)",
            "obitos_covid_mencionada": "Óbitos com COVID-19 mencionada (aditiva)",
            "soma_idade": "Soma das idades conhecidas (só para recalcular a idade média)",
            "obitos_idade_conhecida": "Óbitos com idade conhecida (denominador da idade média)",
        },
    },
    "agg_excesso": {
        "tipo": "agregada", "grao": "linha de base, ano, UF, sexo e faixa etária",
        "descricao": "Observado e esperado para o excesso de mortalidade (método da Parte 1: taxas da linha de "
                     "base por UF, sexo e faixa, aplicadas à população do ano; na linha de base principal, "
                     "corrigidas pela tendência das taxas). O P-score é recalculado em qualquer nível: "
                     "100 x (observado - esperado) / esperado.",
        "colunas": {
            "linha_base": "2015-2019 com tendência (principal), 2015-2019 sem tendência (sensibilidade) ou "
                          "2018-2019 (a da Parte 1, para conferência)",
            "ano": "Ano", "uf": "Sigla da UF", "regiao": "Região", "sexo": "Sexo",
            "faixa_etaria": "Faixa etária quinquenal", "faixa_etaria_ampla": "Faixa etária ampla",
            "celula_conhecida": "Sexo e faixa etária conhecidos (só essas células têm população e esperado)",
            "observado": "Óbitos observados (aditiva)", "obitos_covid": "Óbitos por COVID-19 (aditiva)",
            "populacao": "População da célula (vazia nas células com sexo ou idade ignorados)",
            "obitos_base": "Óbitos da célula somados nos anos da linha de base",
            "populacao_base": "População da célula somada nos anos da linha de base",
            "fator_tendencia": "exp(b x (ano - ano central da base)), com b = tendência anual do log da taxa do "
                               "sexo e da faixa no Brasil em 2010-2019; 1 nas linhas de base sem tendência",
            "esperado": "Esperado = taxa da linha de base x fator de tendência x população (para análises por sexo "
                        "ou idade)",
            "var_esperado": "Variância de Poisson do esperado",
            "esperado_ajustado": "Esperado x fator de ignorados da UF (para análises por Brasil, região ou UF)",
            "var_esperado_ajustada": "Variância do esperado ajustado",
        },
    },
    "agg_taxa_padronizada": {
        "tipo": "agregada", "grao": "ano e nível geográfico (Brasil, região ou UF)",
        "descricao": "Taxas por 100 mil habitantes. A padronizada usa o método direto, com a população do "
                     "Brasil em 2020 por sexo e faixa etária. Taxas não são aditivas.",
        "colunas": {
            "nivel": "Brasil, Região ou UF", "regiao": "Região (Brasil no nível nacional)",
            "uf": "Sigla da UF (vazia nos níveis Brasil e Região)", "ano": "Ano",
            "obitos": "Óbitos (todos, inclusive sexo ou idade ignorados)", "obitos_covid": "Óbitos por COVID-19",
            "populacao": "População", "taxa_bruta_100k": "Óbitos por 100 mil habitantes",
            "taxa_covid_bruta_100k": "Óbitos por COVID-19 por 100 mil habitantes",
            "taxa_padronizada_100k": "Taxa padronizada por idade e sexo, corrigida pelos ignorados",
            "taxa_covid_padronizada_100k": "Taxa de COVID-19 padronizada por idade e sexo",
            "fator_ignorados": "Óbitos totais / óbitos com sexo e idade conhecidos",
        },
    },
    "agg_nascimentos_uf_ano": {
        "tipo": "agregada", "grao": "ano e UF de residência da mãe",
        "descricao": "Cruzamento do SIM com o SINASC: denominadores (nascidos vivos) e numeradores das taxas "
                     "de mortalidade infantil e materna, e indicadores do nascimento.",
        "colunas": {
            "ano": "Ano", "uf": "Sigla da UF de residência", "regiao": "Região",
            "nascidos_vivos": "Nascidos vivos (SINASC)",
            "nascidos_peso_informado": "Nascidos vivos com peso informado",
            "nascidos_baixo_peso": "Nascidos com menos de 2.500 g",
            "nascidos_gestacao_informada": "Nascidos vivos com duração da gestação informada",
            "nascidos_prematuros": "Nascidos com menos de 37 semanas",
            "partos_informados": "Nascidos vivos com tipo de parto informado",
            "partos_cesareos": "Nascidos de parto cesáreo",
            "nascidos_maes_adolescentes": "Nascidos de mães com menos de 20 anos",
            "obitos_infantis": "Óbitos com menos de 1 ano de idade (SIM)",
            "obitos_maternos": "Óbitos de mulheres por causa obstétrica (SIM)",
            "taxa_mortalidade_infantil": "Óbitos infantis por mil nascidos vivos",
            "razao_mortalidade_materna": "Óbitos maternos por 100 mil nascidos vivos",
            "pct_baixo_peso": "Percentual de baixo peso entre os nascidos com peso informado",
            "pct_prematuros": "Percentual de prematuros entre os nascidos com gestação informada",
            "pct_cesareas": "Percentual de cesáreas entre os partos informados",
        },
    },
}
DIMENSOES = ["dim_tempo", "dim_local", "dim_causa", "dim_perfil", "dim_ocorrencia"]
AGREGADAS = ["agg_populacao", "agg_mensal_uf", "agg_excesso", "agg_taxa_padronizada", "agg_nascimentos_uf_ano"]
TABELAS = DIMENSOES + ["fato_obito"] + AGREGADAS


def caminho(tabela: str) -> str:
    return f"{GOLD}/{tabela}"


# ---------------------------------------------------------------------------
# Utilidades
# ---------------------------------------------------------------------------
def com_membro_desconhecido(spark: SparkSession, df: DataFrame, sk: str, valores: dict | None = None) -> DataFrame:
    """Acrescenta o membro -1 ("Não informado"): textos viram "Não informado", lógicos falso, o resto nulo."""
    valores = valores or {}
    linha = {}
    for campo in df.schema.fields:
        if campo.name == sk:
            linha[campo.name] = SK_DESCONHECIDO
        elif campo.name in valores:
            linha[campo.name] = valores[campo.name]
        elif isinstance(campo.dataType, T.StringType):
            linha[campo.name] = NAO_INFORMADO
        elif isinstance(campo.dataType, T.BooleanType):
            linha[campo.name] = False
        else:
            linha[campo.name] = None
    anulavel = T.StructType([T.StructField(c.name, c.dataType, True) for c in df.schema.fields])
    membro = spark.createDataFrame([linha], schema=anulavel)
    return membro.unionByName(df)


def chave_substituta(df: DataFrame, sk: str, ordem: list[str]) -> DataFrame:
    """Inteiros 1, 2, 3... na ordem da chave natural (determinístico: mesma chave a cada execução).
    A janela sem partição leva tudo para uma tarefa, o que é aceitável em dimensões de poucos milhares de linhas."""
    w = Window.orderBy(*[F.col(c).asc_nulls_first() for c in ordem])
    return df.select(F.row_number().over(w).cast("int").alias(sk), *df.columns)


def gravar(df: DataFrame, tabela: str) -> None:
    """Tabelas pequenas: um único arquivo Parquet."""
    df.coalesce(1).write.mode("overwrite").parquet(caminho(tabela))


def gravar_fato(df: DataFrame) -> None:
    """Fato particionada por ano, ordenada por município de residência e data, com row groups de 16 MB
    (mesma técnica da Silver: as faixas de sk_local_residencia de cada row group permitem pular blocos
    quando a consulta filtra uma UF)."""
    (df.repartition("ano").sortWithinPartitions("ano", "sk_local_residencia", "sk_tempo")
       .write.mode("overwrite").option("parquet.block.size", ROW_GROUP_BYTES)
       .partitionBy("ano").parquet(caminho("fato_obito")))


# ---------------------------------------------------------------------------
# Dimensões
# ---------------------------------------------------------------------------
def dim_tempo(spark: SparkSession) -> DataFrame:
    d = spark.sql(f"SELECT explode(sequence(DATE'{DATA_INI}', DATE'{DATA_FIM}', INTERVAL 1 DAY)) AS data")
    meses = F.create_map(*[x for i, m in enumerate(MESES, 1) for x in (F.lit(i), F.lit(m))])
    dias = F.create_map(*[x for i, m in enumerate(DIAS, 1) for x in (F.lit(i), F.lit(m))])
    # Semana epidemiológica: semanas de domingo a sábado; a semana pertence ao ano da sua quarta-feira
    # (ou seja, a semana 1 é a que tem pelo menos 4 dias no ano novo).
    quarta = F.date_add(F.date_sub("data", F.dayofweek("data") - 1), 3)
    periodo = F.lit(None).cast("string")
    for nome, anos in config.PERIODOS.items():
        periodo = F.when(F.year("data").between(min(anos), max(anos)), nome).otherwise(periodo)
    t = d.select(
        (F.year("data") * 10000 + F.month("data") * 100 + F.dayofmonth("data")).cast("int").alias("sk_tempo"),
        "data",
        F.year("data").cast("smallint").alias("ano"),
        F.when(F.month("data") <= 6, 1).otherwise(2).cast("tinyint").alias("semestre"),
        F.quarter("data").cast("tinyint").alias("trimestre"),
        F.month("data").cast("tinyint").alias("mes"),
        meses[F.month("data")].alias("nome_mes"),
        F.trunc("data", "month").alias("ano_mes"),
        F.dayofmonth("data").cast("tinyint").alias("dia"),
        F.dayofweek("data").cast("tinyint").alias("dia_semana"),
        dias[F.dayofweek("data")].alias("nome_dia_semana"),
        F.dayofweek("data").isin(1, 7).alias("fim_de_semana"),
        F.year(quarta).cast("smallint").alias("ano_epidemiologico"),
        (F.floor((F.dayofyear(quarta) - 1) / 7) + 1).cast("tinyint").alias("semana_epidemiologica"),
        periodo.alias("periodo"),
        F.year("data").isin(*LINHAS_BASE[LINHA_BASE_PRINCIPAL][0]).alias("linha_base_principal"),
    )
    return com_membro_desconhecido(spark, t, "sk_tempo")


def dim_local(spark: SparkSession) -> DataFrame:
    m = spark.read.parquet(f"{SILVER}/municipios")
    ignorado = F.col("situacao") == "IGNOR"
    sem_coord = ignorado | ((F.col("latitude") == 0) & (F.col("longitude") == 0))
    local = m.select(
        "cod_municipio", "cod_municipio_ibge", "nome_municipio",
        ignorado.alias("municipio_ignorado"),
        F.col("cod_uf").cast("tinyint").alias("cod_uf"), "uf", "uf_nome", "regiao", "mesorregiao", "microrregiao",
        "capital", "amazonia_legal", "faixa_fronteira",
        F.when(~sem_coord, F.col("latitude")).alias("latitude"),
        F.when(~sem_coord, F.col("longitude")).alias("longitude"),
        F.when(~ignorado, F.col("area_km2")).alias("area_km2"),
        "fonte",
    )
    local = chave_substituta(local, "sk_local", ["cod_municipio"])
    return com_membro_desconhecido(spark, local, "sk_local",
                                   {"municipio_ignorado": True, "uf": None, "uf_nome": None, "regiao": None,
                                    "cod_uf": None, "mesorregiao": None, "microrregiao": None})


def dim_causa(spark: SparkSession, obitos: DataFrame) -> DataFrame:
    cid = F.col("causa_basica")
    causas = (obitos.groupBy("causa_basica", "covid_causa_basica")
              .agg(F.first("causa_basica_descricao", ignorenulls=True).alias("descricao"),
                   F.first("causa_basica_categoria", ignorenulls=True).alias("categoria"),
                   F.first("categoria_descricao", ignorenulls=True).alias("categoria_descricao"),
                   F.first("capitulo_cid", ignorenulls=True).alias("capitulo"),
                   F.first("grupo_causa", ignorenulls=True).alias("grupo_causa")))
    codigo_covid = cid.isin(*config.CID_COVID)
    inicio_covid = F.lit(f"{ANO_INICIO_COVID}-01-01").cast("date")
    c = causas.select(
        F.col("causa_basica").alias("cid"), "descricao", "categoria", "categoria_descricao", "capitulo",
        "grupo_causa", F.col("covid_causa_basica").alias("covid"),
        (cid.between("O00", "O99Z") & ~F.substring(cid, 1, 3).isin("O96", "O97")).alias("causa_materna"),
        # Tipo 2: as versões do mesmo código se distinguem pela vigência
        F.when(F.col("covid_causa_basica"), inicio_covid).otherwise(F.lit("1996-01-01").cast("date"))
         .alias("vigencia_inicio"),
        F.when(codigo_covid & ~F.col("covid_causa_basica"), F.date_sub(inicio_covid, 1))
         .otherwise(F.lit("9999-12-31").cast("date")).alias("vigencia_fim"),
    )
    c = chave_substituta(c, "sk_causa", ["cid", "vigencia_inicio"])
    return com_membro_desconhecido(spark, c, "sk_causa")


PERFIL = ["sexo", "faixa_etaria", "faixa_etaria_ampla", "raca_cor", "escolaridade_anos", "estado_civil"]
OCORRENCIA = ["local_ocorrencia", "circunstancia_obito", "assistencia_medica", "necropsia"]


def minidimensao(spark: SparkSession, obitos: DataFrame, sk: str, colunas: list[str]) -> DataFrame:
    d = chave_substituta(obitos.select(*colunas).distinct(), sk, colunas)
    return com_membro_desconhecido(spark, d, sk)


# ---------------------------------------------------------------------------
# Fato
# ---------------------------------------------------------------------------
def fato_obito(obitos: DataFrame, dims: dict[str, DataFrame]) -> DataFrame:
    """Troca as chaves naturais da Silver pelas chaves substitutas (joins com broadcast: todas as dimensões
    têm no máximo alguns milhares de linhas). Chave sem par vira -1."""
    tempo = F.broadcast(dims["dim_tempo"].filter(F.col("sk_tempo") > 0).select("sk_tempo", F.col("data").alias("_data")))
    loc = dims["dim_local"].filter(F.col("sk_local") > 0)
    # Residência: se o município não tem UF (código 000000, ignorado ou exterior), usa o membro
    # "município ignorado" da UF de residência da Silver, para que os totais por UF batam com a Silver.
    loc_res = F.broadcast(loc.select(F.col("sk_local").alias("_sk_res"), F.col("cod_municipio").alias("_cod_res")))
    loc_oco = F.broadcast(loc.select(F.col("sk_local").alias("_sk_oco"), F.col("cod_municipio").alias("_cod_oco")))
    uf_do_mun = F.broadcast(loc.select(F.col("cod_municipio").alias("_cod_m"), F.col("uf").alias("_uf_m")))
    causa = F.broadcast(dims["dim_causa"].filter(F.col("sk_causa") > 0)
                        .select("sk_causa", F.col("cid").alias("_cid"), F.col("covid").alias("_covid")))
    perfil = F.broadcast(dims["dim_perfil"].filter(F.col("sk_perfil") > 0)
                         .select("sk_perfil", *[F.col(c).alias(f"_p_{c}") for c in PERFIL]))
    ocorr = F.broadcast(dims["dim_ocorrencia"].filter(F.col("sk_ocorrencia") > 0)
                        .select("sk_ocorrencia", *[F.col(c).alias(f"_o_{c}") for c in OCORRENCIA]))

    o = (obitos
         .withColumn("_mun_res", F.substring("cod_mun_residencia", 1, 6))
         .join(uf_do_mun, F.col("_cod_m") == F.col("_mun_res"), "left")
         .withColumn("_mun_res", F.when(F.col("_uf_m").isNull() & F.col("cod_uf_residencia").isNotNull(),
                                        F.concat(F.lpad(F.col("cod_uf_residencia").cast("string"), 2, "0"),
                                                 F.lit("0000")))
                                  .otherwise(F.col("_mun_res"))))
    f = (o
         .join(tempo, F.col("_data") == F.col("data_obito"), "left")
         .join(loc_res, F.col("_cod_res") == F.col("_mun_res"), "left")
         .join(loc_oco, F.col("_cod_oco") == F.substring("cod_mun_ocorrencia", 1, 6), "left")
         .join(causa, (F.col("_cid") == F.col("causa_basica")) & (F.col("_covid") == F.col("covid_causa_basica")),
               "left")
         .join(perfil, [F.col(f"_p_{c}").eqNullSafe(F.col(c)) for c in PERFIL], "left")
         .join(ocorr, [F.col(f"_o_{c}").eqNullSafe(F.col(c)) for c in OCORRENCIA], "left"))
    sk = lambda c: F.coalesce(F.col(c), F.lit(SK_DESCONHECIDO)).cast("int")  # noqa: E731
    return f.select(
        "id_registro",
        sk("sk_tempo").alias("sk_tempo"),
        sk("_sk_res").alias("sk_local_residencia"),
        sk("_sk_oco").alias("sk_local_ocorrencia"),
        sk("sk_causa").alias("sk_causa"),
        sk("sk_perfil").alias("sk_perfil"),
        sk("sk_ocorrencia").alias("sk_ocorrencia"),
        F.col("idade_anos").cast("smallint").alias("idade_anos"),
        F.lit(1).cast("tinyint").alias("qtd_obitos"),
        F.col("covid_causa_basica").cast("tinyint").alias("obito_covid"),
        F.col("covid_mencionada").cast("tinyint").alias("covid_mencionada"),
        F.col("ano").cast("smallint").alias("ano"),
    )


# ---------------------------------------------------------------------------
# Agregadas (a partir da fato e das dimensões)
# ---------------------------------------------------------------------------
def estrela(spark: SparkSession) -> DataFrame:
    """A fato com os atributos de dimensão que as agregadas usam (lida da Gold já gravada)."""
    f = spark.read.parquet(caminho("fato_obito"))
    t = spark.read.parquet(caminho("dim_tempo")).select("sk_tempo", F.col("mes").alias("mes"), "ano_mes")
    lr = spark.read.parquet(caminho("dim_local")).select(F.col("sk_local").alias("sk_local_residencia"), "uf", "regiao")
    c = spark.read.parquet(caminho("dim_causa")).select("sk_causa", "grupo_causa", "causa_materna")
    p = spark.read.parquet(caminho("dim_perfil")).select("sk_perfil", "sexo", "faixa_etaria", "faixa_etaria_ampla")
    return (f.join(F.broadcast(t), "sk_tempo").join(F.broadcast(lr), "sk_local_residencia")
             .join(F.broadcast(c), "sk_causa").join(F.broadcast(p), "sk_perfil"))


def agg_populacao(spark: SparkSession) -> DataFrame:
    pop = spark.read.parquet(f"{SILVER}/populacao").filter(F.col("sexo").isin("Masculino", "Feminino"))
    regioes = spark.createDataFrame([(s, r) for _, (s, _n, r) in config.UFS.items()], "uf string, regiao string")
    amplas = F.create_map(*[x for k, v in config.FAIXAS_AMPLAS.items() for x in (F.lit(k), F.lit(v))])
    return (pop.join(F.broadcast(regioes), "uf", "left")
               .select(F.col("ano").cast("smallint").alias("ano"), "uf", "regiao", "sexo", "faixa_etaria",
                       amplas[F.col("faixa_etaria")].alias("faixa_etaria_ampla"),
                       F.col("populacao").cast("long").alias("populacao")))


def agg_mensal_uf(e: DataFrame) -> DataFrame:
    return (e.groupBy("ano", "mes", "ano_mes", "uf", "regiao", "sexo", "grupo_causa")
             .agg(F.sum("qtd_obitos").alias("obitos"), F.sum("obito_covid").alias("obitos_covid"),
                  F.sum("covid_mencionada").alias("obitos_covid_mencionada"),
                  F.sum("idade_anos").alias("soma_idade"), F.count("idade_anos").alias("obitos_idade_conhecida")))


def celulas(e: DataFrame, pop: DataFrame) -> DataFrame:
    """Grade ano x UF x sexo x faixa: células conhecidas (com população) e células com sexo ou idade ignorados."""
    obs = (e.groupBy("ano", "uf", "regiao", "sexo", "faixa_etaria", "faixa_etaria_ampla")
            .agg(F.sum("qtd_obitos").alias("observado"), F.sum("obito_covid").alias("obitos_covid")))
    conhecidas = (pop.join(obs, ["ano", "uf", "regiao", "sexo", "faixa_etaria", "faixa_etaria_ampla"], "left")
                     .fillna(0, ["observado", "obitos_covid"])
                     .withColumn("celula_conhecida", F.lit(True)))
    ignoradas = (obs.filter(~F.col("sexo").isin("Masculino", "Feminino") | (F.col("faixa_etaria") == "Ignorada"))
                    .filter(F.col("uf").isNotNull())
                    .withColumn("populacao", F.lit(None).cast("long"))
                    .withColumn("celula_conhecida", F.lit(False)))
    return conhecidas.unionByName(ignoradas)


def tendencia(cel: DataFrame) -> DataFrame:
    """Tendência anual das taxas de mortalidade por sexo e faixa etária no Brasil: inclinação b da reta de
    mínimos quadrados de log(taxa) contra o ano, em 2010-2019 (exp(b) - 1 = variação anual da taxa).
    É estimada no nível nacional porque nas UFs pequenas as taxas por faixa oscilam muito de um ano a outro."""
    br = (cel.filter(F.col("celula_conhecida") & F.col("ano").isin(*ANOS_TENDENCIA))
             .groupBy("sexo", "faixa_etaria", "ano")
             .agg(F.log(F.sum("observado") / F.sum("populacao")).alias("_log_taxa")))
    return (br.groupBy("sexo", "faixa_etaria")
              .agg((F.covar_pop("ano", "_log_taxa") / F.var_pop("ano")).alias("_b")))


def agg_excesso(cel: DataFrame) -> DataFrame:
    """Esperado por taxas específicas da linha de base (método da Parte 1, src/analise.py), com tendência opcional:
        taxa_base[uf, sexo, faixa] = soma dos óbitos da base / soma da população da base
        fator_tendencia = exp(b[sexo, faixa] x (ano - ano central da base))   (1 nas linhas de base sem tendência)
        esperado = taxa_base x fator_tendencia x população do ano
        Var(esperado) = (pop / pop_base)^2 x óbitos_base x fator_tendencia^2   (só a variação de Poisson)
        k_uf = óbitos totais da base / óbitos conhecidos da base   (corrige os ignorados nas análises geográficas)
    """
    chave = ["uf", "sexo", "faixa_etaria"]
    b = tendencia(cel)
    saidas = []
    for nome, (anos, com_tendencia) in LINHAS_BASE.items():
        centro = sum(anos) / len(anos)
        na_base = F.col("ano").isin(*anos)
        base = (cel.filter(na_base & F.col("celula_conhecida")).groupBy(*chave)
                   .agg(F.sum("observado").alias("obitos_base"), F.sum("populacao").alias("populacao_base")))
        k = (cel.filter(na_base).groupBy("uf")
                .agg((F.sum("observado") / F.sum(F.when(F.col("celula_conhecida"), F.col("observado")))).alias("_k")))
        fator = F.exp(F.col("_b") * (F.col("ano") - F.lit(centro))) if com_tendencia else F.lit(1.0)
        g = (cel.join(base, chave, "left").join(k, "uf", "left").join(F.broadcast(b), ["sexo", "faixa_etaria"], "left")
                .withColumn("fator_tendencia", F.when(F.col("celula_conhecida"), fator))
                .withColumn("esperado", F.when(F.col("celula_conhecida"),
                                               F.col("obitos_base") / F.col("populacao_base") * F.col("populacao")
                                               * F.col("fator_tendencia"))
                                         .otherwise(F.lit(0.0)))
                .withColumn("var_esperado", F.when(F.col("celula_conhecida"),
                                                   F.pow(F.col("populacao") / F.col("populacao_base"), 2)
                                                   * F.col("obitos_base") * F.pow(F.col("fator_tendencia"), 2))
                                             .otherwise(F.lit(0.0)))
                .withColumn("esperado_ajustado", F.col("esperado") * F.col("_k"))
                .withColumn("var_esperado_ajustada", F.col("var_esperado") * F.pow(F.col("_k"), 2))
                .withColumn("linha_base", F.lit(nome)))
        saidas.append(g.select("linha_base", "ano", "uf", "regiao", "sexo", "faixa_etaria", "faixa_etaria_ampla",
                               "celula_conhecida", F.col("observado").cast("long"),
                               F.col("obitos_covid").cast("long"), "populacao",
                               F.when(F.col("celula_conhecida"), F.col("obitos_base")).cast("long").alias("obitos_base"),
                               F.when(F.col("celula_conhecida"), F.col("populacao_base")).cast("long")
                                .alias("populacao_base"),
                               "fator_tendencia", "esperado", "var_esperado", "esperado_ajustado",
                               "var_esperado_ajustada"))
    return saidas[0].unionByName(saidas[1]).unionByName(saidas[2])


def agg_taxa_padronizada(cel: DataFrame) -> DataFrame:
    """Taxa padronizada por idade e sexo (método direto, população-padrão Brasil 2020), corrigida pela
    proporção de ignorados (como em src/analise.py da Parte 1), nos níveis Brasil, região e UF."""
    conh = cel.filter("celula_conhecida")
    padrao = (conh.filter(F.col("ano") == ANO_PADRAO).groupBy("sexo", "faixa_etaria")
                  .agg(F.sum("populacao").alias("pop_padrao")))
    total_padrao = padrao.agg(F.sum("pop_padrao")).first()[0]
    niveis = {"Brasil": [], "Região": ["regiao"], "UF": ["uf", "regiao"]}
    saidas = []
    for nivel, geo in niveis.items():
        por = ["ano"] + geo
        c = (conh.groupBy(*por, "sexo", "faixa_etaria")
                 .agg(F.sum("observado").alias("o"), F.sum("obitos_covid").alias("oc"), F.sum("populacao").alias("p"))
                 .join(F.broadcast(padrao), ["sexo", "faixa_etaria"])
                 .groupBy(*por)
                 .agg((1e5 * F.sum(F.col("o") / F.col("p") * F.col("pop_padrao")) / total_padrao).alias("_tp"),
                      (1e5 * F.sum(F.col("oc") / F.col("p") * F.col("pop_padrao")) / total_padrao).alias("_tpc"),
                      F.sum("o").alias("_conhecidos"), F.sum("p").alias("populacao")))
        tot = cel.groupBy(*por).agg(F.sum("observado").alias("obitos"), F.sum("obitos_covid").alias("obitos_covid"))
        t = (c.join(tot, por)
              .withColumn("fator_ignorados", F.col("obitos") / F.col("_conhecidos"))
              .select(F.lit(nivel).alias("nivel"),
                      (F.col("regiao") if "regiao" in geo else F.lit("Brasil")).alias("regiao"),
                      (F.col("uf") if "uf" in geo else F.lit(None).cast("string")).alias("uf"),
                      "ano", F.col("obitos").cast("long"), F.col("obitos_covid").cast("long"), "populacao",
                      (1e5 * F.col("obitos") / F.col("populacao")).alias("taxa_bruta_100k"),
                      (1e5 * F.col("obitos_covid") / F.col("populacao")).alias("taxa_covid_bruta_100k"),
                      (F.col("_tp") * F.col("fator_ignorados")).alias("taxa_padronizada_100k"),
                      F.col("_tpc").alias("taxa_covid_padronizada_100k"), "fator_ignorados"))
        saidas.append(t)
    return saidas[0].unionByName(saidas[1]).unionByName(saidas[2])


def agg_nascimentos_uf_ano(spark: SparkSession, e: DataFrame) -> DataFrame:
    n = spark.read.parquet(f"{SILVER}/nascimentos")
    nasc = (n.groupBy(F.col("ano").cast("smallint").alias("ano"), F.col("uf_residencia").alias("uf"))
             .agg(F.count("*").alias("nascidos_vivos"),
                  F.count("baixo_peso").alias("nascidos_peso_informado"),
                  F.sum(F.col("baixo_peso").cast("int")).alias("nascidos_baixo_peso"),
                  F.count("prematuro").alias("nascidos_gestacao_informada"),
                  F.sum(F.col("prematuro").cast("int")).alias("nascidos_prematuros"),
                  F.sum((F.col("tipo_parto") != "Ignorado").cast("int")).alias("partos_informados"),
                  F.sum((F.col("tipo_parto") == "Cesáreo").cast("int")).alias("partos_cesareos"),
                  F.sum((F.col("idade_mae") < 20).cast("int")).alias("nascidos_maes_adolescentes")))
    obitos = (e.groupBy("ano", "uf")
               .agg(F.sum(F.when(F.col("idade_anos") == 0, F.col("qtd_obitos")).otherwise(0)).alias("obitos_infantis"),
                    F.sum(F.when(F.col("causa_materna") & (F.col("sexo") == "Feminino"), F.col("qtd_obitos"))
                           .otherwise(0)).alias("obitos_maternos")))
    regioes = spark.createDataFrame([(s, r) for _, (s, _n, r) in config.UFS.items()], "uf string, regiao string")
    j = nasc.join(obitos, ["ano", "uf"], "left").fillna(0, ["obitos_infantis", "obitos_maternos"])
    j = j.join(F.broadcast(regioes), "uf", "left")
    pct = lambda a, b: F.round(100 * F.col(a) / F.col(b), 2)  # noqa: E731
    return j.select(
        "ano", "uf", "regiao", "nascidos_vivos", "nascidos_peso_informado", "nascidos_baixo_peso",
        "nascidos_gestacao_informada", "nascidos_prematuros", "partos_informados", "partos_cesareos",
        "nascidos_maes_adolescentes", F.col("obitos_infantis").cast("long"), F.col("obitos_maternos").cast("long"),
        F.round(1000 * F.col("obitos_infantis") / F.col("nascidos_vivos"), 2).alias("taxa_mortalidade_infantil"),
        F.round(1e5 * F.col("obitos_maternos") / F.col("nascidos_vivos"), 1).alias("razao_mortalidade_materna"),
        pct("nascidos_baixo_peso", "nascidos_peso_informado").alias("pct_baixo_peso"),
        pct("nascidos_prematuros", "nascidos_gestacao_informada").alias("pct_prematuros"),
        pct("partos_cesareos", "partos_informados").alias("pct_cesareas"),
    )


# ---------------------------------------------------------------------------
# Catálogo (Hive Metastore) e dicionário
# ---------------------------------------------------------------------------
def _sql_texto(s: str) -> str:
    return s.replace("\\", "\\\\").replace("'", "\\'")


def ddl_catalogo() -> list[str]:
    """Comandos que registram a Gold no Hive Metastore como tabelas externas (apagar a tabela no catálogo
    não apaga os dados). O banco aponta para uma pasta própria e vazia: DROP DATABASE ... CASCADE apaga a
    pasta do banco, e ela não pode ser a da Gold."""
    cmds = [f"CREATE DATABASE IF NOT EXISTS {BANCO_DW} COMMENT 'Data warehouse da mortalidade no Brasil "
            f"(SIM, SINASC e IBGE, 2010 a 2023)' LOCATION '{GOLD}/_catalogo'"]
    for t in TABELAS:
        d = DICIONARIO[t]
        cmds.append(f"DROP TABLE IF EXISTS {BANCO_DW}.{t}")
        # Schema e partição (ano=AAAA) são lidos dos próprios arquivos Parquet; MSCK cadastra as partições
        cmds.append(f"CREATE TABLE {BANCO_DW}.{t} USING parquet LOCATION '{caminho(t)}' "
                    f"COMMENT '{_sql_texto(d['tipo'] + '. Grão: ' + d['grao'] + '. ' + d['descricao'])}'")
        if t == "fato_obito":
            cmds.append(f"MSCK REPAIR TABLE {BANCO_DW}.{t}")
        for col, desc in d["colunas"].items():
            if not (t == "fato_obito" and col == "ano"):   # coluna de partição não aceita ALTER COLUMN
                cmds.append(f"ALTER TABLE {BANCO_DW}.{t} ALTER COLUMN {col} COMMENT '{_sql_texto(desc)}'")
    return cmds


def registrar_catalogo(spark: SparkSession) -> None:
    cmds = ddl_catalogo()
    DIR_WAREHOUSE.mkdir(exist_ok=True)
    (DIR_WAREHOUSE / "catalogo.sql").write_text(
        "-- Registro da Gold no Hive Metastore (gerado por spark/gold.py; não editar à mão)\n\n"
        + ";\n".join(cmds) + ";\n", encoding="utf-8")
    for c in cmds:
        spark.sql(c)


def gerar_dicionario(spark: SparkSession) -> pd.DataFrame:
    """Dicionário da Gold a partir do schema real das tabelas: warehouse/dicionario_gold.{csv,md}."""
    linhas, partes = [], ["# Dicionário da camada Gold\n",
                          "Gerado por `spark/gold.py` a partir do schema real das tabelas registradas no banco "
                          f"`{BANCO_DW}` do Hive Metastore. Caminho no HDFS: `/datalake/gold/<tabela>`.\n"]
    for t in TABELAS:
        d = DICIONARIO[t]
        df = spark.table(f"{BANCO_DW}.{t}")
        n = df.count()
        partes += [f"\n## {t}\n", f"- **Tipo:** {d['tipo']}", f"- **Grão:** {d['grao']}",
                   f"- **Linhas:** {n:,}".replace(",", "."), f"- **Descrição:** {d['descricao']}\n",
                   "| Coluna | Tipo | Papel | Descrição |", "|---|---|---|---|"]
        for campo in df.schema.fields:
            c = campo.name
            if c.startswith("sk_") and (t.startswith("dim_") and c == f"sk_{t[4:]}"):
                papel = "chave primária (substituta)"
            elif c.startswith("sk_"):
                papel = "chave estrangeira"
            elif t == "fato_obito" and c in ("qtd_obitos", "obito_covid", "covid_mencionada"):
                papel = "medida aditiva"
            elif t == "fato_obito" and c == "idade_anos":
                papel = "medida não aditiva"
            elif t == "fato_obito" and c == "id_registro":
                papel = "dimensão degenerada"
            elif t == "fato_obito" and c == "ano":
                papel = "partição"
            else:
                papel = "atributo" if t.startswith("dim_") else "coluna"
            desc = d["colunas"].get(c, "")
            linhas.append({"tabela": t, "tipo_tabela": d["tipo"], "grao": d["grao"], "linhas": n, "coluna": c,
                           "tipo": campo.dataType.simpleString(), "papel": papel, "descricao": desc})
            partes.append(f"| `{c}` | {campo.dataType.simpleString()} | {papel} | {desc} |")
    dic = pd.DataFrame(linhas)
    DIR_WAREHOUSE.mkdir(exist_ok=True)
    dic.to_csv(DIR_WAREHOUSE / "dicionario_gold.csv", index=False)
    (DIR_WAREHOUSE / "dicionario_gold.md").write_text("\n".join(partes) + "\n", encoding="utf-8")
    return dic


# ---------------------------------------------------------------------------
# Execução
# ---------------------------------------------------------------------------
def executar(spark: SparkSession | None = None) -> dict:
    spark = spark or iniciar_spark("gold", catalogo=True)
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")
    sc = spark.sparkContext
    tempos: dict[str, float] = {}

    def etapa(nome):
        sc.setJobDescription(f"gold: {nome}")
        return time.perf_counter()

    obitos = spark.read.parquet(f"{SILVER}/obitos")

    t0 = etapa("dimensões")
    dims = {"dim_tempo": dim_tempo(spark), "dim_local": dim_local(spark), "dim_causa": dim_causa(spark, obitos),
            "dim_perfil": minidimensao(spark, obitos, "sk_perfil", PERFIL),
            "dim_ocorrencia": minidimensao(spark, obitos, "sk_ocorrencia", OCORRENCIA)}
    for nome, df in dims.items():
        gravar(df, nome)
    dims = {nome: spark.read.parquet(caminho(nome)) for nome in dims}   # relê: chaves fixas daqui em diante
    tempos["dimensões"] = time.perf_counter() - t0

    t0 = etapa("fato_obito")
    gravar_fato(fato_obito(obitos, dims))
    tempos["fato_obito"] = time.perf_counter() - t0

    t0 = etapa("agregadas")
    e = estrela(spark)
    pop = agg_populacao(spark)
    gravar(pop, "agg_populacao")
    pop = spark.read.parquet(caminho("agg_populacao"))
    gravar(agg_mensal_uf(e), "agg_mensal_uf")
    cel = celulas(e, pop).cache()
    gravar(agg_excesso(cel), "agg_excesso")
    gravar(agg_taxa_padronizada(cel), "agg_taxa_padronizada")
    cel.unpersist()
    gravar(agg_nascimentos_uf_ano(spark, e), "agg_nascimentos_uf_ano")
    tempos["agregadas"] = time.perf_counter() - t0

    t0 = etapa("catálogo e dicionário")
    registrar_catalogo(spark)
    gerar_dicionario(spark)
    tempos["catálogo e dicionário"] = time.perf_counter() - t0
    sc.setJobDescription(None)

    print("Tempos (s):", {k: round(v, 1) for k, v in tempos.items()})
    return tempos


def so_catalogo(spark: SparkSession | None = None) -> None:
    """Registra no catálogo e regenera o dicionário sem regravar os dados (Gold já gravada no HDFS)."""
    spark = spark or iniciar_spark("gold_catalogo", catalogo=True)
    registrar_catalogo(spark)
    gerar_dicionario(spark)


if __name__ == "__main__":
    inicio = time.perf_counter()
    if sys.argv[1:] == ["catalogo"]:   # spark-submit spark/gold.py catalogo
        so_catalogo()
    else:
        executar()
    print(f"Gold concluída em {time.perf_counter() - inicio:.0f} s")
