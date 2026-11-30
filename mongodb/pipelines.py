"""
As 10 consultas analíticas reescritas como pipelines de agregação do MongoDB (banco dw_mortalidade).

Mesmas perguntas, mesmos filtros e mesmas colunas de warehouse/consultas.sql (Spark SQL) e
supabase/consultas.sql (PostgreSQL). Equivalências usadas:
    WHERE -> $match          GROUP BY -> $group          SELECT -> $project        ORDER BY -> $sort
    RANK / LAG / AVG OVER    -> $setWindowFields ($rank, $shift, $avg com janela de documentos)
    UNION ALL                -> $facet + $concatArrays     GROUPING SETS -> $facet (um ramo por conjunto)
    JOIN com outra tabela    -> $lookup (C6 junta excesso e taxa padronizada)
C1, C4, C5, C6 e C8 usam as coleções de agregados (completas); C2, C3, C7, C9 e C10 usam a coleção de
fatos obitos (recorte: Amazonas e Sergipe), em que as dimensões estão embutidas e dispensam $lookup.

Uso:
    from mongodb.pipelines import CONSULTAS, executar
    df = executar(db, "C3")          # DataFrame com as mesmas colunas da consulta SQL
"""
from __future__ import annotations

import pandas as pd

LINHA_BASE = "2015-2019 com tendência"
Z95 = 1.959964


# ---------------------------------------------------------------------------
# Expressões auxiliares
# ---------------------------------------------------------------------------
def arred(expr, casas: int):
    return {"$round": [expr, casas]}


def razao(num, den, fator=1):
    """fator x num / den (nulo se o denominador for nulo ou zero, como a divisão no SQL com NULLIF)."""
    return {"$cond": [{"$in": [den, [0, None]]}, None, {"$divide": [{"$multiply": [fator, num]}, den]}]}


def menos(a, b):
    return {"$subtract": [a, b]}


def ic95(obs, esp, var, sinal: int):
    """100 x (obs - esp -/+ 1,96 x raiz(obs + var)) / esp: limites do intervalo de 95% do P-score."""
    margem = {"$multiply": [Z95, {"$sqrt": {"$add": [obs, var]}}]}
    excesso = menos(obs, esp)
    return razao({"$add": [excesso, margem]} if sinal > 0 else menos(excesso, margem), esp, 100)


def soma_excesso(chave):
    return {"$group": {"_id": chave, "obs": {"$sum": "$observado"}, "esp": {"$sum": "$esperado_ajustado"},
                       "var": {"$sum": "$var_esperado_ajustada"}}}


# ---------------------------------------------------------------------------
# As 10 consultas: número -> (coleção, pipeline, colunas na ordem da consulta SQL)
# ---------------------------------------------------------------------------
CONSULTAS: dict[str, tuple[str, list, list]] = {}

# C1 | Excesso de mortalidade no Brasil por ano, com intervalo de 95%
CONSULTAS["C1"] = ("agg_excesso", [
    {"$match": {"linha_base": LINHA_BASE}},
    soma_excesso("$ano"),
    {"$project": {"_id": 0, "ano": "$_id", "observado": "$obs",
                  "esperado": arred("$esp", 0), "excesso": arred(menos("$obs", "$esp"), 0),
                  "p_score": arred(razao(menos("$obs", "$esp"), "$esp", 100), 2),
                  "p_score_ic95_inf": arred(ic95("$obs", "$esp", "$var", -1), 2),
                  "p_score_ic95_sup": arred(ic95("$obs", "$esp", "$var", +1), 2)}},
    {"$sort": {"ano": 1}},
], ["ano", "observado", "esperado", "excesso", "p_score", "p_score_ic95_inf", "p_score_ic95_sup"])

# C2 | Ranking dos anos pelo total de óbitos e variação em relação ao ano anterior
CONSULTAS["C2"] = ("obitos", [
    {"$group": {"_id": "$tempo.ano", "obitos": {"$sum": 1}}},
    {"$setWindowFields": {"sortBy": {"obitos": -1}, "output": {"posicao": {"$rank": {}}}}},
    {"$setWindowFields": {"sortBy": {"_id": 1},
                          "output": {"anterior": {"$shift": {"output": "$obitos", "by": -1}}}}},
    {"$project": {"_id": 0, "ano": "$_id", "obitos": 1, "posicao": 1,
                  "variacao_pct_ano_anterior": arred(razao(menos("$obitos", "$anterior"), "$anterior", 100), 2)}},
    {"$sort": {"ano": 1}},
], ["ano", "obitos", "posicao", "variacao_pct_ano_anterior"])

# C3 | Participação da COVID-19 no total de óbitos
CONSULTAS["C3"] = ("obitos", [
    {"$match": {"tempo.ano": {"$gte": 2020}}},
    {"$group": {"_id": "$tempo.ano", "obitos": {"$sum": 1}, "obitos_covid": {"$sum": "$obito_covid"},
                "obitos_covid_mencionada": {"$sum": "$covid_mencionada"}}},
    {"$project": {"_id": 0, "ano": "$_id", "obitos": 1, "obitos_covid": 1,
                  "pct_covid_causa_basica": arred(razao("$obitos_covid", "$obitos", 100), 2),
                  "obitos_covid_mencionada": 1,
                  "pct_covid_mencionada": arred(razao("$obitos_covid_mencionada", "$obitos", 100), 2)}},
    {"$sort": {"ano": 1}},
], ["ano", "obitos", "obitos_covid", "pct_covid_causa_basica", "obitos_covid_mencionada", "pct_covid_mencionada"])

# C4 | UFs e regiões com os maiores P-scores na pandemia (2020-2022)
CONSULTAS["C4"] = ("agg_excesso", [
    {"$match": {"linha_base": LINHA_BASE, "ano": {"$gte": 2020, "$lte": 2022}}},
    soma_excesso({"uf": "$uf", "regiao": "$regiao"}),
    {"$set": {"razao": {"$divide": [menos("$obs", "$esp"), "$esp"]}, "exc": menos("$obs", "$esp")}},
    {"$setWindowFields": {"sortBy": {"razao": -1}, "output": {"posicao_brasil": {"$rank": {}}}}},
    {"$setWindowFields": {"partitionBy": "$_id.regiao", "sortBy": {"razao": -1},
                          "output": {"posicao_regiao": {"$rank": {}},
                                     "exc_regiao": {"$sum": "$exc", "window": {"documents": ["unbounded", "unbounded"]}},
                                     "esp_regiao": {"$sum": "$esp", "window": {"documents": ["unbounded", "unbounded"]}}}}},
    {"$project": {"_id": 0, "uf": "$_id.uf", "regiao": "$_id.regiao", "observado": "$obs",
                  "esperado": arred("$esp", 0), "p_score": arred({"$multiply": [100, "$razao"]}, 2),
                  "posicao_brasil": 1, "posicao_regiao": 1,
                  "p_score_regiao": arred(razao("$exc_regiao", "$esp_regiao", 100), 2)}},
    {"$sort": {"posicao_brasil": 1}},
], ["uf", "regiao", "observado", "esperado", "p_score", "posicao_brasil", "posicao_regiao", "p_score_regiao"])

# C5 | Excesso de mortalidade por faixa etária na pandemia (2020-2022)
CONSULTAS["C5"] = ("agg_excesso", [
    {"$match": {"linha_base": LINHA_BASE, "ano": {"$gte": 2020, "$lte": 2022}, "celula_conhecida": True}},
    {"$group": {"_id": "$faixa_etaria_ampla", "obs": {"$sum": "$observado"}, "esp": {"$sum": "$esperado"},
                "obitos_covid": {"$sum": "$obitos_covid"}}},
    {"$project": {"_id": 0, "faixa_etaria_ampla": "$_id", "observado": "$obs", "esperado": arred("$esp", 0),
                  "excesso": arred(menos("$obs", "$esp"), 0),
                  "p_score": arred(razao(menos("$obs", "$esp"), "$esp", 100), 2), "obitos_covid": 1}},
    {"$sort": {"faixa_etaria_ampla": 1}},
], ["faixa_etaria_ampla", "observado", "esperado", "excesso", "p_score", "obitos_covid"])

# C6 | Em 2023 a mortalidade voltou ao nível esperado? (excesso + taxa padronizada, com $lookup)
_ic_inf = menos(menos("$obs", "$esp"), {"$multiply": [Z95, {"$sqrt": {"$add": ["$obs", "$var"]}}]})
_ic_sup = {"$add": [menos("$obs", "$esp"), {"$multiply": [Z95, {"$sqrt": {"$add": ["$obs", "$var"]}}]}]}
CONSULTAS["C6"] = ("agg_excesso", [
    {"$match": {"linha_base": LINHA_BASE, "ano": 2023}},
    {"$facet": {"regioes": [soma_excesso("$regiao")], "brasil": [soma_excesso("Brasil")]}},
    {"$project": {"linhas": {"$concatArrays": ["$brasil", "$regioes"]}}},
    {"$unwind": "$linhas"},
    {"$replaceRoot": {"newRoot": "$linhas"}},
    {"$lookup": {"from": "agg_taxa_padronizada", "let": {"r": "$_id"}, "as": "tp", "pipeline": [
        {"$match": {"$expr": {"$and": [{"$eq": ["$regiao", "$$r"]}, {"$in": ["$nivel", ["Brasil", "Região"]]},
                                       {"$in": ["$ano", [2019, 2023]]}]}}},
        {"$group": {"_id": None,
                    "tp_2023": {"$max": {"$cond": [{"$eq": ["$ano", 2023]}, "$taxa_padronizada_100k", None]}},
                    "tp_2019": {"$max": {"$cond": [{"$eq": ["$ano", 2019]}, "$taxa_padronizada_100k", None]}}}}]}},
    {"$unwind": "$tp"},
    {"$project": {"_id": 0, "regiao": "$_id", "observado_2023": "$obs", "esperado_2023": arred("$esp", 0),
                  "p_score": arred(razao(menos("$obs", "$esp"), "$esp", 100), 2),
                  "p_score_ic95_inf": arred(razao(_ic_inf, "$esp", 100), 2),
                  "p_score_ic95_sup": arred(razao(_ic_sup, "$esp", 100), 2),
                  "situacao": {"$switch": {"branches": [{"case": {"$gt": [_ic_inf, 0]}, "then": "acima do esperado"},
                                                        {"case": {"$lt": [_ic_sup, 0]}, "then": "abaixo do esperado"}],
                                           "default": "dentro do esperado"}},
                  "taxa_padronizada_2023": arred("$tp.tp_2023", 1),
                  "taxa_padronizada_2019": arred("$tp.tp_2019", 1),
                  "variacao_pct_taxa_padronizada_vs_2019": arred(razao(menos("$tp.tp_2023", "$tp.tp_2019"), "$tp.tp_2019", 100), 2),
                  "ordem": {"$cond": [{"$eq": ["$_id", "Brasil"]}, 0, 1]}}},
    {"$sort": {"ordem": 1, "regiao": 1}},
], ["regiao", "observado_2023", "esperado_2023", "p_score", "p_score_ic95_inf", "p_score_ic95_sup", "situacao",
    "taxa_padronizada_2023", "taxa_padronizada_2019", "variacao_pct_taxa_padronizada_vs_2019"])

# C7 | Série mensal: média móvel de 12 meses e meses de pico
CONSULTAS["C7"] = ("obitos", [
    {"$group": {"_id": "$tempo.ano_mes", "ano": {"$first": "$tempo.ano"}, "mes": {"$first": "$tempo.mes"},
                "obitos": {"$sum": 1}, "obitos_covid": {"$sum": "$obito_covid"}}},
    {"$setWindowFields": {"sortBy": {"_id": 1},
                          "output": {"media": {"$avg": "$obitos", "window": {"documents": [-11, 0]}}}}},
    {"$setWindowFields": {"sortBy": {"obitos": -1}, "output": {"posicao_pico": {"$rank": {}}}}},
    {"$project": {"_id": 0, "ano_mes": "$_id", "ano": 1, "mes": 1, "obitos": 1, "obitos_covid": 1,
                  "media_movel_12m": arred("$media", 0), "posicao_pico": 1}},
    {"$sort": {"ano_mes": 1}},
], ["ano_mes", "ano", "mes", "obitos", "obitos_covid", "media_movel_12m", "posicao_pico"])

# C8 | Mortalidade materna e infantil por região e ano (SIM com SINASC)
CONSULTAS["C8"] = ("agg_nascimentos_uf_ano", [
    {"$match": {"regiao": {"$ne": None}}},
    {"$group": {"_id": {"ano": "$ano", "regiao": "$regiao"}, "nascidos_vivos": {"$sum": "$nascidos_vivos"},
                "obitos_maternos": {"$sum": "$obitos_maternos"}, "obitos_infantis": {"$sum": "$obitos_infantis"}}},
    {"$project": {"_id": 0, "ano": "$_id.ano", "regiao": "$_id.regiao", "nascidos_vivos": 1, "obitos_maternos": 1,
                  "razao_mortalidade_materna": arred(razao("$obitos_maternos", "$nascidos_vivos", 100000), 1),
                  "obitos_infantis": 1,
                  "taxa_mortalidade_infantil": arred(razao("$obitos_infantis", "$nascidos_vivos", 1000), 2)}},
    {"$sort": {"regiao": 1, "ano": 1}},
], ["ano", "regiao", "nascidos_vivos", "obitos_maternos", "razao_mortalidade_materna", "obitos_infantis",
    "taxa_mortalidade_infantil"])

# C9 | Local do óbito e óbito fora do município de residência, por período
_fora = {"$cond": [{"$and": [{"$ne": ["$local_obito.sk_local", "$residencia.sk_local"]},
                             {"$not": ["$residencia.municipio_ignorado"]},
                             {"$not": ["$local_obito.municipio_ignorado"]}]}, 1, 0]}
CONSULTAS["C9"] = ("obitos", [
    {"$group": {"_id": {"periodo": "$tempo.periodo", "local": "$atendimento.local"},
                "obitos": {"$sum": 1}, "fora": {"$sum": _fora}}},
    {"$setWindowFields": {"partitionBy": "$_id.periodo",
                          "output": {"total_periodo": {"$sum": "$obitos"}}}},
    {"$project": {"_id": 0, "periodo": "$_id.periodo", "local_ocorrencia": "$_id.local", "obitos": 1,
                  "pct_no_periodo": arred(razao("$obitos", "$total_periodo", 100), 2),
                  "pct_fora_municipio_residencia": arred(razao("$fora", "$obitos", 100), 2)}},
    {"$sort": {"periodo": 1, "obitos": -1}},
], ["periodo", "local_ocorrencia", "obitos", "pct_no_periodo", "pct_fora_municipio_residencia"])

# C10 | COVID-19 por raça/cor e escolaridade (2020-2022): GROUPING SETS -> $facet
def _ramo(campo: str, rotulo: str) -> list:
    return [
        {"$group": {"_id": f"$perfil.{campo}", "obitos": {"$sum": 1}, "obitos_covid": {"$sum": "$obito_covid"},
                    "idade_covid": {"$avg": {"$cond": [{"$eq": ["$obito_covid", 1]}, "$idade", None]}},
                    "idade_outras": {"$avg": {"$cond": [{"$eq": ["$obito_covid", 0]}, "$idade", None]}}}},
        {"$set": {"dimensao": rotulo}},
    ]


CONSULTAS["C10"] = ("obitos", [
    {"$match": {"tempo.ano": {"$gte": 2020, "$lte": 2022}}},
    {"$facet": {"raca": _ramo("raca_cor", "Raça/cor"), "escolaridade": _ramo("escolaridade", "Escolaridade")}},
    {"$project": {"linhas": {"$concatArrays": ["$raca", "$escolaridade"]}}},
    {"$unwind": "$linhas"},
    {"$replaceRoot": {"newRoot": "$linhas"}},
    {"$project": {"_id": 0, "dimensao": 1, "categoria": "$_id", "obitos": 1, "obitos_covid": 1,
                  "pct_covid_nos_obitos": arred(razao("$obitos_covid", "$obitos", 100), 2),
                  "idade_media_covid": arred("$idade_covid", 1),
                  "idade_media_outras_causas": arred("$idade_outras", 1)}},
    {"$sort": {"dimensao": -1, "categoria": 1}},
], ["dimensao", "categoria", "obitos", "obitos_covid", "pct_covid_nos_obitos", "idade_media_covid",
    "idade_media_outras_causas"])


def executar(db, numero: str) -> pd.DataFrame:
    """Roda a consulta no MongoDB e devolve um DataFrame com as colunas na ordem da consulta SQL."""
    colecao, pipeline, colunas = CONSULTAS[numero]
    docs = list(db[colecao].aggregate(pipeline, allowDiskUse=True))
    return pd.DataFrame(docs, columns=colunas)


def explicar(db, numero: str, verbosidade: str = "executionStats") -> dict:
    """explain() do pipeline (tempo no servidor e uso de índices)."""
    colecao, pipeline, _ = CONSULTAS[numero]
    return db.command("explain", {"aggregate": colecao, "pipeline": pipeline, "cursor": {}}, verbosity=verbosidade)
