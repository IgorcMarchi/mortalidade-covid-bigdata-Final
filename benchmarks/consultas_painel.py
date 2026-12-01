"""
Três consultas típicas do painel (experimento E12), com os três filtros aplicados no banco (período, UF e
categoria), escritas nas três tecnologias. Ao contrário das 10 consultas analíticas, são seletivas: é
aqui que os índices do PostgreSQL e do MongoDB fazem diferença.

P1  fato (recorte): óbitos por mês no Amazonas, 2020 a 2022, por doenças do aparelho respiratório
P2  agregada mensal: óbitos por mês no Amazonas, 2020 a 2022, grupo COVID-19 (soma dos sexos)
P3  agregada de taxas (o mapa coroplético): taxa padronizada e bruta de cada UF em 2021
"""
from __future__ import annotations

UF, ANO_INI, ANO_FIM = "AM", 2020, 2022
GRUPO_FATO, GRUPO_AGG, ANO_MAPA = "Aparelho respiratório", "COVID-19", 2021

SPARK = {
    "P1": f"""SELECT t.ano, t.mes, SUM(f.qtd_obitos) AS obitos
              FROM fato_obito f
              JOIN dim_tempo t ON t.sk_tempo = f.sk_tempo
              JOIN dim_local l ON l.sk_local = f.sk_local_residencia
              JOIN dim_causa c ON c.sk_causa = f.sk_causa
              WHERE f.ano BETWEEN {ANO_INI} AND {ANO_FIM} AND l.uf = '{UF}' AND c.grupo_causa = '{GRUPO_FATO}'
              GROUP BY t.ano, t.mes ORDER BY t.ano, t.mes""",
    "P2": f"""SELECT ano, mes, SUM(obitos) AS obitos, SUM(obitos_covid) AS obitos_covid
              FROM agg_mensal_uf
              WHERE uf = '{UF}' AND grupo_causa = '{GRUPO_AGG}' AND ano BETWEEN {ANO_INI} AND {ANO_FIM}
              GROUP BY ano, mes ORDER BY ano, mes""",
    "P3": f"""SELECT uf, regiao, ROUND(taxa_padronizada_100k, 2) AS taxa_padronizada_100k,
                     ROUND(taxa_bruta_100k, 2) AS taxa_bruta_100k
              FROM agg_taxa_padronizada WHERE nivel = 'UF' AND ano = {ANO_MAPA} ORDER BY uf""",
}
# PostgreSQL: o mesmo SQL (search_path = dw); ROUND sobre numeric já funciona
POSTGRES = dict(SPARK)

MONGO = {
    "P1": ("obitos", [
        {"$match": {"tempo.ano": {"$gte": ANO_INI, "$lte": ANO_FIM}, "residencia.uf": UF, "causa.grupo": GRUPO_FATO}},
        {"$group": {"_id": {"ano": "$tempo.ano", "mes": "$tempo.mes"}, "obitos": {"$sum": 1}}},
        {"$project": {"_id": 0, "ano": "$_id.ano", "mes": "$_id.mes", "obitos": 1}},
        {"$sort": {"ano": 1, "mes": 1}},
    ], ["ano", "mes", "obitos"]),
    "P2": ("agg_mensal_uf", [
        {"$match": {"uf": UF, "grupo_causa": GRUPO_AGG, "ano": {"$gte": ANO_INI, "$lte": ANO_FIM}}},
        {"$group": {"_id": {"ano": "$ano", "mes": "$mes"}, "obitos": {"$sum": "$obitos"},
                    "obitos_covid": {"$sum": "$obitos_covid"}}},
        {"$project": {"_id": 0, "ano": "$_id.ano", "mes": "$_id.mes", "obitos": 1, "obitos_covid": 1}},
        {"$sort": {"ano": 1, "mes": 1}},
    ], ["ano", "mes", "obitos", "obitos_covid"]),
    "P3": ("agg_taxa_padronizada", [
        {"$match": {"nivel": "UF", "ano": ANO_MAPA}},
        {"$project": {"_id": 0, "uf": 1, "regiao": 1, "taxa_padronizada_100k": {"$round": ["$taxa_padronizada_100k", 2]},
                      "taxa_bruta_100k": {"$round": ["$taxa_bruta_100k", 2]}}},
        {"$sort": {"uf": 1}},
    ], ["uf", "regiao", "taxa_padronizada_100k", "taxa_bruta_100k"]),
}
TITULOS = {"P1": "Painel: óbitos por mês, AM, 2020-2022, aparelho respiratório (fato)",
           "P2": "Painel: óbitos por mês, AM, 2020-2022, COVID-19 (agregada mensal)",
           "P3": "Painel: taxa padronizada por UF em 2021 (mapa)"}
