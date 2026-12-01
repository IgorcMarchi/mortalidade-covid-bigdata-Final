"""
Acesso aos dados do painel: as mesmas consultas no Supabase (PostgreSQL) e no MongoDB Atlas.

Todos os filtros (período, UFs e grupos de causa) vão dentro da consulta ao banco: o painel nunca traz a
tabela inteira para filtrar depois. As consultas usam as agregadas completas da Gold, iguais nos dois
bancos, então os números são os mesmos nas duas fontes; a única consulta na fato (principais causas)
usa o recorte carregado nos dois (Amazonas e Sergipe).
"""
from __future__ import annotations

import pandas as pd

LINHA_BASE = "2015-2019 com tendência"
UFS = {  # sigla: (código IBGE, nome, região)
    "RO": (11, "Rondônia", "Norte"), "AC": (12, "Acre", "Norte"), "AM": (13, "Amazonas", "Norte"),
    "RR": (14, "Roraima", "Norte"), "PA": (15, "Pará", "Norte"), "AP": (16, "Amapá", "Norte"),
    "TO": (17, "Tocantins", "Norte"), "MA": (21, "Maranhão", "Nordeste"), "PI": (22, "Piauí", "Nordeste"),
    "CE": (23, "Ceará", "Nordeste"), "RN": (24, "Rio Grande do Norte", "Nordeste"), "PB": (25, "Paraíba", "Nordeste"),
    "PE": (26, "Pernambuco", "Nordeste"), "AL": (27, "Alagoas", "Nordeste"), "SE": (28, "Sergipe", "Nordeste"),
    "BA": (29, "Bahia", "Nordeste"), "MG": (31, "Minas Gerais", "Sudeste"), "ES": (32, "Espírito Santo", "Sudeste"),
    "RJ": (33, "Rio de Janeiro", "Sudeste"), "SP": (35, "São Paulo", "Sudeste"), "PR": (41, "Paraná", "Sul"),
    "SC": (42, "Santa Catarina", "Sul"), "RS": (43, "Rio Grande do Sul", "Sul"),
    "MS": (50, "Mato Grosso do Sul", "Centro-Oeste"), "MT": (51, "Mato Grosso", "Centro-Oeste"),
    "GO": (52, "Goiás", "Centro-Oeste"), "DF": (53, "Distrito Federal", "Centro-Oeste"),
}
REGIOES = ["Norte", "Nordeste", "Sudeste", "Sul", "Centro-Oeste"]
GRUPOS = ["Aparelho circulatório", "COVID-19", "Neoplasias", "Aparelho respiratório", "Causas externas",
          "Endócrinas e metabólicas", "Mal definidas", "Demais causas"]
UFS_RECORTE = ("AM", "SE")


# ---------------------------------------------------------------------------
# PostgreSQL (Supabase): SQL com parâmetros (nunca texto do usuário concatenado)
# ---------------------------------------------------------------------------
SQL = {
    "mensal": """
        SELECT ano, mes, SUM(obitos) AS obitos, SUM(obitos_covid) AS obitos_covid,
               SUM(soma_idade) AS soma_idade, SUM(obitos_idade_conhecida) AS obitos_idade_conhecida
        FROM dw.agg_mensal_uf
        WHERE ano BETWEEN %(ini)s AND %(fim)s AND uf = ANY(%(ufs)s) AND grupo_causa = ANY(%(grupos)s)
        GROUP BY ano, mes ORDER BY ano, mes""",
    "por_grupo": """
        SELECT grupo_causa, SUM(obitos) AS obitos
        FROM dw.agg_mensal_uf
        WHERE ano BETWEEN %(ini)s AND %(fim)s AND uf = ANY(%(ufs)s) AND grupo_causa = ANY(%(grupos)s)
        GROUP BY grupo_causa ORDER BY obitos DESC""",
    "excesso_anual": """
        SELECT ano, SUM(observado) AS observado, SUM(esperado_ajustado) AS esperado,
               SUM(var_esperado_ajustada) AS var_esperado
        FROM dw.agg_excesso
        WHERE linha_base = %(lb)s AND ano BETWEEN %(ini)s AND %(fim)s AND uf = ANY(%(ufs)s)
        GROUP BY ano ORDER BY ano""",
    "excesso_faixa": """
        SELECT faixa_etaria_ampla, sexo, SUM(observado) AS observado, SUM(esperado) AS esperado
        FROM dw.agg_excesso
        WHERE linha_base = %(lb)s AND ano BETWEEN %(ini)s AND %(fim)s AND uf = ANY(%(ufs)s) AND celula_conhecida
        GROUP BY faixa_etaria_ampla, sexo ORDER BY faixa_etaria_ampla, sexo""",
    "mapa_pscore": """
        SELECT uf, SUM(observado) AS observado, SUM(esperado_ajustado) AS esperado
        FROM dw.agg_excesso
        WHERE linha_base = %(lb)s AND ano BETWEEN %(ini)s AND %(fim)s
        GROUP BY uf""",
    "mapa_taxa": """
        SELECT uf, taxa_padronizada_100k::float AS taxa_padronizada_100k
        FROM dw.agg_taxa_padronizada
        WHERE nivel = 'UF' AND ano = %(fim)s""",
    "causas_recorte": """
        SELECT c.cid, c.categoria_descricao, c.descricao, SUM(f.qtd_obitos) AS obitos
        FROM dw.fato_obito f
        JOIN dw.dim_local l ON l.sk_local = f.sk_local_residencia
        JOIN dw.dim_causa c ON c.sk_causa = f.sk_causa
        WHERE f.ano BETWEEN %(ini)s AND %(fim)s AND l.uf = ANY(%(ufs)s) AND c.grupo_causa = ANY(%(grupos)s)
        GROUP BY c.cid, c.categoria_descricao, c.descricao ORDER BY obitos DESC, c.cid LIMIT 10""",
}


def consultar_postgres(conn, nome: str, p: dict) -> pd.DataFrame:
    with conn.cursor() as cur:
        cur.execute(SQL[nome], {**p, "ufs": list(p["ufs"]), "grupos": list(p["grupos"]), "lb": LINHA_BASE})
        colunas = [d.name for d in cur.description]
        df = pd.DataFrame(cur.fetchall(), columns=colunas)
    for c in df.columns:            # Decimal do PostgreSQL vira float
        if df[c].dtype == object and len(df) and not isinstance(df[c].iloc[0], str):
            df[c] = pd.to_numeric(df[c])
    return df


# ---------------------------------------------------------------------------
# MongoDB Atlas: pipelines de agregação equivalentes
# ---------------------------------------------------------------------------
def _pipelines(nome: str, p: dict) -> tuple[str, list]:
    periodo = {"$gte": p["ini"], "$lte": p["fim"]}
    filtro_mensal = {"ano": periodo, "uf": {"$in": list(p["ufs"])}, "grupo_causa": {"$in": list(p["grupos"])}}
    filtro_exc = {"linha_base": LINHA_BASE, "ano": periodo, "uf": {"$in": list(p["ufs"])}}
    if nome == "mensal":
        return "agg_mensal_uf", [
            {"$match": filtro_mensal},
            {"$group": {"_id": {"ano": "$ano", "mes": "$mes"}, "obitos": {"$sum": "$obitos"},
                        "obitos_covid": {"$sum": "$obitos_covid"}, "soma_idade": {"$sum": "$soma_idade"},
                        "obitos_idade_conhecida": {"$sum": "$obitos_idade_conhecida"}}},
            {"$project": {"_id": 0, "ano": "$_id.ano", "mes": "$_id.mes", "obitos": 1, "obitos_covid": 1,
                          "soma_idade": 1, "obitos_idade_conhecida": 1}},
            {"$sort": {"ano": 1, "mes": 1}}]
    if nome == "por_grupo":
        return "agg_mensal_uf", [
            {"$match": filtro_mensal},
            {"$group": {"_id": "$grupo_causa", "obitos": {"$sum": "$obitos"}}},
            {"$project": {"_id": 0, "grupo_causa": "$_id", "obitos": 1}}, {"$sort": {"obitos": -1}}]
    if nome == "excesso_anual":
        return "agg_excesso", [
            {"$match": filtro_exc},
            {"$group": {"_id": "$ano", "observado": {"$sum": "$observado"}, "esperado": {"$sum": "$esperado_ajustado"},
                        "var_esperado": {"$sum": "$var_esperado_ajustada"}}},
            {"$project": {"_id": 0, "ano": "$_id", "observado": 1, "esperado": 1, "var_esperado": 1}},
            {"$sort": {"ano": 1}}]
    if nome == "excesso_faixa":
        return "agg_excesso", [
            {"$match": {**filtro_exc, "celula_conhecida": True}},
            {"$group": {"_id": {"f": "$faixa_etaria_ampla", "s": "$sexo"}, "observado": {"$sum": "$observado"},
                        "esperado": {"$sum": "$esperado"}}},
            {"$project": {"_id": 0, "faixa_etaria_ampla": "$_id.f", "sexo": "$_id.s", "observado": 1, "esperado": 1}},
            {"$sort": {"faixa_etaria_ampla": 1, "sexo": 1}}]
    if nome == "mapa_pscore":
        return "agg_excesso", [
            {"$match": {"linha_base": LINHA_BASE, "ano": periodo}},
            {"$group": {"_id": "$uf", "observado": {"$sum": "$observado"}, "esperado": {"$sum": "$esperado_ajustado"}}},
            {"$project": {"_id": 0, "uf": "$_id", "observado": 1, "esperado": 1}}]
    if nome == "mapa_taxa":
        return "agg_taxa_padronizada", [
            {"$match": {"nivel": "UF", "ano": p["fim"]}},
            {"$project": {"_id": 0, "uf": 1, "taxa_padronizada_100k": 1}}]
    if nome == "causas_recorte":
        return "obitos", [
            {"$match": {"tempo.ano": periodo, "residencia.uf": {"$in": list(p["ufs"])},
                        "causa.grupo": {"$in": list(p["grupos"])}}},
            {"$group": {"_id": "$causa.cid", "obitos": {"$sum": 1}}},
            {"$sort": {"obitos": -1, "_id": 1}}, {"$limit": 10},
            # a descrição não está no documento do óbito: fica referenciada na coleção dim_causa
            {"$lookup": {"from": "dim_causa", "localField": "_id", "foreignField": "cid", "as": "c"}},
            {"$project": {"_id": 0, "cid": "$_id", "categoria_descricao": {"$first": "$c.categoria_descricao"},
                          "descricao": {"$first": "$c.descricao"}, "obitos": 1}}]
    raise KeyError(nome)


COLUNAS = {"mensal": ["ano", "mes", "obitos", "obitos_covid", "soma_idade", "obitos_idade_conhecida"],
           "por_grupo": ["grupo_causa", "obitos"], "excesso_anual": ["ano", "observado", "esperado", "var_esperado"],
           "excesso_faixa": ["faixa_etaria_ampla", "sexo", "observado", "esperado"],
           "mapa_pscore": ["uf", "observado", "esperado"], "mapa_taxa": ["uf", "taxa_padronizada_100k"],
           "causas_recorte": ["cid", "categoria_descricao", "descricao", "obitos"]}


def consultar_mongo(db, nome: str, p: dict) -> pd.DataFrame:
    colecao, pipeline = _pipelines(nome, p)
    return pd.DataFrame(list(db[colecao].aggregate(pipeline)), columns=COLUNAS[nome])
