"""
Carga da Gold no MongoDB Atlas (M0), banco dw_mortalidade.

Modelo de documentos
--------------------
* obitos: coleção de fatos desnormalizada, um documento por óbito do recorte (Amazonas e Sergipe, 2010 a
  2023). Os atributos de dimensão que as consultas filtram ou agrupam ficam EMBUTIDOS em subdocumentos
  (tempo, residencia, local_obito, causa, perfil, atendimento): cada consulta lê um documento só, sem
  $lookup, como pede o modelo de documentos para leitura analítica.
* dim_tempo, dim_local, dim_causa, dim_perfil, dim_ocorrencia: as dimensões completas, com _id = chave
  substituta. Os atributos longos ou raramente usados (descrição da CID, nome e coordenadas do município,
  meso e microrregião) NÃO são repetidos nos óbitos: ficam REFERENCIADOS pelas chaves guardadas nos
  subdocumentos (causa.sk_causa, residencia.sk_local, local_obito.sk_local) e são buscados com $lookup
  quando necessário. Repeti-los em 441 mil documentos estouraria o limite de 512 MB do M0.
* agg_*: as agregadas completas da Gold, um documento por linha.

Os documentos vão com insert_many em lotes (não ordenados); os tempos vão para logs/carga_mongodb.csv.
Uso (dentro do contêiner jupyter):  python mongodb/carga.py
"""
from __future__ import annotations

import math
import sys
import time
from datetime import date, datetime
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
if str(RAIZ) not in sys.path:
    sys.path.insert(0, str(RAIZ))

import pandas as pd  # noqa: E402
from pymongo import ASCENDING, IndexModel  # noqa: E402

from src import servico  # noqa: E402

LOG = RAIZ / "logs" / "carga_mongodb.csv"
LOTE = 10_000

# Chave _id de cada dimensão (a chave substituta)
CHAVE_DIM = {"dim_tempo": "sk_tempo", "dim_local": "sk_local", "dim_causa": "sk_causa",
             "dim_perfil": "sk_perfil", "dim_ocorrencia": "sk_ocorrencia"}

# Índices alinhados aos filtros mais usados (período, UF e categoria, os filtros do painel)
INDICES = {
    "obitos": [
        IndexModel([("tempo.ano", ASCENDING), ("residencia.uf", ASCENDING)], name="ano_uf"),
        IndexModel([("residencia.uf", ASCENDING), ("causa.grupo", ASCENDING), ("tempo.ano", ASCENDING)],
                   name="uf_grupo_ano"),
        IndexModel([("tempo.ano_mes", ASCENDING)], name="ano_mes"),
    ],
    "agg_mensal_uf": [IndexModel([("uf", ASCENDING), ("grupo_causa", ASCENDING), ("ano", ASCENDING)], name="uf_grupo_ano"),
                      IndexModel([("ano", ASCENDING), ("mes", ASCENDING)], name="ano_mes")],
    "agg_excesso": [IndexModel([("linha_base", ASCENDING), ("ano", ASCENDING), ("uf", ASCENDING)], name="base_ano_uf")],
    "agg_taxa_padronizada": [IndexModel([("nivel", ASCENDING), ("ano", ASCENDING)], name="nivel_ano")],
    "agg_nascimentos_uf_ano": [IndexModel([("ano", ASCENDING), ("uf", ASCENDING)], name="ano_uf")],
    "agg_populacao": [IndexModel([("ano", ASCENDING), ("uf", ASCENDING)], name="ano_uf")],
}

# Validação de esquema da coleção de fatos ($jsonSchema): campos obrigatórios e tipos
VALIDADOR_OBITOS = {"$jsonSchema": {
    "bsonType": "object",
    "required": ["tempo", "residencia", "local_obito", "causa", "perfil", "atendimento", "obito_covid"],
    "properties": {
        "tempo": {"bsonType": "object", "required": ["ano", "mes", "ano_mes", "periodo"],
                  "properties": {"ano": {"bsonType": "int", "minimum": 2010, "maximum": 2023},
                                 "mes": {"bsonType": "int", "minimum": 1, "maximum": 12}}},
        "residencia": {"bsonType": "object", "required": ["sk_local", "uf", "regiao"],
                       "properties": {"uf": {"enum": list(servico.UFS_RECORTE)}}},
        "causa": {"bsonType": "object", "required": ["sk_causa", "cid", "grupo", "covid"]},
        "obito_covid": {"bsonType": "int", "enum": [0, 1]},
        "covid_mencionada": {"bsonType": "int", "enum": [0, 1]},
        "idade": {"bsonType": ["int", "null"], "minimum": 0},
    },
}}


def valor(v):
    """Converte valores do pandas para tipos do BSON (NaN vira nulo, datas viram datetime)."""
    if v is None:
        return None
    if isinstance(v, float) and math.isnan(v):
        return None
    if isinstance(v, pd.Timestamp):
        return v.to_pydatetime()
    if isinstance(v, datetime):
        return v
    if isinstance(v, date):
        return datetime(v.year, v.month, v.day)
    if hasattr(v, "item"):          # inteiros e lógicos do numpy
        return v.item()
    return v


def documentos_planos(df: pd.DataFrame, chave_id: str | None = None) -> list[dict]:
    docs = []
    for linha in df.itertuples(index=False):
        d = {c: valor(v) for c, v in zip(df.columns, linha)}
        if chave_id:
            d["_id"] = d.pop(chave_id)
        docs.append(d)
    return docs


def documentos_obitos() -> list[dict]:
    """Junta a fato do recorte com os atributos de dimensão que serão embutidos."""
    f = servico.fato_recorte().to_pandas(integer_object_nulls=True)
    t = servico.ler_gold("dim_tempo", colunas=["sk_tempo", "data", "ano", "mes", "ano_mes",
                                               "semana_epidemiologica", "periodo"]).to_pandas(integer_object_nulls=True)
    loc = servico.ler_gold("dim_local", colunas=["sk_local", "uf", "regiao", "municipio_ignorado"]).to_pandas(integer_object_nulls=True)
    c = servico.ler_gold("dim_causa", colunas=["sk_causa", "cid", "grupo_causa", "covid", "causa_materna"]).to_pandas(integer_object_nulls=True)
    p = servico.ler_gold("dim_perfil").to_pandas(integer_object_nulls=True)
    o = servico.ler_gold("dim_ocorrencia").to_pandas(integer_object_nulls=True)
    m = (f.merge(t, on="sk_tempo", how="left", suffixes=("", "_t"))
          .merge(loc.add_prefix("r_"), left_on="sk_local_residencia", right_on="r_sk_local", how="left")
          .merge(loc.add_prefix("o_"), left_on="sk_local_ocorrencia", right_on="o_sk_local", how="left")
          .merge(c, on="sk_causa", how="left")
          .merge(p, on="sk_perfil", how="left")
          .merge(o, on="sk_ocorrencia", how="left"))
    assert len(m) == len(f)
    docs = []
    for r in m.itertuples(index=False):
        docs.append({
            "_id": int(r.id_registro),
            "tempo": {"data": valor(r.data), "ano": int(r.ano_t), "mes": int(r.mes), "ano_mes": valor(r.ano_mes),
                      "semana_epidemiologica": int(r.semana_epidemiologica), "periodo": r.periodo},
            "residencia": {"sk_local": int(r.sk_local_residencia), "uf": r.r_uf, "regiao": r.r_regiao,
                           "municipio_ignorado": bool(r.r_municipio_ignorado)},
            "local_obito": {"sk_local": int(r.sk_local_ocorrencia),
                            "municipio_ignorado": bool(r.o_municipio_ignorado)},
            "causa": {"sk_causa": int(r.sk_causa), "cid": r.cid, "grupo": r.grupo_causa, "covid": bool(r.covid),
                      "materna": bool(r.causa_materna)},
            "perfil": {"sexo": r.sexo, "faixa_etaria": r.faixa_etaria, "faixa_ampla": r.faixa_etaria_ampla,
                       "raca_cor": r.raca_cor, "escolaridade": r.escolaridade_anos, "estado_civil": r.estado_civil},
            "atendimento": {"local": r.local_ocorrencia, "circunstancia": r.circunstancia_obito,
                            "assistencia_medica": r.assistencia_medica, "necropsia": r.necropsia},
            "idade": None if pd.isna(r.idade_anos) else int(r.idade_anos),
            "obito_covid": int(r.obito_covid),
            "covid_mencionada": int(r.covid_mencionada),
        })
    return docs


def inserir(colecao, docs: list[dict]) -> None:
    for i in range(0, len(docs), LOTE):
        colecao.insert_many(docs[i:i + LOTE], ordered=False)


def executar() -> pd.DataFrame:
    registros = []

    def registrar(etapa, colecao, n, t0):
        dt = time.perf_counter() - t0
        registros.append({"etapa": etapa, "colecao": colecao, "documentos": n, "segundos": round(dt, 2),
                          "executado_em": datetime.now().isoformat(timespec="seconds")})
        print(f"{etapa:<22} {colecao:<26} {n if n is not None else '':>9} documentos  {dt:7.1f} s")

    cliente, db = servico.conectar_mongo()
    try:
        t0 = time.perf_counter()
        for nome in db.list_collection_names():
            db.drop_collection(nome)
        registrar("limpeza", "todas", None, t0)

        # Dimensões completas (referenciadas pelos óbitos)
        for dim, sk in CHAVE_DIM.items():
            t0 = time.perf_counter()
            docs = documentos_planos(servico.ler_gold(dim).to_pandas(integer_object_nulls=True), chave_id=sk)
            inserir(db[dim], docs)
            registrar("dimensões", dim, len(docs), t0)

        # Fatos desnormalizados (recorte), com validação de esquema
        t0 = time.perf_counter()
        docs = documentos_obitos()
        registrar("óbitos (montagem)", "obitos", len(docs), t0)
        db.create_collection("obitos", validator=VALIDADOR_OBITOS, validationLevel="strict", validationAction="error")
        t0 = time.perf_counter()
        inserir(db["obitos"], docs)
        registrar("óbitos (envio)", "obitos", len(docs), t0)

        # Agregadas completas
        for agg in servico.AGREGADAS:
            t0 = time.perf_counter()
            docs = documentos_planos(servico.ler_gold(agg).to_pandas(integer_object_nulls=True))
            inserir(db[agg], docs)
            registrar("agregadas", agg, len(docs), t0)

        # Índices simples e compostos
        t0 = time.perf_counter()
        for colecao, indices in INDICES.items():
            db[colecao].create_indexes(indices)
        registrar("índices", "obitos e agregadas", None, t0)
    finally:
        cliente.close()

    log = pd.DataFrame(registros)
    log["documentos"] = log["documentos"].astype("Int64")
    LOG.parent.mkdir(exist_ok=True)
    log.to_csv(LOG, index=False)
    return log


def tamanhos() -> tuple[pd.DataFrame, dict]:
    """collStats de cada coleção e dbStats do banco (dados, armazenamento e índices)."""
    cliente, db = servico.conectar_mongo()
    try:
        linhas = []
        for nome in sorted(db.list_collection_names()):
            s = db.command("collStats", nome)
            linhas.append({"colecao": nome, "documentos": s["count"], "tamanho_medio_bytes": s.get("avgObjSize", 0),
                           "MB_dados": s["size"] / 2**20, "MB_armazenamento": s["storageSize"] / 2**20,
                           "MB_indices": s["totalIndexSize"] / 2**20, "indices": s["nindexes"]})
        stats = db.command("dbStats")
    finally:
        cliente.close()
    return pd.DataFrame(linhas).sort_values("MB_dados", ascending=False), stats


if __name__ == "__main__":
    inicio = time.perf_counter()
    executar()
    print(f"Carga do MongoDB concluída em {time.perf_counter() - inicio:.0f} s")
    t, s = tamanhos()
    print(t.round(2).to_string(index=False))
    # O dbStats do M0 não traz totalSize: o limite do plano é dados + índices
    print({k: round(s.get(k, 0) / 2**20, 1) for k in ("dataSize", "storageSize", "indexSize")}, "MB;",
          f"dados + índices = {(s['dataSize'] + s['indexSize']) / 2**20:.1f} MB")
