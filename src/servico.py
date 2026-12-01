"""
Camada de serviço (Parte 2, Etapa 4): o que é comum às cargas do Supabase e do MongoDB Atlas.

- Lê as tabelas da Gold direto do HDFS com o pyarrow (sem Spark: as tabelas carregadas são pequenas,
  e o recorte da fato tem cerca de 441 mil linhas).
- Define o recorte da fato, o mesmo nos dois bancos: óbitos de residentes no Amazonas e em Sergipe,
  2010 a 2023 (a UF de maior e a de menor excesso de mortalidade na pandemia, em regiões diferentes).
- Abre as conexões com as credenciais do .env (lido a cada chamada, para pegar alterações sem reiniciar).
"""
from __future__ import annotations

import os
import sys
from pathlib import Path
from urllib.parse import quote, unquote, urlsplit, urlunsplit

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds

RAIZ = Path(__file__).resolve().parents[1]
if str(RAIZ / "hdfs") not in sys.path:
    sys.path.insert(0, str(RAIZ / "hdfs"))

GOLD_HDFS = "/datalake/gold"
UFS_RECORTE = ("AM", "SE")
DESCRICAO_RECORTE = "óbitos de residentes no Amazonas e em Sergipe, 2010 a 2023"
DIMENSOES = ["dim_tempo", "dim_local", "dim_causa", "dim_perfil", "dim_ocorrencia"]
AGREGADAS = ["agg_populacao", "agg_mensal_uf", "agg_excesso", "agg_taxa_padronizada", "agg_nascimentos_uf_ano"]

_hdfs = None


def hdfs():
    global _hdfs
    if _hdfs is None:
        from ingestao_bronze import conectar_hdfs
        _hdfs = conectar_hdfs()
    return _hdfs


def ler_gold(tabela: str, filtro=None, colunas: list[str] | None = None) -> pa.Table:
    """Lê uma tabela da Gold (Parquet no HDFS). A fato é lida com a partição ano=AAAA."""
    particao = "hive" if tabela == "fato_obito" else None
    d = ds.dataset(f"{GOLD_HDFS}/{tabela}", filesystem=hdfs(), format="parquet", partitioning=particao)
    t = d.to_table(filter=filtro, columns=colunas)
    if tabela == "fato_obito" and "ano" in t.column_names:   # a partição volta como int32: devolve ao tipo da Gold
        t = t.set_column(t.schema.get_field_index("ano"), "ano", pc.cast(t["ano"], pa.int16()))
    return t


def sks_recorte() -> list[int]:
    """Chaves da dim_local dos municípios das UFs do recorte (inclusive os 'municípios ignorados' delas)."""
    loc = ler_gold("dim_local", colunas=["sk_local", "uf"])
    return loc.filter(pc.is_in(loc["uf"], pa.array(UFS_RECORTE)))["sk_local"].to_pylist()


def fato_recorte() -> pa.Table:
    return ler_gold("fato_obito", filtro=ds.field("sk_local_residencia").isin(sks_recorte()))


# ---------------------------------------------------------------------------
# Credenciais e conexões
# ---------------------------------------------------------------------------
def carregar_env() -> None:
    from dotenv import load_dotenv
    load_dotenv(RAIZ / ".env", override=True)


def conectar_supabase(leitura: bool = False, **kw):
    import psycopg
    carregar_env()
    return psycopg.connect(os.environ["SUPABASE_DB_URL_LEITURA" if leitura else "SUPABASE_DB_URL"],
                           connect_timeout=20, **kw)


def url_leitura_supabase(senha: str) -> str:
    """URL do usuário somente leitura: a mesma do administrador, trocando usuário e senha.
    No pooler do Supabase o usuário vem com a referência do projeto: painel_leitura.<referência>."""
    carregar_env()
    u = urlsplit(os.environ["SUPABASE_DB_URL"])
    usuario = unquote(u.username or "")
    referencia = usuario.split(".", 1)[1] if "." in usuario else ""
    novo_usuario = "painel_leitura" + (f".{referencia}" if referencia else "")
    netloc = f"{quote(novo_usuario)}:{quote(senha, safe='')}@{u.hostname}" + (f":{u.port}" if u.port else "")
    return urlunsplit((u.scheme, netloc, u.path, u.query, u.fragment))


def gravar_no_env(chave: str, valor: str) -> None:
    """Troca (ou acrescenta) uma linha do .env sem mexer nas outras e sem mostrar o valor."""
    caminho = RAIZ / ".env"
    linhas = caminho.read_text(encoding="utf-8").splitlines() if caminho.exists() else []
    novas, achou = [], False
    for linha in linhas:
        if linha.startswith(f"{chave}="):
            novas.append(f"{chave}={valor}")
            achou = True
        else:
            novas.append(linha)
    if not achou:
        novas.append(f"{chave}={valor}")
    caminho.write_text("\n".join(novas) + "\n", encoding="utf-8")


def conectar_mongo(leitura: bool = False, **kw):
    import pymongo
    carregar_env()
    cliente = pymongo.MongoClient(os.environ["MONGODB_URI_LEITURA" if leitura else "MONGODB_URI_CARGA"],
                                  serverSelectionTimeoutMS=20000, **kw)
    return cliente, cliente[os.environ.get("MONGODB_BANCO", "dw_mortalidade")]
