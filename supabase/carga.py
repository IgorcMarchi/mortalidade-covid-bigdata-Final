"""
Carga da Gold no Supabase (PostgreSQL), esquema dw.

Ordem: DDL (supabase/schema.sql, recria o esquema) -> dimensões -> fato (recorte) -> agregadas ->
índices -> ANALYZE -> visões materializadas (supabase/visoes.sql) -> usuário somente leitura
(supabase/acesso.sql). Os dados vão pelo protocolo COPY do psycopg, em CSV gerado pelo pyarrow, em lotes.
Os tempos de cada passo vão para logs/carga_supabase.csv.

Uso (dentro do contêiner jupyter):  python supabase/carga.py
"""
from __future__ import annotations

import io
import secrets
import sys
import time
from datetime import datetime
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
if str(RAIZ) not in sys.path:
    sys.path.insert(0, str(RAIZ))

import pandas as pd  # noqa: E402
import pyarrow as pa  # noqa: E402
import pyarrow.csv as pacsv  # noqa: E402

from src import servico  # noqa: E402

DIR = RAIZ / "supabase"
LOG = RAIZ / "logs" / "carga_supabase.csv"
LINHAS_POR_LOTE = 100_000


def executar_sql(conn, texto: str) -> None:
    conn.execute(texto)
    conn.commit()


def partes_schema() -> tuple[str, str]:
    """schema.sql tem duas partes: tabelas (antes da carga) e índices (depois, mais rápido)."""
    texto = (DIR / "schema.sql").read_text(encoding="utf-8")
    tabelas, indices = texto.split("-- @indices", 1)
    return tabelas, indices


def copiar(conn, tabela: str, dados: pa.Table) -> int:
    """COPY em CSV, lote a lote. Nulo vira campo vazio; texto vazio vai entre aspas (o PostgreSQL distingue)."""
    colunas = ", ".join(dados.column_names)
    opcoes = pacsv.WriteOptions(include_header=False)
    with conn.cursor() as cur:
        with cur.copy(f"COPY dw.{tabela} ({colunas}) FROM STDIN WITH (FORMAT csv)") as cp:
            for lote in dados.to_batches(max_chunksize=LINHAS_POR_LOTE):
                buf = io.BytesIO()
                pacsv.write_csv(pa.Table.from_batches([lote]), buf, opcoes)
                cp.write(buf.getvalue())
    conn.commit()
    return dados.num_rows


def senha_leitura() -> str:
    """Reaproveita a senha do usuário de leitura que já está no .env; se ainda é o modelo, gera uma nova."""
    import os
    from urllib.parse import unquote, urlsplit
    servico.carregar_env()
    atual = os.environ.get("SUPABASE_DB_URL_LEITURA", "")
    u = urlsplit(atual) if atual else None
    if u and u.password and "painel_leitura" in (u.username or "") and "SENHA" not in u.password:
        return unquote(u.password)
    return secrets.token_urlsafe(24)


def criar_usuario_leitura(conn) -> None:
    senha = senha_leitura()
    executar_sql(conn, (DIR / "acesso.sql").read_text(encoding="utf-8").replace("{SENHA}", senha))
    servico.gravar_no_env("SUPABASE_DB_URL_LEITURA", servico.url_leitura_supabase(senha))


def executar() -> pd.DataFrame:
    registros = []

    def registrar(etapa, tabela, linhas, t0):
        dt = time.perf_counter() - t0
        registros.append({"etapa": etapa, "tabela": tabela, "linhas": linhas, "segundos": round(dt, 2),
                          "executado_em": datetime.now().isoformat(timespec="seconds")})
        print(f"{etapa:<22} {tabela:<32} {linhas if linhas is not None else '':>9} linhas  {dt:7.1f} s")

    tabelas_sql, indices_sql = partes_schema()
    with servico.conectar_supabase() as conn:
        t0 = time.perf_counter()
        executar_sql(conn, tabelas_sql)
        registrar("esquema", "dw (DDL)", None, t0)

        # 1. Dimensões completas (antes da fato, por causa das chaves estrangeiras)
        for dim in servico.DIMENSOES:
            t0 = time.perf_counter()
            registrar("dimensões", dim, copiar(conn, dim, servico.ler_gold(dim)), t0)

        # 2. Fato: recorte (leitura no HDFS e envio medidos juntos)
        t0 = time.perf_counter()
        fato = servico.fato_recorte()
        registrar("fato (leitura HDFS)", "fato_obito", fato.num_rows, t0)
        t0 = time.perf_counter()
        registrar("fato", "fato_obito", copiar(conn, "fato_obito", fato), t0)

        # 3. Agregadas completas
        for agg in servico.AGREGADAS:
            t0 = time.perf_counter()
            registrar("agregadas", agg, copiar(conn, agg, servico.ler_gold(agg)), t0)

        # 4. Índices e estatísticas do otimizador
        t0 = time.perf_counter()
        executar_sql(conn, indices_sql)
        registrar("índices", "fato, dimensões e agregadas", None, t0)
        t0 = time.perf_counter()
        conn.execute("ANALYZE")      # ANALYZE não pode rodar dentro de bloco de transação com outros comandos
        conn.commit()
        registrar("analyze", "dw", None, t0)

        # 5. Visões materializadas
        t0 = time.perf_counter()
        executar_sql(conn, (DIR / "visoes.sql").read_text(encoding="utf-8"))
        registrar("visões materializadas", "mv_*", None, t0)

        # 6. Usuário somente leitura (a senha só vai para o .env)
        t0 = time.perf_counter()
        criar_usuario_leitura(conn)
        registrar("usuário de leitura", "painel_leitura", None, t0)

    log = pd.DataFrame(registros)
    log["linhas"] = log["linhas"].astype("Int64")
    LOG.parent.mkdir(exist_ok=True)
    log.to_csv(LOG, index=False)
    return log


def tamanhos() -> pd.DataFrame:
    """Tamanho de cada tabela e visão do esquema dw (dados + índices + TOAST) e do banco inteiro."""
    sql = """
        SELECT c.relname AS tabela,
               CASE c.relkind WHEN 'r' THEN 'tabela' WHEN 'm' THEN 'visão materializada' END AS tipo,
               c.reltuples::bigint AS linhas_estimadas,
               pg_total_relation_size(c.oid) AS bytes_total,
               pg_relation_size(c.oid) AS bytes_dados,
               pg_indexes_size(c.oid) AS bytes_indices
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'dw' AND c.relkind IN ('r', 'm')
        ORDER BY bytes_total DESC"""
    with servico.conectar_supabase() as conn:
        t = pd.DataFrame(conn.execute(sql).fetchall(),
                         columns=["tabela", "tipo", "linhas_estimadas", "bytes_total", "bytes_dados", "bytes_indices"])
        banco = conn.execute("SELECT pg_database_size(current_database())").fetchone()[0]
    for c in ("bytes_total", "bytes_dados", "bytes_indices"):
        t[c.replace("bytes", "MB")] = t.pop(c) / 2**20
    t.attrs["banco_MB"] = banco / 2**20
    return t


if __name__ == "__main__":
    inicio = time.perf_counter()
    if sys.argv[1:] == ["acesso"]:          # python supabase/carga.py acesso  (só o usuário de leitura)
        with servico.conectar_supabase() as c:
            criar_usuario_leitura(c)
    else:
        executar()
    print(f"Carga do Supabase concluída em {time.perf_counter() - inicio:.0f} s")
    t = tamanhos()
    print(t.round(2).to_string(index=False))
    print(f"pg_database_size: {t.attrs['banco_MB']:.1f} MB")
