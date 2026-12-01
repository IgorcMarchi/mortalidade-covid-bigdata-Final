"""
Painel da mortalidade no Brasil (2010 a 2023): Supabase (PostgreSQL) ou MongoDB Atlas.

    streamlit run app/streamlit_app.py

Requisitos do enunciado atendidos aqui:
  1. conexão com o Supabase e com o MongoDB Atlas, com seletor de fonte na barra lateral;
  2. três filtros (período, UF ou região e grupo de causa) aplicados dentro da consulta ao banco;
  3. três abas: visão geral (st.metric), análises (com o mapa) e desempenho (benchmarks/resultados.csv);
  4. tempo de resposta de cada consulta e fonte usada, na tela;
  5. st.cache_data com ttl para os resultados e st.cache_resource para as conexões;
  6. credenciais em st.secrets (.streamlit/secrets.toml local ou os segredos do Streamlit Community Cloud).
"""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

PASTA = Path(__file__).resolve().parent
sys.path.insert(0, str(PASTA))
import desempenho as dz  # noqa: E402
import fontes  # noqa: E402

st.set_page_config(page_title="Mortalidade no Brasil, 2010 a 2023", layout="wide")

FONTES = {"Supabase (PostgreSQL)": "supabase", "MongoDB Atlas": "mongodb"}
AZUL, LARANJA, CINZA = "#2a78d6", "#eb6834", "#8a8984"
SERIES = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#008300", "#6250d6", "#e34948"]
COR_GRUPO = dict(zip(fontes.GRUPOS, SERIES))
RODAPE = "Fonte: DATASUS (SIM e SINASC) e IBGE (Projeção da População, Revisão 2024), camada Gold do projeto."
TTL = 600   # segundos que um resultado fica em cache


# ---------------------------------------------------------------------------
# Conexões (reaproveitadas entre execuções e usuários) e consultas (com cache)
# ---------------------------------------------------------------------------
@st.cache_resource(show_spinner="Conectando ao Supabase...")
def conexao_supabase():
    import psycopg
    return psycopg.connect(st.secrets["supabase"]["url"], autocommit=True, connect_timeout=20)


@st.cache_resource(show_spinner="Conectando ao MongoDB Atlas...")
def conexao_mongo():
    import pymongo
    cliente = pymongo.MongoClient(st.secrets["mongodb"]["uri"], serverSelectionTimeoutMS=20000)
    return cliente[st.secrets["mongodb"].get("banco", "dw_mortalidade")]


@st.cache_data(ttl=TTL, show_spinner=False)
def consultar(fonte: str, nome: str, ini: int, fim: int, ufs: tuple, grupos: tuple) -> tuple[pd.DataFrame, float, float]:
    """Roda a consulta no banco escolhido. Devolve o resultado, o tempo da consulta e o momento em que rodou
    (para a tela saber se o resultado veio do banco agora ou do cache)."""
    p = {"ini": ini, "fim": fim, "ufs": ufs, "grupos": grupos}
    t0 = time.perf_counter()
    if fonte == "supabase":
        try:
            df = fontes.consultar_postgres(conexao_supabase(), nome, p)
        except Exception:                      # conexão derrubada pelo servidor: reconecta uma vez
            conexao_supabase.clear()
            df = fontes.consultar_postgres(conexao_supabase(), nome, p)
    else:
        df = fontes.consultar_mongo(conexao_mongo(), nome, p)
    return df, time.perf_counter() - t0, time.time()


def obter(nome: str, rotulo: str) -> pd.DataFrame:
    """Consulta com os filtros atuais, registra o tempo e mostra a legenda com o tempo e a fonte."""
    df, segundos, quando = consultar(FONTE, nome, ANO_INI, ANO_FIM, UFS_SEL, GRUPOS_SEL)
    do_cache = time.time() - quando > 1.0
    st.session_state.setdefault("tempos", []).append(
        {"consulta": rotulo, "fonte": NOME_FONTE, "tempo_s": round(segundos, 3), "cache": "sim" if do_cache else "não",
         "linhas": len(df), "hora": time.strftime("%H:%M:%S")})
    origem = f"resultado em cache, consultado às {time.strftime('%H:%M:%S', time.localtime(quando))}" if do_cache else "consultado agora"
    st.caption(f"Consulta \"{rotulo}\" no {NOME_FONTE}: {segundos:.3f} s ({origem})")
    return df


def fmt(v, casas=0) -> str:
    return f"{v:,.{casas}f}".replace(",", "X").replace(".", ",").replace("X", ".")


# ---------------------------------------------------------------------------
# Barra lateral: fonte e os três filtros
# ---------------------------------------------------------------------------
with st.sidebar:
    st.header("Fonte e filtros")
    NOME_FONTE = st.radio("Fonte de dados", list(FONTES), help="Os dois bancos têm as mesmas tabelas agregadas: os números são iguais.")
    FONTE = FONTES[NOME_FONTE]
    ANO_INI, ANO_FIM = st.slider("Período", 2010, 2023, (2020, 2022))
    regioes = st.multiselect("Regiões", fontes.REGIOES, default=fontes.REGIOES)
    opcoes_uf = [u for u, (_c, _n, r) in fontes.UFS.items() if r in regioes]
    ufs = st.multiselect("UFs (vazio = todas as das regiões escolhidas)", opcoes_uf, default=[])
    UFS_SEL = tuple(sorted(ufs or opcoes_uf))
    GRUPOS_SEL = tuple(st.multiselect("Grupos de causa", fontes.GRUPOS, default=fontes.GRUPOS) or fontes.GRUPOS)
    st.caption("Os filtros vão dentro da consulta ao banco. O excesso de mortalidade considera todas as causas "
               "(o filtro de grupo não se aplica a ele).")
    if st.button("Limpar o cache das consultas"):
        consultar.clear()

if not UFS_SEL:
    st.warning("Escolha pelo menos uma região.")
    st.stop()

st.title("Mortalidade no Brasil, 2010 a 2023")
st.markdown(f"**Fonte:** {NOME_FONTE} | **Período:** {ANO_INI} a {ANO_FIM} | **UFs:** "
            f"{'todas' if len(UFS_SEL) == 27 else ', '.join(UFS_SEL)} | **Grupos de causa:** "
            f"{'todos' if len(GRUPOS_SEL) == len(fontes.GRUPOS) else ', '.join(GRUPOS_SEL)}")
aba_geral, aba_analises, aba_desempenho = st.tabs(["Visão geral", "Análises", "Desempenho"])

# ---------------------------------------------------------------------------
# Aba 1: visão geral
# ---------------------------------------------------------------------------
with aba_geral:
    mensal = obter("mensal", "óbitos por mês")
    exc = obter("excesso_anual", "excesso por ano")
    obs, esp = exc["observado"].sum(), exc["esperado"].sum()
    pscore = 100 * (obs - esp) / esp if esp else float("nan")
    tot, covid = mensal["obitos"].sum(), mensal["obitos_covid"].sum()
    idade = mensal["soma_idade"].sum() / mensal["obitos_idade_conhecida"].sum() if mensal["obitos_idade_conhecida"].sum() else float("nan")
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Óbitos no período", fmt(tot))
    c2.metric("Óbitos por COVID-19", fmt(covid), f"{fmt(100 * covid / tot, 1)}% do total" if tot else None, delta_color="off")
    c3.metric("Excesso de mortalidade (P-score)", f"{fmt(pscore, 1)}%", f"{fmt(obs - esp)} óbitos acima do esperado",
              delta_color="inverse", help="Todas as causas. Esperado: taxas de 2015 a 2019 com tendência, por UF, sexo e idade.")
    c4.metric("Idade média ao morrer", f"{fmt(idade, 1)} anos")

    if len(mensal):
        s = mensal.assign(data=pd.to_datetime(dict(year=mensal["ano"], month=mensal["mes"], day=1)))
        pico = s.loc[s["obitos"].idxmax()]
        fig = go.Figure()
        fig.add_trace(go.Scatter(x=s["data"], y=s["obitos_covid"], name="COVID-19 (causa básica)", fill="tozeroy",
                                 mode="lines", line=dict(color=LARANJA, width=1), hovertemplate="%{x|%m/%Y}: %{y:,.0f}<extra>COVID-19</extra>"))
        fig.add_trace(go.Scatter(x=s["data"], y=s["obitos"], name="Grupos escolhidos", mode="lines",
                                 line=dict(color=AZUL, width=2), hovertemplate="%{x|%m/%Y}: %{y:,.0f}<extra>Total</extra>"))
        fig.update_layout(title=f"Com estes filtros, o mês com mais óbitos foi {pico['data']:%m/%Y}, com {fmt(pico['obitos'])}",
                          yaxis_title="Óbitos por mês", hovermode="x unified", separators=",.", height=420,
                          legend=dict(orientation="h", y=-0.15), template="simple_white", margin=dict(t=60))
        st.plotly_chart(fig, use_container_width=True)

    grupos = obter("por_grupo", "óbitos por grupo de causa")
    if len(grupos):
        g = grupos.sort_values("obitos")
        fig = px.bar(g, x="obitos", y="grupo_causa", orientation="h", color="grupo_causa", color_discrete_map=COR_GRUPO,
                     labels={"obitos": "Óbitos no período", "grupo_causa": ""}, template="simple_white", height=360)
        fig.update_layout(showlegend=False, separators=",.", margin=dict(t=50),
                          title=f"{g.iloc[-1]['grupo_causa']} foi o grupo com mais óbitos ({fmt(100 * g.iloc[-1]['obitos'] / g['obitos'].sum(), 0)}%)")
        fig.update_traces(hovertemplate="%{y}: %{x:,.0f} óbitos<extra></extra>")
        st.plotly_chart(fig, use_container_width=True)
    st.caption(RODAPE)

# ---------------------------------------------------------------------------
# Aba 2: análises (mapa, excesso por ano e por idade, principais causas no recorte)
# ---------------------------------------------------------------------------
with aba_analises:
    geo = json.loads((PASTA / "dados" / "ufs_br.geojson").read_text(encoding="utf-8"))
    indicador = st.radio("Indicador do mapa", [f"P-score do período ({ANO_INI} a {ANO_FIM})", f"Taxa padronizada em {ANO_FIM}"], horizontal=True)
    if indicador.startswith("P-score"):
        m = obter("mapa_pscore", "P-score por UF (mapa)")
        m["valor"] = 100 * (m["observado"] - m["esperado"]) / m["esperado"]
        escala, meio, rot = [[0, "#184f95"], [0.5, "#efefef"], [1, "#c0282b"]], 0, "P-score (%)"
        lim = max(abs(m["valor"].min()), abs(m["valor"].max()))
        faixa = (-lim, lim)
    else:
        m = obter("mapa_taxa", "taxa padronizada por UF (mapa)")
        m["valor"] = m["taxa_padronizada_100k"]
        escala, meio, rot = [[0, "#cde2fb"], [1, "#0d366b"]], None, "Óbitos por 100 mil (padronizada)"
        faixa = (m["valor"].min(), m["valor"].max())
    m["codarea"] = m["uf"].map(lambda u: str(fontes.UFS[u][0]))
    m["nome"] = m["uf"].map(lambda u: fontes.UFS[u][1])
    m["selecionada"] = np.where(m["uf"].isin(UFS_SEL), "sim", "não")
    topo = m.loc[m["valor"].idxmax()]
    fig = px.choropleth(m, geojson=geo, locations="codarea", featureidkey="properties.codarea", color="valor",
                        color_continuous_scale=escala, range_color=faixa, hover_name="nome",
                        hover_data={"codarea": False, "valor": ":.1f", "selecionada": True}, labels={"valor": rot})
    fig.update_geos(fitbounds="locations", visible=False)
    fig.update_layout(height=520, margin=dict(t=60, l=0, r=0, b=0), separators=",.",
                      title=f"{topo['nome']} tem o maior valor: {fmt(topo['valor'], 1)}" + ("%" if meio == 0 else " por 100 mil"))
    st.plotly_chart(fig, use_container_width=True)
    st.caption("O mapa mostra todas as UFs (o filtro de período vale; o de UF só destaca as selecionadas na dica ao passar o mouse).")

    col1, col2 = st.columns(2)
    with col1:
        e = exc.copy()
        if len(e):
            e["p"] = 100 * (e["observado"] - e["esperado"]) / e["esperado"]
            e["ic"] = 100 * 1.959964 * np.sqrt(e["observado"] + e["var_esperado"]) / e["esperado"]
            fig = go.Figure(go.Bar(x=e["ano"], y=e["p"], marker_color=np.where(e["p"] >= 0, "#c0282b", "#2a78d6"),
                                   error_y=dict(type="data", array=e["ic"], color=CINZA),
                                   hovertemplate="%{x}: %{y:.1f}%<extra></extra>"))
            fig.update_layout(title="Excesso de mortalidade por ano (todas as causas)", yaxis_title="P-score (%)",
                              template="simple_white", height=380, separators=",.", margin=dict(t=50))
            st.plotly_chart(fig, use_container_width=True)
    with col2:
        fx = obter("excesso_faixa", "excesso por faixa etária e sexo")
        if len(fx):
            fx["p"] = 100 * (fx["observado"] - fx["esperado"]) / fx["esperado"]
            fig = px.bar(fx, x="faixa_etaria_ampla", y="p", color="sexo", barmode="group",
                         color_discrete_map={"Masculino": AZUL, "Feminino": LARANJA}, template="simple_white",
                         labels={"faixa_etaria_ampla": "Faixa etária (anos)", "p": "P-score (%)", "sexo": "Sexo"}, height=380)
            fig.update_layout(title="Excesso por faixa etária e sexo", separators=",.", margin=dict(t=50))
            st.plotly_chart(fig, use_container_width=True)

    st.subheader("Principais causas básicas no recorte da fato (Amazonas e Sergipe)")
    ufs_recorte = tuple(u for u in UFS_SEL if u in fontes.UFS_RECORTE)
    if ufs_recorte:
        df, segundos, quando = consultar(FONTE, "causas_recorte", ANO_INI, ANO_FIM, ufs_recorte, GRUPOS_SEL)
        st.caption(f"Consulta \"principais causas\" na fato do {NOME_FONTE}: {segundos:.3f} s")
        st.session_state.setdefault("tempos", []).append({"consulta": "principais causas (fato)", "fonte": NOME_FONTE,
                                                          "tempo_s": round(segundos, 3), "cache": "sim" if time.time() - quando > 1 else "não",
                                                          "linhas": len(df), "hora": time.strftime("%H:%M:%S")})
        tabela = pd.DataFrame({
            "Posição": range(1, len(df) + 1),
            "CID-10": df["cid"].str[:3] + np.where(df["cid"].str.len() > 3, "." + df["cid"].str[3:], ""),
            "Categoria": df["categoria_descricao"],
            "Subcategoria (como na tabela do DATASUS)": df["descricao"],
            "Óbitos": [fmt(v) for v in df["obitos"]],
        })
        st.dataframe(tabela, hide_index=True, use_container_width=True)
        st.caption("Ordenadas pelo número de óbitos (a posição 1 é a mais frequente). As descrições da subcategoria vêm "
                   "abreviadas da tabela CID-10 do DATASUS; a categoria completa o sentido (por exemplo, E14.9: diabetes "
                   "mellitus não especificado, sem complicações).")
    else:
        st.info("A fato carregada nos bancos é um recorte: só o Amazonas e Sergipe. Inclua AM ou SE nos filtros para ver as causas.")
    st.caption(RODAPE)

# ---------------------------------------------------------------------------
# Aba 3: desempenho (benchmarks/resultados.csv e as consultas desta sessão)
# ---------------------------------------------------------------------------
with aba_desempenho:
    st.markdown("Resultados dos testes de desempenho da Etapa 5 (`benchmarks/resultados.csv`): mediana de 5 execuções, "
                "sem a execução fria. Cada tecnologia tem sempre a mesma cor.")
    res = dz.carregar()
    v = dz.volume(res)
    fig = px.line(v.sort_values("linhas"), x="linhas", y="tempo_s", color="nome", facet_col="tarefa", markers=True,
                  log_x=True, log_y=True, color_discrete_map={dz.NOMES[k]: c for k, c in dz.CORES.items()},
                  labels={"linhas": "Linhas processadas (escala log)", "tempo_s": "Tempo (s, escala log)", "nome": "Tecnologia"},
                  template="simple_white", height=430)
    fig.for_each_annotation(lambda a: a.update(text=a.text.split("=")[-1]))
    fig.update_layout(title="O DuckDB foi o mais rápido em todos os volumes; o Spark no cluster tem custo fixo de cerca de 0,8 s",
                      separators=",.", margin=dict(t=80))
    st.plotly_chart(fig, use_container_width=True)

    c1, c2 = st.columns(2)
    with c1:
        sp = dz.speedup(res)
        fig = px.line(sp, x="Executores", y="speedup", color="tarefa", markers=True, template="simple_white", height=380,
                      color_discrete_sequence=[AZUL, LARANJA], labels={"speedup": "Speedup", "tarefa": "Tarefa"})
        fig.add_trace(go.Scatter(x=[1, 4], y=[1, 4], mode="lines", name="Ideal", line=dict(dash="dash", color=CINZA)))
        fig.update_layout(title="Speedup por número de executores", separators=",.", xaxis=dict(dtick=1))
        st.plotly_chart(fig, use_container_width=True)
    with c2:
        fm = dz.formatos(res)
        fig = px.bar(fm.sort_values("tamanho_mb"), x="tamanho_mb", y="nome", orientation="h", log_x=True,
                     template="simple_white", height=380, color_discrete_sequence=[AZUL],
                     labels={"tamanho_mb": "Tamanho no HDFS (MB, escala log)", "nome": ""})
        fig.update_layout(title="Tamanho dos 18,9 milhões de óbitos por formato", separators=",.")
        st.plotly_chart(fig, use_container_width=True)

    c3, c4 = st.columns(2)
    with c3:
        sg = dz.silver_gold(res)
        fig = px.bar(sg, x="num", y="tempo_s", color="camada", barmode="group", template="simple_white", height=380,
                     color_discrete_map=dz.CAMADAS, labels={"num": "Consulta", "tempo_s": "Tempo (s)", "camada": "Camada"})
        fig.update_layout(title="Silver contra Gold no Spark", separators=",.")
        st.plotly_chart(fig, use_container_width=True)
    with c4:
        bz = dz.bancos_resumo(res)
        fig = px.bar(bz, x="grupo", y="servidor_ms", color="nome", barmode="group", template="simple_white", height=380,
                     color_discrete_map={dz.NOMES[k]: c for k, c in dz.CORES.items()},
                     labels={"grupo": "", "servidor_ms": "Tempo no servidor (ms)", "nome": "Tecnologia"})
        fig.update_layout(title="Tempo no servidor: Spark SQL, Supabase e MongoDB", separators=",.")
        st.plotly_chart(fig, use_container_width=True)

    st.subheader("Consultas desta sessão")
    tempos = pd.DataFrame(st.session_state.get("tempos", []))
    if len(tempos):
        st.dataframe(tempos.iloc[::-1].head(60), hide_index=True, use_container_width=True)
        resumo = tempos[tempos["cache"] == "não"].groupby("fonte")["tempo_s"].median()
        if len(resumo):
            st.caption("Mediana das consultas que foram ao banco (sem cache): " +
                       "; ".join(f"{f}: {t:.3f} s" for f, t in resumo.items()) +
                       ". Troque a fonte na barra lateral para comparar.")
    st.caption(dz.FONTE)
