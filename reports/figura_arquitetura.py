"""Figura da arquitetura do projeto para o relatório (reports/figures/p2_arquitetura.png). Uso: python reports/figura_arquitetura.py"""
import sys; sys.path.insert(0, "/projeto")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch
from src import viz
viz.aplicar_estilo()
fig, ax = plt.subplots(figsize=(12, 5.4)); ax.set_xlim(0, 12); ax.set_ylim(-0.45, 5.4); ax.axis("off")
def caixa(x, y, w, h, titulo, sub, cor):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.12", fc=cor, ec="none"))
    ax.text(x + w / 2, y + h - 0.28, titulo, ha="center", va="top", fontsize=10, fontweight="bold", color="white")
    ax.text(x + w / 2, y + h - 0.62, sub, ha="center", va="top", fontsize=7.6, color="white", linespacing=1.3)
def seta(x1, y1, x2, y2, rot=""):
    ax.add_patch(FancyArrowPatch((x1, y1), (x2, y2), arrowstyle="-|>", mutation_scale=14, color=viz.TEXTO_2, lw=1.4))
    if rot:
        ax.text((x1 + x2) / 2, (y1 + y2) / 2 + 0.12, rot, ha="center", va="bottom", fontsize=7, color=viz.TEXTO_2)
# grupo do cluster
ax.add_patch(FancyBboxPatch((1.95, 2.55), 8.05, 2.6, boxstyle="round,pad=0.02,rounding_size=0.15", fc="#f2f1ed", ec=viz.GRADE))
ax.text(2.1, 5.0, "Cluster em Docker Compose: HDFS (replicação 2) + YARN (2 workers) + Spark 3.5", fontsize=8.5, color=viz.TEXTO_2, va="top")
caixa(0.1, 2.9, 1.6, 1.8, "Fontes", "DATASUS:\nSIM e SINASC\n(.dbc)\nIBGE: população\ne municípios", "#8a8984")
caixa(2.15, 2.9, 1.75, 1.8, "Bronze", "dados brutos\nParquet (texto)\n+ .dbc originais\n58,5 mi linhas", "#b08a5a")
caixa(4.6, 2.9, 1.75, 1.8, "Silver", "limpa e tipada\nParquet por ano,\nordenada por UF\nregras da Parte 1", "#7a8b99")
caixa(7.05, 2.9, 2.75, 1.8, "Gold (data warehouse)", "esquema estrela: fato\n+ 5 dimensões\n5 agregadas\nHive Metastore (SQL)", "#c9a227")
seta(1.7, 3.8, 2.15, 3.8)
seta(3.9, 3.8, 4.6, 3.8, "Spark")
seta(6.35, 3.8, 7.05, 3.8, "Spark")
ax.text(1.93, 3.8 - 0.2, "ingestão", fontsize=7, color=viz.TEXTO_2, ha="center", va="top")
# camada de serviço
caixa(5.2, 0.3, 2.3, 1.75, "Supabase", "PostgreSQL, esquema dw\nestrela + visões\nmaterializadas\nrecorte da fato", "#008300")
caixa(7.8, 0.3, 2.3, 1.75, "MongoDB Atlas", "dw_mortalidade\nfatos com dimensões\nembutidas + agregados\nrecorte da fato", "#6250d6")
caixa(10.4, 0.3, 1.5, 1.75, "Painel", "Streamlit\nCommunity\nCloud", viz.AZUL)
seta(8.0, 2.9, 6.6, 2.05, "COPY")
seta(8.8, 2.9, 8.95, 2.05, "insert_many")
seta(10.1, 1.17, 10.4, 1.17)
ax.add_patch(FancyArrowPatch((6.35, 0.28), (11.0, 0.28), connectionstyle="arc3,rad=0.18", arrowstyle="-|>", mutation_scale=12, color=viz.TEXTO_2, lw=1.2))
ax.text(8.7, -0.42, "o painel consulta um ou outro (seletor de fonte)", ha="center", fontsize=7, color=viz.TEXTO_2)
caixa(0.1, 0.3, 4.6, 1.75, "Análise e testes", "notebooks 01 a 06 (JupyterLab no cluster)\n10 consultas: Spark SQL, PostgreSQL e pipelines\n12 experimentos de desempenho\n(pandas, Polars, DuckDB, Spark local e cluster)", "#52514e")
ax.set_title("Arquitetura medalhão: do DATASUS ao painel, com a Gold publicada em dois bancos em nuvem", loc="left", fontsize=12)
fig.text(0.01, 0.0, "Elaboração própria.", fontsize=8, color=viz.TEXTO_2)
fig.savefig("/projeto/reports/figures/p2_arquitetura.png", dpi=170, bbox_inches="tight")
print("ok")
