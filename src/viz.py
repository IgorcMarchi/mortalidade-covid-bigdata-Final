"""
Estilo único dos gráficos do projeto (Matplotlib).

Paleta categórica em ordem fixa (validada para daltonismo nos pares adjacentes),
grade e eixos discretos, títulos que trazem a conclusão/pergunta e fonte no rodapé.
"""
from __future__ import annotations

import matplotlib as mpl
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

from src import config

SERIES = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#008300", "#6250d6", "#e34948"]
AZUL, LARANJA, VERDE_AGUA, AMARELO = SERIES[:4]
CINZA = "#8a8984"
SEQ_AZUL = ["#cde2fb", "#9ec5f4", "#6da7ec", "#3987e5", "#256abf", "#184f95", "#0d366b"]
TEXTO, TEXTO_2, SUPERFICIE, GRADE = "#0b0b0b", "#52514e", "#fcfcfb", "#e4e3df"

FONTE_SIM = "Fonte: DATASUS/SIM (arquivos DORES, CID-10), camada bronze. Elaboração própria."


def aplicar_estilo() -> None:
    mpl.rcParams.update({
        "figure.facecolor": SUPERFICIE, "axes.facecolor": SUPERFICIE,
        "savefig.facecolor": SUPERFICIE, "figure.dpi": 110, "savefig.dpi": 150,
        "axes.edgecolor": GRADE, "axes.labelcolor": TEXTO_2, "axes.titlecolor": TEXTO,
        "axes.titlesize": 13, "axes.titleweight": "bold", "axes.titlelocation": "left",
        "axes.titlepad": 12, "axes.labelsize": 10,
        "axes.spines.top": False, "axes.spines.right": False,
        "axes.grid": True, "axes.grid.axis": "y", "grid.color": GRADE, "grid.linewidth": 0.8,
        "axes.axisbelow": True, "axes.prop_cycle": mpl.cycler(color=SERIES),
        "xtick.color": TEXTO_2, "ytick.color": TEXTO_2, "xtick.labelsize": 9, "ytick.labelsize": 9,
        "lines.linewidth": 2, "lines.markersize": 6,
        "legend.frameon": False, "legend.fontsize": 9, "font.size": 10,
    })


def milhar(x, _pos=None) -> str:
    """Formata números no padrão brasileiro: 1.234.567."""
    return f"{x:,.0f}".replace(",", ".")


fmt_milhar = FuncFormatter(milhar)


def rodape(fig, texto: str = FONTE_SIM) -> None:
    fig.text(0.01, 0.005, texto, fontsize=8, color=TEXTO_2, ha="left", va="bottom")


def salvar(fig, nome: str) -> None:
    fig.tight_layout(rect=(0, 0.03, 1, 1))
    fig.savefig(config.FIGURES / f"{nome}.png", bbox_inches="tight")
