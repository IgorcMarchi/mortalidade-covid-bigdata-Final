"""
Leitor rápido de arquivos DBF (dBase III) para PyArrow.

Os arquivos do SIM têm apenas campos de texto (tipo 'C') de largura fixa.
Em vez de ler registro por registro (como fazem bibliotecas puras em Python,
lentas para milhões de linhas), o arquivo inteiro é mapeado em uma matriz
NumPy (linhas x bytes) e cada coluna é recortada por fatias de bytes.

Colunas 100% ASCII são convertidas direto em Arrow (vetorizado); colunas com
bytes acentuados (>= 0x80) são decodificadas em latin-1 elemento a elemento.
"""
from __future__ import annotations

import struct
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc


def ler_cabecalho_dbf(dados: bytes):
    """Retorna (n_registros, tamanho_cabecalho, tamanho_registro, campos)."""
    n_reg, tam_cab, tam_reg = struct.unpack("<IHH", dados[4:12])
    campos = []
    pos = 32
    while dados[pos] != 0x0D:  # 0x0D marca o fim da lista de campos
        bloco = dados[pos:pos + 32]
        nome = bloco[:11].split(b"\x00")[0].decode("ascii").strip()
        tipo = chr(bloco[11])
        tamanho = bloco[16]
        campos.append((nome, tipo, tamanho))
        pos += 32
    return n_reg, tam_cab, tam_reg, campos


def _coluna_para_arrow(bloco: np.ndarray, largura: int, encoding: str) -> pa.Array:
    n = bloco.shape[0]
    contiguo = np.ascontiguousarray(bloco)
    if not (contiguo >= 0x80).any():
        # Caminho rápido: ASCII puro -> fixed_size_binary -> string (sem laço Python)
        arr = pa.FixedSizeBinaryArray.from_buffers(
            pa.binary(largura), n, [None, pa.py_buffer(contiguo.tobytes())]
        )
        arr = arr.cast(pa.binary()).cast(pa.string())
    else:
        # Caminho lento (raro): decodificação latin-1 elemento a elemento
        valores = contiguo.view(f"S{largura}").ravel().tolist()
        arr = pa.array([v.decode(encoding) for v in valores], type=pa.string())
    # Remove espaços/NUL de preenchimento e transforma vazio em nulo
    arr = pc.utf8_trim(arr, characters=" \x00")
    return pc.if_else(pc.equal(arr, ""), pa.scalar(None, pa.string()), arr)


def ler_dbf(caminho: str | Path, encoding: str = "latin-1") -> pa.Table:
    """Lê um DBF inteiro e devolve uma pyarrow.Table com todas as colunas como texto."""
    dados = Path(caminho).read_bytes()
    n_reg, tam_cab, tam_reg, campos = ler_cabecalho_dbf(dados)

    # Alguns DBF declaram mais registros do que existem; usa o que cabe no arquivo
    disponiveis = (len(dados) - tam_cab) // tam_reg
    n_reg = min(n_reg, disponiveis)

    matriz = np.frombuffer(dados, dtype=np.uint8, count=n_reg * tam_reg, offset=tam_cab)
    matriz = matriz.reshape(n_reg, tam_reg)

    # Byte 0 de cada registro: '*' = registro marcado como excluído
    ativos = matriz[:, 0] != ord("*")
    if not ativos.all():
        matriz = matriz[ativos]

    colunas, nomes = [], []
    pos = 1
    for nome, _tipo, largura in campos:
        colunas.append(_coluna_para_arrow(matriz[:, pos:pos + largura], largura, encoding))
        nomes.append(nome)
        pos += largura
    return pa.table(colunas, names=nomes)
