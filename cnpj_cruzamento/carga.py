"""
Carga dos microdados abertos da Receita Federal no MySQL usando Polars.

Os arquivos oficiais (dados.gov.br) são CSVs com separador ';', sem cabeçalho
e codificação latin-1, com nomes como `K3241.K03200Y0.D40510.EMPRECSV`.
Como o Polars só lê UTF-8, cada bloco de linhas é decodificado em latin-1 e
reparseado pelo Polars em memória — mantendo o uso de memória limitado mesmo
para arquivos de vários GB.

Uso:
    python -m cnpj_cruzamento.carga dados_receita
    python -m cnpj_cruzamento.carga dados_receita --tipo estabelecimentos --lote 100000
    python -m cnpj_cruzamento.carga dados_receita --truncar
"""
from __future__ import annotations

import argparse
import io
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Iterator

import polars as pl

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Conversão de valores
# ---------------------------------------------------------------------------
def _texto(valor, limite: int | None = None) -> str | None:
    if valor is None:
        return None
    texto = str(valor).strip()
    if not texto:
        return None
    return texto[:limite] if limite else texto


def _campo(limite: int | None = None) -> Callable[[object], str | None]:
    return lambda valor: _texto(valor, limite)


def _data_aaaammdd(valor) -> str | None:
    texto = _texto(valor)
    if not texto or len(texto) != 8 or not texto.isdigit():
        return None
    return f"{texto[:4]}-{texto[4:6]}-{texto[6:]}"


def _decimal(valor) -> float | None:
    texto = _texto(valor)
    if not texto:
        return None
    try:
        if "," in texto:  # formato brasileiro: 1.234.567,89
            return float(texto.replace(".", "").replace(",", "."))
        return float(texto)
    except ValueError:
        return None


# ---------------------------------------------------------------------------
# Especificação das tabelas
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Especificacao:
    nome: str            # nome amigável (CLI)
    sufixo: str          # sufixo do arquivo da Receita
    tabela: str
    colunas: tuple[str, ...]
    conversores: tuple[Callable[[object], object], ...]


ESPECIFICACOES: tuple[Especificacao, ...] = (
    Especificacao(
        "naturezas", "NATJUCSV", "natureza_juridica_descricoes",
        ("codigo", "descricao"), (_campo(4), _campo(150)),
    ),
    Especificacao(
        "qualificacoes", "QUALSCSV", "qualificacao_responsavel_descricoes",
        ("codigo", "descricao"), (_campo(2), _campo(150)),
    ),
    Especificacao(
        "municipios", "MUNICCSV", "municipios",
        ("codigo", "descricao"), (_campo(4), _campo(100)),
    ),
    Especificacao(
        "cnaes", "CNAECSV", "cnae_descricoes",
        ("codigo", "descricao"), (_campo(7), _campo(150)),
    ),
    Especificacao(
        "empresas", "EMPRECSV", "empresas",
        ("cnpj_basico", "razao_social", "nat_juridica", "qualif_resp",
         "cap_social", "porte", "ente_fed_resp"),
        (_campo(8), _campo(150), _campo(4), _campo(2), _decimal, _campo(2), _campo(1)),
    ),
    Especificacao(
        "estabelecimentos", "ESTEECSV", "estabelecimentos",
        ("cnpj_basico", "cnpj_ordem", "cnpj_dv", "identificador_matriz_filial",
         "nome_fantasia", "situacao_cadastral", "motivo_situacao_cadastral",
         "data_situacao_cadastral", "codigo_municipio", "uf",
         "cnae_fiscal_principal", "cnae_fiscal_secundaria", "logradouro",
         "numero", "complemento", "bairro", "cep", "ddd_1", "telefone_1",
         "ddd_2", "telefone_2", "correio_eletronico", "indicador_mei"),
        (_campo(8), _campo(4), _campo(2), _campo(1), _campo(55), _campo(2),
         _campo(2), _data_aaaammdd, _campo(4), _campo(2), _campo(7), _campo(None),
         _campo(60), _campo(10), _campo(60), _campo(60), _campo(8), _campo(4),
         _campo(9), _campo(4), _campo(9), _campo(115), _campo(1)),
    ),
)

POR_NOME = {e.nome: e for e in ESPECIFICACOES}
POR_SUFIXO = {e.sufixo: e for e in ESPECIFICACOES}


# ---------------------------------------------------------------------------
# Leitura em blocos (latin-1 -> Polars)
# ---------------------------------------------------------------------------
def _lotes_csv(caminho: Path, tamanho_lote: int) -> Iterator[pl.DataFrame]:
    """Gera DataFrames (todas as colunas como texto) sem carregar o arquivo inteiro."""
    with open(caminho, "r", encoding="latin-1", newline="") as arquivo:
        lote: list[str] = []
        for linha in arquivo:
            lote.append(linha)
            if len(lote) >= tamanho_lote:
                yield _parse_lote(lote)
                lote = []
        if lote:
            yield _parse_lote(lote)


def _parse_lote(linhas: list[str]) -> pl.DataFrame:
    dados = "".join(linhas).encode("utf-8")
    return pl.read_csv(
        io.BytesIO(dados),
        separator=";",
        has_header=False,
        infer_schema_length=0,   # tudo string
        quote_char='"',
        truncate_ragged_lines=True,
        ignore_errors=True,
    )


# ---------------------------------------------------------------------------
# Inserção no MySQL
# ---------------------------------------------------------------------------
def _sql_insert(tabela: str, colunas: tuple[str, ...]) -> str:
    marcadores = ", ".join(["%s"] * len(colunas))
    return f"INSERT INTO {tabela} ({', '.join(colunas)}) VALUES ({marcadores})"


def _inserir(conn, sql: str, registros: list[tuple], tamanho_lote: int) -> int:
    if not registros:
        return 0
    cursor = conn.cursor()
    try:
        for inicio in range(0, len(registros), tamanho_lote):
            cursor.executemany(sql, registros[inicio:inicio + tamanho_lote])
        conn.commit()
        return len(registros)
    finally:
        cursor.close()


def _registros(df: pl.DataFrame, espec: Especificacao) -> list[tuple]:
    registros = []
    for linha in df.iter_rows():
        registros.append(tuple(
            conv(linha[i] if i < len(linha) else None)
            for i, conv in enumerate(espec.conversores)
        ))
    return registros


def carregar_arquivo(conn, caminho: Path, espec: Especificacao,
                    tamanho_lote: int = 50_000) -> int:
    """Carrega um arquivo da Receita na tabela correspondente. Retorna as linhas."""
    sql = _sql_insert(espec.tabela, espec.colunas)
    total = 0
    for df in _lotes_csv(caminho, tamanho_lote):
        total += _inserir(conn, sql, _registros(df, espec), tamanho_lote)
    logger.info(f"  {caminho.name}: {total:,} linhas -> {espec.tabela}")
    return total


def _arquivos_por_tipo(pasta: Path) -> dict[str, list[Path]]:
    arquivos: dict[str, list[Path]] = {}
    for caminho in sorted(pasta.iterdir()):
        if not caminho.is_file():
            continue
        nome = caminho.name.upper()
        for espec in ESPECIFICACOES:
            if nome.endswith(espec.sufixo):
                arquivos.setdefault(espec.nome, []).append(caminho)
                break
    return arquivos


def _truncar(conn, tabelas: list[str]):
    cursor = conn.cursor()
    try:
        cursor.execute("SET FOREIGN_KEY_CHECKS=0")
        for tabela in tabelas:
            cursor.execute(f"TRUNCATE TABLE {tabela}")
        cursor.execute("SET FOREIGN_KEY_CHECKS=1")
        conn.commit()
    finally:
        cursor.close()


def carregar_pasta(conn, pasta: str | Path, tipos: list[str] | None = None,
                   truncar: bool = False, tamanho_lote: int = 50_000) -> dict[str, int]:
    """Carrega todos os arquivos da pasta (na ordem segura de dependências)."""
    pasta = Path(pasta)
    if not pasta.is_dir():
        raise FileNotFoundError(f"Pasta não encontrada: {pasta}")

    arquivos = _arquivos_por_tipo(pasta)
    selecionadas = [e for e in ESPECIFICACOES if (not tipos or e.nome in tipos) and e.nome in arquivos]
    if not selecionadas:
        logger.warning(f"Nenhum arquivo da Receita reconhecido em {pasta}.")
        return {}

    if truncar:
        _truncar(conn, [e.tabela for e in selecionadas])

    totais: dict[str, int] = {}
    for espec in selecionadas:
        for caminho in arquivos[espec.nome]:
            totais[espec.nome] = totais.get(espec.nome, 0) + carregar_arquivo(
                conn, caminho, espec, tamanho_lote
            )
    return totais


def main(argv: list[str] | None = None) -> int:
    from src.config import DB_CONFIG, SYSTEM_CONFIG
    from src.utils import setup_logging
    from .db import get_db_connection

    parser = argparse.ArgumentParser(description="Carga dos microdados da Receita no MySQL.")
    parser.add_argument("pasta", help="pasta com os arquivos abertos da Receita")
    parser.add_argument("--tipo", action="append", choices=[e.nome for e in ESPECIFICACOES],
                        help="carregar apenas estes tipos (pode repetir)")
    parser.add_argument("--lote", type=int, default=50_000, help="linhas por bloco (padrão 50000)")
    parser.add_argument("--truncar", action="store_true", help="TRUNCATE nas tabelas antes de carregar")
    parser.add_argument("--verbose", "-v", action="store_true")
    args = parser.parse_args(argv)

    setup_logging(log_level="DEBUG" if args.verbose else SYSTEM_CONFIG.get("log_level", "INFO"))

    conn = get_db_connection(DB_CONFIG)
    if not conn:
        logger.error("Não foi possível conectar ao MySQL.")
        return 1
    try:
        totais = carregar_pasta(conn, args.pasta, args.tipo, args.truncar, args.lote)
        for nome, total in totais.items():
            logger.info(f"{nome}: {total:,} linhas")
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    raise SystemExit(main())
