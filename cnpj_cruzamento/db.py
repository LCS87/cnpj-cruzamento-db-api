"""
Módulo de conexão e consultas ao banco de dados MySQL.
"""
import logging
import os
import re
import threading

from mysql.connector import Error, pooling

logger = logging.getLogger(__name__)

_pool = None
_pool_lock = threading.Lock()

_IDENTIFICADOR_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _validar_identificador(valor: str, tipo: str) -> str:
    """Garante que tabela/coluna interpoladas no SQL sejam identificadores simples."""
    if not isinstance(valor, str) or not _IDENTIFICADOR_RE.match(valor):
        raise ValueError(f"{tipo} inválido para SQL: {valor!r}")
    return valor


def get_db_connection(db_config: dict):
    """
    Obtém uma conexão do pool MySQL (criado sob demanda na primeira chamada).

    `conn.close()` devolve a conexão ao pool em vez de encerrá-la. O tamanho é
    configurável por `DB_POOL_SIZE` (padrão 5). Retorna None em caso de falha.
    """
    global _pool
    if _pool is None:
        with _pool_lock:
            if _pool is None:
                cfg = dict(db_config)
                cfg.setdefault('pool_name', 'cnpj_pool')
                cfg.setdefault('pool_size', int(os.getenv('DB_POOL_SIZE', '5')))
                try:
                    _pool = pooling.MySQLConnectionPool(**cfg)
                    logger.info(f"Pool MySQL criado (tamanho={cfg['pool_size']}).")
                except Error as e:
                    logger.error(f"Erro ao criar pool MySQL: {e}")
                    return None

    try:
        conn = _pool.get_connection()
    except Error as e:
        logger.error(f"Erro ao obter conexão do pool MySQL: {e}")
        return None

    if conn.is_connected():
        return conn
    return None


def consultar_situacao_db(conn, cnpj_limpo: str, tabela: str,
                          col_situacao: str, col_motivo: str,
                          situacao_map: dict, motivo_map: dict) -> tuple:
    """
    Consulta situação cadastral e motivo de um CNPJ no banco local.
    Retorna (situacao_texto, motivo_texto).

    A consulta é feita em lote (batch) com cache por conexão: a cada chamada
    verifica-se primeiro o cache; misses são agrupados e resolvidos em UMA
    única query `IN (...)`, reduzindo drasticamente as idas ao MySQL em
    arquivos grandes (antes: 1 round-trip por linha).
    """
    try:
        tabela = _validar_identificador(tabela, "tabela")
        col_situacao = _validar_identificador(col_situacao, "coluna de situação")
        col_motivo = _validar_identificador(col_motivo, "coluna de motivo")
    except ValueError as e:
        logger.error(f"Configuração SQL inválida: {e}")
        return "ERRO DE CONFIGURAÇÃO", str(e)

    cache = getattr(conn, '_cache_situacao', None)
    if cache is None:
        cache = {}
        try:
            conn._cache_situacao = cache
        except Exception:
            pass  # conexões exóticas sem __dict__: segue sem cache

    if cnpj_limpo in cache:
        return _traduzir(cache[cnpj_limpo], situacao_map, motivo_map)

    _coletar_lote_e_executar(conn, tabela, col_situacao, col_motivo, cache)
    if cnpj_limpo in cache:
        return _traduzir(cache[cnpj_limpo], situacao_map, motivo_map)
    # Se este CNPJ não entrou no lote (ex.: falha SQL), consulta individual
    resultado = _consultar_um(conn, cnpj_limpo, tabela, col_situacao, col_motivo)
    if isinstance(resultado, tuple) and resultado[0] == "__ERRO__":
        return "ERRO DE CONSULTA DB", f"ERRO SQL: {resultado[1]}"
    return _traduzir(resultado, situacao_map, motivo_map)


def _traduzir(registro, situacao_map: dict, motivo_map: dict) -> tuple:
    if registro is None:
        return "NÃO ENCONTRADO NO DB", "N/A"
    cod_situacao, cod_motivo = registro
    situacao_texto = situacao_map.get(cod_situacao, f'CÓDIGO {cod_situacao} DESCONHECIDO')
    motivo_texto = motivo_map.get(cod_motivo,
                                  f'CÓDIGO {cod_motivo} DESCONHECIDO' if cod_motivo else 'N/A')
    return situacao_texto, motivo_texto


def _split_cnpj(cnpj_limpo: str) -> tuple:
    return cnpj_limpo[:8], cnpj_limpo[8:12], cnpj_limpo[12:]


def _consultar_um(conn, cnpj_limpo: str, tabela: str,
                  col_situacao: str, col_motivo: str):
    cursor = conn.cursor()
    try:
        cursor.execute(
            f"SELECT {col_situacao}, {col_motivo} FROM {tabela} "
            "WHERE cnpj_basico = %s AND cnpj_ordem = %s AND cnpj_dv = %s",
            _split_cnpj(cnpj_limpo),
        )
        r = cursor.fetchone()
        if r is None:
            return None
        return (str(r[0]).strip() if r[0] is not None else '',
                str(r[1]).strip() if r[1] is not None else '')
    except Error as e:
        logger.warning(f"Erro SQL ao consultar CNPJ {cnpj_limpo}: {e}")
        return ("__ERRO__", str(e))
    finally:
        cursor.close()


# Tamanho máximo de CNPJs por query em lote. Evita estourar o limite de
# placeholders/max_allowed_packet do MySQL em arquivos grandes.
_TAMANHO_LOTE_DB = 500


def _coletar_lote_e_executar(conn, tabela: str, col_situacao: str,
                             col_motivo: str, cache: dict) -> int:
    """
    Executa a consulta em lote para os CNPJs pendentes ainda não cacheados.

    O lote é consumido de `conn._lote_pendente` (fornecido por `preparar_lote`)
    em blocos de `_TAMANHO_LOTE_DB`, reduzindo as idas ao MySQL de N para
    ceil(N/500). A lista pendente é sempre esvaziada, mesmo em caso de erro:
    sem isso, cada linha tentaria de novo o lote inteiro (O(n²)).
    """
    pendentes = getattr(conn, '_lote_pendente', None)
    if not pendentes:
        return 0
    enderecados = [c for c in pendentes if c not in cache]
    conn._lote_pendente = []  # consome a lista: nunca repete o lote inteiro
    if not enderecados:
        return 0

    total = 0
    for inicio in range(0, len(enderecados), _TAMANHO_LOTE_DB):
        bloco = enderecados[inicio:inicio + _TAMANHO_LOTE_DB]
        total += _consultar_bloco(conn, tabela, col_situacao, col_motivo, cache, bloco)
    return total


def _consultar_bloco(conn, tabela: str, col_situacao: str, col_motivo: str,
                     cache: dict, bloco: list) -> int:
    """Consulta um bloco de CNPJs em uma única query `IN (...)`."""
    cursor = conn.cursor()
    try:
        marcadores = ",".join("(%s,%s,%s)" for _ in bloco)
        params: list[str] = []
        for c in bloco:
            params.extend(_split_cnpj(c))
        cursor.execute(
            f"SELECT cnpj_basico, cnpj_ordem, cnpj_dv, {col_situacao}, {col_motivo} "
            f"FROM {tabela} WHERE (cnpj_basico, cnpj_ordem, cnpj_dv) IN ({marcadores})",
            tuple(params),
        )
        encontrados = {}
        for basico, ordem, dv, sit, mot in cursor.fetchall():
            # zfill: o MySQL pode retornar colunas numéricas (int) — "01" vira 1
            chave = f"{str(basico).zfill(8)}{str(ordem).zfill(4)}{str(dv).zfill(2)}"
            encontrados[chave] = (str(sit).strip() if sit is not None else '',
                                  str(mot).strip() if mot is not None else '')
        for c in bloco:
            cache[c] = encontrados.get(c)  # None ⇒ NÃO ENCONTRADO (cacheado também)
        return len(bloco)
    except Error as e:
        logger.warning(f"Erro SQL na consulta em lote ({len(bloco)} CNPJs): {e}. "
                       "Fallback para consultas individuais.")
        return 0
    finally:
        cursor.close()


def preparar_lote(conn, cnpjs: list):
    """
    Fornece ao processador a possibilidade de registrar todos os CNPJs válidos
    antes do laço principal; a primeira chamada de consultar_situacao_db dispara
    uma única query em lote.
    """
    try:
        conn._lote_pendente = list(dict.fromkeys(cnpjs))
    except Exception:
        pass
