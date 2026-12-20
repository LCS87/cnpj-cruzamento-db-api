"""
Módulo de consultas às APIs externas de CNPJ (Invertexto, BrasilAPI, ReceitaWS).

- tenacity para retries exponenciais com jitter (rede, HTTP 5xx/429)
- httpx como cliente HTTP (versões síncrona e assíncrona)
- cache local em SQLite isolado por fonte (módulo `cache`)
- fallback entre fontes na ordem definida por `API_FONTES`
"""
import logging

import httpx
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential_jitter,
)

from . import cache
from .fontes import Fonte, lista_fontes, montar_fonte, normalizar_resposta

try:  # observabilidade é opcional; nunca deve quebrar o pipeline
    from src import observabilidade as obs
except ImportError:  # pragma: no cover
    class _ObsNoop:
        @staticmethod
        def metrica_api(*_a, **_k):
            pass
    obs = _ObsNoop()  # type: ignore[assignment]

logger = logging.getLogger(__name__)


class TransientAPIError(Exception):
    """Erro transitório (rede ou HTTP 5xx/429) — elegível para retry."""


def _params(api_config: dict) -> tuple:
    """Extrai (token, timeout, max_retries, delay_base) da configuração."""
    return (
        api_config.get('token', ''),
        api_config.get('timeout', 15),
        int(api_config.get('max_retries', 3)),
        float(api_config.get('delay_between_retries', 1)),
    )


def _escopo_cache(nome_fonte: str, token: str) -> str:
    """Isola o cache por fonte (Invertexto continua usando só o token)."""
    return token if nome_fonte == "invertexto" else f"{nome_fonte}:{token or '-'}"


def _tratar_resposta(response: httpx.Response, col_config: dict, nome_fonte: str) -> dict:
    """Converte a resposta HTTP no dicionário de colunas normalizado."""
    col_status = col_config['output']['api_status']
    col_razao = col_config['output']['api_razao']
    col_fantasia = col_config['output']['api_fantasia']
    col_erro = col_config['output']['api_error']

    normalizado = normalizar_resposta(nome_fonte, response.json())
    return {
        col_erro: "OK",
        col_status: normalizado["status"],
        col_razao: normalizado["razao"],
        col_fantasia: normalizado["fantasia"],
    }


def _resposta_de_erro(exc: Exception, col_config: dict) -> dict:
    col_erro = col_config['output']['api_error']
    msg = str(exc)
    if isinstance(exc, httpx.HTTPStatusError):
        try:
            msg = exc.response.json().get('message', f"Erro HTTP {exc.response.status_code}")
        except Exception:
            msg = f"Erro HTTP: {exc}"
        return {col_erro: msg}
    if isinstance(exc, httpx.TransportError):
        return {col_erro: f"Erro de Conexão: {exc}"}
    return {col_erro: f"Erro Inesperado: {exc}"}


def _mensagem_transitoria(exc: Exception) -> str:
    """Mensagem padronizada de falha transitória (sem prefixo duplicado)."""
    msg = str(exc)
    return msg if msg.startswith("Erro") else f"Erro de Conexão: {msg}"


def _consultar_fonte_sync(
    fonte: Fonte, timeout: float, max_retries: int, delay_base: float, col_config: dict
) -> tuple[dict | None, str]:
    """Tenta uma fonte (com retries). Retorna (resultado, mensagem_de_erro)."""
    col_erro = col_config['output']['api_error']

    @retry(
        retry=retry_if_exception_type(TransientAPIError),
        stop=stop_after_attempt(max(1, max_retries)),
        wait=wait_exponential_jitter(initial=delay_base, max=delay_base * 8),
        reraise=True,
    )
    def _chamar(cliente: httpx.Client) -> httpx.Response:
        try:
            resposta = cliente.get(fonte.url, headers=fonte.headers)
        except httpx.TransportError as e:
            raise TransientAPIError(f"Erro de Conexão: {e}") from e
        if resposta.status_code == 429 or resposta.status_code >= 500:
            raise TransientAPIError(f"HTTP {resposta.status_code}")
        return resposta  # 4xx permanente é tratado fora, sem retry

    try:
        # Um único client (keep-alive) para todas as tentativas de retry.
        with httpx.Client(timeout=timeout) as cliente:
            resposta = _chamar(cliente)
            if resposta.is_error:
                exc = httpx.HTTPStatusError("erro", request=resposta.request, response=resposta)
                mensagem = _resposta_de_erro(exc, col_config)[col_erro]
                logger.warning(f"Erro HTTP na fonte {fonte.nome}: {mensagem}")
                return None, mensagem
            return _tratar_resposta(resposta, col_config, fonte.nome), ""
    except TransientAPIError as e:
        logger.warning(f"Esgotados os retries na fonte {fonte.nome}: {e}")
        return None, _mensagem_transitoria(e)
    except Exception as e:
        logger.error(f"Erro inesperado na fonte {fonte.nome}: {e}")
        return None, _resposta_de_erro(e, col_config)[col_erro]


def consultar_cnpj_api(cnpj_limpo: str, api_config: dict, col_config: dict) -> dict:
    """
    Consulta um CNPJ nas fontes externas (versão síncrona).

    Percorre `API_FONTES` na ordem configurada, usando cache por fonte e
    retornando o primeiro resultado bem-sucedido. Se todas falharem, retorna
    a coluna de erro com as mensagens agregadas.
    """
    token, timeout, max_retries, delay_base = _params(api_config)
    col_erro = col_config['output']['api_error']
    nomes = lista_fontes(api_config)

    if not nomes:
        return {col_erro: "NENHUMA FONTE CONFIGURADA"}

    for nome in nomes:
        em_cache = cache.obter(cnpj_limpo, _escopo_cache(nome, token))
        if em_cache is not None:
            obs.metrica_api("cache_hit")
            return em_cache

    erros: list[str] = []
    for nome in nomes:
        fonte = montar_fonte(nome, cnpj_limpo, api_config)
        if fonte is None:
            erros.append(
                "TOKEN NÃO CONFIGURADO" if nome == "invertexto"
                else f"{nome}: fonte não configurada"
            )
            continue
        resultado, erro = _consultar_fonte_sync(
            fonte, timeout, max_retries, delay_base, col_config
        )
        if resultado is not None:
            cache.gravar(cnpj_limpo, _escopo_cache(nome, token), resultado)
            obs.metrica_api("ok")
            return resultado
        obs.metrica_api("erro")
        erros.append(erro)

    if len(erros) == 1:
        return {col_erro: erros[0]}
    return {col_erro: " | ".join(f"{n}: {e}" for n, e in zip(nomes, erros))}


async def _consultar_fonte_async(
    fonte: Fonte,
    cliente: httpx.AsyncClient,
    semaphore,
    max_retries: int,
    delay_base: float,
    col_config: dict,
) -> tuple[dict | None, str]:
    """Versão assíncrona de `_consultar_fonte_sync`."""
    col_erro = col_config['output']['api_error']

    @retry(
        retry=retry_if_exception_type(TransientAPIError),
        stop=stop_after_attempt(max(1, max_retries)),
        wait=wait_exponential_jitter(initial=delay_base, max=delay_base * 8),
        reraise=True,
    )
    async def _chamar() -> httpx.Response:
        try:
            if semaphore is not None:
                async with semaphore:
                    resposta = await cliente.get(fonte.url, headers=fonte.headers)
            else:
                resposta = await cliente.get(fonte.url, headers=fonte.headers)
        except httpx.TransportError as e:
            raise TransientAPIError(f"Erro de Conexão: {e}") from e
        if resposta.status_code == 429 or resposta.status_code >= 500:
            raise TransientAPIError(f"HTTP {resposta.status_code}")
        return resposta

    try:
        resposta = await _chamar()
        if resposta.is_error:
            exc = httpx.HTTPStatusError("erro", request=resposta.request, response=resposta)
            mensagem = _resposta_de_erro(exc, col_config)[col_erro]
            logger.warning(f"Erro HTTP na fonte {fonte.nome}: {mensagem}")
            return None, mensagem
        return _tratar_resposta(resposta, col_config, fonte.nome), ""
    except TransientAPIError as e:
        logger.warning(f"Esgotados os retries na fonte {fonte.nome}: {e}")
        return None, _mensagem_transitoria(e)
    except Exception as e:
        logger.error(f"Erro inesperado na fonte {fonte.nome}: {e}")
        return None, _resposta_de_erro(e, col_config)[col_erro]


async def consultar_cnpj_api_async(
    cnpj_limpo: str,
    api_config: dict,
    col_config: dict,
    cliente: httpx.AsyncClient | None = None,
    semaphore=None,
) -> dict:
    """
    Versão assíncrona para o pipeline concorrente.

    Usa um httpx.AsyncClient compartilhado (criado pelo chamador) e um
    asyncio.Semaphore opcional para limitar a concorrência. Mesma política
    de cache/retries/fallback da versão síncrona; nunca lança exceção.
    """
    token, timeout, max_retries, delay_base = _params(api_config)
    col_erro = col_config['output']['api_error']
    nomes = lista_fontes(api_config)

    if not nomes:
        return {col_erro: "NENHUMA FONTE CONFIGURADA"}

    for nome in nomes:
        em_cache = cache.obter(cnpj_limpo, _escopo_cache(nome, token))
        if em_cache is not None:
            obs.metrica_api("cache_hit")
            return em_cache

    dono_do_cliente = cliente is None
    cliente_http = cliente if cliente is not None else httpx.AsyncClient(timeout=timeout)

    erros: list[str] = []
    try:
        for nome in nomes:
            fonte = montar_fonte(nome, cnpj_limpo, api_config)
            if fonte is None:
                erros.append(
                    "TOKEN NÃO CONFIGURADO" if nome == "invertexto"
                    else f"{nome}: fonte não configurada"
                )
                continue
            resultado, erro = await _consultar_fonte_async(
                fonte, cliente_http, semaphore, max_retries, delay_base, col_config
            )
            if resultado is not None:
                cache.gravar(cnpj_limpo, _escopo_cache(nome, token), resultado)
                obs.metrica_api("ok")
                return resultado
            obs.metrica_api("erro")
            erros.append(erro)
    finally:
        if dono_do_cliente:
            await cliente_http.aclose()

    if len(erros) == 1:
        return {col_erro: erros[0]}
    return {col_erro: " | ".join(f"{n}: {e}" for n, e in zip(nomes, erros))}
