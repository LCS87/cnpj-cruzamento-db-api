"""
Adaptadores das fontes externas de consulta de CNPJ.

Cada fonte tem URL e headers próprios e normaliza a resposta para os campos
comuns do sistema (status, razão social, nome fantasia). A ordem de tentativa
vem de `API_FONTES` (ex.: `invertexto,brasilapi,receitaws`).
"""
from dataclasses import dataclass

FONTES_CONHECIDAS = ("invertexto", "brasilapi", "receitaws")

_URLS_PADRAO = {
    "invertexto": "https://api.invertexto.com/v1/cnpj/",
    "brasilapi": "https://brasilapi.com.br/api/cnpj/v1/",
    "receitaws": "https://receitaws.com.br/v1/cnpj/",
}


@dataclass(frozen=True)
class Fonte:
    nome: str
    url: str
    headers: dict[str, str]


def lista_fontes(api_config: dict) -> list[str]:
    """Ordem das fontes a tentar, sem duplicatas."""
    bruto = api_config.get("fontes") or "invertexto"
    if isinstance(bruto, str):
        nomes = [n.strip().lower() for n in bruto.split(",")]
    else:
        nomes = [str(n).strip().lower() for n in bruto]
    return [n for n in dict.fromkeys(nomes) if n]


def montar_fonte(nome: str, cnpj: str, api_config: dict) -> Fonte | None:
    """Monta URL/headers da fonte; None se desconhecida ou sem credencial."""
    token = api_config.get("token", "")
    if nome == "invertexto":
        if not token:
            return None  # sem token, a fonte é pulada
        base = api_config.get("base_url") or _URLS_PADRAO[nome]
        return Fonte(nome, f"{base}{cnpj}", {"token": token, "Accept": "application/json"})
    if nome in ("brasilapi", "receitaws"):
        base = api_config.get(f"{nome}_url") or _URLS_PADRAO[nome]
        return Fonte(nome, f"{base}{cnpj}", {"Accept": "application/json"})
    return None


def normalizar_resposta(nome: str, dados: dict) -> dict[str, str]:
    """Converte a resposta de cada fonte nos campos comuns do sistema."""
    if nome == "brasilapi":
        status = (
            dados.get("descricao_situacao_cadastral")
            or dados.get("situacao_cadastral")
            or "NÃO INFORMADO"
        )
        return {
            "status": str(status).upper(),
            "razao": dados.get("razao_social") or "",
            "fantasia": dados.get("nome_fantasia") or "",
        }
    if nome == "receitaws":
        if str(dados.get("status", "")).upper() == "ERROR":
            raise ValueError(dados.get("message") or "Erro retornado pela ReceitaWS")
        return {
            "status": str(dados.get("situacao") or "NÃO INFORMADO").upper(),
            "razao": dados.get("nome") or "",
            "fantasia": dados.get("fantasia") or "",
        }
    # invertexto (padrão)
    situacao = dados.get("situacao") or {}
    return {
        "status": str(situacao.get("nome") or "NÃO INFORMADO").upper(),
        "razao": dados.get("razao_social") or "",
        "fantasia": dados.get("nome_fantasia") or "",
    }
