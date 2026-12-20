"""
Regras de comparação entre o resultado do banco local e da API externa.

Centralizadas aqui para que o pipeline em lote (processor) e a consulta
unitária (api/routes/cnpj.py) usem exatamente o mesmo critério.
"""
import re


def comparar_status(status_db: str, status_api: str) -> str:
    """Retorna COINCIDE, ERRO NA CONSULTA ou DIVERGENTE para os dois status."""
    db = (status_db or "").upper()
    api = (status_api or "").upper()
    if db == api:
        return "COINCIDE"
    if "ERRO" in db or "NÃO ENCONTRADO" in db or "ERRO" in api:
        return "ERRO NA CONSULTA"
    return "DIVERGENTE"


def normalizar_texto(valor: str) -> str:
    """Remove pontuação/espaços e caixa para comparar razões sociais."""
    return re.sub(r"\W+", "", (valor or "").lower())


def comparar_razao(razao_arquivo: str, razao_api: str) -> str:
    """Retorna COINCIDE, DIVERGENTE ou N/A para as razões sociais."""
    if not razao_arquivo or not razao_api:
        return "N/A"
    return "COINCIDE" if normalizar_texto(razao_arquivo) == normalizar_texto(razao_api) else "DIVERGENTE"
