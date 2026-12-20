"""Testes das regras de comparação compartilhadas (cnpj_cruzamento/comparacao.py)."""
from cnpj_cruzamento.comparacao import comparar_razao, comparar_status


def test_status_igual_ignora_caixa():
    assert comparar_status("ATIVA", "ativa") == "COINCIDE"
    assert comparar_status("BAIXADA", "ATIVA") == "DIVERGENTE"


def test_status_com_erro_ou_nao_encontrado():
    assert comparar_status("NÃO ENCONTRADO NO DB", "ATIVA") == "ERRO NA CONSULTA"
    assert comparar_status("ATIVA", "ERRO NA API") == "ERRO NA CONSULTA"
    assert comparar_status("ERRO DE CONSULTA DB", "ATIVA") == "ERRO NA CONSULTA"


def test_razao_social_normalizada():
    assert comparar_razao("Empresa A LTDA.", "empresa a ltda") == "COINCIDE"
    assert comparar_razao("Empresa A", "Empresa B") == "DIVERGENTE"
    assert comparar_razao("", "Empresa A") == "N/A"
