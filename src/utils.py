"""
Utilitários para o sistema de cruzamento de CNPJs
"""
import re
import pandas as pd
import logging

# Configurar logging
def setup_logging(log_level='INFO', log_file='cnpj_cruzamento.log'):
    """Configura o sistema de logging.

    Com LOG_FORMAT=json (Fase 3 - observabilidade), cada linha vira um objeto
    JSON com timestamp ISO, logger, nivel, mensagem, correlation-id
    (request_id) e excecao serializada - pronto para Loki/ELK/Sentry.
    Padrao: texto legivel com request_id embutido.
    """
    import json as _json
    import os as _os

    formato_json = _os.getenv("LOG_FORMAT", "text").lower() == "json"

    class RequestIdFilter(logging.Filter):
        def filter(self, record):
            if not hasattr(record, "request_id"):
                try:
                    from src import observabilidade as _obs
                    record.request_id = _obs.REQUEST_ID.get()
                except Exception:
                    record.request_id = "-"
            return True

    class JsonFormatter(logging.Formatter):
        def format(self, record):
            payload = {
                "timestamp": self.formatTime(record, "%Y-%m-%dT%H:%M:%S%z"),
                "logger": record.name,
                "level": record.levelname,
                "message": record.getMessage(),
                "request_id": getattr(record, "request_id", "-"),
            }
            if record.exc_info:
                payload["exception"] = self.formatException(record.exc_info)
            return _json.dumps(payload, ensure_ascii=False, default=str)

    formatter = JsonFormatter() if formato_json else logging.Formatter(
        '%(asctime)s - %(name)s - %(levelname)s - [%(request_id)s] %(message)s'
    )
    filtro = RequestIdFilter()

    handlers = [
        logging.FileHandler(log_file, encoding='utf-8'),
        logging.StreamHandler(),
    ]
    for h in handlers:
        h.setFormatter(formatter)
        h.addFilter(filtro)

    root = logging.getLogger()
    root.setLevel(getattr(logging, log_level))
    for h in list(root.handlers):
        root.removeHandler(h)
    for h in handlers:
        root.addHandler(h)

    return logging.getLogger(__name__)

# Utilitários de CNPJ
def formatar_cnpj(cnpj_valor):
    """Limpa e formata o CNPJ para 14 dígitos."""
    if pd.isna(cnpj_valor):
        return None
    texto = str(cnpj_valor).strip()
    # Valores numéricos vindos de Excel/CSV podem chegar como float ("...81.0")
    if texto.endswith('.0'):
        texto = texto[:-2]
    cnpj_limpo = re.sub(r'\D', '', texto)
    return cnpj_limpo if len(cnpj_limpo) == 14 else None

def validar_cnpj(cnpj):
    """Valida CNPJ de 14 dígitos incluindo os dígitos verificadores (módulo 11)."""
    cnpj_limpo = formatar_cnpj(cnpj)
    if not cnpj_limpo or cnpj_limpo == cnpj_limpo[0] * 14:
        return False

    def _digito_verificador(base):
        peso, soma = 2, 0
        for d in reversed(base):
            soma += int(d) * peso
            peso = 2 if peso == 9 else peso + 1
        resto = soma % 11
        return 0 if resto < 2 else 11 - resto

    dv1 = _digito_verificador(cnpj_limpo[:12])
    dv2 = _digito_verificador(f"{cnpj_limpo[:12]}{dv1}")
    return int(cnpj_limpo[12]) == dv1 and int(cnpj_limpo[13]) == dv2

# Exportar
__all__ = ['setup_logging', 'formatar_cnpj', 'validar_cnpj']
