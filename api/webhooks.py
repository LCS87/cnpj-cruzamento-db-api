"""
Notificação opcional por webhook quando um job termina (done/error).

Configuração por variáveis de ambiente:
- WEBHOOK_URL      URL que recebe POST JSON (vazio desativa)
- WEBHOOK_SECRET   segredo para assinar o corpo (X-Webhook-Signature)
- WEBHOOK_TIMEOUT  timeout em segundos (padrão 10)

A entrega é best-effort: falha de webhook nunca altera o estado do job.
"""
import hashlib
import hmac
import json
import logging
import os
from datetime import datetime, timezone

import httpx

from api.models import JobResponse

logger = logging.getLogger(__name__)

_EVENTO = "job.finalizado"


def webhook_configurado() -> bool:
    return bool(os.getenv("WEBHOOK_URL", "").strip())


def _payload(job: JobResponse) -> dict:
    return {
        "evento": _EVENTO,
        "job_id": job.job_id,
        "tenant": job.tenant or "default",
        "status": job.status.value,
        "arquivo": job.arquivo,
        "total": job.total,
        "coincide": job.coincide,
        "divergente": job.divergente,
        "erros": job.erros,
        "tempo_segundos": job.tempo_segundos,
        "download_url": job.download_url,
        "mensagem": job.mensagem,
        "enviado_em": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }


def assinar(corpo: bytes, segredo: str) -> str:
    """Assinatura HMAC-SHA256 no formato `sha256=<hex>`."""
    return "sha256=" + hmac.new(segredo.encode("utf-8"), corpo, hashlib.sha256).hexdigest()


def enviar_webhook(job: JobResponse) -> bool:
    """Envia o evento de conclusão; nunca levanta exceção."""
    url = os.getenv("WEBHOOK_URL", "").strip()
    if not url:
        return False
    if not url.lower().startswith(("http://", "https://")):
        logger.warning("WEBHOOK_URL inválida: use http:// ou https://.")
        return False

    corpo = json.dumps(_payload(job), ensure_ascii=False).encode("utf-8")
    headers = {"Content-Type": "application/json", "X-Webhook-Event": _EVENTO}
    segredo = os.getenv("WEBHOOK_SECRET", "")
    if segredo:
        headers["X-Webhook-Signature"] = assinar(corpo, segredo)

    try:
        with httpx.Client(timeout=float(os.getenv("WEBHOOK_TIMEOUT", "10"))) as cliente:
            resposta = cliente.post(url, content=corpo, headers=headers)
        if resposta.is_error:
            logger.warning(
                f"Webhook respondeu HTTP {resposta.status_code} para o job {job.job_id}."
            )
            return False
        return True
    except Exception as e:  # entrega best-effort: nunca quebra o job
        logger.warning(f"Falha ao enviar webhook do job {job.job_id}: {e}")
        return False
