"""Testes da notificação por webhook (api/webhooks.py)."""
import hashlib
import hmac
import json

import httpx

from api import webhooks
from api.models import JobResponse, JobStatus


def _job() -> JobResponse:
    return JobResponse(
        job_id="abc-123",
        status=JobStatus.done,
        arquivo="entrada.csv",
        total=3,
        coincide=2,
        divergente=1,
        erros=0,
        tempo_segundos=1.2,
        download_url="/v1/cruzamento/abc-123/download",
    )


def test_sem_url_nao_envia(monkeypatch):
    monkeypatch.delenv("WEBHOOK_URL", raising=False)
    assert webhooks.webhook_configurado() is False
    assert webhooks.enviar_webhook(_job()) is False


def test_envia_payload_e_assinatura(monkeypatch):
    recebido = {}

    class FakeClient:
        def __init__(self, *a, **k): pass
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def post(self, url, content=None, headers=None):
            recebido.update(url=url, content=content, headers=headers)
            return httpx.Response(200, request=httpx.Request("POST", url))

    monkeypatch.setenv("WEBHOOK_URL", "https://hooks.exemplo.test/webhook")
    monkeypatch.setenv("WEBHOOK_SECRET", "segredo")
    monkeypatch.setattr(webhooks.httpx, "Client", FakeClient)

    assert webhooks.enviar_webhook(_job()) is True
    payload = json.loads(recebido["content"])
    assert payload["evento"] == "job.finalizado"
    assert payload["job_id"] == "abc-123"
    assert payload["status"] == "done"

    esperado = "sha256=" + hmac.new(
        b"segredo", recebido["content"], hashlib.sha256
    ).hexdigest()
    assert recebido["headers"]["X-Webhook-Signature"] == esperado
    assert recebido["headers"]["X-Webhook-Event"] == "job.finalizado"


def test_falha_de_rede_nao_quebra_o_job(monkeypatch):
    class FakeClient:
        def __init__(self, *a, **k): pass
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def post(self, *a, **k):
            raise httpx.ConnectError("sem rede")

    monkeypatch.setenv("WEBHOOK_URL", "https://hooks.exemplo.test/webhook")
    monkeypatch.setattr(webhooks.httpx, "Client", FakeClient)
    assert webhooks.enviar_webhook(_job()) is False


def test_url_invalida_e_ignorada(monkeypatch):
    monkeypatch.setenv("WEBHOOK_URL", "ftp://exemplo")
    assert webhooks.enviar_webhook(_job()) is False
