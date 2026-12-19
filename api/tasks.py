"""
Tarefas assíncronas (Celery) para processar jobs de cruzamento.

Ativação opcional: com `CELERY_BROKER_URL` definido (ex.: `redis://redis:6379/0`),
o upload enfileira o job para um worker; sem a variável o processamento continua
em `BackgroundTasks` (modo single-process, útil em desenvolvimento/testes).
"""
import logging
import os

from celery import Celery

from api.jobs import atualizar_job
from api.models import JobStatus
from api.routes.cruzamento import _executar_job

logger = logging.getLogger(__name__)

_BROKER_URL = os.getenv("CELERY_BROKER_URL", "").strip()
_RESULT_BACKEND = os.getenv("CELERY_RESULT_BACKEND", "").strip() or None

celery_app = Celery(
    "cnpj_cruzamento",
    broker=_BROKER_URL or "memory://",
    backend=_RESULT_BACKEND,
)
celery_app.conf.update(
    task_acks_late=True,           # só confirma a tarefa após concluir
    worker_prefetch_multiplier=1,  # não acumula jobs longos no worker
    task_track_started=True,
    broker_connection_retry_on_startup=True,
    task_serializer="json",
    accept_content=["json"],
)


def celery_disponivel() -> bool:
    """True quando um broker foi configurado por variável de ambiente."""
    return bool(_BROKER_URL)


@celery_app.task(name="cnpj_cruzamento.executar_job", bind=True)
def executar_job_task(self, job_id: str, caminho_arquivo: str):
    """Executa um job no worker, garantindo que ele nunca fique preso em processing."""
    try:
        _executar_job(job_id, caminho_arquivo)
    except Exception as e:  # noqa: BLE001 - garante estado final do job
        logger.exception(f"Falha não tratada no job {job_id}")
        atualizar_job(job_id, status=JobStatus.error, mensagem=f"Falha no worker: {e}")
        raise
