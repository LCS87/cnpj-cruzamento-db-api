"""
Rotas de cruzamento em lote: upload, status, listagem e download.

Proteções aplicadas (Fase 1 — Segurança):
- Autenticação via header X-API-Key + rate limiting (security.verificar_api_key)
- Sanitização do nome do arquivo enviado (anti path traversal)
- Limite de tamanho de upload (MAX_UPLOAD_SIZE_MB) com leitura em chunks
- Validação do caminho de download dentro de OUTPUT_FOLDER
"""
import os
import logging
import uuid
from typing import Literal

from fastapi import APIRouter, UploadFile, File, HTTPException, BackgroundTasks, Depends, Request
from fastapi.responses import FileResponse, Response

from src.config import DB_CONFIG, API_CONFIG, SYSTEM_CONFIG, PROCESSING_CONFIG
from src.config import SITUACAO_MAP, MOTIVO_MAP, COLUMN_CONFIG, YAML_CONFIG
from src import security
from cnpj_cruzamento.db import get_db_connection
from cnpj_cruzamento.processor import processar_arquivo
from api.jobs import criar_job, atualizar_job, obter_job, listar_jobs, contar_jobs_do_dia
from api.models import JobResponse, JobStatus
from api.exportacao import gerar_pdf, gerar_xlsx
from api.webhooks import enviar_webhook

router = APIRouter(dependencies=[Depends(security.verificar_api_key)])
logger = logging.getLogger(__name__)


def _config_completa() -> dict:
    return {
        'db_config': DB_CONFIG,
        'api_config': API_CONFIG,
        'system_config': SYSTEM_CONFIG,
        'processing': PROCESSING_CONFIG,
        'situacao_map': SITUACAO_MAP,
        'motivo_map': MOTIVO_MAP,
        'column_config': COLUMN_CONFIG,
        'yaml_config': YAML_CONFIG,
    }


def _finalizar_job(job_id: str, **campos):
    """Atualiza o estado final do job e dispara o webhook (se configurado)."""
    atualizar_job(job_id, **campos)
    job = obter_job(job_id)
    if job is not None:
        enviar_webhook(job)


def _executar_job(job_id: str, caminho_arquivo: str):
    """Executa o processamento em background e atualiza o job."""
    atualizar_job(job_id, status=JobStatus.processing)
    config = _config_completa()

    def _on_progresso(p: dict):
        atualizar_job(
            job_id,
            total=p.get('total'),
            processados=p.get('processados', 0),
            progresso_pct=p.get('progresso_pct', 0.0),
        )

    conn = get_db_connection(config['db_config'])
    if not conn:
        _remover_arquivo(caminho_arquivo)
        _finalizar_job(job_id, status=JobStatus.error, mensagem="Banco de dados indisponível.")
        return

    erro_job = None
    try:
        stats = processar_arquivo(caminho_arquivo, conn, config, callback_progresso=_on_progresso)
    except Exception as e:
        logger.exception(f"Erro inesperado no job {job_id}")
        erro_job = f"Erro inesperado: {e}"
        stats = {}
    finally:
        conn.close()
        # O upload é uma cópia transitória com nome único; o resultado fica em output/.
        _remover_arquivo(caminho_arquivo)

    if erro_job:
        _finalizar_job(job_id, status=JobStatus.error, mensagem=erro_job)
        return

    if 'erro' in stats:
        _finalizar_job(job_id, status=JobStatus.error, mensagem=stats['erro'])
        return

    saida = stats.get('saida')
    _finalizar_job(
        job_id,
        status=JobStatus.done,
        total=stats.get('total'),
        coincide=stats.get('coincide_status'),
        divergente=stats.get('divergente_status'),
        erros=stats.get('erro_consulta'),
        tempo_segundos=stats.get('tempo_segundos'),
        arquivo_saida=os.path.basename(saida) if saida else None,
        download_url=f"/v1/cruzamento/{job_id}/download",
    )


def _remover_arquivo(caminho: str):
    try:
        os.remove(caminho)
    except OSError:
        pass


@router.post("/cruzamento/upload", response_model=JobResponse, status_code=202)
async def upload_arquivo(
    request: Request, background_tasks: BackgroundTasks, file: UploadFile = File(...)
):
    """
    Recebe um arquivo CSV ou XLSX, inicia o cruzamento em background e retorna um job_id.

    O nome do arquivo é sanitizado (sem componentes de caminho) e o tamanho é
    limitado por `MAX_UPLOAD_SIZE_MB` (padrão 25 MB). A quota diária do tenant
    (`TENANT_QUOTAS`) é verificada antes de aceitar o job.
    """
    tenant = security.tenant_da_requisicao(request)
    quota = security.obter_tenant(tenant).quota_jobs_dia
    if quota > 0 and contar_jobs_do_dia(tenant) >= quota:
        raise HTTPException(
            status_code=429,
            detail=f"Quota diária de jobs excedida para o tenant '{tenant}' (limite: {quota}).",
        )

    nome_seguro = security.sanitize_filename(file.filename or "arquivo.csv")
    # Nome único no disco: dois uploads do mesmo arquivo não se sobrescrevem
    # (nem durante o processamento). O nome original fica no job para exibição.
    nome_armazenado = f"{uuid.uuid4().hex[:8]}_{nome_seguro}"

    pasta_entrada = SYSTEM_CONFIG['input_folder']
    os.makedirs(pasta_entrada, exist_ok=True)
    caminho = security.validar_caminho_dentro_da_pasta(
        os.path.join(pasta_entrada, nome_armazenado), pasta_entrada
    )

    # Leitura em chunks com limite rígido de tamanho
    limite_bytes = security.MAX_UPLOAD_SIZE_MB * 1024 * 1024
    recebido = 0
    with open(caminho, 'wb') as f:
        while chunk := await file.read(1024 * 1024):
            recebido += len(chunk)
            if recebido > limite_bytes:
                f.close()
                try:
                    os.remove(caminho)
                except OSError:
                    pass
                raise HTTPException(
                    status_code=413,
                    detail=f"Arquivo excede o limite de {security.MAX_UPLOAD_SIZE_MB} MB.",
                )
            f.write(chunk)

    if recebido == 0:
        os.remove(caminho)
        raise HTTPException(status_code=422, detail="Arquivo vazio.")

    job_id = criar_job(nome_seguro, tenant=tenant)
    # Import tardio: api.tasks importa este módulo (evita ciclo de import).
    from api.tasks import celery_disponivel, executar_job_task

    if celery_disponivel():
        executar_job_task.delay(job_id, caminho)
    else:
        background_tasks.add_task(_executar_job, job_id, caminho)

    logger.info(f"Job {job_id} criado para arquivo: {nome_seguro} ({_formatar_tamanho(recebido)})")
    return obter_job(job_id)


def _formatar_tamanho(n: float) -> str:
    for unidade in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.1f} {unidade}"
        n /= 1024
    return f"{n:.1f} TB"


@router.get("/cruzamento/jobs", response_model=list[JobResponse])
def listar_historico_jobs(request: Request, limite: int = 50):
    """Lista os últimos jobs do tenant (persistidos — sobrevivem a reinicializações)."""
    return listar_jobs(
        limite=min(max(limite, 1), 200),
        tenant=security.tenant_da_requisicao(request),
    )


@router.get("/cruzamento/{job_id}/status", response_model=JobResponse)
def status_job(job_id: str, request: Request):
    """Retorna o status atual de um job de cruzamento do tenant."""
    job = obter_job(job_id)
    if not job or not _job_do_tenant(job, security.tenant_da_requisicao(request)):
        raise HTTPException(status_code=404, detail="Job não encontrado.")
    return job


def _job_do_tenant(job: JobResponse, tenant: str) -> bool:
    return (job.tenant or "default") == tenant


def _obter_job_concluido(job_id: str, tenant: str) -> JobResponse:
    job = obter_job(job_id)
    if not job or not _job_do_tenant(job, tenant):
        raise HTTPException(status_code=404, detail="Job não encontrado.")
    if job.status != JobStatus.done:
        raise HTTPException(status_code=409, detail=f"Job ainda não concluído. Status: {job.status}")
    return job


def _caminho_resultado(job: JobResponse) -> str:
    pasta_saida = SYSTEM_CONFIG['output_folder']
    # Cada job aponta para o seu próprio resultado; o fallback mantém
    # compatibilidade com jobs antigos (sem arquivo_saida persistido).
    nome_saida = job.arquivo_saida or f"{os.path.splitext(job.arquivo or '')[0]}_CRUZAMENTO.csv"
    caminho = security.validar_caminho_dentro_da_pasta(
        os.path.join(pasta_saida, nome_saida), pasta_saida
    )
    if not os.path.exists(caminho):
        raise HTTPException(status_code=404, detail="Arquivo de resultado não encontrado.")
    return caminho


@router.get("/cruzamento/{job_id}/download")
def download_resultado(job_id: str, request: Request):
    """Faz o download do arquivo de resultado quando o job estiver concluído."""
    tenant = security.tenant_da_requisicao(request)
    caminho_saida = _caminho_resultado(_obter_job_concluido(job_id, tenant))
    return FileResponse(
        path=caminho_saida,
        media_type='text/csv',
        filename=os.path.basename(caminho_saida),
    )


@router.get("/cruzamento/{job_id}/export")
def exportar_resultado(job_id: str, request: Request, formato: Literal["xlsx", "pdf"] = "xlsx"):
    """Exporta o resultado do job em XLSX formatado ou PDF resumido."""
    tenant = security.tenant_da_requisicao(request)
    job = _obter_job_concluido(job_id, tenant)
    caminho = _caminho_resultado(job)

    try:
        if formato == "xlsx":
            conteudo = gerar_xlsx(caminho, job)
            media = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        else:
            conteudo = gerar_pdf(caminho, job)
            media = "application/pdf"
    except Exception as e:
        logger.exception(f"Falha ao gerar export {formato} do job {job_id}")
        raise HTTPException(status_code=500, detail="Falha ao gerar o export.") from e

    nome_base = os.path.splitext(job.arquivo or "resultado")[0]
    nome = f"{nome_base}_{job_id[:8]}.{formato}"
    return Response(
        content=conteudo,
        media_type=media,
        headers={"Content-Disposition": f'attachment; filename="{nome}"'},
    )
