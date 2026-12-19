"""
Endpoint /metrics no formato Prometheus (Fase 3 — Observabilidade).

Protegido por autenticação quando `METRICS_PUBLICA=false` (padrão em produção
é expor apenas na rede interna; aqui o default é exigir a API key, pois
/v1/health continua sendo o probe público de liveness/readiness).
"""
import os

from fastapi import APIRouter, Depends
from fastapi.responses import Response

from src import observabilidade as obs
from src import security

router = APIRouter()

METRICS_PUBLICA = os.getenv("METRICS_PUBLICA", "false").lower() in ("1", "true", "sim")


@router.get(
    "/metrics",
    response_class=Response,
    summary="Métricas Prometheus",
    description=(
        "Exporta métricas no texto plano do Prometheus: latência HTTP por rota, "
        "consultas à API Invertexto (ok/erro/cache), registros de cache e jobs ativos. "
        "`METRICS_PUBLICA=true` remove a exigência de API key."
    ),
    dependencies=[] if METRICS_PUBLICA else [Depends(security.verificar_api_key)],
)
async def metrics():
    corpo, content_type = obs.render_metrics()
    return Response(content=corpo, media_type=content_type)
