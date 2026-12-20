"""
Interface web: serve a SPA React (frontend/dist) quando compilada; caso
contrário, mantém o painel legado em HTML puro (api/web/index.html).

A SPA é opcional em desenvolvimento: `npm run build` em frontend/ gera o dist.
"""
import os

from fastapi import APIRouter
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

router = APIRouter()

_AQUI = os.path.dirname(__file__)
_DIST = os.path.abspath(os.path.join(_AQUI, "..", "..", "frontend", "dist"))
_LEGADO = os.path.join(_AQUI, "index.html")


def _index_spa() -> str:
    return os.path.join(_DIST, "index.html")


@router.get("/", include_in_schema=False)
def index():
    """Serve a SPA (se compilada) ou o painel legado."""
    if os.path.exists(_index_spa()):
        return FileResponse(_index_spa(), media_type="text/html")
    if os.path.exists(_LEGADO):
        return FileResponse(_LEGADO, media_type="text/html")
    return {"erro": "Página não encontrada"}


def montar_assets(app):
    """Monta /assets da SPA quando o build existe."""
    pasta = os.path.join(_DIST, "assets")
    if os.path.isdir(pasta):
        app.mount("/assets", StaticFiles(directory=pasta), name="assets")
