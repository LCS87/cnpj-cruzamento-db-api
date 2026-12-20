"""
Interface web: serve a SPA React compilada em frontend/dist.

Em desenvolvimento use o dev server do Vite (`cd frontend && npm run dev`).
Sem build, a raiz retorna uma página com instruções de compilação.
"""
import os

from fastapi import APIRouter
from fastapi.responses import FileResponse, HTMLResponse
from fastapi.staticfiles import StaticFiles

router = APIRouter()

_AQUI = os.path.dirname(__file__)
_DIST = os.path.abspath(os.path.join(_AQUI, "..", "..", "frontend", "dist"))

_FALLBACK = """<!doctype html>
<html lang="pt-BR">
  <head><meta charset="utf-8"><title>CNPJ Cruzamento</title></head>
  <body style="font-family: system-ui; background:#0a1210; color:#e6f2ec; padding:40px">
    <h1>Interface não compilada</h1>
    <p>Compile a SPA com:</p>
    <pre>cd frontend
npm install
npm run build</pre>
    <p>Ou use o dev server: <code>npm run dev</code> (http://localhost:5173).</p>
    <p>A documentação da API está em <a style="color:#35e0a1" href="/docs">/docs</a>.</p>
  </body>
</html>"""


@router.get("/", include_in_schema=False)
def index():
    """Serve a SPA compilada ou uma página com instruções de build."""
    caminho = os.path.join(_DIST, "index.html")
    if os.path.exists(caminho):
        return FileResponse(caminho, media_type="text/html")
    return HTMLResponse(_FALLBACK)


def montar_assets(app):
    """Monta /assets da SPA quando o build existe."""
    pasta = os.path.join(_DIST, "assets")
    if os.path.isdir(pasta):
        app.mount("/assets", StaticFiles(directory=pasta), name="assets")
