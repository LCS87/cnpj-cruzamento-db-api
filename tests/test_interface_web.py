"""Testes da Interface Web servida pelo FastAPI (SPA React ou painel legado)."""
from fastapi.testclient import TestClient

import api.web.ui as web_ui
from api.main import app


def test_raiz_servi_painel_legado_quando_sem_build(monkeypatch, tmp_path):
    monkeypatch.setattr(web_ui, "_DIST", str(tmp_path / "sem-dist"))
    with TestClient(app) as client:
        r = client.get("/")
        assert r.status_code == 200
        assert "text/html" in r.headers["content-type"]
        corpo = r.text
        assert "arrastar" in corpo.lower() or "upload" in corpo.lower()
        assert "X-API-Key" in corpo or "apiKey" in corpo or "api-key" in corpo.lower()


def test_raiz_servi_spa_quando_compilada(monkeypatch, tmp_path):
    dist = tmp_path / "dist"
    (dist / "assets").mkdir(parents=True)
    (dist / "index.html").write_text(
        '<!doctype html><html><body><div id="root"></div>'
        '<script type="module" src="/assets/app.js"></script></body></html>',
        encoding="utf-8",
    )
    monkeypatch.setattr(web_ui, "_DIST", str(dist))
    with TestClient(app) as client:
        r = client.get("/")
        assert r.status_code == 200
        assert 'id="root"' in r.text


def test_docs_disponivel():
    with TestClient(app) as client:
        assert client.get("/docs").status_code == 200


def test_headers_de_seguranca_presentes():
    with TestClient(app) as client:
        r = client.get("/")
        assert r.headers["X-Content-Type-Options"] == "nosniff"
        assert r.headers["X-Frame-Options"] == "DENY"
        assert r.headers["Referrer-Policy"] == "no-referrer"
