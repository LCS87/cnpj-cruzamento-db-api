# ---- Build da SPA React (Vite + TypeScript) ----
FROM node:22-slim AS frontend
WORKDIR /frontend
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci
COPY frontend/ ./
RUN npm run build

# ---- Runtime Python ----
FROM python:3.12-slim

WORKDIR /app

# Instalar dependências do sistema para mysql-connector
RUN apt-get update && apt-get install -y --no-install-recommends \
    default-libmysqlclient-dev gcc \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.lock .
RUN pip install --no-cache-dir -r requirements.lock

COPY . .
# SPA compilada (servida pelo FastAPI em /)
COPY --from=frontend /frontend/dist ./frontend/dist

# Usuário sem privilégios (uid 1000 combina com o usuário típico do host,
# evitando problemas de permissão nos volumes montados em Linux).
RUN useradd --create-home --uid 1000 appuser \
    && mkdir -p input output_cruzamento data \
    && chown -R appuser:appuser /app
USER appuser

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/v1/health', timeout=3)"

CMD ["uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000"]
