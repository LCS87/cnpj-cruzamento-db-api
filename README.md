# cnpj-cruzamento-db-api

Sistema Python para consulta e cruzamento de CNPJs entre banco de dados local (MySQL) e API externa (Invertexto). Disponível como CLI e API REST (FastAPI).

---

## Estrutura do projeto

```
cnpj_cruzamento/      ← pacote principal de processamento
  __init__.py
  db.py               ← conexão e consultas MySQL
  api.py              ← consultas à API Invertexto
  processor.py        ← lógica de cruzamento e comparação
  runner.py           ← orquestração de arquivos
  carga.py            ← carga dos microdados da Receita (Polars)
api/                  ← API REST (FastAPI)
  main.py
  models.py
  jobs.py             ← persistência de jobs em SQLite + métricas
  exportacao.py       ← geração de XLSX/PDF dos resultados
  keygen.py           ← gera novas API keys (formato cnpj_...)
  routes/
    health.py         ← GET /v1/health
    cnpj.py           ← GET /v1/cnpj/{cnpj}
    cruzamento.py     ← POST/GET /v1/cruzamento/...
    metrics.py        ← GET /metrics (Prometheus)
    tasks.py          ← tarefas Celery (worker de jobs)
  web/
    ui.py             ← GET / (serve a SPA ou o painel legado)
    index.html        ← painel legado (fallback sem build)
frontend/             ← SPA React (Vite + TypeScript)
  package.json
  src/                ← componentes, cliente da API e estilos
  dist/               ← build servido pelo FastAPI (gerado, não versionado)
src/
  config.py           ← configurações via .env + config.yaml
  security.py         ← autenticação, rate limiting, sanitização de upload
  utils.py            ← helpers (CNPJ, logging estruturado, formatação)
  observabilidade.py  ← correlation-id, métricas Prometheus, Sentry
database/
  schema.sql          ← estrutura MySQL
input/                ← arquivos CSV/XLSX para processar
output_cruzamento/    ← resultados gerados
config.yaml           ← configurações centralizadas
alembic.ini           ← configuração das migrações
migrations/           ← migrações versionadas do schema (Alembic)
pyproject.toml        ← configuração de ruff e mypy
observability/        ← Prometheus + Grafana provisionados (perfil opcional)
.pre-commit-config.yaml
.github/workflows/ci.yml  ← CI (lint, tipos, testes, build Docker)
.env.example          ← template de variáveis de ambiente
requirements.txt      ← dependências de runtime (faixas)
requirements.lock     ← versões fixadas (build reprodutível)
requirements-dev.txt  ← dependências de desenvolvimento/teste
Dockerfile
docker-compose.yml
run.py                ← entry point CLI
```

---

## Configuração

Copie `.env.example` para `.env` e preencha as variáveis:

```bash
cp .env.example .env
```

```env
DB_HOST=localhost
DB_PORT=3306
DB_DATABASE=cnpj_db
DB_USER=root
DB_PASSWORD=sua_senha

API_TOKEN=seu_token_invertexto
API_BASE_URL=https://api.invertexto.com/v1/cnpj/

INPUT_FOLDER=input
OUTPUT_FOLDER=output_cruzamento
LOG_LEVEL=INFO
```

> O token da API Invertexto é obtido em https://invertexto.com. Se não configurado, as consultas à API são desabilitadas automaticamente.

**Precedência de configuração:** variáveis de ambiente (`.env`) > `config.yaml` > defaults do código.
O `config.yaml` define tabela/colunas, mapeamentos e parâmetros de API/processamento; o `.env` sempre vence
quando a mesma opção existe nos dois (`TIMEOUT_API`, `MAX_RETRIES`, `DELAY_BETWEEN_RETRIES`, pastas etc.).
A lista completa de variáveis está em `.env.example`.

---

## Instalação local

Requer Python 3.10+.

```bash
pip install -r requirements.lock   # versões fixadas (recomendado)
# ou, para aceitar as faixas de versão:
# pip install -r requirements.txt
```

---

## Uso — CLI

Coloque arquivos `.csv`, `.xlsx` ou `.xls` na pasta `input/` e execute:

```bash
python run.py
```

Opções disponíveis:

```bash
python run.py --verbose          # logs em nível DEBUG
python run.py --input-dir dados  # pasta de entrada customizada
python run.py --output-dir saida # pasta de saída customizada
python run.py --help
```

Os resultados são salvos em `output_cruzamento/` com sufixo `_CRUZAMENTO.csv`.

Colunas adicionadas ao arquivo de saída:

| Coluna | Descrição |
|---|---|
| `Status_CNPJ_DB` | Situação cadastral no banco local |
| `Motivo_Detalhado_DB` | Motivo da situação (banco local) |
| `Status_CNPJ_API` | Situação cadastral na API |
| `razao_social_API` | Razão social retornada pela API |
| `nome_fantasia_API` | Nome fantasia retornado pela API |
| `STATUS_CADASTRO_FINAL` | Comparação: COINCIDE / DIVERGENTE / ERRO |
| `RAZAO_SOCIAL_COMPARA` | Comparação da razão social |
| `Erro_Consulta_API` | Mensagem de erro da API (se houver) |

---

## Uso — Interface Web (SPA React)

A raiz (`http://localhost:8000/`) serve a **SPA React** (`frontend/`, Vite + TypeScript)
quando existe um build em `frontend/dist`; sem build, cai no painel legado em HTML puro
(`api/web/index.html`). Funcionalidades da SPA:

- **Login por API key** (guardada apenas no localStorage do navegador)
- **Upload com arrastar e soltar** de CSV/XLSX/XLS, com validação do cabeçalho de CNPJ antes do envio
- **Jobs** com barra de progresso em tempo real (polling a cada 2 s), histórico e download do CSV ou export XLSX/PDF
- **Consulta unitária de CNPJ** com cartão de resultado formatado
- **Dashboard** agregando coincidências, divergências, erros e estatísticas do cache

### Desenvolvendo a SPA

```bash
cd frontend
npm install
npm run dev     # http://localhost:5173 (proxy /v1 para :8000)
npm run build   # gera frontend/dist, servido pelo FastAPI
```

A SPA consome exclusivamente os endpoints REST existentes.

---

## Uso — API REST

### Iniciar o servidor

```bash
uvicorn api.main:app --reload
```

- Painel web: `http://localhost:8000/`
- Documentação interativa: `http://localhost:8000/docs`

### Autenticação (Fase 1 — Segurança)

Todos os endpoints de negócio exigem o header **`X-API-Key`** (apenas `/v1/health` é público).
Gere uma chave forte com:

```bash
python -m api.keygen          # imprime uma chave nova no formato cnpj_xxx
```

Configure via variáveis de ambiente:

| Variável | Padrão | Descrição |
|---|---|---|
| `API_KEYS` | *(vazio)* | Lista separada por vírgula das chaves aceitas — formato `[tenant:]chave` |
| `TENANT_QUOTAS` | *(vazio)* | Cotas por tenant: `tenant=req/min:jobs/dia` (ex.: `acme=600:5000,default=60:100`) |
| `AUTH_REQUIRED` | `true` | Desative apenas em desenvolvimento local |
| `RATE_LIMIT_PER_MIN` | `60` | Requisições/minuto por chave+IP (`0` desativa) |
| `MAX_UPLOAD_SIZE_MB` | `25` | Limite rígido de tamanho de upload |
| `ENVIRONMENT` | `development` | Em `production`, config insegura aborta o startup |

#### Multi-tenant e cotas

- `API_KEYS` aceita o formato `[tenant:]chave`; chaves sem prefixo pertencem ao tenant `default`.
- `TENANT_QUOTAS` define, por tenant, requisições/minuto e jobs/dia:
  `TENANT_QUOTAS=acme=600:5000,default=60:100` (jobs/dia omitido = ilimitado).
- O rate limit é aplicado por tenant+IP; a quota diária de jobs é checada no upload (HTTP 429).
- Jobs são isolados por tenant: listagem, status, download e export só enxergam os próprios jobs.

### Endpoints

| Método | Rota | Auth | Descrição |
|---|---|---|---|
| `GET` | `/` | — | Interface web (painel de cruzamento) |
| `GET` | `/v1/health` | público | Status do sistema (DB + token API + auth) |
| `GET` | `/v1/cnpj/{cnpj}` | 🔑 | Consulta e cruzamento de um CNPJ (valida dígitos verificadores) |
| `POST` | `/v1/cruzamento/upload` | 🔑 | Upload de CSV/XLSX para processamento em background |
| `GET` | `/v1/cruzamento/jobs` | 🔑 | Histórico de jobs (persistido — sobrevive a restart) |
| `GET` | `/v1/cruzamento/{job_id}/status` | 🔑 | Status e progresso do job (`progresso_pct`, `processados`) |
| `GET` | `/v1/cruzamento/{job_id}/download` | 🔑 | Download do resultado CSV quando concluído |
| `GET` | `/v1/cruzamento/{job_id}/export?formato=xlsx\|pdf` | 🔑 | Export do resultado em XLSX formatado ou PDF resumido |
| `GET` | `/v1/cache/stats` | 🔑 | Estatísticas do cache de consultas (registros, hits) |
| `GET` | `/metrics` | 🔑* | Métricas Prometheus (`METRICS_PUBLICA=true` libera scraping interno) |

\* Todas as respostas da API incluem o header `X-Request-ID` (correlation-id),
gerado ou propagado a cada requisição — útil para rastrear incidentes nos logs.

Proteções ativas na Fase 1: sanitização anti *path traversal* no nome do arquivo,
leitura em chunks com limite de tamanho (HTTP 413), validação de extensão
(`.csv/.xlsx/.xls`), rate limiting (HTTP 429 + `Retry-After`), verificação oficial
de dígitos verificadores do CNPJ (módulo 11), redação de segredos em logs e
headers de segurança (`X-Content-Type-Options`, `X-Frame-Options`, `Referrer-Policy`).

Cada upload é gravado com um nome único em `input/` (dois envios do mesmo arquivo
não se sobrescrevem) e o download é resolvido pelo job (`arquivo_saida`), não pelo
nome do arquivo enviado.

### Exemplo — consulta unitária

```bash
curl -H "X-API-Key: $API_KEY" http://localhost:8000/v1/cnpj/00000000000191
```

### Exemplo — upload de arquivo

```bash
# 1. Enviar arquivo
curl -X POST http://localhost:8000/v1/cruzamento/upload \
  -H "X-API-Key: $API_KEY" \
  -F "file=@input/meus_cnpjs.csv"
# Retorna: { "job_id": "abc-123", "status": "pending", ... }

# 2. Verificar status
curl -H "X-API-Key: $API_KEY" http://localhost:8000/v1/cruzamento/abc-123/status

# 3. Baixar resultado
curl -O -H "X-API-Key: $API_KEY" http://localhost:8000/v1/cruzamento/abc-123/download
```

### Exportação de resultados

Além do CSV bruto, um job concluído pode ser exportado:

- `GET /v1/cruzamento/{job_id}/export?formato=xlsx` — planilha com todos os dados,
  filtro automático, painéis congelados, cores por `STATUS_CADASTRO_FINAL` e aba **Resumo**.
- `GET /v1/cruzamento/{job_id}/export?formato=pdf` — relatório resumido com
  identificação do job, contagens por resultado e as primeiras divergências.

```bash
curl -O -H "X-API-Key: $API_KEY" \
  "http://localhost:8000/v1/cruzamento/abc-123/export?formato=xlsx"
```

### Webhooks

Com `WEBHOOK_URL` definido, a API envia um `POST` JSON sempre que um job termina
(`done` ou `error`). A entrega é best-effort: falha de webhook não altera o job.

```json
{
  "evento": "job.finalizado",
  "job_id": "abc-123",
  "status": "done",
  "arquivo": "entrada.csv",
  "total": 120,
  "coincide": 100,
  "divergente": 15,
  "erros": 5,
  "tempo_segundos": 12.5,
  "download_url": "/v1/cruzamento/abc-123/download",
  "mensagem": null,
  "enviado_em": "2026-12-19T20:00:00+00:00"
}
```

Se `WEBHOOK_SECRET` estiver configurado, o corpo é assinado com HMAC-SHA256 no
header `X-Webhook-Signature: sha256=<hex>` (valide antes de confiar no payload).

---

## Testes automatizados

Suíte permanente em `tests/` (**pytest + FastAPI TestClient**), sem necessidade de
MySQL ou acesso à rede — banco e API externa são mockados:

```bash
pip install -r requirements-dev.txt
python -m pytest            # suíte completa
python -m pytest -v tests/test_security.py   # módulo específico
```

| Arquivo | O que cobre |
|---|---|
| `tests/test_security.py` | Validação oficial de CNPJ (módulo 11), sanitização anti path traversal, rate limiter com relógio fake (determinístico), autenticação, redação de segredos em logs, checagem de config insegura |
| `tests/test_jobs_persistencia.py` | Persistência SQLite, recuperação pós-restart (jobs `processing` viram `error`), throttle de gravação de progresso, listagem |
| `tests/test_api_endpoints.py` | Endpoints reais: 401 sem/chave errada, 422 extensão vazia/DV inválido, 413 tamanho, traversal salvo apenas em `input/`, 404/409 em status/download, health público |
| `tests/test_interface_web.py` | Painel servido em `/`, `/docs`, headers de segurança |
| `tests/test_fase2_pipeline.py` | Pipeline assíncrono (httpx MockTransport): cache de API com TTL e isolamento por token, retries tenacity em 5xx/429 (e ausência de retry em 4xx), deduplicação de CNPJs, consulta DB em lote (1 round-trip) |
| `tests/test_observabilidade.py` | Correlation-id (`X-Request-ID` gerado/propagado/único), `/metrics` com 401 sem chave e formato Prometheus válido, normalização de labels anti-cardinalidade, métricas no-op seguras, logs `LOG_FORMAT=json/text` parseáveis com request_id |

### Fase 2 — desempenho no cruzamento em lote

- **Consultas paralelas à API**: o processador agrupa todas as consultas HTTP
  num pipeline `asyncio` com concorrência limitada (`API_CONCURRENCY`, padrão 5)
  usando `httpx.AsyncClient` + `asyncio.Semaphore`.
- **Deduplicação**: um mesmo CNPJ aparece uma única vez por arquivo → 1 chamada.
- **Cache persistente** (`api_cache.db`, SQLite): respostas OK são reaproveitadas
  pelo período de `API_CACHE_TTL_DIAS` (padrão 7; `0` desativa). O token nunca é
  gravado — apenas um hash para invalidar entradas de outra conta. Métricas em
  `GET /v1/cache/stats`.
- **Retries reais**: `max_retries` da configuração agora é aplicado via
  `tenacity` (backoff exponencial + jitter) para falhas de rede/5xx/429; erros
  4xx (token inválido, CNPJ não encontrado) não são repetidos nem cacheados.

### Multi-fontes com fallback (Fase 4)

`API_FONTES` define a ordem de tentativa, ex.: `invertexto,brasilapi,receitaws`
(padrão: apenas `invertexto`):

- **Invertexto** exige `API_TOKEN` (é pulada automaticamente sem token).
- **BrasilAPI** (`https://brasilapi.com.br/api/cnpj/v1/`) e **ReceitaWS**
  (`https://receitaws.com.br/v1/cnpj/`) são públicas, sem token.
- As respostas são normalizadas para os mesmos campos; o cache é isolado por
  fonte e o primeiro resultado OK é usado. Se todas falharem, o erro agrega as
  mensagens de cada fonte.

```env
API_FONTES=invertexto,brasilapi,receitaws
```
- **Batch no MySQL**: a situação cadastral é buscada em queries `IN (...)` por
  blocos de 500 CNPJs (antes: 1 round-trip por linha), com cache por conexão e
  fallback automático para consultas individuais se o lote falhar.

### Fila de jobs (Celery + Redis)

Com `CELERY_BROKER_URL` definido (o `docker-compose.yml` usa `redis://redis:6379/0`),
o upload vira uma tarefa enfileirada e processada por um worker
(`celery -A api.tasks worker`), em vez de `BackgroundTasks`:

- jobs sobrevivem a reinícios da API (o estado fica no SQLite);
- é possível rodar vários workers em paralelo (`--concurrency`);
- `task_acks_late` + `worker_prefetch_multiplier=1` evitam perda/duplicação de jobs longos.

Sem broker configurado, o processamento continua em `BackgroundTasks`
(single-process) — útil em desenvolvimento e testes.

Configuração em `pytest.ini` + `tests/conftest.py` (variáveis de ambiente de teste
isoladas em `.pytest_tmp/`; fixture `cnpjs_validos` gera 200 CNPJs sintéticos com
DVs válidos usando implementação independente do algoritmo).

### Lint, tipagem e CI

- **ruff** (lint) e **mypy** (tipagem) configurados em `pyproject.toml`.
- **pre-commit** (`.pre-commit-config.yaml`): checagem de YAML, whitespace, EOF e `ruff --fix`.
- **GitHub Actions** (`.github/workflows/ci.yml`): `ruff` + `mypy` + `pytest` em Python 3.11/3.12,
  build da imagem Docker e scan de vulnerabilidades com Trivy.
- **Lockfile** (`requirements.lock`): versões exatas das dependências de runtime para builds
  reprodutíveis; o `Dockerfile` e o `requirements-dev.txt` instalam a partir dele.
- **Dependabot** (`.github/dependabot.yml`): atualizações semanais de pip/npm e mensais de
  GitHub Actions/Docker.

```bash
pip install -r requirements-dev.txt
ruff check .
mypy src api cnpj_cruzamento run.py
python -m pytest
pre-commit install   # opcional: roda as checagens antes de cada commit
```

---

## Observabilidade (Fase 3)

### Métricas Prometheus — `GET /metrics`
Protegido por API key por padrão (`METRICS_PUBLICA=true` libera para scraping em
rede interna). Séries expostas:

| Métrica | Tipo | Descrição |
|---|---|---|
| `http_requests_total{method,path,status}` | Counter | Requisições por rota normalizada (ids dinâmicos colapsam em `{id}` — sem explosão de cardinalidade) |
| `http_request_duration_seconds` | Histogram | Latência das requisições (buckets até 60s) |
| `invertexto_consultas_total{resultado}` | Counter | Consultas à API externa: `ok`, `erro`, `cache_hit` |
| `api_cache_registros` | Gauge | Entradas no cache local |
| `cruzamento_jobs_ativos` | Gauge | Jobs em processamento |

Configure o scrape a cada 15s com o Prometheus apontando para `http://<host>:8000/metrics`
e monte dashboards no Grafana (datasource Prometheus).

### Logs estruturados + correlation-id
- `LOG_FORMAT=json` → uma linha JSON por log (timestamp ISO, nível, mensagem,
  `request_id`, exceção serializada) — pronto para Loki/ELK. Padrão `text` inclui
  `[request_id]` legível.
- Toda requisição ganha um `X-Request-ID` (gerado ou propagado do cliente); o mesmo
  ID aparece nos logs e pode ser enviado ao suporte/Sentry para rastrear o incidente
  ponta a ponta.

### Sentry (opcional)
```bash
pip install sentry-sdk
# .env
SENTRY_DSN=https://xxxx@sentry.io/123456
SENTRY_TRACES_SAMPLE_RATE=0.1   # 0 desativa tracing; erros sempre são capturados
```
Cada evento captura o `request_id` correspondente, ligando o erro à requisição exata.

### Prometheus + Grafana (opcional)

O `docker-compose.observability.yml` sobe Prometheus e Grafana já provisionados
(datasource e dashboard "CNPJ Cruzamento API"):

```bash
docker compose -f docker-compose.yml -f docker-compose.observability.yml up --build
```

- Grafana: `http://localhost:3000` (`admin` / `GRAFANA_ADMIN_PASSWORD`)
- Prometheus: `http://localhost:9090`

> Nesse perfil o `/metrics` é liberado sem API key (`METRICS_PUBLICA=true`) para o
> scrape do Prometheus. Use apenas em ambiente confiável.

### Configuração (`.env`)
| Variável | Padrão | Descrição |
|---|---|---|
| `LOG_FORMAT` | `text` | `text` ou `json` (logs estruturados) |
| `METRICS_PUBLICA` | `false` | Se `true`, `/metrics` dispensa API key |
| `SENTRY_DSN` | vazio | Vazio = Sentry desativado |
| `SENTRY_TRACES_SAMPLE_RATE` | `0.0` | Amostragem de traces distribuídos |

---

## Uso — Docker

```bash
# Subir app + banco MySQL
docker compose up --build

# Apenas o banco (para usar CLI local)
docker compose up db
```

O banco MySQL é inicializado automaticamente com o schema de `database/schema.sql`.

A imagem roda com usuário não-root (`appuser`, uid 1000), e o `docker-compose.yml`:
- expõe o MySQL apenas em `127.0.0.1:3306` (nunca na rede externa);
- usa um usuário MySQL não-root para a aplicação (`MYSQL_APP_USER`/`MYSQL_APP_PASSWORD`), com a senha root separada (`MYSQL_ROOT_PASSWORD`);
- persiste `jobs.db` e `api_cache.db` no volume nomeado `app_data` (não se perdem ao recriar o container);
- sobe também `redis` (broker) e `worker` (Celery) para processar os jobs em fila;
- faz build multi-stage da SPA React e a serve em `/` (o painel legado só aparece sem build);
- usa `.dockerignore` para não copiar `.env`, `.git`, `input/`, `output_cruzamento/` e artefatos locais para a imagem.

> Atenção: `docker compose down -v` apaga os volumes do banco e do estado da aplicação. Faça backup antes.

---

## Banco de dados

O schema em `database/schema.sql` cria:

- `empresas` — dados básicos da empresa (CNPJ base, razão social, porte)
- `estabelecimentos` — dados do estabelecimento (CNPJ completo, endereço, situação)
- Tabelas de lookup: `natureza_juridica_descricoes`, `cnae_descricoes`, `municipios`
- View `vw_cnpj_completo` — consulta unificada com descrições decodificadas

Os dados do CNPJ (Receita Federal) podem ser obtidos em: https://dados.gov.br/dados/conjuntos-dados/cadastro-nacional-da-pessoa-juridica---cnpj

### Carga dos microdados da Receita (Polars)

Baixe os arquivos abertos da Receita (`EMPRECSV`, `ESTEECSV`, `MUNICCSV`,
`NATJUCSV`, `CNAECSV`, `QUALSCSV`) e aponte a pasta:

```bash
python -m cnpj_cruzamento.carga dados_receita
# apenas uma tabela / com blocos maiores:
python -m cnpj_cruzamento.carga dados_receita --tipo empresas --lote 100000
# recarregar do zero (TRUNCATE nas tabelas envolvidas):
python -m cnpj_cruzamento.carga dados_receita --truncar
```

- Lê em blocos: o arquivo latin-1 é decodificado e reparseado pelo Polars em
  memória controlada — funciona com arquivos de vários GB.
- A ordem respeita as dependências: tabelas de descrição, `empresas` e por fim
  `estabelecimentos` (FK).
- Requer o schema aplicado no MySQL (`database/schema.sql` ou `alembic upgrade head`).

As conexões MySQL são reaproveitadas via pool (`DB_POOL_SIZE`, padrão 5); `conn.close()`
devolve a conexão ao pool em vez de encerrá-la.

### Migrações (Alembic)

O schema inicial está versionado em `migrations/versions/0001_schema_inicial.py`
(equivalente ao `database/schema.sql`). O `migrations/env.py` monta a URL do banco
a partir do `.env` (`DB_CONFIG`) — não é preciso duplicar credenciais.

```bash
alembic history                 # lista as revisões
alembic upgrade head            # aplica migrações pendentes
alembic revision -m "descricao"  # cria uma nova migração (manual)
```

> Para bancos que já têm o schema aplicado (inclusive o criado pelo Docker via
> `schema.sql`), adote o baseline uma única vez com `alembic stamp head` antes de
> usar `upgrade`.
