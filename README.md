# OpsLens

Incident investigation agent. Given an incident, it checks logs, deploys, runbooks and past
postmortems, then answers with cited evidence.

```
incident ──► agent loop ──► tools ──► VictoriaLogs
                │                    └► Postgres (deployments, docs)
                ▼
          run_events ──► SSE ──► UI
```

## Requirements

- Docker
- [uv](https://docs.astral.sh/uv/)
- A tool-calling chat model and a 1024-dim embedding model on an OpenAI-compatible API

## Quick start

```bash
cp .env.example .env    # set LLM_BASE_URL, LLM_API_KEY, CHAT_MODEL, EMBED_MODEL
docker compose up --build -d
open http://localhost:8000
```

Default bearer token is `dev-token` (`API_TOKEN`). `GET /healthz` returns 200 when Postgres,
Redis, VictoriaLogs and object storage answer.

## Endpoints

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/incidents` | create an incident |
| `POST` | `/incidents/{id}/runs` | start an investigation |
| `GET` | `/runs/{id}/events` | SSE stream (`Last-Event-ID` resumes) |
| `POST` | `/runs/{id}/steer` | send an instruction; `interrupt` stops generation |
| `POST` | `/runs/{id}/cancel` | stop the run |
| `GET` | `/incidents/{id}/timeline` | messages and runs for an incident |
| `GET` | `/evidence/{id}` | stored tool result behind a citation |
| `POST` | `/uploads` | presigned log upload |
| `POST` | `/uploads/{key}/complete` | queue an upload for ingest |
| `GET` | `/jobs/{id}` | ingest progress |
| `POST` | `/webhooks/deployments` | record a deploy |

All endpoints except `/healthz` need `Authorization: Bearer <API_TOKEN>`.

## Data

- **Logs:** presigned upload to S3; worker parses gzip/JSON/text, joins stack traces, redacts
  secrets and writes batches to VictoriaLogs.
- **Runbooks/postmortems:** same upload flow with `"kind": "runbook"` (or `postmortem`) and a
  `title`; worker chunks and embeds them.
- **Deploys:** webhook endpoint, deduplicated on `(org, source, external_id)`.

## Agent

- Server runs error counts and recent deploys before the first model call.
- Model calls tools with structured fields; server builds and escapes LogsQL. Logs and uploaded
  documents are treated as untrusted data.
- Tool results are stored as evidence. Answers cite `[ev:<id>]`; citations are validated after
  generation.
- Budget: 8 steps, 14 tool calls, 300 seconds.
- Runs are LangGraph state graphs (`agent/graph.py`) checkpointed to Postgres after each node, so
  active runs resume after an API restart.
- Runbook/postmortem retrieval uses a LangChain `BaseRetriever` (`agent/retriever.py`) over one
  hybrid SQL query: pgvector HNSW + Postgres full-text search fused with RRF.

## Configuration

| Variable | Default | Notes |
|---|---|---|
| `API_TOKEN` | `dev-token` | empty disables auth |
| `DATABASE_URL` | `postgresql+asyncpg://opslens:opslens@localhost:5432/opslens` | |
| `REDIS_URL` | `redis://localhost:6379/0` | |
| `VICTORIALOGS_URL` | `http://localhost:9428` | |
| `S3_ENDPOINT_URL` | `http://localhost:8333` | internal endpoint |
| `S3_PUBLIC_ENDPOINT_URL` | same | reachable from client; used for signing |
| `S3_BUCKET` | `opslens` | created at startup |
| `LLM_PROVIDER` | `openai` | or `ollama` for local |
| `LLM_BASE_URL` | empty | provider base URL |
| `LLM_API_KEY` | empty | bearer token |
| `EMBED_BASE_URL` | `LLM_BASE_URL` | optional separate embeddings endpoint |
| `EMBED_API_KEY` | `LLM_API_KEY` | optional separate embeddings key |
| `CHAT_MODEL` | required | tool-calling chat model |
| `EMBED_MODEL` | required | must return `EMBED_DIM` dimensions |
| `EMBED_DIM` | `1024` | must match `doc_chunks.embedding` |
| `EMBED_DIMENSIONS` | `false` | send `dimensions=EMBED_DIM` to `/embeddings` |
| `CHECKPOINT_POOL_SIZE` | `5` | psycopg pool size for LangGraph checkpoints |

## Tests

```bash
uv run pytest -q
uv run ruff check . && uv run ruff format --check .
```

End-to-end scripts require the stack running:

```bash
uv run python scripts/smoke_ingest.py
uv run python scripts/seed_docs.py
uv run python scripts/smoke_agent.py
uv run python scripts/smoke_knowledge.py
uv run python scripts/eval_agent.py
uv run python scripts/smoke_live.py
```
