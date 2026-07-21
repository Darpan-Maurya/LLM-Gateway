# Mock upstream providers

This disposable FastAPI service gives the gateway realistic, deterministic
upstreams without needing provider credentials. It exposes native-looking APIs
for OpenAI, Anthropic, and Ollama from one process on port `8001`.

```bash
cd mock_providers
python -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/uvicorn app.main:app --reload --port 8001
```

When run through Docker Compose, use `http://mock-provider:8001` as the base
URL. The individual upstream paths are:

| Provider | Chat endpoint | Streaming wire format |
| --- | --- | --- |
| OpenAI | `POST /v1/chat/completions` | Server-sent events (`data: ...`, `[DONE]`) |
| Anthropic | `POST /v1/messages` | Anthropic server-sent events |
| Ollama | `POST /api/chat` | newline-delimited JSON |

`GET /health` is process liveness, `GET /ready` reports whether at least one
upstream is available, and `GET /health/{openai|anthropic|ollama}` returns a
per-provider health response.

## Normal requests

The service accepts the familiar fields required by each chat API (`model`,
`messages`, and `stream`). It ignores credentials. Successful responses echo a
deterministic message based on the last user message; the exact output can be
set with `response_text`.

```bash
curl -s http://localhost:8001/v1/chat/completions \
  -H 'content-type: application/json' \
  -d '{"model":"gpt-4o-mini","messages":[{"role":"user","content":"hello"}]}'

curl -N http://localhost:8001/v1/messages \
  -H 'content-type: application/json' \
  -d '{"model":"claude-test","max_tokens":32,"stream":true,"messages":[{"role":"user","content":"hello"}]}'
```

## Deterministic fault controls

Controls are intentionally local-only and intended for development, demos, and
integration tests. Inspect state with `GET /__control` and the latest requests
with `GET /__control/requests?provider=openai`.

Patch one provider with either `PUT` or `POST`:

```bash
# Persistent 503 outage
curl -X PUT http://localhost:8001/__control/providers/openai \
  -H 'content-type: application/json' \
  -d '{"available":false}'

# Exactly one transient failure, then automatic recovery
curl -X POST http://localhost:8001/__control/providers/openai \
  -H 'content-type: application/json' \
  -d '{"failure_mode":"http_error","failure_status":503,"failure_count":1}'

# Make Anthropic return a 429 until reset
curl -X POST http://localhost:8001/__control/providers/anthropic \
  -H 'content-type: application/json' \
  -d '{"failure_mode":"rate_limit","failure_count":null}'
```

`POST /__control` is the bulk equivalent. Its recommended body is
`{"provider":"openai","behavior":{...}}`; `settings` is an alias, and
behavior fields can also be placed at the top level. `provider` may be one
provider, a list, or `all`.

Supported behavior fields:

| Field | Meaning |
| --- | --- |
| `available` | `false` gives normal calls an immediate 503 and makes `/health/{provider}` return 503. |
| `latency_ms` | Delay before a response begins. |
| `stream_chunk_delay_ms` / `stream_chunk_size` | Control streaming cadence and chunk boundaries. |
| `failure_mode` | `none`, `http_error`, `rate_limit`, `timeout`, or `disconnect`. |
| `failure_status` | Optional HTTP status override; defaults are 503, 429, and 504 as appropriate. |
| `failure_count` | `null` = persistent fault, positive integer = fail exactly the next N requests, `0` = disabled. |
| `timeout_ms` | Additional sleep before a timeout response. Set it above the gateway client timeout to exercise client-side timeout handling. |
| `response_text` | Exact text to return on successful completions. |

Reset all behaviors and request telemetry with:

```bash
curl -X POST http://localhost:8001/__control/reset
```

For a short live demo, `POST /__control/scenarios/{provider}/{healthy|outage|rate-limit|slow}` applies common states.

## Per-request overrides

The following headers change only the current request, which avoids global
state races in parallel tests:

`X-Mock-Latency-Ms`, `X-Mock-Stream-Chunk-Delay-Ms`,
`X-Mock-Stream-Chunk-Size`, `X-Mock-Timeout-Ms`,
`X-Mock-Failure-Status`, `X-Mock-Failure-Mode`, and `X-Mock-Response-Text`.

Every provider response includes `X-Mock-Provider` and `X-Mock-Request-Id` for
test diagnostics. Safe startup defaults can also be supplied with variables
such as `MOCK_OPENAI_LATENCY_MS`, `MOCK_ANTHROPIC_AVAILABLE`, or
`MOCK_DEFAULT_LATENCY_MS`.
