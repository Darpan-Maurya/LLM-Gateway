# Gateway test and demo guide

The integration suite treats the gateway as an OpenAI-compatible service. It
uses `app.main:create_app(testing=True)` and the seeded demo credentials from
`config/teams.yaml`:

- product key: `demo-product-key`
- admin key: `demo-admin-key`

Run the complete in-process suite after installing the development
dependencies:

```bash
pytest -q
```

The core tests verify the public contract: authentication, OpenAI-shaped chat
responses, streaming SSE framing, model policy enforcement, health, and
Prometheus metrics. Governance and resilience tests create short-lived teams
through the admin API, so they do not depend on a shared Redis instance or
mutate demo-team limits.

## Phase coverage

| Build phase | Evidence asset |
| --- | --- |
| Unified proxy | `tests/integration/test_public_api.py` verifies auth, normalized responses, policy checks, and SSE. |
| Limits and budgets | `tests/integration/test_governance.py` creates isolated teams and verifies atomic concurrent limiting and budget blocks. |
| Resilience | `tests/integration/test_resilience.py` injects a retryable primary-provider fault; `tests/live/test_resilience.py` proves outage recovery against Compose. |
| Observability | `tests/integration/test_observability.py` checks the Prometheus metric contract and secret-safe output. |
| Load test | `scripts/load_test.py` writes a credential-free report with throughput, percentiles, and optional gateway-overhead data. |

## Contract exercised by the suite

| Concern | Contract |
| --- | --- |
| Health | `GET /healthz` returns `200` and JSON containing `status`. |
| Chat | `POST /v1/chat/completions` requires `Authorization: Bearer <team-key>`, accepts a configured model tier (the demo uses `fast`), and returns OpenAI-compatible completion objects. |
| Streaming | `stream: true` returns `text/event-stream`, one or more `data: {json}` chunks, then `data: [DONE]`. |
| Errors | Errors use `{"error": {"message", "type", "code"}}`; missing or invalid credentials return `401`. |
| Rate limits | Exhaustion returns `429`, error code `rate_limit_exceeded`, and a positive `Retry-After` header. |
| Budgets | An exhausted budget returns `402` with error code `budget_exceeded`; a blocked request must not reach a provider. |
| Admin | `POST /admin/teams` creates a team, `PATCH /admin/teams/{team_id}` changes policy without restart, and `GET /admin/teams/{team_id}/status` exposes current limit and spend state. |
| Metrics | `GET /metrics` exposes Prometheus text including request, latency, token, cost, fallback, and circuit-breaker metrics. |

## Load probe

Start the gateway, then run the adjustable async probe:

```bash
python scripts/load_test.py \
  --url http://127.0.0.1:8000 \
  --api-key demo-product-key \
  --requests 5000 \
  --concurrency 250 \
  --report /tmp/gateway-load-report.json
```

The probe emits status counts, throughput, p50/p95/p99 end-to-end latency, and
gateway overhead when the response provides `X-Provider-Latency-Ms`. Start
with the defaults for a smoke load and increase concurrency gradually for a
local machine or shared environment.

## Live failover demo

With the Compose stack running, the mock provider can simulate a retryable
OpenAI outage without changing gateway code:

```bash
curl --request POST http://127.0.0.1:8001/__control/providers/openai \
  --header 'Content-Type: application/json' \
  --data '{"failure_mode":"http_error","failure_status":503}'

python scripts/load_test.py --api-key demo-product-key --requests 50 --concurrency 10

curl --request POST http://127.0.0.1:8001/__control/reset
```

Watch the fallback and circuit-breaker panels in Grafana while the probe runs.
The reset call is important: it restores deterministic mock-provider behavior
for the next demo or test.

The same scenario is covered by an opt-in live integration test. It never runs
as part of a normal local test command because it changes mock-provider state:

```bash
GATEWAY_RUN_LIVE_RESILIENCE=1 \
GATEWAY_LIVE_URL=http://127.0.0.1:8000 \
GATEWAY_MOCK_CONTROL_URL=http://127.0.0.1:8001 \
pytest -q tests/live/test_resilience.py
```
