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
| Observability | `tests/integration/test_observability.py` verifies labeled metrics for success, streaming, rejections, fallback, health, and circuit transitions; it also asserts the OpenTelemetry span path plus dashboard, alert, and Slack-routing assets. |
| Load test | `scripts/load_test.py` drives 5,000+ mixed-team requests, verifies provider timing and P99 gateway overhead, can inject an OpenAI outage, and writes a credential-free report. |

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
| Metrics | `GET /metrics` exposes Prometheus text including request, latency, token, cost, fallback, health, error, and circuit-transition metrics without secrets or request IDs. |

## Load probe

Start the Compose stack, then run the verified mixed-team profile:

```bash
python scripts/load_test.py \
  --url http://127.0.0.1:8000 \
  --demo-mix \
  --requests 5000 \
  --concurrency 20 \
  --require-upstream-timing \
  --min-success-rate 1.0 \
  --prometheus-url http://127.0.0.1:9090 \
  --verify-dashboard-metrics \
  --report /tmp/gateway-load-report.json
```

The probe emits mixed team/model/priority counts, status counts, throughput,
provider latency, and P50/P95/P99 gateway overhead. It fails by default if
gateway-overhead P99 exceeds 10 ms. The `20`-in-flight profile is the
reproducible local verification profile; increase `--concurrency` separately
when profiling capacity rather than enforcing that latency SLO.

With `--verify-dashboard-metrics`, the probe compares the delta of
`sum(gateway_requests_total)` in Prometheus—the same public request counter
used by the Grafana dashboards—with the traffic it actually sent. The report
contains no API keys.

## Live failover demo

With the Compose stack running, the mock provider can simulate a retryable
OpenAI outage without changing gateway code:

```bash
curl --request POST http://127.0.0.1:8001/__control/providers/openai \
  --header 'Content-Type: application/json' \
  --data '{"failure_mode":"http_error","failure_status":503}'

python scripts/load_test.py \
  --demo-mix \
  --requests 5000 \
  --concurrency 20 \
  --simulate-openai-outage \
  --expect-fallback \
  --require-upstream-timing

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
