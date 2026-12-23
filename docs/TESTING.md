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
| Readers who leave early | `tests/integration/test_stream_disconnect.py` closes a stream halfway and verifies that the provider is stopped, the budget settled, and the request traced and counted. |
| Lost Redis | `tests/integration/test_state_store.py` verifies the `503` when Redis is required, and the degraded health report when it is not. |
| Private gateways | `tests/integration/test_sandbox.py` verifies that visitors of the demo page cannot affect each other or the public gateway. |
| The rules in the browser | `tests/parity/` plays the same traffic through the gateway and through `site/engine.js`, and compares every answer, wait, retry and circuit change. Needs Node.js. |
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
  --concurrency 4 \
  --require-upstream-timing \
  --min-success-rate 1.0 \
  --prometheus-url http://127.0.0.1:9090 \
  --verify-dashboard-metrics \
  --report /tmp/gateway-load-report.json
```

The probe emits mixed team/model/priority counts, status counts, throughput,
provider latency, and P50/P95/P99 gateway overhead. It fails by default if
gateway-overhead P99 exceeds 10 ms. That target is for a gateway with room to
spare, which is why the profile above keeps `4` requests in flight.

To find the capacity instead, raise `--concurrency` together with
`--max-overhead-p99-ms`. One process handles about 300 requests per second; at
`20` in flight it is at that limit, and requests wait for each other. Measured
with 5,000 requests per run on an Apple M5, all of them answered:

| In flight | Overhead P50 | Overhead P99 | Requests per second |
| --- | --- | --- | --- |
| 1 | 1.3 ms | 4.4 ms | 214 |
| 4, two runs | 4.2 and 4.6 ms | 8.5 and 9.2 ms | 308 and 282 |
| 20, two runs | 19 and 51 ms | 42 and 74 ms | 294 and 287 |

Leave a minute between runs. Two in a row reach the rate limits of the demo
teams, and the probe reports the `429`s as failures.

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
  --concurrency 4 \
  --simulate-openai-outage \
  --expect-fallback \
  --require-upstream-timing

curl --request POST http://127.0.0.1:8001/__control/reset
```

Watch the fallback and circuit-breaker panels in Grafana while the probe runs.
On the machine above, all 5,000 requests were answered: 3,669 of them were meant
for OpenAI and went to Anthropic, with an overhead P99 of 7.8 ms.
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
