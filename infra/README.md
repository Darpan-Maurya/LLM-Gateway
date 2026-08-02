# Local deployment and observability

This directory contains a reviewer-ready, production-shaped local stack:

~~~
client → gateway → Redis (rate limits / budget state)
                  ↘ mock-provider (OpenAI, Anthropic, Ollama emulation)

gateway ──/metrics──→ Prometheus ──→ Alertmanager
gateway ──OTLP──────→ OTel Collector ──→ Tempo ← Grafana
~~~

## Start the demo

From the repository root:

~~~bash
docker compose --env-file infra/demo.env -f infra/compose.yaml up --build
~~~

Useful URLs:

| Service | URL | Demo credentials |
| --- | --- | --- |
| Gateway | http://localhost:8000 | product key: demo-product-key |
| Gateway metrics | http://localhost:8000/metrics | — |
| Mock provider controls | http://localhost:8001/__control | — |
| Prometheus | http://localhost:9090 | — |
| Alertmanager | http://localhost:9093 | — |
| Grafana | http://localhost:3000 | admin / gateway-demo |

The deployment intentionally uses the in-repo mock provider, so no paid
provider credentials are needed for the demo. The gateway uses
config/teams.yaml; its default product and analytics teams demonstrate
different limits, budgets, and routing tiers.

## Demo flow

1. Open the Grafana LLM Gateway / Operations dashboard.
2. Send normal traffic through POST /v1/chat/completions using
   Authorization: Bearer demo-product-key and model tier fast.
3. Open the Business dashboard to show spending, budget utilization, and
   team-level token volume.
4. Use the mock provider control API to induce a provider error or latency;
   refresh the Operations dashboard and show fallback traffic/circuit state.
5. Send a burst with the analytics key to produce rate-limit rejections and
   inspect the Performance dashboard.

The mock-provider service exposes GET /__control to inspect supported demo
controls and POST /__control/reset to return to its deterministic default.

## Phase-5 verification

The `demo-setup` container automatically creates `demo-realtime` (6,000 RPM)
and `demo-batch` (2,000 RPM), so a reviewer can run the mixed 5,000-request
scenario without modifying policy files:

~~~bash
python scripts/load_test.py --demo-mix --requests 5000 --concurrency 20 \
  --require-upstream-timing --min-success-rate 1.0 \
  --prometheus-url http://127.0.0.1:9090 --verify-dashboard-metrics \
  --report /tmp/llm-gateway-phase5.json
~~~

To demonstrate resilience under the same load, add
`--simulate-openai-outage --expect-fallback`; the harness resets the mock
provider even when the run fails.

## Production notes

- infra/compose.yaml is a local integration environment, not an internet edge
  deployment. Put TLS, authentication, secret injection, backups, and
  container image scanning in the production platform layer.
- Alertmanager is safe by default: it groups alerts locally but sends no
  external messages. To route production alerts to Slack, store the incoming
  webhook in a file owned by your secret manager, then run the explicit
  `infra/compose.slack.yml` overlay with `SLACK_WEBHOOK_FILE=/path/to/secret`.
  Slack messages include the event summary, affected team or route scope,
  automatic-fallback status, and a runbook link. Never put the webhook in an
  environment file or commit it.
- Grafana provisioning is immutable by default at startup, while
  allowUiUpdates lets interview-demo annotations or exploration survive.
  Export deliberate dashboard changes back to the JSON files before merging.
- The gateway container is non-root and its only build input is the repository
  root. Set GATEWAY_APP_MODULE only if the ASGI module moves from app.main:app.

See observability-contract.md before changing metric names, labels, tracing
attributes, dashboards, or alert rules.


