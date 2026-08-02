# LLM Gateway

A provider-neutral LLM gateway that enforces team policy, distributed rate
limits and budgets, resilient fallback routing, and production-style
observability. It exposes an OpenAI-compatible chat-completions endpoint while
routing requests across OpenAI, Anthropic, and Ollama adapters.

## Reviewer quick start

```bash
docker compose --env-file infra/demo.env -f infra/compose.yaml up --build
```

The stack starts the gateway, Redis, deterministic mock providers, Prometheus,
Grafana, Tempo, and Alertmanager. A one-shot `demo-setup` service creates or
refreshes two reviewer teams automatically:

| Team | API key | Priority | Limit |
| --- | --- | --- | --- |
| demo-realtime | `demo-realtime-key` | realtime | 6,000 RPM |
| demo-batch | `demo-batch-key` | batch | 2,000 RPM |

Run the complete Phase 5 load scenario after the stack is healthy:

```bash
python scripts/load_test.py \
  --demo-mix \
  --requests 5000 \
  --concurrency 20 \
  --prometheus-url http://127.0.0.1:9090 \
  --verify-dashboard-metrics \
  --report /tmp/llm-gateway-phase5.json
```

Open Grafana at http://localhost:3000 (`admin` / `gateway-demo`) to inspect the
Operations, Business, and Performance dashboards. See [infra/README.md](infra/README.md)
for the live demo and [docs/TESTING.md](docs/TESTING.md) for verification.

## Hosted deployment

[docs/DEPLOY_RENDER.md](docs/DEPLOY_RENDER.md) deploys to Render's free tier
with optional Upstash Redis and Grafana Cloud, defined by
[render.yaml](render.yaml) and [deploy/render/](deploy/render/). No credit card
at any step, and no LLM spend, since every provider adapter routes to the
in-repo mock. The tradeoffs are a single container and a service that sleeps
when idle.

The local Compose stack above remains the highest-fidelity demo: it is the only
environment that runs Alertmanager and the provider fault-injection API.
