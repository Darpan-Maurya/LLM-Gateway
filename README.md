# LLM Gateway

**Live demo: https://llm-gateway-live.vercel.app**

[![A metro map of the gateway. The line to OpenAI is cut off, and requests go to Anthropic instead.](site/preview.png)](https://llm-gateway-live.vercel.app)

A provider-neutral LLM gateway that enforces team policy, distributed rate
limits and budgets, resilient fallback routing, and production-style
observability. It exposes an OpenAI-compatible chat-completions endpoint while
routing requests across OpenAI, Anthropic, and Ollama adapters.

In the demo every request is a train. Take a provider down, exceed a limit or
fill the queue, and watch what the gateway does about it. No model is called and
nothing is spent: the providers are stand-ins that answer after about a second.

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
  --concurrency 4 \
  --prometheus-url http://127.0.0.1:9090 \
  --verify-dashboard-metrics \
  --report /tmp/llm-gateway-phase5.json
```

Open Grafana at http://localhost:3000 (`admin` / `gateway-demo`) to inspect the
Operations, Business, and Performance dashboards. See [infra/README.md](infra/README.md)
for the live demo and [docs/TESTING.md](docs/TESTING.md) for verification.

## How the demo is hosted

| Part | Where | What it does |
| --- | --- | --- |
| [site/](site/) | Vercel | The page. Static files without a build step, so it opens at once. |
| [app/](app/) | Render, free tier | The gateway. It sleeps when nobody visits and needs up to a minute to wake up. |

Until the server is awake, the page runs [the same rules in JavaScript](site/engine.js).
Then it moves to a private gateway that the server makes for that visitor
([app/sandbox.py](app/sandbox.py)), with its own teams, limits, budgets and
providers to switch off. [tests/parity/](tests/parity/) plays the same traffic
through both versions and fails if they ever disagree.

[docs/DEPLOY_RENDER.md](docs/DEPLOY_RENDER.md) explains how to deploy both, with
optional Upstash Redis and Grafana Cloud. No step needs a credit card.

The Compose stack above is still the only environment that runs Alertmanager,
Tempo and the dashboards together.
