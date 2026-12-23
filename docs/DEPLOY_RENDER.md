# Free deployment: Render

A public deployment with **no credit card at any step**.  Render's free web
service tier, plus optional Upstash and Grafana Cloud free tiers.

> Hugging Face Spaces was the obvious candidate for this, but Docker Spaces moved
> behind a PRO subscription in July 2026 (`Hosting Gradio and Docker Spaces on
> free cpu-basic requires a PRO subscription`).  Only Static Spaces remain free,
> which cannot host an ASGI service.

For the highest-fidelity demo, keep using the local Compose stack in
[../infra/README.md](../infra/README.md); it is the only environment that runs
Alertmanager and the provider fault-injection API.

Visitors do not come here first.  They open the page on Vercel, which works
while this service is still asleep; see [step 6](#6-the-page-on-vercel).

| Compose service | Free replacement |
| --- | --- |
| `gateway` | Render web service, public on `$PORT` |
| `mock-provider` | same container, bound to `127.0.0.1:9001` |
| `redis` | Upstash Redis free tier *(optional)* |
| `prometheus`, `otel-collector`, `tempo`, `grafana` | Grafana Cloud free tier, fed by Alloy in the same container *(optional)* |
| `alertmanager`, `redis-exporter` | no counterpart; keep those demos local |

~~~
browser → Vercel, the page
   └────→ Render → gateway ──→ 127.0.0.1:9001  mock provider
                       ├── a private gateway per visitor, /sandbox/…
                       │
                       ├── rediss:// ──────→ Upstash
                       └── OTLP/HTTP ──────→ Grafana Cloud Tempo

alloy ──scrape 127.0.0.1:$PORT/metrics──→ remote_write ──→ Grafana Cloud
~~~

A free service runs one container, so the processes are colocated and started by
[entrypoint.sh](../deploy/render/entrypoint.sh).  Only the gateway binds a public
port.  The mock provider's `/__control` fault-injection API and Alloy's UI stay
on loopback, unreachable from the internet — the same isolation the Fly
deployment gets from a private network.

## What the free tier gives you

- 512 MB RAM, 0.1 CPU, 750 instance hours per month per workspace
- **Sleeps after 15 minutes of inactivity**, with a 30–60 second cold start
- Ephemeral filesystem, no persistent disk, no shell access
- Deploys from GitHub, redeploying automatically on push

Because all provider adapters point at the in-repo mock, there is no
per-request cost regardless of traffic.

Steps 3 and 4 are optional.  Skipping both still yields a working public
gateway; you lose distributed rate limiting and the dashboards.

## 0. Push the repository first — required

Render builds from GitHub, so anything missing there is missing from the build.
Right now [README.md](../README.md) and `scripts/setup_demo.py` are untracked,
and [deploy/render/Dockerfile](../deploy/render/Dockerfile) runs
`COPY pyproject.toml README.md ./` because `pyproject.toml` declares
`readme = "README.md"`.

**The Docker build fails outright until `README.md` is committed and pushed.**

~~~bash
git add -A
git commit -m 'Add deployment configuration and reviewer docs'
git push origin main
~~~

## 1. Create the service

Sign up at [render.com](https://render.com) with GitHub — no card — and grant
access to the `LLM-Gateway` repository.

Then go to **New → Blueprint Instance**, pick the repository, and Render reads
[render.yaml](../render.yaml).  It provisions one free web service, generates a
random `GATEWAY_ADMIN_API_KEY`, and builds the Docker image.

The first build takes several minutes.  Watch it in the **Logs** tab; on success
the startup lines are:

~~~
==> mock provider on 127.0.0.1:9001
==> waiting for the mock provider
    mock provider ready
==> GRAFANA_CLOUD_PROM_URL unset; metrics stay local on /metrics
==> gateway on 0.0.0.0:10000
~~~

✅ Check it:

~~~bash
curl -s https://llm-gateway.onrender.com/healthz
~~~

Expect `{"status": "healthy", ...}` listing three configured providers.  Your
real hostname is shown at the top of the service page; Render appends a suffix
if the name is taken.

Then confirm a completion flows through the mock:

~~~bash
curl -s https://llm-gateway.onrender.com/v1/chat/completions \
  -H 'Authorization: Bearer demo-product-key' \
  -H 'Content-Type: application/json' \
  -d '{"model":"fast","messages":[{"role":"user","content":"hello"}]}'
~~~

From here, `git push` redeploys.  That is the whole loop.

## 2. Secure the admin API

Copy the generated `GATEWAY_ADMIN_API_KEY` from **Environment** in the
dashboard.  You need it for step 5, and the `/admin/*` routes create teams and
change budgets, so treat it as a real secret.

## 3. Distributed rate limits with Upstash (optional)

Without Redis the gateway falls back to per-process counters — honest for a
single-container demo, but it does not exercise the atomic limiter.

Create a free database at [upstash.com](https://upstash.com) — no card — and
copy the **TLS** connection string, which starts with `rediss://`.
`redis.asyncio.from_url` handles TLS natively, so no code change is needed.

Add it under **Environment**:

| Key | Value |
| --- | --- |
| `GATEWAY_REDIS_URL` | `rediss://default:<token>@<host>.upstash.io:6379` |

**Upstash deletes free databases that nobody uses.**  That is why
[render.yaml](../render.yaml) sets `GATEWAY_REDIS_REQUIRED` to `false`: when the
database is gone, the gateway goes on with per-process counters
([app/limits.py](../app/limits.py)), and `/healthz` reports
`"status": "degraded"` and `"state_store": "memory_fallback"`.

Set it to `true` where several gateways share the counters and serving without
them would be wrong.  A lost Redis then answers every chat request with a `503`
and the code `state_store_unavailable`.  The value in `render.yaml` wins over
one that was set by hand in the dashboard.

The free tier allows 500k commands per month, and each gateway request costs a
handful, so a 5,000-request load run is roughly 20k.

## 4. Dashboards with Grafana Cloud (optional)

This is what makes the deployment worth showing — without it there are no
dashboards, only a JSON API.

Note the memory budget first: Alloy costs roughly 150 MB of the 512 MB
instance.  It fits alongside the gateway and mock provider, but if the service
starts getting OOM-killed, this is the first thing to remove.

Sign up at [grafana.com](https://grafana.com/products/cloud/) (no card) and
collect, from your stack:

- **Prometheus** → *Send Metrics*: the remote-write URL ending `/api/prom/push`,
  and the numeric metrics instance ID
- **OpenTelemetry** → *Configure*: the OTLP endpoint, and its instance ID, which
  is **a different number** from the Prometheus one
- **Access Policies**: one policy with scopes `metrics:write`, `metrics:read`,
  `traces:write`, and a token generated from it

Build the OTLP auth header.  Note the `%20` — the OpenTelemetry spec requires
URL-encoded header values, and a literal space makes the exporter reject the
whole header and export traces **unauthenticated**, which fails silently:

~~~bash
printf 'Authorization=Basic%%20%s\n' \
  "$(printf '%s' '<OTLP instance ID>:<token>' | base64 | tr -d '\n')"
~~~

Base64's `=`, `+`, and `/` are all valid unencoded; the space is the only
character that needs escaping.

Add all five under **Environment**:

| Key | Value |
| --- | --- |
| `GRAFANA_CLOUD_PROM_URL` | `https://prometheus-prod-NN-prod-<region>.grafana.net/api/prom/push` |
| `GRAFANA_CLOUD_PROM_USER` | numeric metrics instance ID |
| `GRAFANA_CLOUD_PROM_PASSWORD` | the access policy token |
| `GATEWAY_OTLP_ENDPOINT` | `https://otlp-gateway-prod-<region>.grafana.net/otlp/v1/traces` |
| `OTEL_EXPORTER_OTLP_HEADERS` | the full `Authorization=Basic%20...` string from above |

Two details that are easy to get wrong:

- The OTLP endpoint must include the `/v1/traces` suffix.  `configure_tracing`
  in [app/telemetry.py](../app/telemetry.py) passes it straight to
  `OTLPSpanExporter` as the full traces URL.
- Headers travel via `OTEL_EXPORTER_OTLP_HEADERS` rather than code.  The
  exporter falls back to that environment variable when given no headers
  argument, which is why Grafana Cloud auth needs no application change.

Saving environment changes redeploys the service.  Alloy starts only when
`GRAFANA_CLOUD_PROM_URL` is present; the startup logs say which branch it took.

Then import the dashboards.  Get the real datasource UID rather than guessing it:
open *Connections → Data sources*, click your Prometheus datasource, and read the
last path segment of the browser URL.

~~~
https://<stack>.grafana.net/connections/datasources/edit/grafanacloud-prom
                                                         ^^^^^^^^^^^^^^^^ the UID
~~~

On Grafana Cloud this is usually just `grafanacloud-prom` (and
`grafanacloud-traces` for Tempo) — it does **not** include the stack name.  A
wrong UID is silent: every panel renders "No data" while Explore shows the
metrics fine.

~~~bash
python scripts/grafana_cloud_dashboards.py \
  --prometheus-uid grafanacloud-prom \
  --tempo-uid grafanacloud-traces
~~~

Import the three files written to `build/grafana-cloud/` at *Dashboards → New →
Import*.  Panel queries and dashboard UIDs are untouched, so these match the
local Compose dashboards exactly.

✅ Query `gateway_requests_total` in Grafana Cloud Explore after sending a
request.  Allow up to a minute for the first scrape and ingestion.

## 5. Load test

~~~bash
export GATEWAY_ADMIN_API_KEY='<from step 2>'
export DEMO_REALTIME_API_KEY="$(openssl rand -hex 24)"
export DEMO_BATCH_API_KEY="$(openssl rand -hex 24)"

python scripts/setup_demo.py --url https://llm-gateway.onrender.com

python scripts/load_test.py --demo-mix --requests 5000 --concurrency 20 \
  --url https://llm-gateway.onrender.com \
  --report /tmp/llm-gateway-render.json
~~~

Expect latency far above the loopback figures in [TESTING.md](TESTING.md), and
do not pair `--min-success-rate 1.0` with `--require-upstream-timing`.  0.1 CPU
across the public internet is a different machine than your laptop; consider
dropping `--concurrency` to 5.

Add dashboard verification only if you completed step 4:

~~~bash
export PROMETHEUS_USERNAME='<metrics instance ID>'
export PROMETHEUS_PASSWORD='<grafana cloud token>'

python scripts/load_test.py --demo-mix --requests 5000 --concurrency 20 \
  --url https://llm-gateway.onrender.com \
  --prometheus-url 'https://prometheus-prod-NN-prod-<region>.grafana.net/api/prom' \
  --verify-dashboard-metrics --metrics-settle-seconds 45
~~~

The query URL ends `/api/prom` — not `/push`.

> **Teams created through the admin API do not survive a restart.**  `PolicyStore`
> persists them by rewriting `config/teams.yaml` inside the container, and free
> services have an ephemeral filesystem that resets on every redeploy and
> spin-down.  Re-run `setup_demo.py` afterwards; it is idempotent.

## 6. The page on Vercel

[site/](../site/) is static: HTML, CSS and JavaScript modules, without a build
step.  Sign up at [vercel.com](https://vercel.com) with GitHub — no card — import
the repository, and set **Root Directory** to `site`.  Every push to `main` then
updates the page, just as it updates the service on Render.

**Do not skip the root directory.**  Without it Vercel publishes the top folder of
the repository, where there is no page, and every address answers `404`.
`npx vercel --prod` inside `site/` ends there too: it works the first time, but it
also connects the repository, and the next push replaces the page.

The page and the server have to know each other's address.  With your own
hostnames, change them in four places:

| Where | What |
| --- | --- |
| [site/live.js](../site/live.js) | the address of the Render service |
| [site/vercel.json](../site/vercel.json) | the same address, in `connect-src` |
| [site/index.html](../site/index.html) | both, in the examples and the link preview |
| [deploy/render/Dockerfile](../deploy/render/Dockerfile) | `GATEWAY_SITE_URL`, the address of the page |

The image switches on what the page needs:

| Setting | Effect |
| --- | --- |
| `GATEWAY_SANDBOX_ENABLED=true` | `POST /sandbox` creates a private gateway for a visitor |
| `GATEWAY_CORS_ORIGINS=*` | other sites may call the API; it uses keys and no cookies |
| `GATEWAY_SITE_URL` | opening `/` on Render leads to the page |

At most 24 private gateways exist at a time, each for up to 2,000 requests, and
one is removed after ten minutes without use.  They share nothing with the
public gateway: they use their own policy
([config/sandbox.yaml](../config/sandbox.yaml)), count in memory, and stay out of
`/metrics` and the exported traces.

After changing a policy or a provider adapter, update what the page knows about
them:

~~~bash
python scripts/build_site_data.py
pytest -q tests/parity
~~~

To try the page against a gateway on your own machine, serve `site/` locally and
open it with `?api=http://localhost:8000`.  Browsers open only six connections
at a time over plain HTTP, so "Overspend the budget" refuses fewer calls there
than on Render, which speaks HTTP/2.

## Security

Public: the gateway's routes only.  Private: the mock provider, its
`/__control` fault-injection API, Alloy, and its UI — all bound to loopback
inside the container.

Before sharing the link:

- The `product` and `analytics` keys in [config/teams.yaml](../config/teams.yaml)
  are **public** — they are committed to this repository.  Anyone can spend their
  quota.  That is survivable because upstream is mocked and both teams are rate-
  and budget-limited, but rotate them with `PATCH /admin/teams/{team_id}` for a
  clean demo.
- `/metrics` is unauthenticated and, unlike the Fly deployment, is reachable on
  the public port here.  It exposes team IDs, token volume, and spend — no
  prompts or keys.  Acceptable for a demo; be aware it is visible.

## Known gaps

- **Fault injection with dashboards.**  Visitors can take providers down in
  their private gateway.  `/__control`, which does the same for the public
  gateway, is not reachable, so an outage that shows up in Grafana still needs
  the local Compose stack.
- **Alerting.**  The rules in `prometheus/rules/` and the routing in
  `prometheus/alertmanager.yml` are not translated; recreate them as Grafana
  Cloud alert rules or keep alerting demos local.
- **Cold starts.**  A sleeping service takes 30–60 seconds on the first request.
  Link to the page on Vercel instead: it opens at once and wakes the service up.
- **750 hours/month.**  One always-on free service uses about 730, so a second
  free service in the same workspace would exhaust the allowance and suspend
  both.
