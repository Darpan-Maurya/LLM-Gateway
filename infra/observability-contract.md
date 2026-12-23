# Observability contract

The gateway exposes Prometheus metrics at GET /metrics and emits OpenTelemetry
traces over OTLP/HTTP. This document is an API contract between the gateway and
the dashboards/alerts, rather than an implementation detail.

## Metric families

| Metric | Type | Required labels | Meaning |
| --- | --- | --- | --- |
| gateway_requests_total | Counter | team_id, provider, model_requested, model_served, priority, outcome, status_code | Completed gateway requests. outcome is a bounded value such as success, rate_limited, budget_exceeded, provider_error, or client_disconnected. The last one has status_code 499: the reader left while the answer was streaming. |
| gateway_request_duration_seconds | Histogram | provider, model_served | End-to-end gateway request duration, including routing and the provider call. |
| gateway_provider_requests_total | Counter | team_id, provider, model, status | Provider attempts. status must use success or error; retry attempts are counted independently. |
| gateway_provider_request_duration_seconds | Histogram | provider, model | Time spent in each upstream provider attempt. |
| gateway_errors_total | Counter | team_id, provider, model, error_type | Bounded gateway and provider errors, used for error-rate drill-down by team, route, and cause. |
| gateway_tokens_total | Counter | team_id, provider, model, direction | Billed token volume. direction is input or output. |
| gateway_cost_usd_total | Counter | team_id, provider, model | Calculated USD cost after a successful response. |
| gateway_team_budget_limit_usd | Gauge | team_id, period | Active daily or monthly team budget limit. |
| gateway_team_budget_utilization_ratio | Gauge | team_id, period | Spend / applicable budget limit, in the range 0–1. |
| gateway_fallbacks_total | Counter | team_id, from_provider, to_provider, model, reason | Routes that switch provider after a retryable failure or unhealthy circuit. |
| gateway_circuit_breaker_state | Gauge | provider, model | 0=closed, 1=open, 2=half_open. |
| gateway_circuit_breaker_transitions_total | Counter | provider, model, to_state | Durable signal for every circuit state transition. |
| gateway_rate_limit_rejections_total | Counter | team_id, limit_type | Rejections from the distributed limiter; limit_type is requests or tokens. |
| gateway_provider_health_status | Gauge | provider, model | 1=healthy, 0.5=degraded, 0=down, -1=unknown, based on the active health checker. |
| gateway_cache_hits_total / gateway_cache_misses_total | Counter | team_id (optional) | Reserved for a future response-cache integration; the Performance dashboard degrades gracefully while absent. |

Do not label metrics with API keys, request IDs, user IDs, raw prompts, response
content, exception messages, or unbounded model aliases. Those values create
either a secret leak or a high-cardinality outage.

## Trace shape

Every externally visible completion creates a root server span named
`gateway.request`, with child spans for:

1. `gateway.authenticate`
2. `gateway.rate_limit`
3. `gateway.budget_check`
4. `gateway.provider_selection`
5. `gateway.llm_api_call` (one per retry/fallback attempt)
6. `gateway.response_processing`
7. `gateway.response_delivery`

Safe span attributes include gateway.team_id, llm.request.model,
llm.response.model, gen_ai.system, gateway.priority, gateway.fallback_used,
gen_ai.usage.input_tokens, gen_ai.usage.output_tokens, gateway.cost_usd, and
gateway.latency_ms. Attributes are progressively enriched as the gateway learns
the serving model, usage, and actual cost; initial auth and admission spans use
safe sentinel values when those facts are not yet known. Never attach raw
prompts, response content, authorization headers, API keys, or request IDs.

`gateway.queue_wait_ms` is set on a provider call at the moment it leaves the
priority queue. It is 0 for streams, which are not queued.

Two span events explain a detour. Both sit on `gateway.provider_selection`:

- `gateway.fallback` with gateway.fallback.from, gateway.fallback.to, and
  gateway.fallback.reason;
- `gateway.circuit_transition` with the provider, the model, and the new state.

Spans are exported in batches of 64. The OpenTelemetry default of 512 holds the
interpreter long enough to delay about 2% of requests; override it with
OTEL_BSP_MAX_EXPORT_BATCH_SIZE.

The private gateways of the demo page keep their metrics and spans to
themselves. Neither reaches GET /metrics or the OTLP exporter.

The Compose stack sets service.name=llm-gateway,
service.namespace=llm-gateway, and deployment.environment=demo. The OTel
collector batches traces and sends them to Tempo, which is provisioned as a
Grafana datasource.

## Dashboard and alert assumptions

The Operations, Business, and Performance dashboards intentionally query only
the metric families above. Prometheus records 5-minute provider error/P99
series to make alert expressions cheap and easy to audit. Performance P50/P95/
P99 queries retain the provider and served-model dimensions. Alert rules use:

- per-team/provider error ratio > 5% for 5 minutes;
- provider P99 > 3 seconds for 10 minutes;
- team budget utilization >= 80%;
- circuit breaker state == open;
- fallback traffic > 0.5 requests/second for 5 minutes.

The default Compose stack routes alerts only to local Alertmanager for a safe
demo. The optional `infra/compose.slack.yml` overlay mounts a secret webhook
file and routes the same alerts to Slack. Each alert includes what happened,
the affected team or route scope, automatic-fallback status, and a runbook.

Thresholds belong in policy/SLO review, not hidden in dashboard code. Change
them in prometheus/rules/gateway-alerts.yml and explain the rationale in the
pull request.
