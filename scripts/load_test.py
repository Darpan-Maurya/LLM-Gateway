#!/usr/bin/env python3
"""Phase-5 load harness for the LLM Gateway.

It sends deterministic mixed-team/model/priority traffic, can inject an OpenAI
outage through the local mock-control API, validates gateway-overhead latency,
and compares the Prometheus data driving Grafana with the requests it sent.

Example (after ``docker compose ... up --build``):
    python scripts/load_test.py --demo-mix --requests 5000 --concurrency 20 \
      --prometheus-url http://127.0.0.1:9090 --verify-dashboard-metrics \
      --report /tmp/llm-gateway-phase5.json
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import sys
import time
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import uuid4

try:
    import httpx
except ImportError as error:  # pragma: no cover - exercised by users without dev dependencies
    raise SystemExit(
        "httpx is required. Install project dependencies before running this script."
    ) from error


@dataclass(frozen=True)
class WorkloadTarget:
    """A bounded traffic class; its API key is never included in reports."""

    name: str
    api_key: str
    models: tuple[str, ...]
    priority: str
    weight: int = 1

    def safe(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "models": list(self.models),
            "priority": self.priority,
            "weight": self.weight,
        }


@dataclass(frozen=True)
class ProbeConfig:
    url: str
    targets: tuple[WorkloadTarget, ...]
    prompt: str
    requests: int
    concurrency: int
    timeout_seconds: float
    verify_tls: bool

    def safe(self) -> dict[str, Any]:
        return {
            "url": self.url,
            "targets": [target.safe() for target in self.targets],
            "requests": self.requests,
            "concurrency": self.concurrency,
            "timeout_seconds": self.timeout_seconds,
            "verify_tls": self.verify_tls,
        }


@dataclass(frozen=True)
class Sample:
    target: str
    requested_model: str
    priority: str
    status_code: int | None
    gateway_error_code: str | None
    latency_ms: float
    provider_latency_ms: float | None
    gateway_overhead_ms: float | None
    provider: str | None
    fallback_used: bool | None
    error: str | None


@dataclass(frozen=True)
class DashboardCheck:
    expected_requests: int
    prometheus_request_delta: float | None
    tolerance: float
    matches: bool | None
    error: str | None = None


def _percentile(values: Sequence[float], percentile: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    position = (len(ordered) - 1) * percentile
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return ordered[lower]
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (position - lower)


def _format_ms(value: float | None) -> str:
    return "n/a" if value is None else f"{value:.2f} ms"


def _parse_nonnegative_float(response: httpx.Response, header: str) -> float | None:
    raw = response.headers.get(header)
    if raw is None:
        return None
    try:
        value = float(raw)
    except ValueError:
        return None
    return value if value >= 0 else None


def _parse_bool(value: Any) -> bool | None:
    if isinstance(value, bool):
        return value
    if isinstance(value, str) and value.lower() in {"true", "false"}:
        return value.lower() == "true"
    return None


def _target_for_index(targets: tuple[WorkloadTarget, ...], index: int) -> WorkloadTarget:
    cycle = [target for target in targets for _ in range(target.weight)]
    return cycle[index % len(cycle)]


def _model_for_index(target: WorkloadTarget, index: int) -> str:
    return target.models[(index // target.weight) % len(target.models)]


async def _one_request(
    client: httpx.AsyncClient,
    semaphore: asyncio.Semaphore,
    config: ProbeConfig,
    index: int,
) -> Sample:
    target = _target_for_index(config.targets, index)
    model = _model_for_index(target, index)
    payload: dict[str, Any] = {
        "model": model,
        "messages": [{"role": "user", "content": config.prompt}],
        "temperature": 0,
        # The team policy is authoritative, but this makes every request's
        # intended traffic class explicit in traces and request logs.
        "priority": target.priority,
    }
    headers = {
        "Authorization": f"Bearer {target.api_key}",
        "X-Request-ID": f"load-{index}-{uuid4().hex[:12]}",
    }
    started = time.perf_counter()
    async with semaphore:
        try:
            response = await client.post("/v1/chat/completions", json=payload, headers=headers)
            await response.aread()
        except httpx.HTTPError as error:
            return Sample(
                target=target.name,
                requested_model=model,
                priority=target.priority,
                status_code=None,
                gateway_error_code=None,
                latency_ms=(time.perf_counter() - started) * 1_000,
                provider_latency_ms=None,
                gateway_overhead_ms=None,
                provider=None,
                fallback_used=None,
                error=type(error).__name__,
            )

    body: dict[str, Any] = {}
    try:
        parsed = response.json()
        if isinstance(parsed, dict):
            body = parsed
    except ValueError:
        pass
    gateway = body.get("gateway") if isinstance(body.get("gateway"), dict) else {}
    error_body = body.get("error") if isinstance(body.get("error"), dict) else {}
    provider = response.headers.get("x-gateway-provider") or gateway.get("provider")
    fallback = _parse_bool(response.headers.get("x-gateway-fallback-used"))
    if fallback is None:
        fallback = _parse_bool(gateway.get("fallback_used"))
    return Sample(
        target=target.name,
        requested_model=model,
        priority=target.priority,
        status_code=response.status_code,
        gateway_error_code=str(error_body.get("code")) if error_body.get("code") else None,
        latency_ms=(time.perf_counter() - started) * 1_000,
        provider_latency_ms=_parse_nonnegative_float(response, "x-provider-latency-ms"),
        gateway_overhead_ms=_parse_nonnegative_float(response, "x-gateway-overhead-ms"),
        provider=str(provider) if provider else None,
        fallback_used=fallback,
        error=None,
    )


async def _run(
    config: ProbeConfig,
    warmup: int,
    transport: httpx.AsyncBaseTransport | None = None,
) -> list[Sample]:
    limits = httpx.Limits(
        max_connections=max(config.concurrency * 2, 10),
        max_keepalive_connections=max(config.concurrency, 5),
    )
    timeout = httpx.Timeout(config.timeout_seconds)
    async with httpx.AsyncClient(
        base_url=config.url.rstrip("/"),
        timeout=timeout,
        limits=limits,
        verify=config.verify_tls,
        transport=transport,
    ) as client:
        semaphore = asyncio.Semaphore(config.concurrency)
        for index in range(warmup):
            await _one_request(client, semaphore, config, -index - 1)

        async def worker(worker_number: int) -> list[Sample]:
            return [
                await _one_request(client, semaphore, config, index)
                for index in range(worker_number, config.requests, config.concurrency)
            ]

        batches = await asyncio.gather(*(worker(index) for index in range(config.concurrency)))
        return [sample for batch in batches for sample in batch]


async def _prometheus_counter(
    url: str, query: str, auth: tuple[str, str] | None = None
) -> float:
    """Query a counter from a local or hosted Prometheus.

    Hosted backends such as Grafana Cloud require basic auth on the query API,
    so the same dashboard-accuracy check works against either deployment.
    """
    async with httpx.AsyncClient(base_url=url.rstrip("/"), timeout=10.0, auth=auth) as client:
        response = await client.get("/api/v1/query", params={"query": query})
        response.raise_for_status()
        payload = response.json()
    if payload.get("status") != "success":
        raise RuntimeError(f"Prometheus query did not succeed: {payload}")
    result = payload.get("data", {}).get("result", [])
    return sum(float(item["value"][1]) for item in result if len(item.get("value", [])) >= 2)


async def _configure_openai_outage(mock_control_url: str) -> None:
    async with httpx.AsyncClient(base_url=mock_control_url.rstrip("/"), timeout=10.0) as client:
        response = await client.post(
            "/__control/providers/openai",
            json={"failure_mode": "http_error", "failure_status": 503, "failure_count": None},
        )
        response.raise_for_status()


async def _reset_mock_providers(mock_control_url: str) -> None:
    async with httpx.AsyncClient(base_url=mock_control_url.rstrip("/"), timeout=10.0) as client:
        response = await client.post("/__control/reset")
        response.raise_for_status()


def _summarize(
    config: ProbeConfig,
    samples: list[Sample],
    elapsed_seconds: float,
    dashboard_check: DashboardCheck | None,
) -> dict[str, Any]:
    latencies = [sample.latency_ms for sample in samples]
    provider_latencies = [
        sample.provider_latency_ms for sample in samples if sample.provider_latency_ms is not None
    ]
    overheads = [
        sample.gateway_overhead_ms for sample in samples if sample.gateway_overhead_ms is not None
    ]
    statuses = Counter(
        str(sample.status_code) if sample.status_code is not None else "transport_error"
        for sample in samples
    )
    providers = Counter(sample.provider for sample in samples if sample.provider)
    errors = Counter(sample.error for sample in samples if sample.error)
    gateway_errors = Counter(
        sample.gateway_error_code for sample in samples if sample.gateway_error_code
    )
    teams = Counter(sample.target for sample in samples)
    models = Counter(sample.requested_model for sample in samples)
    priorities = Counter(sample.priority for sample in samples)
    fallback_count = sum(sample.fallback_used is True for sample in samples)
    successful = sum(
        1
        for sample in samples
        if sample.status_code is not None and 200 <= sample.status_code < 300
    )
    return {
        "config": config.safe(),
        "requests_completed": len(samples),
        "successful_requests": successful,
        "success_rate": successful / len(samples) if samples else 0,
        "elapsed_seconds": elapsed_seconds,
        "requests_per_second": len(samples) / elapsed_seconds if elapsed_seconds else 0,
        "status_counts": dict(sorted(statuses.items())),
        "gateway_error_counts": dict(sorted(gateway_errors.items())),
        "provider_counts": dict(sorted(providers.items())),
        "fallback_requests": fallback_count,
        "team_counts": dict(sorted(teams.items())),
        "model_counts": dict(sorted(models.items())),
        "priority_counts": dict(sorted(priorities.items())),
        "transport_errors": dict(sorted(errors.items())),
        "latency_ms": {
            "min": min(latencies) if latencies else None,
            "p50": _percentile(latencies, 0.50),
            "p95": _percentile(latencies, 0.95),
            "p99": _percentile(latencies, 0.99),
            "max": max(latencies) if latencies else None,
        },
        "provider_latency_ms": {
            "p50": _percentile(provider_latencies, 0.50),
            "p95": _percentile(provider_latencies, 0.95),
            "p99": _percentile(provider_latencies, 0.99),
        },
        "gateway_overhead_ms": {
            "p50": _percentile(overheads, 0.50),
            "p95": _percentile(overheads, 0.95),
            "p99": _percentile(overheads, 0.99),
        },
        "dashboard_accuracy": None
        if dashboard_check is None
        else {
            "expected_requests": dashboard_check.expected_requests,
            "prometheus_request_delta": dashboard_check.prometheus_request_delta,
            "tolerance": dashboard_check.tolerance,
            "matches": dashboard_check.matches,
            "error": dashboard_check.error,
        },
    }


def _print_summary(summary: dict[str, Any]) -> None:
    latency = summary["latency_ms"]
    overhead = summary["gateway_overhead_ms"]
    print("\nLLM Gateway Phase-5 load probe")
    print(f"  completed:  {summary['requests_completed']}")
    print(f"  successful: {summary['successful_requests']} ({summary['success_rate']:.1%})")
    print(f"  duration:   {summary['elapsed_seconds']:.2f}s")
    print(f"  throughput: {summary['requests_per_second']:.2f} req/s")
    print(f"  statuses:   {summary['status_counts']}")
    print(f"  teams:      {summary['team_counts']}")
    print(f"  models:     {summary['model_counts']}")
    print(f"  fallbacks:  {summary['fallback_requests']}")
    print(
        "  latency:    "
        f"p50 {_format_ms(latency['p50'])}, "
        f"p95 {_format_ms(latency['p95'])}, "
        f"p99 {_format_ms(latency['p99'])}"
    )
    print(
        "  overhead:   "
        f"p50 {_format_ms(overhead['p50'])}, "
        f"p95 {_format_ms(overhead['p95'])}, "
        f"p99 {_format_ms(overhead['p99'])}"
    )
    if summary["provider_counts"]:
        print(f"  providers:  {summary['provider_counts']}")
    if summary["dashboard_accuracy"] is not None:
        dashboard = summary["dashboard_accuracy"]
        print(
            "  dashboard:  "
            f"delta {dashboard['prometheus_request_delta']}, matches={dashboard['matches']}"
        )
    if summary["transport_errors"]:
        print(f"  transport errors: {summary['transport_errors']}")


def _demo_targets() -> tuple[WorkloadTarget, WorkloadTarget]:
    return (
        WorkloadTarget(
            name="demo-realtime",
            api_key=os.getenv("DEMO_REALTIME_API_KEY", "demo-realtime-key"),
            models=("fast", "balanced", "premium"),
            priority="realtime",
            weight=4,
        ),
        WorkloadTarget(
            name="demo-batch",
            api_key=os.getenv("DEMO_BATCH_API_KEY", "demo-batch-key"),
            models=("fast", "balanced"),
            priority="batch",
            weight=1,
        ),
    )


def _workload_file(path: Path) -> tuple[WorkloadTarget, ...]:
    try:
        raw = json.loads(path.read_text())
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"Could not read workload file {path}: {exc}") from exc
    entries = raw.get("teams") if isinstance(raw, dict) else raw
    if not isinstance(entries, list) or not entries:
        raise ValueError("workload JSON must be a non-empty list or {'teams': [...]} object")
    targets: list[WorkloadTarget] = []
    for index, entry in enumerate(entries):
        if not isinstance(entry, dict):
            raise ValueError(f"workload entry {index} must be an object")
        name = entry.get("name")
        api_key = entry.get("api_key")
        models = entry.get("models")
        priority = entry.get("priority", "realtime")
        weight = entry.get("weight", 1)
        if (
            not isinstance(name, str)
            or not isinstance(api_key, str)
            or not isinstance(models, list)
            or not all(isinstance(model, str) and model for model in models)
            or priority not in {"realtime", "batch"}
            or not isinstance(weight, int)
            or weight < 1
        ):
            raise ValueError(f"workload entry {index} has invalid name/key/models/priority/weight")
        targets.append(WorkloadTarget(name, api_key, tuple(models), priority, weight))
    return tuple(targets)


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Mixed-team Phase-5 LLM Gateway load probe")
    parser.add_argument("--url", default="http://127.0.0.1:8000", help="Gateway base URL")
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--demo-mix", action="store_true", help="Use demo-realtime and demo-batch")
    source.add_argument(
        "--workload", type=Path, help="JSON team workload; API keys are never reported"
    )
    parser.add_argument("--api-key", help="Single-team mode API key (never written to report)")
    parser.add_argument("--model", default="fast", help="Model/tier used in single-team mode")
    parser.add_argument(
        "--priority",
        choices=("realtime", "batch"),
        default="realtime",
        help="Traffic class declared in single-team mode",
    )
    parser.add_argument(
        "--prompt", default="Return the word gateway.", help="Small deterministic prompt"
    )
    parser.add_argument(
        "--requests", type=int, default=5_000, help="Total requests (Phase 5 target: 5000+)"
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=20,
        help="Maximum in-flight requests (20 is the verified local P99 profile)",
    )
    parser.add_argument("--warmup", type=int, default=0, help="Unreported warmup requests")
    parser.add_argument("--timeout", type=float, default=30.0, help="Per-request timeout")
    parser.add_argument("--insecure", action="store_true", help="Disable TLS verification")
    parser.add_argument("--report", type=Path, help="Write a credential-free JSON summary here")
    parser.add_argument("--min-success-rate", type=float, default=0.0)
    parser.add_argument(
        "--max-overhead-p99-ms",
        type=float,
        default=10.0,
        help="Fail when reported gateway-overhead P99 exceeds this budget",
    )
    parser.add_argument(
        "--require-upstream-timing",
        action="store_true",
        help="Fail when the gateway does not return upstream timing headers",
    )
    parser.add_argument(
        "--min-rate-limited",
        type=int,
        default=None,
        help="Require at least this many 429 responses to prove limiter behavior",
    )
    parser.add_argument(
        "--mock-control-url",
        default="http://127.0.0.1:8001",
        help="Local mock-provider control API",
    )
    parser.add_argument(
        "--simulate-openai-outage",
        action="store_true",
        help="Inject a retryable OpenAI outage and reset it after the run",
    )
    parser.add_argument(
        "--expect-fallback",
        action="store_true",
        help="Fail unless at least one client response records fallback_used=true",
    )
    parser.add_argument(
        "--prometheus-url", help="Prometheus base URL for dashboard accuracy checks"
    )
    parser.add_argument(
        "--prometheus-username",
        default=os.getenv("PROMETHEUS_USERNAME"),
        help="Basic-auth user for hosted Prometheus (Grafana Cloud: the instance ID)",
    )
    parser.add_argument(
        "--prometheus-password",
        default=os.getenv("PROMETHEUS_PASSWORD"),
        help="Basic-auth token for hosted Prometheus (never written to the report)",
    )
    parser.add_argument(
        "--verify-dashboard-metrics",
        action="store_true",
        help="Compare sent request count with sum(gateway_requests_total) in Prometheus",
    )
    parser.add_argument("--metrics-settle-seconds", type=float, default=6.0)
    parser.add_argument("--metrics-tolerance", type=float, default=5.0)
    args = parser.parse_args()
    if not (args.demo_mix or args.workload or args.api_key):
        parser.error("choose --demo-mix, --workload, or --api-key")
    if args.requests < 5_000:
        parser.error("--requests must be at least 5000 for the Phase-5 load test")
    if args.concurrency < 1:
        parser.error("--concurrency must be at least 1")
    if args.warmup < 0:
        parser.error("--warmup cannot be negative")
    if args.timeout <= 0 or args.metrics_settle_seconds < 0:
        parser.error("timeouts and settle seconds must be non-negative (timeout > 0)")
    if args.max_overhead_p99_ms < 0 or args.metrics_tolerance < 0:
        parser.error("latency budget and metrics tolerance cannot be negative")
    if args.min_rate_limited is not None and args.min_rate_limited < 0:
        parser.error("--min-rate-limited cannot be negative")
    if not 0 <= args.min_success_rate <= 1:
        parser.error("--min-success-rate must be between 0 and 1")
    if args.verify_dashboard_metrics and not args.prometheus_url:
        parser.error("--verify-dashboard-metrics requires --prometheus-url")
    if bool(args.prometheus_username) != bool(args.prometheus_password):
        parser.error("--prometheus-username and --prometheus-password must be given together")
    return args


def _targets_from_args(args: argparse.Namespace) -> tuple[WorkloadTarget, ...]:
    if args.demo_mix:
        return _demo_targets()
    if args.workload:
        return _workload_file(args.workload)
    return (
        WorkloadTarget(
            name="single-team",
            api_key=args.api_key,
            models=(args.model,),
            priority=args.priority,
        ),
    )


async def _execute(
    args: argparse.Namespace, config: ProbeConfig
) -> tuple[dict[str, Any], list[str]]:
    prometheus_auth: tuple[str, str] | None = (
        (args.prometheus_username, args.prometheus_password)
        if args.prometheus_username and args.prometheus_password
        else None
    )
    dashboard_before: float | None = None
    if args.verify_dashboard_metrics:
        dashboard_before = await _prometheus_counter(
            args.prometheus_url, "sum(gateway_requests_total)", prometheus_auth
        )

    outage_configured = False
    try:
        if args.simulate_openai_outage:
            await _configure_openai_outage(args.mock_control_url)
            outage_configured = True
        started = time.perf_counter()
        samples = await _run(config, args.warmup)
        elapsed = time.perf_counter() - started
    finally:
        if outage_configured:
            await _reset_mock_providers(args.mock_control_url)

    dashboard_check: DashboardCheck | None = None
    if args.verify_dashboard_metrics:
        await asyncio.sleep(args.metrics_settle_seconds)
        try:
            after = await _prometheus_counter(
                args.prometheus_url, "sum(gateway_requests_total)", prometheus_auth
            )
            expected = sum(sample.status_code is not None for sample in samples) + args.warmup
            delta = after - (dashboard_before or 0.0)
            dashboard_check = DashboardCheck(
                expected_requests=expected,
                prometheus_request_delta=delta,
                tolerance=args.metrics_tolerance,
                matches=abs(delta - expected) <= args.metrics_tolerance,
            )
        except (httpx.HTTPError, RuntimeError, ValueError) as exc:
            dashboard_check = DashboardCheck(
                expected_requests=len(samples) + args.warmup,
                prometheus_request_delta=None,
                tolerance=args.metrics_tolerance,
                matches=False,
                error=str(exc),
            )

    summary = _summarize(config, samples, elapsed, dashboard_check)
    violations: list[str] = []
    overhead_p99 = summary["gateway_overhead_ms"]["p99"]
    if args.require_upstream_timing and overhead_p99 is None:
        violations.append("gateway did not emit upstream timing headers")
    if overhead_p99 is not None and overhead_p99 > args.max_overhead_p99_ms:
        violations.append(
            f"gateway overhead P99 {overhead_p99:.2f}ms exceeds {args.max_overhead_p99_ms:.2f}ms"
        )
    if summary["success_rate"] < args.min_success_rate:
        violations.append(
            f"success rate {summary['success_rate']:.1%} is below {args.min_success_rate:.1%}"
        )
    if args.min_rate_limited is not None:
        actual = int(summary["status_counts"].get("429", 0))
        if actual < args.min_rate_limited:
            violations.append(
                f"expected at least {args.min_rate_limited} rate-limited requests, saw {actual}"
            )
    if (args.expect_fallback or args.simulate_openai_outage) and summary["fallback_requests"] == 0:
        violations.append(
            "expected fallback traffic but no client response reported fallback_used=true"
        )
    if dashboard_check is not None and not dashboard_check.matches:
        violations.append(
            "Prometheus request counter did not match sent traffic "
            f"(expected {dashboard_check.expected_requests}, "
            f"observed {dashboard_check.prometheus_request_delta})"
        )
    return summary, violations


def main() -> int:
    args = _arguments()
    try:
        targets = _targets_from_args(args)
        config = ProbeConfig(
            url=args.url,
            targets=targets,
            prompt=args.prompt,
            requests=args.requests,
            concurrency=args.concurrency,
            timeout_seconds=args.timeout,
            verify_tls=not args.insecure,
        )
        summary, violations = asyncio.run(_execute(args, config))
    except (httpx.HTTPError, RuntimeError, ValueError) as exc:
        print(f"Load probe failed: {exc}", file=sys.stderr)
        return 1

    _print_summary(summary)
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
        print(f"  report:     {args.report}")
    if violations:
        print("\nPhase-5 checks failed:", file=sys.stderr)
        for violation in violations:
            print(f"  - {violation}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
