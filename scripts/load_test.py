#!/usr/bin/env python3
"""Adjustable async load probe for the LLM gateway.

Example:
    python scripts/load_test.py --url http://127.0.0.1:8000 \
      --api-key demo-product-key --requests 5000 --concurrency 250 \
      --report /tmp/gateway-load-report.json

This is intentionally a probe rather than a benchmark framework: it has a
small dependency surface, reports reproducible end-to-end numbers, and avoids
writing request content or credentials into its JSON report.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import sys
import time
from collections import Counter
from dataclasses import asdict, dataclass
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
class ProbeConfig:
    url: str
    api_key: str
    model: str
    prompt: str
    requests: int
    concurrency: int
    timeout_seconds: float
    priority: str | None
    verify_tls: bool


@dataclass(frozen=True)
class Sample:
    status_code: int | None
    latency_ms: float
    provider_latency_ms: float | None
    provider: str | None
    error: str | None


def _percentile(values: list[float], percentile: float) -> float | None:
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


def _parse_provider_latency(response: httpx.Response) -> float | None:
    raw = response.headers.get("x-provider-latency-ms")
    if raw is None:
        return None
    try:
        value = float(raw)
    except ValueError:
        return None
    return value if value >= 0 else None


async def _one_request(
    client: httpx.AsyncClient, semaphore: asyncio.Semaphore, config: ProbeConfig, index: int
) -> Sample:
    payload: dict[str, Any] = {
        "model": config.model,
        "messages": [{"role": "user", "content": config.prompt}],
        "temperature": 0,
    }
    if config.priority:
        payload["priority"] = config.priority

    headers = {
        "Authorization": f"Bearer {config.api_key}",
        "X-Request-ID": f"load-{index}-{uuid4().hex[:12]}",
    }
    async with semaphore:
        started = time.perf_counter()
        try:
            response = await client.post("/v1/chat/completions", json=payload, headers=headers)
            await response.aread()
        except httpx.HTTPError as error:
            return Sample(
                status_code=None,
                latency_ms=(time.perf_counter() - started) * 1_000,
                provider_latency_ms=None,
                provider=None,
                error=type(error).__name__,
            )

    return Sample(
        status_code=response.status_code,
        latency_ms=(time.perf_counter() - started) * 1_000,
        provider_latency_ms=_parse_provider_latency(response),
        provider=response.headers.get("x-gateway-provider"),
        error=None,
    )


async def _run(config: ProbeConfig, warmup: int) -> list[Sample]:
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
    ) as client:
        semaphore = asyncio.Semaphore(config.concurrency)
        for index in range(warmup):
            await _one_request(client, semaphore, config, -index - 1)

        samples: list[Sample] = []

        async def worker(worker_number: int) -> None:
            for index in range(worker_number, config.requests, config.concurrency):
                samples.append(await _one_request(client, semaphore, config, index))

        await asyncio.gather(*(worker(index) for index in range(config.concurrency)))
        return samples


def _summarize(
    config: ProbeConfig, samples: list[Sample], elapsed_seconds: float
) -> dict[str, Any]:
    latencies = [sample.latency_ms for sample in samples]
    provider_latencies = [
        sample.provider_latency_ms for sample in samples if sample.provider_latency_ms
    ]
    overheads = [
        sample.latency_ms - sample.provider_latency_ms
        for sample in samples
        if sample.provider_latency_ms is not None
    ]
    statuses = Counter(
        str(sample.status_code) if sample.status_code is not None else "transport_error"
        for sample in samples
    )
    providers = Counter(sample.provider for sample in samples if sample.provider)
    errors = Counter(sample.error for sample in samples if sample.error)
    successful = sum(
        1
        for sample in samples
        if sample.status_code is not None and 200 <= sample.status_code < 300
    )

    safe_config = asdict(config)
    safe_config.pop("api_key")
    safe_config.pop("prompt")
    return {
        "config": safe_config,
        "requests_completed": len(samples),
        "successful_requests": successful,
        "success_rate": successful / len(samples) if samples else 0,
        "elapsed_seconds": elapsed_seconds,
        "requests_per_second": len(samples) / elapsed_seconds if elapsed_seconds else 0,
        "status_counts": dict(sorted(statuses.items())),
        "provider_counts": dict(sorted(providers.items())),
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
    }


def _print_summary(summary: dict[str, Any]) -> None:
    latency = summary["latency_ms"]
    overhead = summary["gateway_overhead_ms"]
    print("\nLLM Gateway load probe")
    print(f"  completed:  {summary['requests_completed']}")
    print(f"  successful: {summary['successful_requests']} ({summary['success_rate']:.1%})")
    print(f"  duration:   {summary['elapsed_seconds']:.2f}s")
    print(f"  throughput: {summary['requests_per_second']:.2f} req/s")
    print(f"  statuses:   {summary['status_counts']}")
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
    if summary["transport_errors"]:
        print(f"  errors:     {summary['transport_errors']}")


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Concurrent OpenAI-compatible gateway load probe")
    parser.add_argument("--url", default="http://127.0.0.1:8000", help="Gateway base URL")
    parser.add_argument("--api-key", required=True, help="Team API key (never written to report)")
    parser.add_argument("--model", default="fast", help="Gateway model or model tier")
    parser.add_argument(
        "--prompt",
        default="Return the word gateway.",
        help="Small deterministic request prompt",
    )
    parser.add_argument("--requests", type=int, default=100, help="Total requests to send")
    parser.add_argument("--concurrency", type=int, default=20, help="Maximum in-flight requests")
    parser.add_argument("--warmup", type=int, default=0, help="Unreported warmup requests")
    parser.add_argument(
        "--timeout", type=float, default=30.0, help="Per-request timeout in seconds"
    )
    parser.add_argument(
        "--priority",
        choices=("realtime", "batch"),
        default=None,
        help="Optional gateway priority",
    )
    parser.add_argument("--insecure", action="store_true", help="Disable TLS verification")
    parser.add_argument("--report", type=Path, help="Write a credential-free JSON summary here")
    parser.add_argument(
        "--min-success-rate",
        type=float,
        default=0.0,
        help="Exit non-zero if success rate is lower than this 0..1 threshold",
    )
    args = parser.parse_args()
    if args.requests < 1:
        parser.error("--requests must be at least 1")
    if args.concurrency < 1:
        parser.error("--concurrency must be at least 1")
    if args.warmup < 0:
        parser.error("--warmup cannot be negative")
    if args.timeout <= 0:
        parser.error("--timeout must be positive")
    if not 0 <= args.min_success_rate <= 1:
        parser.error("--min-success-rate must be between 0 and 1")
    return args


def main() -> int:
    args = _arguments()
    config = ProbeConfig(
        url=args.url,
        api_key=args.api_key,
        model=args.model,
        prompt=args.prompt,
        requests=args.requests,
        concurrency=args.concurrency,
        timeout_seconds=args.timeout,
        priority=args.priority,
        verify_tls=not args.insecure,
    )
    started = time.perf_counter()
    try:
        samples = asyncio.run(_run(config, args.warmup))
    except KeyboardInterrupt:
        print("\nLoad probe interrupted.", file=sys.stderr)
        return 130

    summary = _summarize(config, samples, time.perf_counter() - started)
    _print_summary(summary)
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
        print(f"  report:     {args.report}")

    return int(summary["success_rate"] < args.min_success_rate)


if __name__ == "__main__":
    raise SystemExit(main())
