"""Shared HTTP adapter mechanics."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from typing import Any

import httpx

from app.providers.base import ProviderError


class HTTPProviderMixin:
    """Own one bounded, keep-alive-enabled client per upstream adapter.

    Creating a TCP client for every request is expensive and exhausts ephemeral
    ports under a real load test. ``httpx.AsyncClient`` is safe to share across
    concurrent tasks, so adapters keep it for their full application lifetime
    and the registry closes it during shutdown.
    """

    name: str
    base_url: str
    timeout_seconds: float
    max_connections: int
    max_keepalive_connections: int

    def _client(self) -> httpx.AsyncClient:
        client = getattr(self, "_shared_http_client", None)
        if client is None or client.is_closed:
            client = httpx.AsyncClient(
                base_url=self.base_url,
                timeout=self.timeout_seconds,
                limits=httpx.Limits(
                    max_connections=self.max_connections,
                    max_keepalive_connections=self.max_keepalive_connections,
                    keepalive_expiry=30.0,
                ),
            )
            self._shared_http_client = client
        return client

    async def close(self) -> None:
        client = getattr(self, "_shared_http_client", None)
        if client is not None and not client.is_closed:
            await client.aclose()

    def _error_from_response(self, response: httpx.Response) -> ProviderError:
        try:
            payload: Any = response.json()
            error_message = payload.get("error", {}).get("message")
            message = error_message or payload.get("message") or response.text
        except (ValueError, AttributeError):
            message = response.text
        retryable = response.status_code == 429 or response.status_code >= 500
        return ProviderError(
            message=f"Upstream returned {response.status_code}: {message[:300]}",
            provider=self.name,
            status_code=response.status_code,
            retryable=retryable,
            error_type="upstream_http_error",
        )

    async def _sse_data(self, response: httpx.Response) -> AsyncIterator[dict[str, Any]]:
        async for line in response.aiter_lines():
            if not line.startswith("data:"):
                continue
            data = line[5:].strip()
            if data == "[DONE]":
                return
            try:
                yield json.loads(data)
            except json.JSONDecodeError:
                continue

    @staticmethod
    def _transport_error(exc: httpx.HTTPError, provider: str) -> ProviderError:
        return ProviderError(
            message=f"Upstream network failure: {type(exc).__name__}",
            provider=provider,
            status_code=503,
            retryable=True,
            error_type="upstream_network_error",
        )
