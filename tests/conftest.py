"""Shared fixtures for the gateway's in-process contract tests."""

from __future__ import annotations

import importlib
import os
from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest
import pytest_asyncio


PRODUCT_API_KEY = os.getenv("GATEWAY_TEST_PRODUCT_KEY", "demo-product-key")
ADMIN_API_KEY = os.getenv("GATEWAY_TEST_ADMIN_KEY", "demo-admin-key")
# The public API accepts policy tiers; the seeded product team permits `fast`.
TEST_MODEL = os.getenv("GATEWAY_TEST_MODEL", "fast")


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line("markers", "integration: exercises the ASGI gateway end to end")
    config.addinivalue_line(
        "markers", "resilience: exercises fallback and circuit-breaker behavior"
    )


@pytest.fixture
def app(monkeypatch: pytest.MonkeyPatch) -> Any:
    """Create a clean, deterministic gateway instance for every test."""

    monkeypatch.setenv("GATEWAY_ENV", "test")
    monkeypatch.setenv("GATEWAY_DISABLE_BACKGROUND_HEALTHCHECK", "true")

    try:
        module = importlib.import_module("app.main")
    except ModuleNotFoundError as error:
        pytest.fail(
            "Could not import app.main. Implement app.main:create_app(testing=True) "
            "before running integration tests."
        )
        raise error  # pragma: no cover - pytest.fail raises

    create_app = getattr(module, "create_app", None)
    if create_app is None:
        pytest.fail("app.main must export create_app(testing: bool = False).")

    return create_app(testing=True)


@pytest_asyncio.fixture
async def client(app: Any) -> AsyncIterator[httpx.AsyncClient]:
    """HTTP client with lifespan support, without binding a network port."""

    lifespan = app.router.lifespan_context(app)
    async with lifespan:
        transport = httpx.ASGITransport(app=app, raise_app_exceptions=True)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://gateway.test",
            timeout=httpx.Timeout(10.0),
        ) as test_client:
            yield test_client


@pytest.fixture
def product_headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {PRODUCT_API_KEY}"}


@pytest.fixture
def admin_headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {ADMIN_API_KEY}"}


@pytest.fixture
def completion_payload() -> dict[str, Any]:
    return {
        "model": TEST_MODEL,
        "messages": [{"role": "user", "content": "Reply with one concise greeting."}],
        "temperature": 0,
    }


def assert_error_shape(payload: Any, *, code: str | None = None) -> None:
    """Assert the stable error envelope without coupling to prose text."""

    assert isinstance(payload, dict), payload
    error = payload.get("error")
    assert isinstance(error, dict), payload
    assert isinstance(error.get("message"), str) and error["message"], payload
    assert isinstance(error.get("type"), str) and error["type"], payload
    assert isinstance(error.get("code"), str) and error["code"], payload
    if code is not None:
        assert error["code"] == code, payload
