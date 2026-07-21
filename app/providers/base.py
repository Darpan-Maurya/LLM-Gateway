"""Provider-independent interface and failure classification."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import AsyncIterator
from dataclasses import dataclass

from app.config import RouteCandidate
from app.schemas import ChatCompletionRequest, NormalizedCompletion


@dataclass
class ProviderError(Exception):
    """A normalized upstream failure safe to expose only as a gateway error."""

    message: str
    provider: str
    status_code: int = 502
    retryable: bool = True
    error_type: str = "provider_error"

    def __str__(self) -> str:
        return f"{self.provider}: {self.message}"


class ProviderAdapter(ABC):
    name: str

    @abstractmethod
    async def complete(
        self, request: ChatCompletionRequest, candidate: RouteCandidate
    ) -> NormalizedCompletion:
        """Return a normalized non-streaming completion."""

    @abstractmethod
    async def stream(
        self, request: ChatCompletionRequest, candidate: RouteCandidate
    ) -> AsyncIterator[str]:
        """Yield normalized text deltas, not provider wire frames."""

    @abstractmethod
    async def health(self, model: str) -> bool:
        """Perform a lightweight, model-specific provider readiness probe."""


class ProviderRegistry:
    def __init__(self, adapters: list[ProviderAdapter]) -> None:
        self._adapters = {adapter.name: adapter for adapter in adapters}

    def get(self, provider: str) -> ProviderAdapter:
        try:
            return self._adapters[provider]
        except KeyError as exc:
            raise ProviderError(
                message="Provider adapter is not configured",
                provider=provider,
                status_code=503,
                retryable=False,
                error_type="provider_not_configured",
            ) from exc

    @property
    def names(self) -> list[str]:
        return list(self._adapters)
