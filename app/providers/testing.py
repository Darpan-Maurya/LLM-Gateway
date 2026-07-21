"""Deterministic in-process providers used by fast contract tests only."""

from __future__ import annotations

from collections.abc import AsyncIterator

from app.config import RouteCandidate
from app.providers.base import ProviderAdapter
from app.schemas import ChatCompletionRequest, NormalizedCompletion, Usage


class DeterministicAdapter(ProviderAdapter):
    """No-network adapter that preserves provider boundary semantics in tests."""

    def __init__(self, name: str) -> None:
        self.name = name

    @staticmethod
    def _content(request: ChatCompletionRequest, provider: str) -> str:
        user_text = next(
            (
                message.content
                for message in reversed(request.messages)
                if message.role == "user" and isinstance(message.content, str)
            ),
            "",
        )
        return f"{provider} mock response: {str(user_text)[:120]}"

    async def complete(
        self, request: ChatCompletionRequest, candidate: RouteCandidate
    ) -> NormalizedCompletion:
        content = self._content(request, self.name)
        input_tokens = max(1, sum(len(str(message.content)) for message in request.messages) // 4)
        output_tokens = max(1, len(content) // 4)
        return NormalizedCompletion(
            model=candidate.model,
            provider=self.name,
            content=content,
            usage=Usage(
                prompt_tokens=input_tokens,
                completion_tokens=output_tokens,
                total_tokens=input_tokens + output_tokens,
            ),
        )

    async def stream(
        self, request: ChatCompletionRequest, candidate: RouteCandidate
    ) -> AsyncIterator[str]:
        content = self._content(request, self.name)
        midpoint = max(1, len(content) // 2)
        yield content[:midpoint]
        yield content[midpoint:]

    async def health(self, model: str) -> bool:
        del model
        return True
