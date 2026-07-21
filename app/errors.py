"""Stable, OpenAI-style error envelopes for public and admin APIs."""

from __future__ import annotations

from typing import Any

from fastapi import Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse


class GatewayException(Exception):
    def __init__(
        self,
        status_code: int,
        message: str,
        error_type: str,
        code: str,
        headers: dict[str, str] | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.message = message
        self.error_type = error_type
        self.code = code
        self.headers = headers or {}

    def payload(self) -> dict[str, Any]:
        return {
            "error": {
                "message": self.message,
                "type": self.error_type,
                "code": self.code,
            }
        }


async def gateway_exception_handler(_: Request, exc: GatewayException) -> JSONResponse:
    return JSONResponse(exc.payload(), status_code=exc.status_code, headers=exc.headers)


async def validation_exception_handler(_: Request, exc: RequestValidationError) -> JSONResponse:
    return JSONResponse(
        {
            "error": {
                "message": "Invalid request payload",
                "type": "invalid_request_error",
                "code": "validation_error",
                "details": exc.errors(),
            }
        },
        status_code=422,
    )
