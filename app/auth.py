"""Authentication helpers for team and admin API keys."""

from __future__ import annotations

from secrets import compare_digest

from app.config import GatewayPolicy, TeamPolicy
from app.errors import GatewayException


def bearer_token(authorization: str | None) -> str:
    if not authorization:
        raise GatewayException(
            401,
            "Missing bearer API key",
            "authentication_error",
            "invalid_api_key",
            {"WWW-Authenticate": "Bearer"},
        )
    scheme, _, value = authorization.partition(" ")
    if scheme.lower() != "bearer" or not value.strip():
        raise GatewayException(
            401,
            "Authorization must use a Bearer API key",
            "authentication_error",
            "invalid_api_key",
            {"WWW-Authenticate": "Bearer"},
        )
    return value.strip()


def authenticate_team(policy: GatewayPolicy, authorization: str | None) -> TeamPolicy:
    """Return a team using constant-time comparisons for all configured keys."""
    token = bearer_token(authorization)
    match: TeamPolicy | None = None
    for team in policy.teams:
        if compare_digest(team.api_key, token):
            match = team
    if match is None:
        raise GatewayException(
            401,
            "Invalid team API key",
            "authentication_error",
            "invalid_api_key",
            {"WWW-Authenticate": "Bearer"},
        )
    return match


def authenticate_admin(expected_key: str, authorization: str | None) -> None:
    token = bearer_token(authorization)
    if not compare_digest(expected_key, token):
        raise GatewayException(
            403, "Admin access is required", "authorization_error", "admin_forbidden"
        )
