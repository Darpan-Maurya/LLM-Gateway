"""Write the data of the public page that comes straight out of the gateway's code.

python scripts/build_site_data.py          write the files
python scripts/build_site_data.py --check  fail if one of them is out of date

site/policy.json          the policy of the sandboxes, for the engine in the page
site/data/payloads.json   one request as each provider adapter really sends it
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from app.config import GatewayPolicy  # noqa: E402
from app.providers.anthropic import AnthropicAdapter  # noqa: E402
from app.providers.ollama import OllamaAdapter  # noqa: E402
from app.providers.openai import OpenAIAdapter  # noqa: E402
from app.sandbox import POLICY, describe_policy  # noqa: E402
from app.schemas import ChatCompletionRequest  # noqa: E402
from app.services.gateway import GatewayService  # noqa: E402

REQUEST = {
    "model": "fast",
    "messages": [{"role": "user", "content": "Where is my order?"}],
    "temperature": 0.3,
}


def describe_payloads() -> dict[str, Any]:
    policy = GatewayPolicy.model_validate(yaml.safe_load(POLICY.read_text(encoding="utf-8")))
    team = policy.teams[0]
    request = ChatCompletionRequest.model_validate(REQUEST)
    # The method only reads its arguments, so it needs no running service.
    enriched = GatewayService._enrich(GatewayService.__new__(GatewayService), team, request)
    routes = {route.provider: route for route in policy.routes["fast"].candidates}
    openai = OpenAIAdapter("https://api.openai.com", "sk-…", 30)
    anthropic = AnthropicAdapter("https://api.anthropic.com", "sk-ant-…", 30)
    return {
        "request": REQUEST,
        "providers": [
            {
                "provider": "openai",
                "path": "/v1/chat/completions",
                "headers": openai._headers(),
                "body": openai._payload(enriched, routes["openai"], False),
            },
            {
                "provider": "anthropic",
                "path": "/v1/messages",
                "headers": anthropic._headers(),
                "body": anthropic._payload(enriched, routes["anthropic"], False),
            },
            {
                "provider": "ollama",
                "path": "/api/chat",
                "headers": {},
                "body": OllamaAdapter._payload(enriched, routes["ollama"], False),
            },
        ],
    }


FILES = {
    ROOT / "site" / "policy.json": describe_policy,
    ROOT / "site" / "data" / "payloads.json": describe_payloads,
}


def outdated() -> list[str]:
    return [
        str(path.relative_to(ROOT))
        for path, describe in FILES.items()
        if not path.exists() or path.read_text(encoding="utf-8") != render(describe())
    ]


def render(data: dict[str, Any]) -> str:
    return json.dumps(data, indent=1, ensure_ascii=False) + "\n"


if __name__ == "__main__":
    if "--check" in sys.argv:
        if stale := outdated():
            sys.exit(f"{', '.join(stale)} out of date, run: python scripts/build_site_data.py")
    else:
        for path, describe in FILES.items():
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(render(describe()), encoding="utf-8")
            print(f"wrote {path.relative_to(ROOT)}")
