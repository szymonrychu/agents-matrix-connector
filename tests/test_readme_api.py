"""The committed OpenAPI documents match the code (design D11, D14)."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

from api_helpers import make_settings
from fastapi.routing import APIRoute

from agents_matrix_connector.api import openapi
from agents_matrix_connector.api.agent import CHAT_PREFIX, create_agent_app

ROOT = Path(__file__).resolve().parent.parent


def _walk(router, prefix: str = ""):
    for route in router.routes:
        if isinstance(route, APIRoute):
            yield prefix + route.path, route.methods
        elif hasattr(route, "original_router"):
            yield from _walk(route.original_router, prefix + route.include_context.prefix)


def agent_app_routes() -> set[str]:
    app = create_agent_app(None, None, make_settings())  # type: ignore[arg-type]
    out = set()
    for path, methods in _walk(app):
        if path.startswith(CHAT_PREFIX):
            out.update(f"{m} {path}" for m in methods - {"HEAD"})
    return out


def test_openapi_committed_matches() -> None:
    committed = (ROOT / "openapi.json").read_text(encoding="utf-8")
    assert committed == openapi.export(), (
        "run: uv run python -m agents_matrix_connector.api.openapi > openapi.json"
    )
    assert committed.endswith("\n")


def test_agent_openapi_committed_matches() -> None:
    committed = (ROOT / "openapi-agent.json").read_text(encoding="utf-8")
    assert committed == openapi.export_agent(), (
        "run: uv run python -m agents_matrix_connector.api.openapi --agent > openapi-agent.json"
    )
    assert committed.endswith("\n")
    paths = json.loads(committed)["paths"]
    documented = {f"{m.upper()} {p}" for p, ops in paths.items() for m in ops}
    assert {d for d in documented if d.split(" ")[1].startswith(CHAT_PREFIX)} == agent_app_routes()
    assert not any(p.startswith(CHAT_PREFIX) for p in json.loads(openapi.export())["paths"])
    for path in (f"{CHAT_PREFIX}/messages", f"{CHAT_PREFIX}/reactions"):
        parameters = {p["name"] for p in paths[path]["post"]["parameters"]}
        assert {"X-Orch-Session", "X-Orch-Slug"} <= parameters
    messages = paths[f"{CHAT_PREFIX}/messages"]["post"]
    assert {"404", "413"} <= set(messages["responses"])
    schemas = json.loads(committed)["components"]["schemas"]
    assert schemas["MessageIn"]["properties"]["files"]["maxItems"] == 4
    assert "files" in schemas["SendStatus"]["properties"]
    assert "agents_may_send_files" in schemas["ChatRoom"]["properties"]
    exported = subprocess.run(
        [sys.executable, "-m", "agents_matrix_connector.api.openapi", "--agent"],
        capture_output=True,
        text=True,
        check=True,
    )
    assert exported.stdout == committed
