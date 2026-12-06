"""Transport failure semantics without contacting Main or an actual provider."""
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from nekopower.host import platform_core_client as bridge

pytestmark = [pytest.mark.unit, pytest.mark.asyncio]


def inputs():
    return dict(character="cat", platform="qq_official", sender_id="owner", chat_id="owner",
                batch=[{"id": 1, "event_id": "event1", "text": "hello"}])


async def test_core_client_stable_identity_and_success(monkeypatch):
    payload = {"ok": True, "started": True, "text": "reply", "reason": ""}
    post = AsyncMock(return_value=httpx.Response(200, json=payload,
                    request=httpx.Request("POST", "http://test/internal/platform/dialogue")))
    monkeypatch.setattr(bridge, "get_internal_http_client", lambda: SimpleNamespace(post=post))
    first = await bridge.run_owner_core_turn(**inputs())
    second = await bridge.run_owner_core_turn(**inputs())
    assert first.ok and second.text == "reply" and first.tool_used
    assert first.session_id == "core:cat"
    assert post.call_args_list[0].kwargs["json"] == post.call_args_list[1].kwargs["json"]
    assert post.call_args.kwargs["json"]["text"] == "hello"


@pytest.mark.parametrize("error,retry", [(httpx.ConnectError("secret"), True),
    (httpx.ConnectTimeout("secret"), True), (httpx.ReadTimeout("secret"), False),
    (httpx.RemoteProtocolError("secret"), False)])
async def test_transport_failure_retry_only_if_definitely_not_sent(monkeypatch, error, retry):
    post = AsyncMock(side_effect=error)
    monkeypatch.setattr(bridge, "get_internal_http_client", lambda: SimpleNamespace(post=post))
    result = await bridge.run_owner_core_turn(**inputs())
    assert not result.ok and not result.fallback
    assert result.tool_used is (not retry)
    assert result.reason == ("session_busy" if retry else "core_delivery_unknown")
    assert "secret" not in result.reason


@pytest.mark.parametrize("text", ["", " ", "x" * 16001])
async def test_invalid_input_never_sent(monkeypatch, text):
    post = AsyncMock()
    monkeypatch.setattr(bridge, "get_internal_http_client", lambda: SimpleNamespace(post=post))
    args = inputs()
    args["batch"][0]["text"] = text
    result = await bridge.run_owner_core_turn(**args)
    assert result.reason == "invalid_core_input" and not result.tool_used
    post.assert_not_awaited()


async def test_malformed_response_never_allows_fallback(monkeypatch):
    post = AsyncMock(return_value=httpx.Response(200, json={"ok": True},
                    request=httpx.Request("POST", "http://test/internal/platform/dialogue")))
    monkeypatch.setattr(bridge, "get_internal_http_client", lambda: SimpleNamespace(post=post))
    result = await bridge.run_owner_core_turn(**inputs())
    assert result.reason == "core_delivery_unknown" and result.tool_used and not result.ok


@pytest.fixture(autouse=True)
def isolated_instance_key(monkeypatch):
    from utils import instance_access
    monkeypatch.setattr(instance_access, "instance_key", lambda: "test-key")


@pytest.mark.parametrize("remote", [False, True])
async def test_real_client_signs_platform_hop_in_native_and_remote_mode(monkeypatch, remote):
    from fastapi import FastAPI
    from main_routers import platform_dialogue_router as routes
    from utils import deployment
    from utils.http.internal_client import internal_service_event_hooks

    monkeypatch.setattr(deployment, "is_behind_proxy", lambda: remote)
    monkeypatch.setattr(deployment, "is_remote_backend_deployment", lambda: remote)
    monkeypatch.setattr(routes, "instance_key", lambda: "test-key")
    app = FastAPI()
    app.include_router(routes.router)
    submit = AsyncMock(return_value={"ok": True, "started": True, "text": "reply", "reason": ""})
    app.state.platform_dialogue_gateway = SimpleNamespace(submit=submit)
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 12345))
    async with httpx.AsyncClient(transport=transport, event_hooks=internal_service_event_hooks()) as client:
        monkeypatch.setattr(bridge, "get_internal_http_client", lambda: client)
        result = await bridge.run_owner_core_turn(**inputs())
    assert result.ok, result.reason
    assert result.text == "reply"
    submit.assert_awaited_once()


async def test_signing_failure_does_not_send_or_consume_turn(monkeypatch, caplog):
    from utils import instance_access

    def unavailable_key():
        raise OSError("private-key-location")

    monkeypatch.setattr(instance_access, "instance_key", unavailable_key)
    post = AsyncMock()
    monkeypatch.setattr(bridge, "get_internal_http_client", lambda: SimpleNamespace(post=post))
    result = await bridge.run_owner_core_turn(**inputs())
    assert not result.ok and not result.tool_used
    assert result.reason == "session_busy"
    post.assert_not_awaited()
    assert "private-key-location" not in caplog.text
