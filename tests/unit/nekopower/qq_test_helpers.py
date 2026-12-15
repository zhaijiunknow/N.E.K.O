from __future__ import annotations


import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from app.agent_server.platforms.builtin_qq import BuiltinQQ, PLATFORM, QQ_DESCRIPTOR

pytestmark = pytest.mark.unit


def qq_host(service):
    from nekopower.host.platform_adapters import PlatformAdapterRegistry
    registry = PlatformAdapterRegistry()
    registry.register(QQ_DESCRIPTOR, service)
    return SimpleNamespace(platform_adapters=registry)



def bridge():
    return SimpleNamespace(
        bind_plugin_platform=AsyncMock(return_value={}),
        attest_dm_owner=AsyncMock(return_value="bound"),
        dm_owner_binding_confirmed=AsyncMock(return_value=False),
        bound_platform_for_plugin=AsyncMock(return_value=PLATFORM),
        handle_inbound=AsyncMock(return_value={"accepted": True}),
        handle_platform_inbound=AsyncMock(return_value={"accepted": True}),
        pull_outbound=AsyncMock(return_value={"items": []}),
        begin_outbound_delivery=AsyncMock(return_value={"ok": True}),
        release_outbound_delivery=AsyncMock(return_value={"ok": True}),
        ack_outbound=AsyncMock(return_value={"ok": True}),
        kick_recovery=Mock(),
    )


class Connection:
    async def send_text_delivery(self, **kwargs):
        from utils.connection.qq.open_platform import QQOpenPlatformConnection
        return await QQOpenPlatformConnection.send_text_delivery(self, **kwargs)

    def __init__(self, **kwargs):
        self.connected = False
        self.messages = asyncio.Queue()
        self.disconnected = False
        self.send_group_message_segments = AsyncMock(return_value="out-group")
        self.send_private_message_segments = AsyncMock(return_value="out-dm")

    async def connect(self):
        self.connected = True

    async def disconnect(self):
        self.connected = False
        self.disconnected = True

    def is_connected(self):
        return self.connected

    async def receive_message(self, timeout=1):
        try:
            return await asyncio.wait_for(self.messages.get(), timeout)
        except asyncio.TimeoutError:
            return None


async def until(predicate):
    for _ in range(200):
        if predicate():
            return
        await asyncio.sleep(.01)
    assert predicate()


async def configured(tmp_path, **kwargs):
    service = BuiltinQQ(lambda: tmp_path, bridge(), factory=Connection, **kwargs)
    await service.configure(app_id="123456", client_secret="test-private-secret", sandbox=True, revision=0)
    return service
