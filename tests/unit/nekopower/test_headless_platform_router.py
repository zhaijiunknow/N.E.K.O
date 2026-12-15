"""Event-driven platform routing with real host, policy and SQLite boundaries."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from nekopower.host.platform_adapters import PlatformSource
from nekopower.host.platform_router import PlatformRouter
from services.owner_dialogue import OwnerDialogue
from tests.unit.nekopower.host_fakes import make_host

pytestmark = pytest.mark.unit


def owner_profile():
    return {"loaded": True, "is_owner_dm": True, "entity_id": "owner",
            "generation": 0, "incarnation": "account-record-1"}


@pytest.fixture
async def runtime(tmp_path):
    host = make_host(tmp_path)
    mem = SimpleNamespace(profile=AsyncMock(return_value=owner_profile()),
        is_owner=AsyncMock(return_value=True), context=AsyncMock(return_value="saved memory"),
        recall=AsyncMock(return_value="recalled"), cache=AsyncMock(return_value={"status": "cached"}),
        attest=AsyncMock(return_value=True), owners=AsyncMock())
    generate = AsyncMock(return_value="hello back")
    dialogue = OwnerDialogue(mem, persona=AsyncMock(return_value="cat persona"),
        model=AsyncMock(return_value={"model": "conversation"}), generate=generate)
    sources = (PlatformSource("example", True, "dm_only"), PlatformSource("another", False, "dm_only"))
    gate = [True]
    router = PlatformRouter(host.ledger, host.channel_adapter, dialogue, AsyncMock(return_value="cat"),
                            sources=sources, enabled=lambda: gate[0])
    for source in sources:
        await router.bind_plugin_platform(source.binding_id, source.platform)
    yield SimpleNamespace(host=host, router=router, memory=mem, generate=generate, sources=sources, gate=gate)
    await router.close()
    await host.shutdown()


def payload(source, *, event="e1", chat="owner", kind="dm", text="hello"):
    return {"platform": source.platform, "sender_id": "owner", "external_chat_id": chat,
            "external_message_id": event, "chat_type": kind, "text": text, "mentioned": True}


async def delivered(rt, source, data):
    ready = asyncio.Event()
    unsubscribe = rt.router.subscribe_outbound(source.binding_id, ready.set)
    try:
        assert (await rt.router.handle_platform_inbound(source, data))["accepted"]
        async with asyncio.timeout(5):
            await ready.wait()
        item = (await rt.router.pull_outbound(source.binding_id, {}))["items"][0]
        assert (await rt.router.begin_outbound_delivery(source.binding_id, item))["ok"]
        assert (await rt.router.ack_outbound(source.binding_id, {**item, "status": "delivered"}))["ok"]
        return item
    finally:
        unsubscribe()


async def test_two_platforms_and_two_chats_do_not_share_live_history(runtime):
    rt = runtime
    first, second = rt.sources
    await delivered(rt, first, payload(first))
    await delivered(rt, first, payload(first, event="e2", text="follow up"))
    await delivered(rt, first, payload(first, event="e3", chat="other-chat"))
    await delivered(rt, second, payload(second))
    calls = rt.generate.call_args_list
    assert calls[1].args[1][-3:] == [{"role": "user", "content": "hello"},
        {"role": "assistant", "content": "hello back"}, {"role": "user", "content": "follow up"}]
    assert len(calls[0].args[1]) == len(calls[2].args[1]) == len(calls[3].args[1]) == 3
    assert rt.memory.cache.await_count == 4
    assert (await rt.router.handle_platform_inbound(first, payload(first)))["deduped"]
    assert rt.generate.await_count == 4


async def test_memory_failure_delivers_once_without_regeneration(runtime):
    rt = runtime
    rt.memory.cache.side_effect = TimeoutError
    source = rt.sources[0]
    item = await delivered(rt, source, payload(source))
    assert item["text"] == "hello back"
    assert rt.generate.await_count == rt.memory.cache.await_count == 1
    statuses = await rt.host.ledger.run(lambda c: [dict(r) for r in c.execute("SELECT status,memory_status FROM platform_dialogue_turns")])
    assert statuses == [{"status": "delivered", "memory_status": "unknown"}]


async def test_group_and_non_owner_dm_never_use_owner_memory(runtime, monkeypatch):
    rt = runtime
    scoped = AsyncMock(return_value={"accepted": True})
    monkeypatch.setattr(rt.host.channel_adapter, "handle_inbound", scoped)
    source = rt.sources[0]
    assert (await rt.router.handle_platform_inbound(source, payload(source, kind="group", chat="group")))["accepted"]
    policy = await rt.host.channel_adapter.get_channel_policy(source.platform, "group")
    assert policy["authorized"]
    rt.memory.profile.return_value = {"loaded": True, "is_owner_dm": False}
    assert (await rt.router.handle_platform_inbound(source, {**payload(source), "is_owner_dm": True, "speaker_is_owner": True}))["accepted"]
    assert scoped.await_count == 2
    rt.memory.context.assert_not_awaited()
    rt.generate.assert_not_awaited()


async def test_atomic_group_admission_never_overwrites_local_veto(runtime):
    rt = runtime
    source = rt.sources[0]
    await rt.host.channel_adapter.set_channel_policy(platform=source.platform, external_chat_id="group",
        chat_type="group", lanlan_name="cat", authorized=False)
    await rt.host.channel_adapter.set_channel_policy(platform=source.platform, external_chat_id="group",
        chat_type="group", lanlan_name="cat", authorized=True, create_only=True)
    result = await rt.router.handle_platform_inbound(source, payload(source, kind="group", chat="group"))
    assert result["reason"] == "channel_disabled"
    assert not (await rt.host.channel_adapter.get_channel_policy(source.platform, "group"))["authorized"]


async def test_unknown_identity_and_unregistered_source_fail_closed(runtime):
    rt = runtime
    source = rt.sources[0]
    with pytest.raises(ValueError, match="unregistered"):
        await rt.router.handle_platform_inbound(PlatformSource(source.platform), payload(source))
    rt.memory.profile.side_effect = RuntimeError("unavailable")
    assert (await rt.router.handle_platform_inbound(source, payload(source)))["reason"] == "trust_store_unavailable"
    rt.generate.assert_not_awaited()


async def test_master_off_cancels_parked_generation_and_wakes_delivery(runtime):
    rt = runtime
    source = rt.sources[0]
    started = asyncio.Event()
    cancelled = asyncio.Event()
    wake = asyncio.Event()
    async def generate(*args, **kwargs):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()
    rt.generate.side_effect = generate
    unsubscribe = rt.router.subscribe_outbound(source.binding_id, wake.set)
    try:
        assert (await rt.router.handle_platform_inbound(source, payload(source)))["accepted"]
        async with asyncio.timeout(5):
            await started.wait()
            rt.gate[0] = False
            rt.router.notify_enabled_changed()
            await wake.wait()
            await cancelled.wait()
        await rt.router.close()
        assert not (await rt.router.store.pull(source.binding_id))["items"]
        rt.memory.cache.assert_not_awaited()
    finally:
        unsubscribe()


async def test_listener_exception_does_not_discard_ready_reply(runtime):
    rt = runtime
    source = rt.sources[0]
    bad = Mock(side_effect=RuntimeError("observer"))
    unsubscribe = rt.router.subscribe_outbound(source.binding_id, bad)
    try:
        assert (await delivered(rt, source, payload(source)))["text"] == "hello back"
        assert bad.called
    finally:
        unsubscribe()


async def test_idle_worker_completion_cannot_lose_new_admission(runtime, monkeypatch):
    rt = runtime
    source = rt.sources[0]
    # Simulate admission while a prior idle worker's done callback is queued.
    parked = asyncio.Event()
    conversation = "race"
    runs = []
    async def run(conv, plugin):
        runs.append(conv)
        if len(runs) == 1:
            await parked.wait()
    monkeypatch.setattr(rt.router.turns, "_run_bounded", run)
    rt.router.turns.ensure_worker(conversation, source.binding_id)
    first = rt.router.turns._workers[conversation][1]
    parked.set()
    rt.router.turns.ensure_worker(conversation, source.binding_id)
    await first
    # Yield once for the done callback, then join the edge-triggered replacement.
    await asyncio.sleep(0)
    next_worker = rt.router.turns._workers.get(conversation)
    if next_worker:
        await next_worker[1]
    assert runs == [conversation, conversation]

async def test_real_qq_adapter_headless_router_delivers_to_qq_without_desktop(tmp_path, monkeypatch):
    """Actual QQ worker + router + SQLite + outbox; only network/model are fakes."""
    from app.agent_server.platforms.builtin_qq import BuiltinQQ, QQ_SOURCE
    from tests.unit.nekopower.qq_test_helpers import Connection
    host = make_host(tmp_path)
    owner = "qq_official:owner"
    mem = SimpleNamespace(profile=AsyncMock(return_value=owner_profile()),
        is_owner=AsyncMock(return_value=True), context=AsyncMock(return_value="saved memory"),
        recall=AsyncMock(), cache=AsyncMock(return_value={"status": "cached"}))
    model = AsyncMock(return_value="headless reply")
    dialogue = OwnerDialogue(mem, persona=AsyncMock(return_value="cat"),
        model=AsyncMock(return_value={"model": "conversation"}), generate=model)
    router = PlatformRouter(host.ledger, host.channel_adapter, dialogue, AsyncMock(return_value="cat"), sources=(QQ_SOURCE,))
    sent = asyncio.Event()
    class Transport(Connection):
        async def send_text_delivery(self, **kwargs):
            assert kwargs == {"chat_type": "dm", "chat_id": "owner", "text": "headless reply", "reply_to_message_id": "encoded/opaque+id==" + "A" * 256}
            sent.set()
            return "platform-reply-id"
    adapter = BuiltinQQ(host.paths.root, router, factory=Transport)
    try:
        await adapter.configure(app_id="123456", client_secret="test-secret", sandbox=True, revision=0)
        await adapter.start()
        # Snapshot updates are event driven; no timer polling to await connection.
        connected = asyncio.Event()
        unsubscribe = adapter.subscribe_changes(connected.set)
        try:
            async with asyncio.timeout(5):
                while adapter.state != "connected":
                    connected.clear()
                    await connected.wait()
        finally:
            unsubscribe()
        await adapter.connection.messages.put({"message_type": "private", "user_id": "owner", "message_id": "encoded/opaque+id==" + "A" * 256, "content": "hello"})
        async with asyncio.timeout(5):
            await sent.wait()
        assert model.await_count == 1
        mem.cache.assert_awaited_once_with("cat", owner, "hello", "headless reply")
    finally:
        await adapter.close()
        await router.close()
        await host.shutdown()


async def test_credential_switch_retires_inflight_owner_reply(runtime):
    rt = runtime
    source = rt.sources[0]
    started, cancelled = asyncio.Event(), asyncio.Event()
    async def model(*args, **kwargs):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()
    rt.generate.side_effect = model
    await rt.router.handle_platform_inbound(source, payload(source))
    async with asyncio.timeout(5):
        await started.wait()
        await rt.router.bind_plugin_platform(source.binding_id, source.platform, enabled=False, retire_inbound=True)
        await cancelled.wait()
    await rt.router.bind_plugin_platform(source.binding_id, source.platform, enabled=True)
    assert not (await rt.router.store.pull(source.binding_id))["items"]
    rt.memory.cache.assert_not_awaited()

async def test_credential_switch_retires_scoped_inbound_leases_only(runtime):
    rt = runtime
    source, other = rt.sources

    def seed(conn):
        for index, (plugin, direction, status) in enumerate([
            (source.binding_id, "in", "pending"),
            (source.binding_id, "in", "running"),
            (source.binding_id, "system", "awaiting_approval"),
            (source.binding_id, "in", "done"),
            (other.binding_id, "in", "running"),
        ]):
            conn.execute(
                "INSERT INTO channel_messages (channel_slug, plugin_id, platform, "
                "external_chat_id, external_message_id, direction, sender_id, text, "
                "trust_tier, created_at, status, lease_token, lease_host, stage) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                ("test-scope", plugin, source.platform, "chat", f"lease-{index}",
                 direction, "actor", "hello", "normal", 1, status,
                 "old-lease", "old-host", "generating"),
            )

    await rt.host.ledger.run(seed)
    await rt.router.bind_plugin_platform(source.binding_id, source.platform,
                                        enabled=False, retire_inbound=True)
    rows = await rt.host.ledger.run(lambda conn: [dict(row) for row in conn.execute(
        "SELECT status, outcome, lease_token, lease_host, stage "
        "FROM channel_messages ORDER BY id")])
    assert len(rows) == 5
    for row in rows[:3]:
        assert row == {"status": "done", "outcome": "binding_retired", "lease_token": "",
                       "lease_host": "", "stage": ""}
    assert rows[3]["status"] == "done" and rows[3]["outcome"] == ""
    assert rows[4]["status"] == "running" and rows[4]["lease_token"] == "old-lease"



@pytest.mark.parametrize("event", ["encoded/opaque+id==", "A" * 320 + "==", "A" * 1024])
async def test_opaque_message_id_preserved_through_dedup_store_and_reply(runtime, event):
    rt = runtime
    source = rt.sources[0]
    data = payload(source, event=event)
    item = await delivered(rt, source, data)
    assert item["reply_to_message_id"] == event
    assert (await rt.router.handle_platform_inbound(source, data))["deduped"]
    assert rt.generate.await_count == 1


@pytest.mark.parametrize("event", [None, 123, "", "a" * 1025, " id", "id ", "a b", "a\n", "a\x00", "a\u202e"])
async def test_invalid_message_id_rejected_before_identity_and_generation(runtime, event):
    rt = runtime
    source = rt.sources[0]
    result = await rt.router.handle_platform_inbound(source, payload(source, event=event))
    assert result == {"accepted": False, "reason": "invalid_identifiers",
                      "invalid_fields": ["external_message_id"]}
    rt.memory.profile.assert_not_awaited()
    rt.generate.assert_not_awaited()


async def test_scoped_channel_accepts_opaque_message_id_without_relaxing_actor_ids(runtime):
    rt = runtime
    source = rt.sources[0]
    # An unauthorized group still rejects by policy, not by the opaque message ID.
    # No owner-memory bypass is involved in the scoped channel's validation.
    message = payload(source, event="encoded/opaque+id==" + "A" * 256, kind="group", chat="unapproved")
    result = await rt.host.channel_adapter.handle_inbound(source.binding_id, message)
    assert not result["accepted"]
    assert result["reason"] == "unauthorized_group"
    result = await rt.host.channel_adapter.handle_inbound(source.binding_id, {**message, "sender_id": "bad/actor"})
    assert result["reason"] == "invalid_identifiers"

async def test_attachment_only_voice_is_understood_remembered_and_used_in_next_turn(runtime):
    from services.platform_media import PlatformMedia
    rt = runtime
    source = rt.sources[0]
    rt.router.attachments.media = PlatformMedia(transcribe=AsyncMock(), describe=AsyncMock(), downloader=AsyncMock())
    message = {**payload(source, text=""), "attachments": [
        {"type": "audio", "transcript": "我喜欢蓝色", "url": ""}]}
    await delivered(rt, source, message)
    model_input = rt.generate.call_args.args[1][-1]["content"]
    assert "我喜欢蓝色" in model_input and "platform_transcript" in model_input
    assert rt.memory.cache.call_args.args[2] == model_input
    assert (await rt.router.handle_platform_inbound(source, message))["deduped"]
    assert rt.generate.await_count == 1
    # Original ingress stays immutable for dedup; prepared words are durable separately.
    row = await rt.host.ledger.run(lambda c: dict(c.execute(
        "SELECT request_json,input_text FROM platform_dialogue_turns").fetchone()))
    import json
    assert json.loads(row["request_json"])["text"] == ""
    assert row["input_text"] == model_input
    await delivered(rt, source, payload(source, event="follow", text="我喜欢什么颜色？"))
    assert any(m["content"] == model_input for m in rt.generate.call_args.args[1][:-1])
    rt.router.attachments.media.downloader.assert_not_awaited()


@pytest.mark.parametrize("kind", ["image", "audio", "file"])
async def test_media_prepared_before_owner_model_and_memory(runtime, kind):
    rt = runtime
    source = rt.sources[0]
    prepare = AsyncMock(return_value="解析后的用户输入")
    rt.router.attachments.media = SimpleNamespace(prepare=prepare)
    message = {**payload(source, text=""), "attachments": [{"type": kind, "url": "https://cdn.example/file"}]}
    await delivered(rt, source, message)
    assert rt.generate.call_args.args[1][-1]["content"] == "解析后的用户输入"
    rt.memory.cache.assert_awaited_once_with("cat", "example:owner", "解析后的用户输入", "hello back")
    assert prepare.await_count == 1


async def test_attachment_policy_denial_never_downloads_or_reads_owner_memory(runtime):
    rt = runtime
    source = rt.sources[0]
    rt.router.attachments.media = SimpleNamespace(prepare=AsyncMock())
    await rt.host.channel_adapter.set_channel_policy(platform=source.platform, external_chat_id="blocked",
        chat_type="group", lanlan_name="cat", authorized=False)
    result = await rt.router.handle_platform_inbound(source, {**payload(source, kind="group", chat="blocked", text=""),
        "attachments": [{"type": "file", "url": "https://cdn.example/a"}]})
    assert not result["accepted"]
    rt.router.attachments.media.prepare.assert_not_awaited()
    rt.memory.context.assert_not_awaited()


async def test_nonowner_unapproved_dm_never_resolves_media(runtime):
    rt = runtime
    rt.memory.profile.return_value = {"loaded": True, "is_owner_dm": False}
    rt.router.attachments.media = SimpleNamespace(prepare=AsyncMock())
    source = rt.sources[0]
    result = await rt.router.handle_platform_inbound(source, {**payload(source, text=""),
        "attachments": [{"type": "image", "url": "https://cdn.example/a"}]})
    assert not result["accepted"] and result["reason"] == "unauthorized_dm"
    rt.router.attachments.media.prepare.assert_not_awaited()


async def test_group_uses_shared_parser_but_not_owner_history_or_memory(runtime, monkeypatch):
    rt = runtime
    source = rt.sources[0]
    rt.router.attachments.media = SimpleNamespace(prepare=AsyncMock(return_value="群聊附件内容"))
    scoped = AsyncMock(return_value={"accepted": True})
    monkeypatch.setattr(rt.host.channel_adapter, "handle_inbound", scoped)
    message = {**payload(source, kind="group", chat="group", text=""),
               "attachments": [{"type": "audio", "transcript": "群里好", "url": ""}]}
    assert (await rt.router.handle_platform_inbound(source, message))["accepted"]
    assert scoped.call_args.args[1]["text"] == "群聊附件内容"
    assert rt.router.attachments.media.prepare.call_args.kwargs["max_chars"] == 4000
    assert (await rt.router.handle_platform_inbound(source, message))["accepted"]
    rt.router.attachments.media.prepare.assert_awaited_once()
    rt.memory.context.assert_not_awaited(); rt.memory.cache.assert_not_awaited()


async def test_master_off_cancels_owner_media_before_model_and_memory(runtime):
    rt = runtime
    source = rt.sources[0]
    started, cancelled = asyncio.Event(), asyncio.Event()
    async def prepare(*args, **kwargs):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()
    rt.router.attachments.media = SimpleNamespace(prepare=prepare)
    assert (await rt.router.handle_platform_inbound(source, {**payload(source, text=""),
        "attachments": [{"type": "image", "url": "https://cdn.example/a"}]}))["accepted"]
    async with asyncio.timeout(3):
        await started.wait()
        rt.gate[0] = False
        rt.router.notify_enabled_changed()
        await cancelled.wait()
    rt.generate.assert_not_awaited(); rt.memory.cache.assert_not_awaited()


async def test_master_off_cancels_scoped_media(runtime, monkeypatch):
    rt = runtime
    source = rt.sources[0]
    started, cancelled = asyncio.Event(), asyncio.Event()
    async def prepare(*args, **kwargs):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()
    rt.router.attachments.media = SimpleNamespace(prepare=prepare)
    task = asyncio.create_task(rt.router.handle_platform_inbound(source, {
        **payload(source, kind="group", chat="group", text=""),
        "attachments": [{"type": "file", "url": "https://cdn.example/a"}]}))
    async with asyncio.timeout(3):
        await started.wait()
        rt.gate[0] = False
        rt.router.notify_enabled_changed()
        await cancelled.wait()
        with pytest.raises(asyncio.CancelledError):
            await task
    rt.generate.assert_not_awaited(); rt.memory.cache.assert_not_awaited()


async def test_invalid_media_metadata_rejected_before_trust_or_model(runtime):
    rt = runtime
    source = rt.sources[0]
    result = await rt.router.handle_platform_inbound(source, {**payload(source), "attachments": [{}] * 9})
    assert result["reason"] == "invalid_attachments"
    rt.memory.profile.assert_not_awaited()
