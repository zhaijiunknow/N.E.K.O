"""Real SQLite durability and no-replay boundaries for headless turns."""
import pytest
from nekopower.host.ledger import Ledger
from nekopower.host.platform_turn_store import PlatformTurnStore

pytestmark = pytest.mark.unit


@pytest.fixture
async def store(tmp_path):
    ledger = Ledger(tmp_path / "turns.sqlite")
    store = PlatformTurnStore(ledger)
    await store.initialize()
    yield store
    await ledger.close()


def request(text="hello"):
    return {"text": text, "external_chat_id": "chat", "external_message_id": "event"}


async def ready(store, event="event", conversation="conversation"):
    await store.admit(event, conversation, "plugin", request())
    row = await store.claim(conversation)
    assert row
    assert await store.generated(row["id"], "reply")
    await store.finish(row["id"], "cached")
    return row


async def test_dedup_conflict_and_independent_conversations(store):
    assert (await store.admit("e", "a", "plugin", request()))["accepted"]
    assert (await store.admit("e", "a", "plugin", request()))["deduped"]
    assert not (await store.admit("e", "a", "plugin", request("different")))["accepted"]
    assert await store.claim("a")
    assert await store.claim("a") is None
    assert await store.claim("b") is None


async def test_serial_history_requires_delivery_and_valid_ack(store):
    await ready(store)
    await store.admit("second", "conversation", "plugin", request("second"))
    assert await store.claim("conversation") is None
    assert await store.history("conversation") == ()
    item = (await store.pull("plugin"))["items"][0]
    assert not (await store.begin("other-plugin", item))["ok"]
    assert not (await store.begin("plugin", {**item, "attempt_token": "forged"}))["ok"]
    assert (await store.begin("plugin", item))["ok"]
    assert not (await store.begin("plugin", item))["ok"]
    assert (await store.ack("plugin", {**item, "status": "delivered"}))["ok"]
    assert (await store.history("conversation")) == ({"role": "user", "content": "hello"}, {"role": "assistant", "content": "reply"})
    assert await store.claim("conversation")


@pytest.mark.parametrize("phase,expected", [("generating", "unknown"), ("remembering", "ready"), ("sending", "unknown")])
async def test_restart_never_replays_uncertain_generation_cache_or_send(store, phase, expected):
    await store.admit("e", "c", "plugin", request())
    row = await store.claim("c")
    if phase != "generating":
        await store.generated(row["id"], "reply")
    if phase == "sending":
        await store.finish(row["id"], "cached")
        item = (await store.pull("plugin"))["items"][0]
        await store.begin("plugin", item)
    recovered = PlatformTurnStore(store.ledger)
    await recovered.initialize()
    record = await store.ledger.run(lambda c: dict(c.execute("SELECT * FROM platform_dialogue_turns").fetchone()))
    assert record["status"] == expected
    assert await recovered.claim("c") is None
    if phase == "remembering":
        assert record["memory_status"] == "unknown"
    else:
        assert not (await recovered.pull("plugin"))["items"]


async def test_unknown_delivery_never_retries(store):
    await ready(store)
    item = (await store.pull("plugin"))["items"][0]
    await store.begin("plugin", item)
    await store.ack("plugin", {**item, "status": "unknown_delivery"})
    assert not (await store.pull("plugin"))["items"]


async def test_disable_retires_unsent_not_uncertain_sends(store):
    await ready(store)
    item = (await store.pull("plugin"))["items"][0]
    await store.retire("plugin")
    assert not (await store.begin("plugin", item))["ok"]
    assert not (await store.pull("plugin"))["items"]
