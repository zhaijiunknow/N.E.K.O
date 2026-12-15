"""Scoped preparation lifecycle is independent of router and owner memory."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from nekopower.host.platform_attachment_preparation import PlatformAttachmentPreparation

pytestmark = pytest.mark.unit


def args(platform="example", character="cat", chat="group"):
    source = SimpleNamespace(platform=platform, binding_id=platform + "-binding")
    payload = {"chat_type": "group", "external_chat_id": chat, "sender_id": "sender",
               "external_message_id": "event", "text": "question"}
    return source, payload, [{"type": "image", "url": "https://example.org/a"}], character


async def test_duplicate_join_survives_one_cancelled_waiter_and_rechecks_authority():
    started, release, joined = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def parse(*args, **kwargs):
        started.set()
        await release.wait()
        return "description"

    checks = 0
    async def check():
        nonlocal checks
        checks += 1
        if checks == 2:
            joined.set()

    media = SimpleNamespace(prepare=AsyncMock(side_effect=parse))
    preparation = PlatformAttachmentPreparation(media)
    first = asyncio.create_task(preparation.prepare_scoped(*args(), check, 4000))
    second = None
    try:
        async with asyncio.timeout(2):
            await started.wait()
            second = asyncio.create_task(preparation.prepare_scoped(*args(), check, 4000))
            await joined.wait()
            first.cancel()
            with pytest.raises(asyncio.CancelledError):
                await first
            release.set()
            assert await second == "description"
        assert await preparation.prepare_scoped(*args(), check, 4000) == "description"
        media.prepare.assert_awaited_once()
        denied = AsyncMock(side_effect=PermissionError("revoked"))
        with pytest.raises(PermissionError):
            await preparation.prepare_scoped(*args(), denied, 4000)
    finally:
        await preparation.close()
        await asyncio.gather(first, *([second] if second else []), return_exceptions=True)


async def test_retiring_one_binding_does_not_cancel_other_platform():
    started = {name: asyncio.Event() for name in ("first", "second")}
    release = asyncio.Event()

    async def parse(character, *args, **kwargs):
        started[character].set()
        await release.wait()
        return character

    preparation = PlatformAttachmentPreparation(SimpleNamespace(prepare=parse))
    first = asyncio.create_task(preparation.prepare_scoped(*args("one", "first"), AsyncMock(), 4000))
    second = asyncio.create_task(preparation.prepare_scoped(*args("two", "second"), AsyncMock(), 4000))
    try:
        async with asyncio.timeout(2):
            await started["first"].wait()
            await started["second"].wait()
            await asyncio.gather(*preparation.cancel("one-binding"), return_exceptions=True)
            with pytest.raises(asyncio.CancelledError):
                await first
            assert not second.done()
            release.set()
            assert await second == "second"
    finally:
        await preparation.close()
        await asyncio.gather(first, second, return_exceptions=True)
    assert not preparation._tasks and not preparation._cache


async def test_close_during_authorization_does_not_start_late_media_job():
    media = SimpleNamespace(prepare=AsyncMock())
    preparation = PlatformAttachmentPreparation(media)

    async def check():
        await preparation.close()

    with pytest.raises(ValueError, match="media_service_unavailable"):
        await preparation.prepare_scoped(*args(), check, 4000)
    media.prepare.assert_not_awaited()
    assert not preparation._tasks


async def test_cache_key_is_scoped_to_character_and_chat():
    media = SimpleNamespace(prepare=AsyncMock(return_value="description"))
    preparation = PlatformAttachmentPreparation(media)
    try:
        for character, chat in (("cat", "group"), ("other", "group"), ("cat", "other")):
            assert await preparation.prepare_scoped(*args(character=character, chat=chat), AsyncMock(), 4000) == "description"
        assert media.prepare.await_count == 3
    finally:
        await preparation.close()
