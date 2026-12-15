"""Attachment preparation ownership and scoped deduplication, not media parsing."""
from __future__ import annotations

import asyncio
import hashlib
import json
import time

from config import platform_settings as limits


def _digest(parts):
    return hashlib.sha256(json.dumps(parts, ensure_ascii=False).encode()).hexdigest()


class PlatformAttachmentPreparation:
    """Keep media tasks/caches out of routing; the caller supplies authorization.

    Owner preparation lives inside its durable turn task. Scoped preparation
    joins duplicate events without ever borrowing owner memory or persona.
    """

    def __init__(self, media):
        self.media = media
        self._cache = {}
        self._tasks = {}
        self._closed = False

    async def prepare_owner(self, request, *, check):
        if self._closed or self.media is None:
            raise ValueError('media_service_unavailable')
        return await self.media.prepare(request['character'], request['text'], request['attachments'], check=check)

    async def prepare_scoped(self, source, payload, attachments, character, check, max_chars):
        if self._closed or self.media is None:
            raise ValueError('media_service_unavailable')
        # Bounded event-keyed cache joins duplicate deliveries, without sharing
        # extracted private content between channels or retaining image bytes.
        key = _digest([source.platform, payload['chat_type'], payload['external_chat_id'],
                       payload['sender_id'], payload['external_message_id'], character,
                       payload['text'], attachments])
        now = time.monotonic()
        for old, (_, task, created) in list(self._cache.items()):
            if task.done() and now-created > limits.PLATFORM_MEDIA_CACHE_SECONDS:
                del self._cache[old]
        await check()
        if self._closed:
            raise ValueError("media_service_unavailable")
        entry = self._cache.get(key)
        if entry is None:
            if len(self._cache) >= limits.PLATFORM_MEDIA_CACHE_ENTRIES:
                old = next((k for k, (_, t, _) in self._cache.items() if t.done()), None)
                if old is None:
                    raise ValueError('media_busy')
                del self._cache[old]
            task = asyncio.create_task(self.media.prepare(character, payload['text'], attachments,
                                                         check=check, max_chars=max_chars))
            self._tasks[task] = source.binding_id
            def done(t):
                self._tasks.pop(t, None)
                if t.cancelled() or t.exception() is not None:
                    if self._cache.get(key, (None, None, None))[1] is t:
                        self._cache.pop(key, None)
            task.add_done_callback(done)
            self._cache[key] = (source.binding_id, task, now)
        else:
            task = entry[1]
        return await asyncio.shield(task)

    def cancel(self, binding_id=None):
        for key, (owner, _, _) in list(self._cache.items()):
            if binding_id is None or owner == binding_id:
                del self._cache[key]
        tasks = [task for task, owner in self._tasks.items()
                 if binding_id is None or owner == binding_id]
        for task in tasks:
            task.cancel()
        return tasks

    async def close(self):
        self._closed = True
        await asyncio.gather(*self.cancel(), return_exceptions=True)
