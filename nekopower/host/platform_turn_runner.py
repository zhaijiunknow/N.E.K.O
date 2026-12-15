"""Durable owner-turn execution, independent of transport and ingress routing."""
from __future__ import annotations

import asyncio
import json
import logging
import time

from config import platform_settings as limits
from utils.dialogue_types import OwnerRequest, OwnerAccessDenied

logger = logging.getLogger(__name__)


class PlatformTurnRunner:
    """Drain admitted turns on events; never poll or borrow desktop state.

    Admission/policy belongs to the router, persistence to the store. Injected
    callbacks revalidate authority and notify outbox consumers at each boundary.
    """

    def __init__(self, store, dialogue, attachments, *, check, active, notify):
        self.store = store
        self.dialogue = dialogue
        self.attachments = attachments
        self.check = check
        self.active = active
        self.notify = notify
        self._closed = False
        self._workers = {}
        self._rerun = set()
        self._recovery = None
        self._generation_slots = asyncio.Semaphore(limits.DIALOGUE_MAX_CONCURRENT)

    def ensure_worker(self, conversation, plugin_id):
        if self._closed or not self.active(plugin_id):
            return
        if conversation in self._workers:
            # Admission can race the final empty claim. Record the edge instead
            # of losing it while the previous task's done callback is queued.
            self._rerun.add(conversation)
            return
        self._rerun.discard(conversation)
        task = asyncio.create_task(self._run_bounded(conversation, plugin_id))
        self._workers[conversation] = (plugin_id, task)

        def done(future):
            if self._workers.get(conversation) == (plugin_id, future):
                self._workers.pop(conversation, None)
            if not future.cancelled() and future.exception():
                logger.warning('Platform conversation stopped (%s)', type(future.exception()).__name__)
            if conversation in self._rerun:
                self._rerun.discard(conversation)
                self.ensure_worker(conversation, plugin_id)
        task.add_done_callback(done)

    async def _run_bounded(self, conversation, plugin_id):
        async with self._generation_slots:
            await self._run(conversation, plugin_id)

    async def _run(self, conversation, plugin_id):
        while not self._closed and self.active(plugin_id):
            row = await self.store.claim(conversation)
            if row is None:
                return
            request = json.loads(row['request_json'])
            try:
                if time.time()-row['created']>300:
                    raise OwnerAccessDenied('inbound_expired')
                await self.check(plugin_id,request)
                text = request['text']
                if request.get('attachments'):
                    text = await self.attachments.prepare_owner(
                        request, check=lambda: self.check(plugin_id, request))
                    await self.check(plugin_id, request)
                    if not await self.store.prepared(row['id'], text):
                        continue
                turn = OwnerRequest(request['character'],request['account_id'],text,await self.store.history(conversation))
                reply = await self.dialogue.reply(turn, live_check=lambda: self.check(plugin_id, request))
                await self.check(plugin_id,request)
                if not await self.store.generated(row['id'],reply):
                    continue
                memory_status = 'cached'
                try:
                    await self.dialogue.remember(turn,reply)
                except OwnerAccessDenied:
                    raise
                except Exception as exc:
                    # No retry: the standard /cache API may already have persisted this turn.
                    memory_status = 'unknown'
                    logger.warning('Headless memory persistence uncertain (%s)',type(exc).__name__)
                await self.check(plugin_id,request)
                await self.store.finish(row['id'],memory_status)
                self.notify(plugin_id)
            except asyncio.CancelledError:
                await self.store.reject(row['id'],'cancelled')
                raise
            except Exception as exc:
                await self.store.reject(row['id'],type(exc).__name__)
                logger.warning('Headless turn rejected (%s)',type(exc).__name__)

    def kick_recovery(self):
        if self._closed or (self._recovery and not self._recovery.done()):
            return

        async def recover():
            for row in await self.store.pending():
                self.ensure_worker(row['conversation'], row['plugin_id'])

        self._recovery = asyncio.create_task(recover())
        self._recovery.add_done_callback(lambda task: task.exception() if not task.cancelled() else None)

    def cancel(self, binding_id=None):
        tasks = [task for owner, task in self._workers.values()
                 if binding_id is None or owner == binding_id]
        for task in tasks:
            task.cancel()
        return tasks

    async def close(self):
        self._closed = True
        self._rerun.clear()
        tasks = self.cancel()
        if self._recovery:
            self._recovery.cancel()
            tasks.append(self._recovery)
        await asyncio.gather(*tasks, return_exceptions=True)
