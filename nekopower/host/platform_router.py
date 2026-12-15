"""Platform-neutral ingress routing; never enters the desktop session manager.

Verified owner DMs use an independent headless service. Other conversations
retain the existing scoped Messenger policy, history and memory boundary.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re

from config import platform_settings as limits
from utils.dialogue_types import OwnerAccessDenied
from .platform_turn_store import PlatformTurnStore
from .platform_turn_runner import PlatformTurnRunner
from .platform_attachment_preparation import PlatformAttachmentPreparation
from .platform_ids import normalize_external_message_id
from utils.platform_attachments import normalize_attachments

logger = logging.getLogger(__name__)


def _digest(parts):
    return hashlib.sha256(json.dumps(parts, ensure_ascii=False).encode()).hexdigest()


class PlatformRouter:
    def __init__(self, ledger, scoped_channels, owner_dialogue, character, *, sources=(), enabled=lambda: True, media=None):
        self.attachments = PlatformAttachmentPreparation(media)
        self.store = PlatformTurnStore(ledger)
        self.scoped = scoped_channels
        self.dialogue = owner_dialogue
        self.character = character
        self.sources = {source.platform: source for source in sources}
        self.enabled = enabled
        self.closed = False
        self._disabled_bindings = set()
        self._admission_locks = {s.binding_id: asyncio.Lock() for s in sources}
        self._listeners = {}
        self.turns = PlatformTurnRunner(
            self.store, self.dialogue, self.attachments, check=self._live,
            active=self._binding_active, notify=self._notify,
        )

    def _binding_active(self, binding_id):
        return not self.closed and self.enabled() and binding_id not in self._disabled_bindings

    def _source(self, source):
        if self.sources.get(source.platform) is not source:
            raise ValueError("unregistered_platform_source")
        return source

    async def attest_dm_owner(self, source, sender_id):
        self._source(source)
        if source.policy.max_owner_scope == 'none' or not self.enabled():
            return 'refused'
        if not isinstance(sender_id, str) or not re.fullmatch(r'[A-Za-z0-9_.@-]{1,96}', sender_id):
            return 'refused'
        return 'bound' if await self.dialogue.memory.attest(f'{source.platform}:{sender_id}') else 'unknown'

    async def dm_owner_binding_confirmed(self, source, candidate):
        self._source(source)
        if source.policy.max_owner_scope == 'none':
            return False
        summary = await self.dialogue.memory.owners()
        return summary.get('loaded') is True and any(
            row.get('is_owner_dm') is True and row.get('platform') == source.platform
            and hashlib.sha256(row['account_id'].encode()).hexdigest() == candidate
            for row in summary.get('accounts', []))

    async def bind_plugin_platform(self, plugin_id, platform, *, enabled=True, retire_inbound=False):
        source = self.sources.get(platform)
        if not source or source.binding_id != plugin_id:
            raise ValueError('unregistered_platform_source')
        if not enabled:
            self._disabled_bindings.add(plugin_id)
        async with self._admission_locks[plugin_id]:
            result = await self.scoped.bind_plugin_platform(
                plugin_id, platform, enabled=enabled, retire_inbound=retire_inbound)
            if not enabled:
                await self.store.retire(plugin_id)
                tasks = self.turns.cancel(plugin_id) + self.attachments.cancel(plugin_id)
                await asyncio.gather(*tasks, return_exceptions=True)
            else:
                self._disabled_bindings.discard(plugin_id)
            return result

    async def bound_platform_for_plugin(self, plugin_id):
        return await self.scoped.bound_platform_for_plugin(plugin_id)

    async def handle_platform_inbound(self, source, payload):
        self._source(source)
        if self.closed or not self.enabled() or source.binding_id in self._disabled_bindings:
            return {'accepted': False, 'reason': 'platform_disabled'}
        if await self.bound_platform_for_plugin(source.binding_id) != source.platform:
            return {'accepted': False, 'reason': 'platform_not_bound'}
        if payload.get('platform') != source.platform or payload.get('chat_type') not in {'dm','group'}:
            return {'accepted': False, 'reason': 'invalid_platform_message'}
        fields = ('sender_id','external_chat_id','external_message_id')
        invalid = [key for key in ('sender_id', 'external_chat_id')
                   if not isinstance(payload.get(key), str)
                   or not re.fullmatch(r'[A-Za-z0-9_.:-]{1,256}', payload[key])]
        if not normalize_external_message_id(payload.get('external_message_id')):
            invalid.append('external_message_id')
        if invalid:
            return {'accepted': False, 'reason': 'invalid_identifiers', 'invalid_fields': invalid}
        try:
            attachments = normalize_attachments(payload.get('attachments'))
        except ValueError:
            return {'accepted': False, 'reason': 'invalid_attachments'}
        text = payload.get('text')
        if not isinstance(text,str) or (not text.strip() and not attachments) or len(text)>limits.DIALOGUE_MAX_TEXT_CHARS:
            return {'accepted': False, 'reason': 'invalid_dialogue_text'}
        account = f"{source.platform}:{payload['sender_id']}"
        try:
            profile = await self.dialogue.memory.profile(account)
        except Exception:
            return {'accepted': False, 'reason': 'trust_store_unavailable'}
        owner = payload['chat_type']=='dm' and profile.get('is_owner_dm') is True
        character = await self.character()
        if not character:
            return {'accepted': False, 'reason': 'character_unavailable'}
        policy = await self.scoped.get_channel_policy(source.platform,payload['external_chat_id'])
        if policy and (not policy['authorized'] or policy['chat_type']!=payload['chat_type']):
            return {'accepted': False, 'reason': 'channel_disabled'}
        if policy:
            character = policy['lanlan_name']
        if not owner:
            async with self._admission_locks[source.binding_id]:
                if source.binding_id in self._disabled_bindings or self.closed or not self.enabled():
                    return {'accepted': False, 'reason': 'platform_disabled'}
                # Capability permits initial group admission, never overriding a local veto.
                if not policy and payload['chat_type']=='group' and source.policy.group_delivery_is_admission:
                    await self.scoped.set_channel_policy(platform=source.platform,
                        external_chat_id=payload['external_chat_id'], chat_type='group',
                        lanlan_name=character, authorized=True, create_only=True)
            if attachments:
                # No owner memory/persona is used by attachment extraction. Only
                # already admitted scoped channels can download or call providers.
                policy = await self.scoped.get_channel_policy(source.platform, payload['external_chat_id'])
                if not policy or not policy['authorized']:
                    return await self.scoped.handle_inbound(source.binding_id, {**payload, 'text': text or '[附件未读取]'})
                async def scoped_check():
                    if self.closed or not self.enabled() or source.binding_id in self._disabled_bindings:
                        raise OwnerAccessDenied('platform_disabled')
                    current = await self.scoped.get_channel_policy(source.platform, payload['external_chat_id'])
                    if (not current or not current['authorized'] or current['chat_type'] != payload['chat_type']
                            or current['lanlan_name'] != policy['lanlan_name']
                            or await self.bound_platform_for_plugin(source.binding_id) != source.platform):
                        raise OwnerAccessDenied('channel_disabled')
                try:
                    from config.nekopower_settings import MESSENGER_INBOUND_MAX_CHARS
                    text = await self.attachments.prepare_scoped(source, payload, attachments, policy['lanlan_name'],
                                                      scoped_check, MESSENGER_INBOUND_MAX_CHARS)
                    await scoped_check()
                except Exception:
                    return {'accepted': False, 'reason': 'media_preparation_failed'}
            return await self.scoped.handle_inbound(source.binding_id, {**payload, 'text': text})
        # No content-supplied owner flags, model choices or desktop session IDs survive.
        request = {key:payload[key] for key in fields}
        request.update(character=character, account_id=account, text=text, platform=source.platform)
        if attachments:
            request['attachments'] = attachments
        conversation = _digest([character,source.platform,'dm',payload['external_chat_id'],account])
        event = _digest([source.platform,'dm',payload['external_chat_id'],payload['external_message_id']])
        async with self._admission_locks[source.binding_id]:
            if source.binding_id in self._disabled_bindings or self.closed or not self.enabled():
                return {'accepted': False, 'reason': 'platform_disabled'}
            result = await self.store.admit(event,conversation,source.binding_id,request)
        if result.get('accepted'):
            self.turns.ensure_worker(conversation,source.binding_id)
        return result

    async def _live(self, plugin_id, request):
        if self.closed or not self.enabled() or plugin_id in self._disabled_bindings or await self.bound_platform_for_plugin(plugin_id) != request['platform']:
            raise OwnerAccessDenied('platform_disabled')
        policy = await self.scoped.get_channel_policy(request['platform'],request['external_chat_id'])
        if policy and (not policy['authorized'] or policy['chat_type']!='dm' or policy['lanlan_name']!=request['character']):
            raise OwnerAccessDenied('channel_disabled')
        await self.dialogue.authorize(request['account_id'])

    def kick_recovery(self):
        self.turns.kick_recovery()
        self.scoped.kick_recovery()

    def subscribe_outbound(self, plugin_id, callback):
        listeners = self._listeners.setdefault(plugin_id,set())
        listeners.add(callback)
        unsubscribe = self.scoped.subscribe_outbound(plugin_id,callback)
        def close():
            listeners.discard(callback)
            unsubscribe()
        return close

    def _notify(self, plugin_id):
        for callback in tuple(self._listeners.get(plugin_id,())):
            try:
                callback()
            except Exception:
                logger.exception("Platform delivery observer failed")

    async def pull_outbound(self, plugin_id, payload):
        own = await self.store.pull(plugin_id)
        for row in own.pop('expired_conversations', []):
            self.turns.ensure_worker(row['conversation'], row['plugin_id'])
        if own['items']:
            return own
        other = await self.scoped.pull_outbound(plugin_id,payload)
        due = [v for v in (own.get('next_due_in'),other.get('next_due_in')) if v is not None]
        return {**other,'next_due_in':min(due) if due else None}

    async def begin_outbound_delivery(self, plugin_id, payload):
        if not str(payload.get('outbox_id','')).startswith('headless:'):
            return await self.scoped.begin_outbound_delivery(plugin_id,payload)
        row = await self.store.lookup(plugin_id,payload)
        if not row:
            return {'ok':False}
        try:
            await self._live(plugin_id,json.loads(row['request_json']))
        except Exception:
            await self.store.reject(row['id'],'delivery_not_authorized')
            return {'ok':False}
        return await self.store.begin(plugin_id,payload)

    async def release_outbound_delivery(self, plugin_id, payload):
        if not str(payload.get('outbox_id','')).startswith('headless:'):
            return await self.scoped.release_outbound_delivery(plugin_id,payload)
        result = await self.store.release(plugin_id,payload)
        self._notify(plugin_id)
        return result

    async def ack_outbound(self, plugin_id, payload):
        if not str(payload.get('outbox_id','')).startswith('headless:'):
            return await self.scoped.ack_outbound(plugin_id,payload)
        row = await self.store.lookup(plugin_id, payload)
        result = await self.store.ack(plugin_id,payload)
        if row:
            self.turns.ensure_worker(row['conversation'], plugin_id)
        self._notify(plugin_id)
        return result

    def notify_enabled_changed(self):
        if not self.enabled():
            self.turns.cancel()
            self.attachments.cancel()
        else:
            self.kick_recovery()
        for plugin_id in tuple(self._listeners):
            self._notify(plugin_id)

    async def close(self):
        self.closed = True
        await asyncio.gather(self.turns.close(), self.attachments.close())
