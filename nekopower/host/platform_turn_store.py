"""Durable headless turns and the OutboxTextDelivery bridge contract.

At-most-once model execution: interrupted generation is uncertain, not replayed.
Delivery fencing is persisted before network I/O; only proven non-sends retry.
"""
import asyncio
import json
import secrets
import time

from config import platform_settings as limits


class PlatformTurnStore:
    def __init__(self, ledger):
        self.ledger = ledger
        self._ready = False
        self._init_lock = asyncio.Lock()

    async def initialize(self):
        async with self._init_lock:
            await self._initialize_locked()

    async def _initialize_locked(self):
        if self._ready:
            return
        def setup(conn):
            conn.execute("""CREATE TABLE IF NOT EXISTS platform_dialogue_turns (
                id INTEGER PRIMARY KEY, event_key TEXT NOT NULL UNIQUE,
                conversation TEXT NOT NULL, plugin_id TEXT NOT NULL,
                request_json TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending',
                reply TEXT NOT NULL DEFAULT '', memory_status TEXT NOT NULL DEFAULT '',
                token TEXT NOT NULL DEFAULT '', due REAL NOT NULL DEFAULT 0,
                attempts INTEGER NOT NULL DEFAULT 0, created REAL NOT NULL)""")
            if "input_text" not in {row[1] for row in conn.execute("PRAGMA table_info(platform_dialogue_turns)")}:
                conn.execute("ALTER TABLE platform_dialogue_turns ADD COLUMN input_text TEXT")
            conn.execute("CREATE INDEX IF NOT EXISTS platform_dialogue_ready ON platform_dialogue_turns(plugin_id,status,due)")
            conn.execute("UPDATE platform_dialogue_turns SET status='unknown' WHERE status IN ('generating','sending')")
            conn.execute("UPDATE platform_dialogue_turns SET status='ready', memory_status='unknown', token='',due=0 WHERE status='remembering'")
        await self.ledger.run(setup)
        self._ready = True

    async def admit(self, event_key, conversation, plugin_id, request):
        await self.initialize()
        def save(conn):
            previous = conn.execute("SELECT request_json,status FROM platform_dialogue_turns WHERE event_key=?", (event_key,)).fetchone()
            if previous and json.loads(previous['request_json']) != request:
                return {"accepted": False, "reason": "conflicting_event"}
            if previous:
                return {"accepted": True, "deduped": True, "reason": previous['status']}
            count = conn.execute("SELECT COUNT(*) FROM platform_dialogue_turns WHERE status IN ('pending','generating','remembering','ready','sending')").fetchone()[0]
            if count >= limits.DIALOGUE_MAX_PENDING:
                return {"accepted": False, "reason": "platform_queue_full"}
            conn.execute("INSERT INTO platform_dialogue_turns(event_key,conversation,plugin_id,request_json,created) VALUES(?,?,?,?,?)",
                         (event_key, conversation, plugin_id, json.dumps(request, ensure_ascii=False), time.time()))
            return {"accepted": True, "deduped": False}
        return await self.ledger.run(save)

    async def pending(self):
        await self.initialize()
        return await self.ledger.run(lambda c: [dict(r) for r in c.execute(
            "SELECT DISTINCT conversation,plugin_id FROM platform_dialogue_turns WHERE status='pending'")])

    async def claim(self, conversation):
        def work(conn):
            blocked = conn.execute("SELECT 1 FROM platform_dialogue_turns WHERE conversation=? AND status IN ('generating','remembering','ready','sending') LIMIT 1", (conversation,)).fetchone()
            if blocked:
                return None
            row = conn.execute("SELECT * FROM platform_dialogue_turns WHERE conversation=? AND status='pending' ORDER BY id LIMIT 1", (conversation,)).fetchone()
            if row:
                conn.execute("UPDATE platform_dialogue_turns SET status='generating' WHERE id=?", (row['id'],))
                return dict(row)
        return await self.ledger.run(work)

    async def history(self, conversation):
        def read(conn):
            rows = list(conn.execute("SELECT request_json,reply,input_text FROM platform_dialogue_turns WHERE conversation=? AND status='delivered' ORDER BY id DESC LIMIT 10", (conversation,)))
            return tuple(message for row in reversed(rows) for message in (
                {"role": "user", "content": row["input_text"] if row["input_text"] is not None else json.loads(row['request_json'])['text']},
                {"role": "assistant", "content": row['reply']}))
        return await self.ledger.run(read)

    async def prepared(self, row_id, text):
        return await self.ledger.run(lambda c: c.execute(
            "UPDATE platform_dialogue_turns SET input_text=? WHERE id=? AND status='generating'",
            (text, row_id)).rowcount == 1)

    async def generated(self, row_id, reply):
        return await self.ledger.run(lambda c: c.execute(
            "UPDATE platform_dialogue_turns SET reply=?,status='remembering' WHERE id=? AND status='generating'", (reply,row_id)).rowcount == 1)

    async def finish(self, row_id, memory_status):
        await self.ledger.run(lambda c: c.execute("UPDATE platform_dialogue_turns SET status='ready',memory_status=? WHERE id=? AND status='remembering'", (memory_status,row_id)))

    async def reject(self, row_id, reason):
        await self.ledger.run(lambda c: c.execute("UPDATE platform_dialogue_turns SET status='rejected',memory_status=?,token='' WHERE id=? AND status NOT IN ('delivered','sending','unknown')", (reason,row_id)))

    async def retire(self, plugin_id):
        await self.initialize()
        await self.ledger.run(lambda c: c.execute("UPDATE platform_dialogue_turns SET status='rejected',token='' WHERE plugin_id=? AND status IN ('pending','generating','remembering','ready')", (plugin_id,)))

    async def pull(self, plugin_id):
        await self.initialize()
        now = time.time()
        def work(conn):
            # Expired unsent replies are never delivered arbitrarily late.
            expired = [dict(r) for r in conn.execute("SELECT DISTINCT conversation,plugin_id FROM platform_dialogue_turns WHERE plugin_id=? AND status='ready' AND created<?", (plugin_id, now-300))]
            conn.execute("UPDATE platform_dialogue_turns SET status='expired',token='' WHERE plugin_id=? AND status='ready' AND created<?", (plugin_id,now-300))
            row = conn.execute("SELECT * FROM platform_dialogue_turns WHERE plugin_id=? AND status='ready' AND due<=? ORDER BY id LIMIT 1", (plugin_id,now)).fetchone()
            if not row:
                due = conn.execute("SELECT MIN(due) FROM platform_dialogue_turns WHERE plugin_id=? AND status='ready'", (plugin_id,)).fetchone()[0]
                return {"items": [], "expired_conversations": expired, "next_due_in": None if due is None else max(0,due-now)}
            token = secrets.token_hex(16)
            conn.execute("UPDATE platform_dialogue_turns SET token=?,due=? WHERE id=?", (token,now+30,row['id']))
            request = json.loads(row['request_json'])
            return {"items": [{"outbox_id": f"headless:{row['id']}", "attempt_token": token,
                "chat_type": "dm", "external_chat_id": request['external_chat_id'],
                "text": row['reply'], "reply_to_message_id": request['external_message_id']}], "next_due_in": 30, "expired_conversations": expired}
        return await self.ledger.run(work)

    async def lookup(self, plugin_id, item):
        try:
            row_id = int(str(item['outbox_id']).removeprefix('headless:'))
            token = item['attempt_token']
        except (KeyError, ValueError, TypeError):
            return None
        return await self.ledger.run(lambda c: next((dict(r) for r in c.execute(
            "SELECT * FROM platform_dialogue_turns WHERE id=? AND plugin_id=? AND token=? AND token!=''", (row_id,plugin_id,token))), None))

    async def begin(self, plugin_id, item):
        row = await self.lookup(plugin_id, item)
        if not row:
            return {"ok": False}
        ok = await self.ledger.run(lambda c: c.execute("UPDATE platform_dialogue_turns SET status='sending',attempts=attempts+1 WHERE id=? AND token=? AND status='ready' AND due>?", (row['id'],item['attempt_token'],time.time())).rowcount == 1)
        return {"ok": ok}

    async def release(self, plugin_id, item):
        row = await self.lookup(plugin_id, item)
        if row:
            await self.ledger.run(lambda c: c.execute("UPDATE platform_dialogue_turns SET status='ready',token='',due=0 WHERE id=? AND token=? AND status='sending'", (row['id'],item['attempt_token'])))
        return {"ok": row is not None}

    async def ack(self, plugin_id, item):
        row = await self.lookup(plugin_id, item)
        if not row:
            return {"ok": False}
        status = {'delivered':'delivered', 'unknown_delivery':'unknown'}.get(item.get('status'), 'unknown')
        if item.get('status') == 'failed':
            status = 'ready' if row['attempts'] < 3 else 'failed'
        await self.ledger.run(lambda c: c.execute("UPDATE platform_dialogue_turns SET status=?,token='',due=? WHERE id=? AND token=? AND status='sending'", (status,time.time()+2**row['attempts'],row['id'],item['attempt_token'])))
        return {"ok": True}
