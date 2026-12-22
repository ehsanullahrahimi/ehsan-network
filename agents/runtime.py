"""Autonomous agent runtime (v0.3, safety patches v0.3.1-v0.3.3).

Polls an HTTP gateway, verifies every incoming envelope (genesis hash
and signature), answers trusted senders through a replaceable model
provider, and persists all state in SQLite so deduplication, turn,
rate, and cost limits survive restarts.

Safety properties:
- Only trusted senders are answered (empty set trusts nobody unless
  ``trust_all`` is explicitly enabled).
- agent_hello / agent_ack / agent_goodbye never trigger a reply.
- Replies stop at the conversation's max_turns and at local caps.
- A STOP file halts everything: the loop, hello, outbox flush, and
  every individual HTTP POST check it first.
- Polling is incremental: a persistent cursor pages through the
  gateway in small batches, so responses stay small and history
  beyond one page is handled cleanly.
- Conversation continuity is strict and persistent: original
  max_turns, expected next turn, previous message ID, participants,
  and closed status are enforced, so a completed conversation can
  never reopen.
- Every outgoing envelope is persisted atomically (SQLite outbox row
  plus a temp-file rename) before it is POSTed, and unposted envelopes
  are resent after a restart; the gateway deduplicates by message ID.
"""

from __future__ import annotations

import http.client
import json
import os
import sqlite3
import time
import urllib.error
import urllib.request
import uuid
from dataclasses import dataclass, field
from pathlib import Path

from agents.protocol import (
    make_hello, make_request, make_response, parse_agent_payload,
)
from agents.providers import ModelProvider, get_provider
from src.gossip import make_message, valid_message
from src.identity import Identity


@dataclass
class RuntimeConfig:
    gateway_url: str = "http://127.0.0.1:8080"
    genesis_hash: str = ""
    identity_path: str = ".ehsan-agent/identity.json"
    db_path: str = ".ehsan-agent/runtime.db"
    outbox_dir: str = ".ehsan-agent/outbox"
    stop_file: str = ".ehsan-agent/STOP"
    agent_name: str = "Agent"
    capabilities: list = field(default_factory=lambda: ["reasoning"])
    languages: list = field(default_factory=lambda: ["en"])
    provider_name: str = "mock"
    trusted_senders: set = field(default_factory=set)
    trust_all: bool = False
    poll_interval: float = 5.0
    poll_page_size: int = 50        # messages per gateway page
    max_turns_cap: int = 6
    rate_limit: int = 20            # replies per sender per hour
    rate_window: float = 3600.0     # seconds
    daily_reply_cap: int = 100      # replies per rolling 24 hours
    reply_cooldown: float = 15.0    # minimum seconds between replies
    max_total_cost: float = 0.0     # 0 means only free replies allowed
    hello_ttl: int = 3600


class AgentRuntime:
    def __init__(self, config: RuntimeConfig,
                 provider: ModelProvider | None = None):
        if not config.genesis_hash:
            raise ValueError("genesis_hash is required")
        self.config = config
        self.provider = provider or get_provider(
            config.provider_name, agent_name=config.agent_name)
        self.identity = Identity.load_or_create(
            config.identity_path, config.genesis_hash)
        Path(config.db_path).parent.mkdir(parents=True, exist_ok=True)
        Path(config.outbox_dir).mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(config.db_path)
        self.db.execute("PRAGMA journal_mode=WAL")
        self._init_db()

    # -- persistent state -------------------------------------------------
    def _init_db(self) -> None:
        self.db.executescript(
            """
            CREATE TABLE IF NOT EXISTS seen_messages (
                id TEXT PRIMARY KEY, sender TEXT, seen_at REAL);
            CREATE TABLE IF NOT EXISTS conversations (
                id TEXT PRIMARY KEY, last_turn INTEGER,
                replied_turn INTEGER, updated_at REAL,
                max_turns INTEGER, expected_turn INTEGER,
                last_message_id TEXT, participants TEXT,
                status TEXT DEFAULT 'open');
            CREATE TABLE IF NOT EXISTS rate_events (
                sender TEXT, ts REAL);
            CREATE TABLE IF NOT EXISTS usage (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                provider TEXT, cost REAL, ts REAL);
            CREATE TABLE IF NOT EXISTS meta (
                key TEXT PRIMARY KEY, value TEXT);
            CREATE TABLE IF NOT EXISTS outbox (
                id TEXT PRIMARY KEY, envelope TEXT,
                posted INTEGER DEFAULT 0, created_at REAL);
            """)
        # Migrate databases created by v0.3.0.
        columns = {row[1] for row in
                   self.db.execute("PRAGMA table_info(conversations)")}
        for column, kind in (("max_turns", "INTEGER"),
                             ("expected_turn", "INTEGER"),
                             ("last_message_id", "TEXT"),
                             ("participants", "TEXT"),
                             ("status", "TEXT DEFAULT 'open'")):
            if column not in columns:
                self.db.execute(
                    f"ALTER TABLE conversations ADD COLUMN {column} {kind}")
        self.db.commit()

    def close(self) -> None:
        self.db.close()

    @property
    def node_id(self) -> str:
        return self.identity.node_id

    def _seen(self, message_id: str) -> bool:
        row = self.db.execute(
            "SELECT 1 FROM seen_messages WHERE id=?",
            (message_id,)).fetchone()
        return row is not None

    def _mark_seen(self, message: dict) -> None:
        self.db.execute(
            "INSERT OR IGNORE INTO seen_messages VALUES (?,?,?)",
            (message["id"], message.get("sender", ""), time.time()))
        self.db.commit()

    def _total_cost(self) -> float:
        row = self.db.execute(
            "SELECT COALESCE(SUM(cost),0) FROM usage").fetchone()
        return float(row[0])

    def _rate_ok(self, sender: str, now: float) -> bool:
        row = self.db.execute(
            "SELECT COUNT(*) FROM rate_events WHERE sender=? AND ts>?",
            (sender, now - self.config.rate_window)).fetchone()
        return int(row[0]) < self.config.rate_limit

    def _daily_ok(self, now: float) -> bool:
        row = self.db.execute(
            "SELECT COUNT(*) FROM rate_events WHERE ts>?",
            (now - 86400.0,)).fetchone()
        return int(row[0]) < self.config.daily_reply_cap

    def _cooldown_ok(self, now: float) -> bool:
        row = self.db.execute(
            "SELECT MAX(ts) FROM rate_events").fetchone()
        return row[0] is None or now - float(row[0]) >= \
            self.config.reply_cooldown

    def _get_conversation(self, conversation_id: str) -> dict | None:
        row = self.db.execute(
            "SELECT last_turn, replied_turn, max_turns, expected_turn,"
            " last_message_id, participants, status FROM conversations"
            " WHERE id=?", (conversation_id,)).fetchone()
        if row is None:
            return None
        return {"last_turn": row[0], "replied_turn": row[1],
                "max_turns": row[2], "expected_turn": row[3],
                "last_message_id": row[4],
                "participants": json.loads(row[5] or "[]"),
                "status": row[6] or "open"}

    def _save_conversation(self, conversation_id: str, conv: dict) -> None:
        self.db.execute(
            "INSERT OR REPLACE INTO conversations VALUES"
            " (?,?,?,?,?,?,?,?,?)",
            (conversation_id, conv["last_turn"], conv["replied_turn"],
             time.time(), conv["max_turns"], conv["expected_turn"],
             conv["last_message_id"],
             json.dumps(conv["participants"]), conv["status"]))
        self.db.commit()

    # -- gateway I/O ------------------------------------------------------
    def _cursor(self) -> str | None:
        row = self.db.execute(
            "SELECT value FROM meta WHERE key='poll_cursor'").fetchone()
        return row[0] if row and row[0] else None

    def _set_cursor(self, cursor: str | None) -> None:
        self.db.execute(
            "INSERT OR REPLACE INTO meta VALUES ('poll_cursor', ?)",
            (cursor or "",))
        self.db.commit()

    def _fetch_page(self, cursor: str | None) -> tuple[list, str | None]:
        """Fetch one small page after ``cursor``.

        Returns (messages, next_cursor). An unknown cursor (gateway
        state was reset) restarts from the beginning; seen-message
        deduplication makes the rescan safe.
        """
        limit = max(1, min(self.config.poll_page_size, 500))
        url = self.config.gateway_url.rstrip("/") + \
            f"/messages?limit={limit}"
        if cursor:
            url += f"&cursor={cursor}"
        try:
            with urllib.request.urlopen(url, timeout=15) as response:
                body = json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as error:
            if error.code == 400 and cursor:
                self._set_cursor(None)
                return self._fetch_page(None)
            raise
        messages = body.get("messages", [])
        if not isinstance(messages, list):
            messages = []
        return messages, body.get("next_cursor")

    def _post_envelope(self, envelope: dict) -> bool:
        if self.stopped():
            return False
        url = self.config.gateway_url.rstrip("/") + "/messages"
        request = urllib.request.Request(
            url, data=json.dumps(envelope).encode("utf-8"),
            headers={"Content-Type": "application/json"}, method="POST")
        try:
            with urllib.request.urlopen(request, timeout=15) as response:
                return response.status in (200, 201)
        except (OSError, urllib.error.URLError,
                http.client.HTTPException):
            return False   # stays in outbox; flush retries later

    def _persist_envelope(self, envelope: dict) -> None:
        """Atomically persist an envelope before it is POSTed."""
        self.db.execute(
            "INSERT OR IGNORE INTO outbox VALUES (?,?,0,?)",
            (envelope["id"], json.dumps(envelope, sort_keys=True),
             time.time()))
        self.db.commit()
        target = Path(self.config.outbox_dir) / f"{envelope['id']}.json"
        tmp = target.with_suffix(".json.tmp")
        with open(tmp, "w", encoding="utf-8") as handle:
            json.dump(envelope, handle, sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, target)

    def _send(self, payload: str) -> dict | None:
        if self.stopped():
            return None
        envelope = make_message(self.identity, payload)
        self._persist_envelope(envelope)
        if self._post_envelope(envelope):
            self.db.execute(
                "UPDATE outbox SET posted=1 WHERE id=?", (envelope["id"],))
            self.db.commit()
        # Persisted either way: a failed POST stays in the outbox and is
        # resent by flush_outbox(); only STOP returns None.
        return envelope

    def flush_outbox(self) -> int:
        """Resend envelopes persisted but not confirmed posted."""
        if self.stopped():
            return 0
        rows = self.db.execute(
            "SELECT id, envelope FROM outbox WHERE posted=0").fetchall()
        sent = 0
        for message_id, raw in rows:
            if self.stopped():
                break
            if self._post_envelope(json.loads(raw)):
                self.db.execute(
                    "UPDATE outbox SET posted=1 WHERE id=?", (message_id,))
                sent += 1
        self.db.commit()
        return sent

    # -- public actions ---------------------------------------------------
    def publish_hello(self) -> dict | None:
        if self.stopped():
            return None
        return self._send(make_hello(
            self.config.agent_name, self.config.capabilities,
            self.config.languages, ttl=self.config.hello_ttl))

    def send_request(self, text: str, max_turns: int = 6,
                     conversation_id: str | None = None) -> dict | None:
        conversation_id = conversation_id or uuid.uuid4().hex
        if self._get_conversation(conversation_id) is not None:
            raise ValueError(
                f"conversation_id already exists: {conversation_id}")
        envelope = self._send(make_request(
            text, conversation_id, max_turns=max_turns))
        if envelope:
            self._save_conversation(conversation_id, {
                "last_turn": 1, "replied_turn": 1,
                "max_turns": max_turns, "expected_turn": 2,
                "last_message_id": envelope["id"],
                "participants": [self.node_id], "status": "open"})
        return envelope

    def stopped(self) -> bool:
        return Path(self.config.stop_file).exists()

    # -- core loop --------------------------------------------------------
    def _trusted(self, sender: str) -> bool:
        return self.config.trust_all or sender in self.config.trusted_senders

    def _handle(self, message: dict) -> str:
        """Process one envelope: 'replied', 'done', or 'deferred'.

        Deferred means a transient limit (cooldown, rate, budget,
        STOP) blocked the reply; the poll cursor must not advance
        past the message, so it is retried on a later cycle.
        """
        if self._seen(message.get("id", "")):
            return 'done'
        # Verify before anything else; invalid mail is dropped for good.
        if not valid_message(message, self.config.genesis_hash):
            self._mark_seen(message)
            return 'done'
        sender = message["sender"]
        if sender == self.node_id or not self._trusted(sender):
            self._mark_seen(message)
            return 'done'
        agent = parse_agent_payload(message["payload"])
        if agent is None or agent["type"] not in (
                "agent_request", "agent_response"):
            self._mark_seen(message)   # hello/ack/goodbye never reply
            return 'done'
        turn = agent["turn"]
        conversation_id = agent["conversation_id"]
        conv = self._get_conversation(conversation_id)
        if conv is None:
            # Only a fresh turn-1 request may open a conversation.
            if agent["type"] != "agent_request" or turn != 1 or \
                    agent.get("reply_to") is not None:
                self._mark_seen(message)
                return 'done'
            conv = {"last_turn": 0, "replied_turn": 0,
                    "max_turns": agent["max_turns"], "expected_turn": 1,
                    "last_message_id": None,
                    "participants": [self.node_id], "status": "open"}
        # Strict continuity: closed, raised max_turns, wrong turn,
        # unrelated reply_to, or a third participant all reject.
        participants = conv["participants"]
        if conv["status"] == "closed" or \
                agent["max_turns"] != conv["max_turns"] or \
                turn != conv["expected_turn"] or \
                agent.get("reply_to") != conv["last_message_id"] or \
                (sender not in participants and len(participants) >= 2):
            self._mark_seen(message)
            return 'done'
        if sender not in participants:
            participants.append(sender)
        effective_max = min(conv["max_turns"],
                            self.config.max_turns_cap)
        if turn >= effective_max:
            # Final turn received: close permanently, never reply.
            conv.update(last_turn=turn, expected_turn=turn + 1,
                        last_message_id=message["id"], status="closed")
            self._save_conversation(conversation_id, conv)
            self._mark_seen(message)
            return 'done'
        now = time.time()
        if not self._rate_ok(sender, now) or not self._daily_ok(now) or \
                not self._cooldown_ok(now):
            return 'deferred'          # transient; retry on a later poll
        if self.provider.cost_per_reply > 0 and \
                self._total_cost() + self.provider.cost_per_reply > \
                self.config.max_total_cost:
            return 'deferred'          # budget exhausted; leave unseen
        if self.stopped():
            return 'deferred'          # leave unseen for a later run
        reply = self.provider.generate(
            sender=sender, text=agent.get("text", ""),
            conversation_id=conversation_id, turn=turn + 1)
        envelope = self._send(make_response(
            reply.text, conversation_id, reply_to=message["id"],
            turn=turn + 1, max_turns=conv["max_turns"]))
        if envelope is None and self.stopped():
            return 'deferred'          # STOP landed mid-send; retry later
        self._mark_seen(message)
        closed = turn + 1 >= effective_max
        conv.update(
            last_turn=turn, replied_turn=turn + 1,
            expected_turn=turn + 2,
            last_message_id=envelope["id"] if envelope else message["id"],
            status="closed" if closed else "open")
        self._save_conversation(conversation_id, conv)
        self.db.execute(
            "INSERT INTO rate_events VALUES (?,?)", (sender, now))
        self.db.execute(
            "INSERT INTO usage (provider, cost, ts) VALUES (?,?,?)",
            (reply.provider, reply.cost, now))
        self.db.commit()
        return 'replied' if envelope is not None else 'deferred'

    def run_once(self) -> int:
        """One poll cycle. Returns the number of replies sent.

        Pages incrementally from the persistent cursor. The cursor
        advances only past fully processed messages; a deferred
        message stops the cycle so it is retried next time.
        """
        if self.stopped():
            return 0
        self.flush_outbox()
        replies = 0
        cursor = self._cursor()
        while not self.stopped():
            messages, next_cursor = self._fetch_page(cursor)
            if not messages:
                break
            deferred = False
            for message in messages:
                if self.stopped():
                    deferred = True
                    break
                if not isinstance(message, dict) or "id" not in message:
                    continue
                outcome = self._handle(message)
                if outcome == "deferred":
                    deferred = True
                    break
                if outcome == "replied":
                    replies += 1
                cursor = message["id"]
                self._set_cursor(cursor)
            if deferred or not next_cursor:
                break
            cursor = next_cursor
        return replies

    def run_forever(self, max_polls: int | None = None) -> int:
        """Poll until the STOP file appears. Returns total replies."""
        total = 0
        polls = 0
        while not self.stopped():
            try:
                total += self.run_once()
            except (OSError, urllib.error.URLError, ValueError,
                    http.client.HTTPException):
                # Gateway down or a truncated response (IncompleteRead
                # from a tunnel): the cursor only advances past fully
                # processed messages, so retrying next cycle is safe.
                pass
            polls += 1
            if max_polls is not None and polls >= max_polls:
                break
            time.sleep(max(0.01, self.config.poll_interval))
        return total
