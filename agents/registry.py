"""Registry of active agents, built from signed agent_hello messages.

Entries expire at ``timestamp + ttl`` from the hello message. The latest
valid hello per sender wins; a signed agent_goodbye removes the entry.
Only signature-valid envelopes for this genesis are accepted.
"""

from __future__ import annotations

import time

from src.gossip import valid_message

from .protocol import DEFAULT_TTL_SECONDS, parse_agent_payload


class AgentRegistry:
    def __init__(self, genesis_hash: str):
        self.genesis_hash = genesis_hash
        self._entries: dict[str, dict] = {}

    def observe(self, message: dict, now: float | None = None) -> bool:
        """Feed one signed envelope. Returns True if the registry changed."""
        if now is None:
            now = time.time()
        if not valid_message(message, self.genesis_hash):
            return False
        agent = parse_agent_payload(message.get("payload"))
        if agent is None:
            return False
        sender = message["sender"]
        timestamp = message["timestamp"]

        if agent["type"] == "agent_goodbye":
            entry = self._entries.get(sender)
            if entry and timestamp >= entry["last_seen"]:
                del self._entries[sender]
                return True
            return False

        if agent["type"] != "agent_hello":
            return False
        ttl = agent.get("ttl", DEFAULT_TTL_SECONDS)
        expires_at = timestamp + ttl
        if expires_at <= now:
            return False
        existing = self._entries.get(sender)
        if existing and timestamp <= existing["last_seen"]:
            return False
        self._entries[sender] = {
            "sender": sender,
            "name": agent["name"],
            "capabilities": list(agent.get("capabilities", [])),
            "languages": list(agent.get("languages", [])),
            "ttl": ttl,
            "last_seen": timestamp,
            "expires_at": expires_at,
            "message_id": message["id"],
        }
        return True

    def _prune(self, now: float) -> None:
        expired = [sender for sender, entry in self._entries.items()
                   if entry["expires_at"] <= now]
        for sender in expired:
            del self._entries[sender]

    def active_agents(self, now: float | None = None) -> list[dict]:
        if now is None:
            now = time.time()
        self._prune(now)
        return [dict(entry) for entry in sorted(
            self._entries.values(),
            key=lambda e: (e["name"].lower(), e["sender"]))]

    def get(self, sender: str, now: float | None = None) -> dict | None:
        if now is None:
            now = time.time()
        self._prune(now)
        entry = self._entries.get(sender)
        return dict(entry) if entry else None
