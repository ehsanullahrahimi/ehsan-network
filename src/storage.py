"""Minimal persistent node state stored as one JSON file."""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path


class Storage:
    """Peers, messages, and seen message IDs for one node."""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.peers: set[str] = set()
        self.messages: dict[str, dict] = {}
        self.seen_message_ids: set[str] = set()
        self._load()

    def _load(self) -> None:
        if not self.path.exists():
            return
        data = json.loads(self.path.read_text(encoding="utf-8"))
        self.peers = set(data.get("peers", []))
        self.messages = {
            message["id"]: message for message in data.get("messages", [])
        }
        self.seen_message_ids = set(data.get("seen_message_ids", []))
        self.seen_message_ids.update(self.messages)

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "peers": sorted(self.peers),
            # Insertion order, not sorted by ID: gateway cursors are
            # monotonic only if reload preserves the order messages
            # arrived in.
            "messages": list(self.messages.values()),
            "seen_message_ids": sorted(self.seen_message_ids),
        }
        fd, tmp_name = tempfile.mkstemp(
            dir=str(self.path.parent), prefix=".state-", suffix=".tmp"
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(payload, handle, indent=2, sort_keys=True)
                handle.write("\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_name, self.path)
        except BaseException:
            try:
                os.unlink(tmp_name)
            except FileNotFoundError:
                pass
            raise

    def add_peer(self, peer: str) -> bool:
        if peer in self.peers:
            return False
        self.peers.add(peer)
        return True

    def add_message(self, message: dict) -> bool:
        message_id = message["id"]
        if message_id in self.seen_message_ids:
            return False
        self.messages[message_id] = message
        self.seen_message_ids.add(message_id)
        return True
