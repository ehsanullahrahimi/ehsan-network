"""Minimal persistent node state stored as one JSON file."""

from __future__ import annotations

import json
import os
import tempfile
import uuid
from pathlib import Path


class Storage:
    """Peers, messages, and seen message IDs for one node."""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.peers: set[str] = set()
        self.messages: dict[str, dict] = {}
        self.seen_message_ids: set[str] = set()
        # Per-peer delta cursors: peer -> {"recv": id, "send": id}.
        # "recv" is the last message ID received from that peer (in
        # the peer's insertion order); "send" is the last message ID
        # that peer has confirmed receiving from us.
        self.peer_cursors: dict[str, dict] = {}
        # Message ID -> peer it was first received from. Delta pages
        # for that peer exclude its own messages (no echo back).
        self.message_origins: dict[str, str] = {}
        # Random per-store epoch: stable across normal restarts,
        # different after the store is wiped/recreated. Peers use it
        # to detect storage loss and reset delta cursors/origins.
        self.storage_epoch: str = uuid.uuid4().hex
        self._epoch_is_new = True
        # O(k) cursor index over insertion order.
        self._message_ids: list[str] = []
        self._message_index: dict[str, int] = {}
        self._load()
        self._rebuild_index()
        if self._epoch_is_new and self.path.exists():
            self.save()   # persist epoch for pre-epoch state files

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
        raw_cursors = data.get("peer_cursors", {})
        if isinstance(raw_cursors, dict):
            for peer, value in raw_cursors.items():
                if isinstance(value, dict):
                    self.peer_cursors[peer] = {
                        "recv": value.get("recv"),
                        "send": value.get("send"),
                        "epoch": value.get("epoch"),
                    }
                elif isinstance(value, str):
                    self.peer_cursors[peer] = {"recv": value, "send": None}
        epoch = data.get("storage_epoch")
        if isinstance(epoch, str) and epoch:
            self.storage_epoch = epoch
            self._epoch_is_new = False
        origins = data.get("message_origins", {})
        if isinstance(origins, dict):
            self.message_origins = {
                str(k): str(v) for k, v in origins.items()}

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "peers": sorted(self.peers),
            # Insertion order, not sorted by ID: gateway cursors are
            # monotonic only if reload preserves the order messages
            # arrived in.
            "messages": list(self.messages.values()),
            "seen_message_ids": sorted(self.seen_message_ids),
            "peer_cursors": self.peer_cursors,
            "message_origins": self.message_origins,
            "storage_epoch": self.storage_epoch,
        }
        fd, tmp_name = tempfile.mkstemp(
            dir=str(self.path.parent), prefix=".state-", suffix=".tmp"
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(payload, handle, sort_keys=True)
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

    def _rebuild_index(self) -> None:
        self._message_ids = list(self.messages)
        self._message_index = {
            message_id: index
            for index, message_id in enumerate(self._message_ids)}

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
        self._message_index[message_id] = len(self._message_ids)
        self._message_ids.append(message_id)
        return True


    def get_peer_cursor(self, peer: str, direction: str) -> str | None:
        entry = self.peer_cursors.get(peer) or {}
        value = entry.get(direction)
        return value if isinstance(value, str) else None

    def set_peer_cursor(self, peer: str, direction: str,
                        cursor: str | None) -> bool:
        entry = self.peer_cursors.setdefault(
            peer, {"recv": None, "send": None, "epoch": None})
        if entry.get(direction) == cursor:
            return False
        entry[direction] = cursor
        return True

    def messages_after(self, cursor: str | None, limit: int,
                       max_bytes: int, size_of,
                       exclude_origin: str | None = None
                       ) -> tuple[list, str | None, bool]:
        """One page of messages after ``cursor`` in insertion order.

        Returns (page, next_cursor, has_more). An unknown cursor
        restarts from the beginning; receivers deduplicate by ID.
        At least one message is always returned when any remain, so
        a single oversized message cannot stall sync forever.
        """
        start = 0
        if cursor and cursor in self._message_index:
            start = self._message_index[cursor] + 1
        messages = [self.messages[message_id]
                    for message_id in self._message_ids[start:]]
        start = 0
        page: list[dict] = []
        total = 0
        index = start
        scanned = start
        while index < len(messages) and len(page) < limit:
            message = messages[index]
            if exclude_origin is not None and \
                    self.message_origins.get(message["id"]) == exclude_origin:
                index += 1
                scanned = index
                continue
            size = size_of(message)
            if page and total + size > max_bytes:
                break
            page.append(message)
            total += size
            index += 1
            scanned = index
        # Cursor advances over excluded messages too: the peer
        # already has them, so they must never be rescanned.
        next_cursor = messages[scanned - 1]["id"] if scanned > start \
            else cursor
        return page, next_cursor, index < len(messages)


    def check_peer_epoch(self, peer: str, epoch: object) -> bool:
        """Record a peer's storage epoch; reset state if it changed.

        Returns True when a reset happened (peer lost its storage):
        cursors for the peer are cleared and origin-based exclusion
        from its previous incarnation is dropped, so the full
        history can be recovered.
        """
        if not isinstance(epoch, str) or not epoch:
            return False
        entry = self.peer_cursors.setdefault(
            peer, {"recv": None, "send": None, "epoch": None})
        if entry.get("epoch") == epoch:
            return False
        reset = entry.get("epoch") is not None
        entry["epoch"] = epoch
        if reset:
            entry["recv"] = None
            entry["send"] = None
            self.message_origins = {
                message_id: origin
                for message_id, origin in self.message_origins.items()
                if origin != peer
            }
        return reset
