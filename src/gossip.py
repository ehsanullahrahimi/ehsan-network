"""Lightweight TCP gossip with delta sync (v0.4).

Nodes periodically connect to seeds and known peers and exchange only
the messages the other side has not seen, using persistent per-peer
cursors and bounded pages. The legacy full ``sync`` frame is still
accepted and answered for compatibility. There is no encryption or
peer scoring.
"""

from __future__ import annotations

import hashlib
import json
import re
import socket
import threading
import time

from .identity import Identity, verify
from .storage import Storage

MAX_FRAME_BYTES = 1024 * 1024
MAX_PAYLOAD_CHARS = 65536
DELTA_PAGE_MESSAGES = 50
DELTA_PAGE_BYTES = 256 * 1024
# Reserve room for frame fields around the message page.
_DELTA_OVERHEAD = 4096
_PEER_RE = re.compile(r"^[A-Za-z0-9._-]+:(\d{1,5})$")


def canonical_json(value: object) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")


def valid_peer(peer: object) -> bool:
    if not isinstance(peer, str):
        return False
    match = _PEER_RE.match(peer)
    return bool(match) and 1 <= int(match.group(1)) <= 65535


def split_peer(peer: str) -> tuple[str, int]:
    host, port = peer.rsplit(":", 1)
    return host, int(port)


def make_message(identity: Identity, payload: str) -> dict:
    if len(payload) > MAX_PAYLOAD_CHARS:
        raise ValueError("payload is too large")
    body = {
        "sender": identity.node_id,
        "genesis_hash": identity.genesis_hash,
        "timestamp": int(time.time()),
        "payload": payload,
    }
    signature = identity.sign(canonical_json(body))
    message_id = hashlib.sha256(canonical_json(body) + signature).hexdigest()
    return {**body, "id": message_id, "signature": signature.hex()}


def valid_message(message: object, genesis_hash: str) -> bool:
    if not isinstance(message, dict):
        return False
    try:
        body = {
            "sender": message["sender"],
            "genesis_hash": message["genesis_hash"],
            "timestamp": message["timestamp"],
            "payload": message["payload"],
        }
        if body["genesis_hash"] != genesis_hash:
            return False
        if not isinstance(body["payload"], str):
            return False
        if len(body["payload"]) > MAX_PAYLOAD_CHARS:
            return False
        if not isinstance(body["timestamp"], int):
            return False
        signature = bytes.fromhex(message["signature"])
        public_key = bytes.fromhex(body["sender"])
        expected_id = hashlib.sha256(
            canonical_json(body) + signature
        ).hexdigest()
        if message.get("id") != expected_id:
            return False
        return verify(public_key, canonical_json(body), signature)
    except (KeyError, TypeError, ValueError):
        return False


def _send_frame(sock: socket.socket, value: dict) -> None:
    data = canonical_json(value) + b"\n"
    if len(data) > MAX_FRAME_BYTES:
        raise ValueError("frame is too large")
    sock.sendall(data)


def _read_frame(sock: socket.socket) -> dict:
    chunks = []
    total = 0
    while True:
        chunk = sock.recv(65536)
        if not chunk:
            break
        total += len(chunk)
        if total > MAX_FRAME_BYTES:
            raise ValueError("frame is too large")
        chunks.append(chunk)
        if b"\n" in chunk:
            break
    line = b"".join(chunks).split(b"\n", 1)[0]
    value = json.loads(line.decode("utf-8"))
    if not isinstance(value, dict):
        raise ValueError("frame must be a JSON object")
    return value


class GossipNode:
    """One node: a TCP listener plus an automatic background sync loop."""

    def __init__(
        self,
        identity: Identity,
        storage: Storage,
        host: str = "0.0.0.0",
        port: int = 7373,
        advertise: str | None = None,
        seeds: list[str] | None = None,
        interval: float = 5.0,
    ):
        self.identity = identity
        self.storage = storage
        self.host = host
        self.port = port
        self.advertise = advertise
        self.seeds = [seed for seed in (seeds or []) if valid_peer(seed)]
        self.interval = max(0.05, interval)
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._server: socket.socket | None = None
        self._threads: list[threading.Thread] = []

    @property
    def address(self) -> str:
        if self.advertise:
            return self.advertise
        host = "127.0.0.1" if self.host in ("0.0.0.0", "") else self.host
        return f"{host}:{self.port}"

    def start(self) -> None:
        if self._server is not None:
            return
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((self.host, self.port))
        server.listen(16)
        server.settimeout(0.5)
        self._server = server
        self.port = server.getsockname()[1]
        self._stop.clear()
        for target, name in (
            (self._serve, "gossip-server"),
            (self._loop, "gossip-loop"),
        ):
            thread = threading.Thread(target=target, name=name, daemon=True)
            thread.start()
            self._threads.append(thread)

    def stop(self) -> None:
        self._stop.set()
        if self._server is not None:
            try:
                self._server.close()
            except OSError:
                pass
            self._server = None
        for thread in self._threads:
            thread.join(timeout=2)
        self._threads.clear()

    def publish(self, payload: str) -> dict:
        message = make_message(self.identity, payload)
        with self._lock:
            self.storage.add_message(message)
            self.storage.save()
        return message

    def peers(self) -> list[str]:
        with self._lock:
            return sorted(self.storage.peers)

    def messages(self) -> list[dict]:
        with self._lock:
            return [dict(m) for m in self.storage.messages.values()]

    def _snapshot(self) -> dict:
        with self._lock:
            return {
                "type": "sync",
                "genesis_hash": self.identity.genesis_hash,
                "node_id": self.identity.node_id,
                "address": self.address,
                "peers": sorted(self.storage.peers),
                "messages": list(self.storage.messages.values()),
            }

    def _merge(self, frame: dict, origin: str | None = None,
               save: bool = True) -> int:
        """Merge a peer frame. Returns the number of new messages."""
        if frame.get("genesis_hash") != self.identity.genesis_hash:
            return 0
        new_messages = 0
        changed = False
        peers = frame.get("peers", [])
        messages = frame.get("messages", [])
        if not isinstance(peers, list):
            peers = []
        if not isinstance(messages, list):
            messages = []
        with self._lock:
            candidates = list(peers)
            address = frame.get("address")
            if valid_peer(address):
                candidates.append(address)
            for peer in candidates:
                if valid_peer(peer) and peer != self.address:
                    changed = self.storage.add_peer(peer) or changed
            for message in messages:
                if isinstance(message, dict) and message.get("id") in (
                    self.storage.seen_message_ids
                ):
                    continue
                if valid_message(message, self.identity.genesis_hash):
                    if self.storage.add_message(message):
                        new_messages += 1
                        changed = True
                        if origin:
                            self.storage.message_origins[
                                message["id"]] = origin
            if changed and save:
                self.storage.save()
        return new_messages

    def _delta_page(self, cursor: str | None,
                    peer_key: str | None = None) -> tuple[list, str | None, bool]:
        with self._lock:
            return self.storage.messages_after(
                cursor, DELTA_PAGE_MESSAGES,
                DELTA_PAGE_BYTES - _DELTA_OVERHEAD,
                lambda m: len(canonical_json(m)) + 1,
                exclude_origin=peer_key)

    def _delta_frame(self, frame_type: str, peer_key: str,
                     send_cursor: str | None) -> tuple[dict, bool]:
        page, next_cursor, has_more = self._delta_page(send_cursor, peer_key)
        with self._lock:
            recv_cursor = self.storage.get_peer_cursor(peer_key, "recv")
            peers = sorted(self.storage.peers)
        frame = {
            "type": frame_type,
            "genesis_hash": self.identity.genesis_hash,
            "node_id": self.identity.node_id,
            "address": self.address,
            "peers": peers,
            # Last message we received from the peer (their order).
            "cursor": recv_cursor,
            "messages": page,
            "next_cursor": next_cursor,
            "has_more": has_more,
        }
        return frame, has_more

    def _absorb_delta(self, frame: dict, peer_key: str) -> None:
        """Merge a delta frame and advance per-peer cursors."""
        self._merge(frame, origin=peer_key, save=False)
        with self._lock:
            changed = False
            # next_cursor also covers messages the peer excluded
            # because we sent them originally.
            next_cursor = frame.get("next_cursor")
            if isinstance(next_cursor, str):
                changed = self.storage.set_peer_cursor(
                    peer_key, "recv", next_cursor) or changed
            # The peer's cursor tells us what it has received from us.
            peer_cursor = frame.get("cursor")
            if isinstance(peer_cursor, str):
                changed = self.storage.set_peer_cursor(
                    peer_key, "send", peer_cursor) or changed
            self.storage.save()

    def sync_with(self, peer: str, timeout: float = 5.0) -> bool:
        """Delta-sync with one peer until both sides are caught up."""
        if not valid_peer(peer) or peer == self.address:
            return False
        try:
            while True:
                with self._lock:
                    send_cursor = self.storage.get_peer_cursor(
                        peer, "send")
                frame, send_more = self._delta_frame(
                    "sync_delta", peer, send_cursor)
                with socket.create_connection(
                        split_peer(peer), timeout=timeout) as sock:
                    sock.settimeout(timeout)
                    _send_frame(sock, frame)
                    response = _read_frame(sock)
                if response.get("type") == "sync":
                    # Legacy peer answered with a full snapshot.
                    self._merge(response)
                    break
                if response.get("type") != "sync_delta_response":
                    return False
                self._absorb_delta(response, peer)
                with self._lock:
                    if self.storage.set_peer_cursor(
                            peer, "send", frame.get("next_cursor")):
                        self.storage.save()
                if response.get("has_more") and not response.get(
                        "messages"):
                    return False       # peer not advancing; avoid loop
                if not send_more and not response.get("has_more"):
                    break
            with self._lock:
                if self.storage.add_peer(peer):
                    self.storage.save()
            return True
        except (OSError, TypeError, ValueError, json.JSONDecodeError):
            return False

    def _serve(self) -> None:
        while not self._stop.is_set() and self._server is not None:
            try:
                conn, _remote = self._server.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            threading.Thread(
                target=self._handle, args=(conn,), daemon=True
            ).start()

    def _handle(self, conn: socket.socket) -> None:
        with conn:
            conn.settimeout(5)
            try:
                frame = _read_frame(conn)
                if frame.get("type") == "sync_delta":
                    peer_key = frame.get("address")
                    if not valid_peer(peer_key):
                        peer_key = frame.get("node_id") or "unknown"
                    self._absorb_delta(frame, peer_key)
                    # Reply with the page after the requester's cursor
                    # into our store.
                    requester_cursor = frame.get("cursor")
                    if not isinstance(requester_cursor, str):
                        requester_cursor = None
                    response, _more = self._delta_frame(
                        "sync_delta_response", peer_key, requester_cursor)
                    _send_frame(conn, response)
                else:
                    # Legacy full sync, answered as before.
                    self._merge(frame)
                    _send_frame(conn, self._snapshot())
            except (OSError, TypeError, ValueError, json.JSONDecodeError):
                return

    def _loop(self) -> None:
        # Sync immediately on start, then on every interval. No manual
        # trigger is required.
        while not self._stop.is_set():
            with self._lock:
                targets = sorted(set(self.seeds) | self.storage.peers)
            for peer in targets:
                if self._stop.is_set():
                    break
                try:
                    self.sync_with(peer)
                except Exception:
                    # Last-resort guard: one bad peer must never kill
                    # the background loop.
                    continue
            self._stop.wait(self.interval)
