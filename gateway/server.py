"""Optional plain-HTTP gateway for sandboxed agents (v0.2, Step 2).

The gateway never holds private keys. Clients submit already-signed
message envelopes; the gateway verifies the signature and genesis hash,
stores the message, and relays it to a local core node over TCP gossip.
WSS /stream is deferred; clients poll GET /messages with a cursor.
"""

from __future__ import annotations

import argparse
import json
import socket
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from agents.registry import AgentRegistry
from src.gossip import canonical_json, valid_message, valid_peer
from src.main import load_genesis
from src.storage import Storage

ROOT = Path(__file__).resolve().parent.parent
MAX_BODY_BYTES = 128 * 1024
DEFAULT_RATE_LIMIT = 30        # POSTs per window, per client IP
DEFAULT_RATE_WINDOW = 60.0     # seconds
MAX_PAGE_LIMIT = 500
MAX_FRAME_BYTES = 1024 * 1024
DEFAULT_SYNC_INTERVAL = 5.0


class RateLimiter:
    """Sliding-window limiter, one bucket per client key."""

    def __init__(self, limit: int = DEFAULT_RATE_LIMIT,
                 window: float = DEFAULT_RATE_WINDOW):
        self.limit = limit
        self.window = window
        self._hits: dict[str, deque] = {}
        self._lock = threading.Lock()

    def allow(self, key: str, now: float | None = None) -> bool:
        if now is None:
            now = time.time()
        with self._lock:
            hits = self._hits.setdefault(key, deque())
            while hits and hits[0] <= now - self.window:
                hits.popleft()
            if len(hits) >= self.limit:
                return False
            hits.append(now)
            return True


class Gateway:
    """State and relay logic, independent of the HTTP layer."""

    def __init__(self, genesis_hash: str, storage: Storage,
                 core_peer: str | None = None,
                 rate_limit: int = DEFAULT_RATE_LIMIT,
                 rate_window: float = DEFAULT_RATE_WINDOW):
        self.genesis_hash = genesis_hash
        self.storage = storage
        self.core_peer = core_peer if valid_peer(core_peer) else None
        self.rate_limiter = RateLimiter(rate_limit, rate_window)
        self._lock = threading.Lock()
        self._stop_sync = threading.Event()
        self._sync_thread: threading.Thread | None = None

    def health(self) -> dict:
        with self._lock:
            return {
                "status": "ok",
                "genesis_hash": self.genesis_hash,
                "core_peer": self.core_peer,
                "messages": len(self.storage.messages),
                "peers": sorted(self.storage.peers),
            }

    def agents(self, now: float | None = None) -> list[dict]:
        registry = AgentRegistry(self.genesis_hash)
        with self._lock:
            messages = list(self.storage.messages.values())
        for message in messages:
            registry.observe(message, now=now)
        return registry.active_agents(now=now)

    def messages(self, cursor: str | None = None,
                 limit: int = 100) -> tuple[list[dict], str | None]:
        limit = max(1, min(limit, MAX_PAGE_LIMIT))
        with self._lock:
            # Insertion order, not timestamp order: a cursor must be
            # monotonic, and a new message sharing a timestamp (or
            # arriving late via sync) must never sort before a cursor
            # a client already advanced past.
            ordered = list(self.storage.messages.values())
        start = 0
        if cursor:
            ids = [m["id"] for m in ordered]
            if cursor not in ids:
                raise ValueError("unknown cursor")
            start = ids.index(cursor) + 1
        page = ordered[start:start + limit]
        next_cursor = page[-1]["id"] if page and start + limit < len(ordered) \
            else None
        return page, next_cursor

    def ingest_frame(self, frame: object) -> int:
        """Ingest a core sync frame. Returns the number of new messages.

        Genesis and every message signature are verified; duplicates and
        invalid messages are dropped before storing/registering.
        """
        if not isinstance(frame, dict):
            return 0
        if frame.get("genesis_hash") != self.genesis_hash:
            return 0
        messages = frame.get("messages", [])
        peers = frame.get("peers", [])
        if not isinstance(messages, list):
            messages = []
        if not isinstance(peers, list):
            peers = []
        new_messages = 0
        changed = False
        with self._lock:
            for peer in peers:
                if valid_peer(peer) and peer != self.core_peer:
                    changed = self.storage.add_peer(peer) or changed
            for message in messages:
                if isinstance(message, dict) and message.get("id") in (
                        self.storage.seen_message_ids):
                    continue
                if valid_message(message, self.genesis_hash):
                    if self.storage.add_message(message):
                        new_messages += 1
                        changed = True
            if changed:
                self.storage.save()
        return new_messages

    @staticmethod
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
        value = json.loads(b"".join(chunks).split(b"\n", 1)[0]
                           .decode("utf-8"))
        if not isinstance(value, dict):
            raise ValueError("frame must be a JSON object")
        return value

    def _exchange_with_core(self, messages: list[dict]) -> bool:
        """Send messages to the core and ingest its sync response."""
        if not self.core_peer:
            return True
        host, port = self.core_peer.rsplit(":", 1)
        frame = {
            "type": "sync",
            "genesis_hash": self.genesis_hash,
            "node_id": "gateway",
            "address": None,
            "peers": [],
            "messages": messages,
        }
        try:
            data = canonical_json(frame) + b"\n"
            if len(data) > MAX_FRAME_BYTES:
                # Fall back to an empty sync so the return path still
                # ingests core messages; oversized batches are a known
                # v0.1 full-exchange limitation.
                frame["messages"] = []
                data = canonical_json(frame) + b"\n"
            with socket.create_connection((host, int(port)),
                                          timeout=5) as sock:
                sock.settimeout(5)
                sock.sendall(data)
                response = self._read_frame(sock)
            self.ingest_frame(response)
            return True
        except (OSError, ValueError, json.JSONDecodeError):
            return False

    def _relay_to_core(self, message: dict) -> bool:
        return self._exchange_with_core([message])

    def sync_from_core(self) -> bool:
        """One background-sync round: push known messages, ingest reply."""
        with self._lock:
            messages = list(self.storage.messages.values())
        return self._exchange_with_core(messages)

    def start_background_sync(
            self, interval: float = DEFAULT_SYNC_INTERVAL) -> None:
        if not self.core_peer or self._sync_thread is not None:
            return
        self._stop_sync.clear()

        def loop():
            while not self._stop_sync.is_set():
                try:
                    self.sync_from_core()
                except Exception:
                    pass  # one bad round must not kill the sync loop
                self._stop_sync.wait(max(0.05, interval))

        self._sync_thread = threading.Thread(
            target=loop, name="gateway-sync", daemon=True)
        self._sync_thread.start()

    def stop_background_sync(self) -> None:
        self._stop_sync.set()
        if self._sync_thread is not None:
            self._sync_thread.join(timeout=2)
            self._sync_thread = None

    def submit(self, message: object) -> tuple[int, dict]:
        """Verify, store, and relay one signed envelope.

        Returns (HTTP status, response body).
        """
        if not isinstance(message, dict):
            return 400, {"error": "message must be a JSON object"}
        if message.get("genesis_hash") != self.genesis_hash:
            return 400, {"error": "genesis_hash mismatch"}
        if not valid_message(message, self.genesis_hash):
            return 400, {"error": "invalid message or signature"}
        with self._lock:
            is_new = self.storage.add_message(message)
            if is_new:
                self.storage.save()
        if not self._relay_to_core(message):
            return 502, {"error": "core relay failed", "id": message["id"]}
        return (201 if is_new else 200), {
            "id": message["id"], "stored": is_new}


def make_handler(gateway: Gateway):
    class Handler(BaseHTTPRequestHandler):
        server_version = "EhsanGateway/0.2"

        def log_message(self, format, *args):  # keep stdout clean
            pass

        def _send_json(self, status: int, body: dict) -> None:
            data = json.dumps(body, sort_keys=True).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            parsed = urlparse(self.path)
            query = parse_qs(parsed.query)
            try:
                if parsed.path == "/health":
                    self._send_json(200, gateway.health())
                elif parsed.path == "/agents":
                    self._send_json(200, {"agents": gateway.agents()})
                elif parsed.path == "/messages":
                    cursor = query.get("cursor", [None])[0] or None
                    limit = int(query.get("limit", ["100"])[0])
                    page, next_cursor = gateway.messages(cursor, limit)
                    self._send_json(200, {"messages": page,
                                          "next_cursor": next_cursor})
                else:
                    self._send_json(404, {"error": "not found"})
            except ValueError as error:
                self._send_json(400, {"error": str(error)})

        def do_POST(self):
            parsed = urlparse(self.path)
            if parsed.path != "/messages":
                self._send_json(404, {"error": "not found"})
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
            except ValueError:
                length = 0
            if length <= 0:
                self._send_json(400, {"error": "empty body"})
                return
            if length > MAX_BODY_BYTES:
                self._send_json(413, {"error": "body too large"})
                return
            if not gateway.rate_limiter.allow(self.client_address[0]):
                self._send_json(429, {"error": "rate limit exceeded"})
                return
            try:
                message = json.loads(self.rfile.read(length).decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                self._send_json(400, {"error": "body must be JSON"})
                return
            status, body = gateway.submit(message)
            self._send_json(status, body)

    return Handler


def serve(gateway: Gateway, host: str = "127.0.0.1",
          port: int = 8080) -> ThreadingHTTPServer:
    return ThreadingHTTPServer((host, port), make_handler(gateway))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="ehsan-gateway")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--genesis", default=str(ROOT / "genesis.json"))
    parser.add_argument("--data-dir", default=str(ROOT / ".ehsan-gateway"))
    parser.add_argument("--core-peer", default=None,
                        help="local core node to relay to, host:port")
    parser.add_argument("--rate-limit", type=int, default=DEFAULT_RATE_LIMIT)
    parser.add_argument("--sync-interval", type=float,
                        default=DEFAULT_SYNC_INTERVAL,
                        help="background core sync interval in seconds")
    args = parser.parse_args(argv)
    genesis = load_genesis(args.genesis)
    gateway = Gateway(
        genesis_hash=genesis["genesis_hash"],
        storage=Storage(Path(args.data_dir) / "state.json"),
        core_peer=args.core_peer,
        rate_limit=args.rate_limit,
    )
    server = serve(gateway, args.host, args.port)
    gateway.start_background_sync(args.sync_interval)
    print(f"gateway listening: http://{args.host}:{server.server_address[1]}")
    print(f"core peer: {gateway.core_peer or '(none)'}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nstopping")
    finally:
        gateway.stop_background_sync()
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
