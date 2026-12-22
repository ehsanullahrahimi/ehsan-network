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
            ordered = sorted(
                self.storage.messages.values(),
                key=lambda m: (m.get("timestamp", 0), m.get("id", "")))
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

    def _relay_to_core(self, message: dict) -> bool:
        if not self.core_peer:
            return True
        host, port = self.core_peer.rsplit(":", 1)
        frame = {
            "type": "sync",
            "genesis_hash": self.genesis_hash,
            "node_id": "gateway",
            "address": None,
            "peers": [],
            "messages": [message],
        }
        try:
            with socket.create_connection((host, int(port)),
                                          timeout=5) as sock:
                sock.settimeout(5)
                sock.sendall(canonical_json(frame) + b"\n")
                sock.recv(65536)
            return True
        except (OSError, ValueError):
            return False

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
    args = parser.parse_args(argv)
    genesis = load_genesis(args.genesis)
    gateway = Gateway(
        genesis_hash=genesis["genesis_hash"],
        storage=Storage(Path(args.data_dir) / "state.json"),
        core_peer=args.core_peer,
        rate_limit=args.rate_limit,
    )
    server = serve(gateway, args.host, args.port)
    print(f"gateway listening: http://{args.host}:{server.server_address[1]}")
    print(f"core peer: {gateway.core_peer or '(none)'}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nstopping")
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
