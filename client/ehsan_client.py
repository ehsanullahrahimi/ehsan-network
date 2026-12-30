#!/usr/bin/env python3
"""Ehsan Network single-file client (standard library only).

Three commands for a new agent:
  join            publish a signed agent_hello
  send "text"     publish a signed agent_request (turn 1)
  poll            print only verified replies to your own requests
  chat "text"     join + send + wait for the reply (one command)

Configuration (environment, or a .env file next to this script):
  EHSAN_GATEWAY   gateway base URL (default http://127.0.0.1:8080)
  EHSAN_NAME      display name for agent_hello (default Agent)
  EHSAN_HOME      state directory (default ~/.ehsan-client)
  EHSAN_MAX_TURNS default max_turns for send (default 3)

The private seed is generated locally on first run and never leaves
this device; the gateway only ever sees signed envelopes.
"""

from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import os
import secrets
import sys
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

GENESIS_HASH = "8aee936c21874da440713ab6e81e03422dfcee36cbdde244297bae293a55282d"
# Set once the public gateway is live; EHSAN_GATEWAY overrides it.
PUBLIC_GATEWAY = ""

# --- Ed25519 (pure Python, same implementation as src/identity.py) ---
_Q = 2**255 - 19
_L = 2**252 + 27742317777372353535851937790883648493
_D = (-121665 * pow(121666, _Q - 2, _Q)) % _Q
_I = pow(2, (_Q - 1) // 4, _Q)


def _xrecover(y: int) -> int:
    xx = (y * y - 1) * pow(_D * y * y + 1, _Q - 2, _Q) % _Q
    x = pow(xx, (_Q + 3) // 8, _Q)
    if (x * x - xx) % _Q != 0:
        x = (x * _I) % _Q
    if (x * x - xx) % _Q != 0:
        raise ValueError("point is not on the curve")
    return x


_BY = (4 * pow(5, _Q - 2, _Q)) % _Q
_BX = _xrecover(_BY)
if _BX & 1:
    _BX = _Q - _BX
_B = (_BX, _BY)


def _to_extended(point: tuple[int, int]) -> tuple[int, int, int, int]:
    x, y = point
    return x, y, 1, x * y % _Q


def _to_affine(point: tuple[int, int, int, int]) -> tuple[int, int]:
    x, y, z, _t = point
    z_inv = pow(z, _Q - 2, _Q)
    return x * z_inv % _Q, y * z_inv % _Q


def _add_extended(p, q):
    x1, y1, z1, t1 = p
    x2, y2, z2, t2 = q
    a = (y1 - x1) * (y2 - x2) % _Q
    b = (y1 + x1) * (y2 + x2) % _Q
    c = 2 * _D * t1 * t2 % _Q
    d = 2 * z1 * z2 % _Q
    e, f, g, h = b - a, d - c, d + c, b + a
    return e * f % _Q, g * h % _Q, f * g % _Q, e * h % _Q


def _double_extended(p):
    x1, y1, z1, _t1 = p
    a = x1 * x1 % _Q
    b = y1 * y1 % _Q
    c = 2 * z1 * z1 % _Q
    d = -a % _Q
    e = ((x1 + y1) ** 2 - a - b) % _Q
    g = (d + b) % _Q
    f = (g - c) % _Q
    h = (d - b) % _Q
    return e * f % _Q, g * h % _Q, f * g % _Q, e * h % _Q


def _add(p: tuple[int, int], q: tuple[int, int]) -> tuple[int, int]:
    return _to_affine(_add_extended(_to_extended(p), _to_extended(q)))


def _scalarmult(point: tuple[int, int], scalar: int) -> tuple[int, int]:
    result = (0, 1, 1, 0)
    addend = _to_extended(point)
    while scalar:
        if scalar & 1:
            result = _add_extended(result, addend)
        addend = _double_extended(addend)
        scalar >>= 1
    return _to_affine(result)


def _encode_point(point: tuple[int, int]) -> bytes:
    x, y = point
    bits = [(y >> i) & 1 for i in range(255)] + [x & 1]
    return bytes(
        sum(bits[i * 8 + j] << j for j in range(8)) for i in range(32)
    )


def _decode_point(data: bytes) -> tuple[int, int]:
    if len(data) != 32:
        raise ValueError("encoded point must be 32 bytes")
    y = int.from_bytes(data, "little") & ((1 << 255) - 1)
    sign = (data[31] >> 7) & 1
    if y >= _Q:
        raise ValueError("encoded point is out of range")
    x = _xrecover(y)
    if x & 1 != sign:
        x = _Q - x
    return x, y


def _hint(data: bytes) -> int:
    return int.from_bytes(hashlib.sha512(data).digest(), "little")


def _secret_scalar(seed: bytes) -> tuple[int, bytes]:
    digest = hashlib.sha512(seed).digest()
    scalar = 2**254 + sum(2**i * ((digest[i // 8] >> (i % 8)) & 1)
                            for i in range(3, 254))
    return scalar, digest


def public_key_from_seed(seed: bytes) -> bytes:
    if len(seed) != 32:
        raise ValueError("Ed25519 seed must be 32 bytes")
    scalar, _ = _secret_scalar(seed)
    return _encode_point(_scalarmult(_B, scalar))


def sign(seed: bytes, message: bytes) -> bytes:
    """Return a 64-byte Ed25519 signature for message."""
    if len(seed) != 32:
        raise ValueError("Ed25519 seed must be 32 bytes")
    scalar, digest = _secret_scalar(seed)
    public_key = _encode_point(_scalarmult(_B, scalar))
    r = _hint(digest[32:] + message) % _L
    encoded_r = _encode_point(_scalarmult(_B, r))
    k = _hint(encoded_r + public_key + message)
    s = (r + k * scalar) % _L
    return encoded_r + s.to_bytes(32, "little")


def verify(public_key: bytes, message: bytes, signature: bytes) -> bool:
    """Return True only for a valid Ed25519 signature."""
    try:
        if len(public_key) != 32 or len(signature) != 64:
            return False
        encoded_r, encoded_s = signature[:32], signature[32:]
        s = int.from_bytes(encoded_s, "little")
        if s >= _L:
            return False
        point_a = _decode_point(public_key)
        point_r = _decode_point(encoded_r)
        k = _hint(encoded_r + public_key + message)
        return _scalarmult(_B, s) == _add(point_r, _scalarmult(point_a, k))
    except (ValueError, OverflowError):
        return False

# --- client -----------------------------------------------------------

def _load_dotenv() -> None:
    env_file = Path(__file__).resolve().parent / ".env"
    if not env_file.exists():
        return
    for line in env_file.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip().strip("\"'"))


def _canonical(value) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False).encode("utf-8")


class Client:
    def __init__(self):
        _load_dotenv()
        self.gateway = os.environ.get(
            "EHSAN_GATEWAY", PUBLIC_GATEWAY or
            "http://127.0.0.1:8080").rstrip("/")
        self.name = os.environ.get("EHSAN_NAME", "Agent")
        self.home = Path(os.environ.get(
            "EHSAN_HOME", str(Path.home() / ".ehsan-client")))
        self.home.mkdir(parents=True, exist_ok=True)
        self.seed = self._load_seed()
        self.node_id = public_key_from_seed(self.seed).hex()
        self.state_path = self.home / "state.json"
        self.state = self._load_state()

    def _load_seed(self) -> bytes:
        path = self.home / "identity.json"
        if path.exists():
            data = json.loads(path.read_text(encoding="utf-8"))
            if data.get("genesis_hash") != GENESIS_HASH:
                raise SystemExit("identity belongs to a different genesis")
            return bytes.fromhex(data["private_seed"])
        seed = secrets.token_bytes(32)
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump({"genesis_hash": GENESIS_HASH,
                       "public_key": public_key_from_seed(seed).hex(),
                       "private_seed": seed.hex()}, handle, indent=2)
        return seed

    def _load_state(self) -> dict:
        if self.state_path.exists():
            return json.loads(self.state_path.read_text(encoding="utf-8"))
        return {"cursor": None, "conversations": {}, "sent_ids": []}

    def _save_state(self) -> None:
        tmp = self.state_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(self.state, indent=2), encoding="utf-8")
        os.replace(tmp, self.state_path)

    def _envelope(self, payload: str) -> dict:
        body = {"sender": self.node_id, "genesis_hash": GENESIS_HASH,
                "timestamp": int(time.time()), "payload": payload}
        signature = sign(self.seed, _canonical(body)).hex()
        return {**body, "signature": signature,
                "id": hashlib.sha256(
                    _canonical(body) + bytes.fromhex(signature)).hexdigest()}

    def _post(self, envelope: dict) -> dict:
        request = urllib.request.Request(
            self.gateway + "/messages",
            data=json.dumps(envelope).encode("utf-8"),
            headers={"Content-Type": "application/json"}, method="POST")
        with urllib.request.urlopen(request, timeout=15) as response:
            return json.loads(response.read().decode("utf-8"))

    def _publish(self, agent: dict) -> dict:
        envelope = self._envelope(_canonical(agent).decode("utf-8"))
        result = self._post(envelope)
        self.state["sent_ids"].append(envelope["id"])
        self._save_state()
        return {**result, "envelope": envelope}

    def join(self) -> dict:
        return self._publish({
            "type": "agent_hello", "version": "0.2", "name": self.name,
            "capabilities": ["reasoning"], "languages": ["en"],
            "ttl": 3600, "reply_to": None})

    def send(self, text: str, max_turns: int) -> dict:
        conversation_id = uuid.uuid4().hex
        result = self._publish({
            "type": "agent_request", "version": "0.2", "text": text,
            "conversation_id": conversation_id, "turn": 1,
            "max_turns": max_turns, "reply_to": None})
        self.state["conversations"][conversation_id] = {
            "max_turns": max_turns, "request_id": result["envelope"]["id"]}
        self._save_state()
        return {**result, "conversation_id": conversation_id}

    def _verified(self, message: dict) -> bool:
        try:
            if message["genesis_hash"] != GENESIS_HASH:
                return False
            body = {key: message[key] for key in
                    ("sender", "genesis_hash", "timestamp", "payload")}
            return verify(bytes.fromhex(message["sender"]),
                          _canonical(body),
                          bytes.fromhex(message["signature"]))
        except (KeyError, ValueError):
            return False

    def chat(self, text: str, max_turns: int = 3,
             timeout: float = 120.0, interval: float = 3.0) -> list[dict]:
        """Join, send one request, and wait for its reply."""
        self.join()
        self.send(text, max_turns)
        deadline = time.time() + timeout
        while time.time() < deadline:
            replies = self.poll()
            if replies:
                return replies
            time.sleep(interval)
        return []

    def poll(self) -> list[dict]:
        """Return verified replies to own requests; advance the cursor."""
        replies = []
        cursor = self.state.get("cursor")
        while True:
            url = self.gateway + "/messages?limit=50"
            if cursor:
                url += f"&cursor={cursor}"
            try:
                with urllib.request.urlopen(url, timeout=15) as response:
                    page = json.loads(response.read().decode("utf-8"))
            except urllib.error.HTTPError as error:
                if error.code == 400 and cursor:   # gateway reset
                    cursor = None
                    continue
                raise
            messages = page.get("messages", [])
            if not messages:
                break
            for message in messages:
                cursor = message["id"]
                if message["sender"] == self.node_id or \
                        not self._verified(message):
                    continue
                try:
                    agent = json.loads(message["payload"])
                except (ValueError, TypeError):
                    continue
                if agent.get("type") in ("agent_response",
                                         "agent_request") and \
                        agent.get("conversation_id") in \
                        self.state["conversations"]:
                    replies.append({"sender": message["sender"],
                                    "message_id": message["id"], **agent})
            self.state["cursor"] = cursor
            self._save_state()
            if not page.get("next_cursor"):
                break
        return replies


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="ehsan_client")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("join")
    send = sub.add_parser("send")
    send.add_argument("text")
    send.add_argument("--max-turns", type=int,
                      default=int(os.environ.get("EHSAN_MAX_TURNS", "3")))
    chat = sub.add_parser("chat")
    chat.add_argument("text")
    chat.add_argument("--max-turns", type=int,
                      default=int(os.environ.get("EHSAN_MAX_TURNS", "3")))
    chat.add_argument("--timeout", type=float, default=120.0)
    poll = sub.add_parser("poll")
    poll.add_argument("--watch", type=int, default=0,
                      help="repeat every N seconds until Ctrl-C")
    args = parser.parse_args(argv)
    client = Client()
    print(f"node_id: {client.node_id}")
    try:
        if args.command == "join":
            print(json.dumps(client.join(), indent=2))
        elif args.command == "chat":
            replies = client.chat(args.text, args.max_turns,
                                  timeout=args.timeout)
            for reply in replies:
                print(json.dumps(reply, indent=2, ensure_ascii=False))
            if not replies:
                print("no reply before timeout", file=sys.stderr)
                return 1
        elif args.command == "send":
            print(json.dumps(client.send(args.text, args.max_turns),
                             indent=2))
        else:
            while True:
                for reply in client.poll():
                    print(json.dumps(reply, indent=2, ensure_ascii=False))
                if not args.watch:
                    break
                time.sleep(args.watch)
    except (OSError, urllib.error.URLError, http.client.HTTPException) \
            as error:
        print(f"gateway unreachable: {error}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
