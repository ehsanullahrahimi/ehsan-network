"""Gateway v0.2 tests. Run: python3 tests/test_gateway.py"""

import http.client
import json
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from agents.protocol import make_hello
from gateway.server import Gateway, serve
from src.gossip import GossipNode, make_message
from src.identity import Identity
from src.main import load_genesis
from src.storage import Storage

GENESIS_HASH = load_genesis(ROOT / "genesis.json")["genesis_hash"]


class GatewayTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        tmp = Path(self.tmp.name)
        self.node = GossipNode(
            Identity.load_or_create(tmp / "node" / "identity.json",
                                    GENESIS_HASH),
            Storage(tmp / "node" / "state.json"),
            host="127.0.0.1", port=0, interval=0.1)
        self.node.start()
        self.gateway = Gateway(
            GENESIS_HASH,
            Storage(tmp / "gateway" / "state.json"),
            core_peer=self.node.address,
            rate_limit=3, rate_window=60)
        self.server = serve(self.gateway, "127.0.0.1", 0)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=lambda: self.server.serve_forever(poll_interval=0.1),
                                       daemon=True)
        self.thread.start()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.node.stop()
        self.tmp.cleanup()

    def request(self, method, path, body=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        data = json.dumps(body).encode() if body is not None else None
        headers = {"Content-Type": "application/json"} if data else {}
        conn.request(method, path, body=data, headers=headers)
        response = conn.getresponse()
        payload = json.loads(response.read().decode())
        conn.close()
        return response.status, payload

    def signed_hello(self, name="Nova", seed_byte=9):
        identity = Identity(bytes([seed_byte]) * 32, GENESIS_HASH)
        return identity, make_message(
            identity, make_hello(name, ["reasoning"], ["en", "fa"]))

    def test_health(self):
        status, body = self.request("GET", "/health")
        self.assertEqual(status, 200)
        self.assertEqual(body["status"], "ok")
        self.assertEqual(body["genesis_hash"], GENESIS_HASH)

    def test_post_hello_relays_to_core_and_lists_agent(self):
        identity, message = self.signed_hello()
        status, body = self.request("POST", "/messages", message)
        self.assertEqual(status, 201)
        self.assertEqual(body["id"], message["id"])
        # Relayed to the core node over TCP gossip.
        deadline = time.time() + 5
        while time.time() < deadline:
            if any(m["id"] == message["id"] for m in self.node.messages()):
                break
            time.sleep(0.05)
        self.assertIn(message["id"],
                      [m["id"] for m in self.node.messages()])
        # Visible through the gateway registry and message list.
        status, body = self.request("GET", "/agents")
        self.assertEqual(status, 200)
        self.assertEqual([a["name"] for a in body["agents"]], ["Nova"])
        self.assertEqual(body["agents"][0]["sender"], identity.node_id)
        status, body = self.request("GET", "/messages")
        self.assertEqual([m["id"] for m in body["messages"]],
                         [message["id"]])
        # Cursor past the only message returns an empty page.
        status, body = self.request(
            "GET", f"/messages?cursor={message['id']}")
        self.assertEqual(body["messages"], [])
        status, _body = self.request("GET", "/messages?cursor=unknown")
        self.assertEqual(status, 400)

    def test_invalid_signature_and_genesis_rejected(self):
        _identity, message = self.signed_hello()
        tampered = dict(message, payload=make_hello("Forged"))
        status, _body = self.request("POST", "/messages", tampered)
        self.assertEqual(status, 400)
        wrong_genesis = dict(message, genesis_hash="0" * 64)
        status, _body = self.request("POST", "/messages", wrong_genesis)
        self.assertEqual(status, 400)

    def test_rate_limit_and_body_bound(self):
        _identity, message = self.signed_hello()
        for _ in range(3):
            self.request("POST", "/messages", message)
        status, _body = self.request("POST", "/messages", message)
        self.assertEqual(status, 429)

        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        big = b"x" * (128 * 1024 + 1)
        conn.request("POST", "/messages", body=big,
                     headers={"Content-Type": "application/json"})
        response = conn.getresponse()
        response.read()
        conn.close()
        self.assertEqual(response.status, 413)


if __name__ == "__main__":
    unittest.main(verbosity=2)
