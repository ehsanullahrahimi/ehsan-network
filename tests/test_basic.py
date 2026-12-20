"""Basic v0.1 tests. Run: python3 tests/test_basic.py"""

import hashlib
import json
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from src.gossip import GossipNode, canonical_json, valid_message
from src.identity import Identity, sign, verify
from src.main import GENESIS_FIELDS, load_genesis
from src.storage import Storage


class IdentityTest(unittest.TestCase):
    def test_sign_and_verify(self):
        seed = bytes(range(32))
        identity = Identity(seed, "genesis")
        signature = identity.sign(b"hello")
        self.assertTrue(verify(identity.public_key, b"hello", signature))
        self.assertFalse(verify(identity.public_key, b"tampered", signature))
        self.assertFalse(verify(identity.public_key, b"hello", b"\x00" * 64))

    def test_rfc8032_vector(self):
        # RFC 8032 TEST 1: empty message.
        seed = bytes.fromhex(
            "9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60"
        )
        public_key = bytes.fromhex(
            "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"
        )
        signature = bytes.fromhex(
            "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e06522490155"
            "5fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b"
        )
        self.assertEqual(Identity(seed, "genesis").public_key, public_key)
        self.assertEqual(sign(seed, b""), signature)
        self.assertTrue(verify(public_key, b"", signature))

    def test_identity_persistence_and_genesis_binding(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "identity.json"
            first = Identity.load_or_create(path, "hash-a")
            second = Identity.load_or_create(path, "hash-a")
            self.assertEqual(first.node_id, second.node_id)
            with self.assertRaises(ValueError):
                Identity.load_or_create(path, "hash-b")


class GenesisTest(unittest.TestCase):
    def test_genesis_hash(self):
        genesis = load_genesis(ROOT / "genesis.json")
        fields = {name: genesis[name] for name in GENESIS_FIELDS}
        computed = hashlib.sha256(canonical_json(fields)).hexdigest()
        self.assertEqual(genesis["genesis_hash"], computed)
        self.assertEqual(genesis["network_name"], "Ehsan Network")
        self.assertEqual(genesis["protocol_version"], "0.1")

    def test_tampered_genesis_is_rejected(self):
        genesis = json.loads((ROOT / "genesis.json").read_text())
        genesis["founder"] = "Someone Else"
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "genesis.json"
            path.write_text(json.dumps(genesis))
            with self.assertRaises(ValueError):
                load_genesis(path)


class GossipTest(unittest.TestCase):
    def test_two_local_nodes_exchange_message_automatically(self):
        genesis_hash = load_genesis(ROOT / "genesis.json")["genesis_hash"]
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            node_a = GossipNode(
                Identity.load_or_create(tmp / "a" / "identity.json", genesis_hash),
                Storage(tmp / "a" / "state.json"),
                host="127.0.0.1",
                port=0,
                interval=0.1,
            )
            node_a.start()
            node_b = GossipNode(
                Identity.load_or_create(tmp / "b" / "identity.json", genesis_hash),
                Storage(tmp / "b" / "state.json"),
                host="127.0.0.1",
                port=0,
                seeds=[node_a.address],
                interval=0.1,
            )
            try:
                node_b.start()
                message = node_a.publish("hello from A")
                self.assertTrue(valid_message(message, genesis_hash))
                deadline = time.time() + 5
                while time.time() < deadline:
                    if any(m["id"] == message["id"] for m in node_b.messages()):
                        break
                    time.sleep(0.05)
                received = [m for m in node_b.messages()
                            if m["id"] == message["id"]]
                self.assertEqual(len(received), 1)
                self.assertEqual(received[0]["payload"], "hello from A")
                # Peer discovery: B learned A, A learned B from B's frame.
                self.assertIn(node_a.address, node_b.peers())
                self.assertIn(node_b.address, node_a.peers())
                # State survived on disk.
                reloaded = Storage(tmp / "b" / "state.json")
                self.assertIn(message["id"], reloaded.messages)
            finally:
                node_b.stop()
                node_a.stop()


class RobustnessTest(unittest.TestCase):
    def test_dead_peer_and_malformed_frame_do_not_crash(self):
        genesis_hash = load_genesis(ROOT / "genesis.json")["genesis_hash"]
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            node = GossipNode(
                Identity.load_or_create(tmp / "identity.json", genesis_hash),
                Storage(tmp / "state.json"),
                host="127.0.0.1",
                port=0,
                interval=0.1,
            )
            # Unreachable peer (nothing listening): returns False, no raise.
            self.assertFalse(node.sync_with("127.0.0.1:1", timeout=1))
            # Malformed frame types are ignored, not fatal.
            bad = {"genesis_hash": genesis_hash, "peers": 123,
                   "messages": "nope", "address": None}
            self.assertEqual(node._merge(bad), 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
