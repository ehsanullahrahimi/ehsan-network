import json
import socket
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import src.gossip as gossip
from gateway.server import Gateway
from src.gossip import GossipNode, canonical_json
from src.identity import Identity
from src.main import load_genesis
from src.storage import Storage

ROOT = Path(__file__).resolve().parent.parent
GENESIS_HASH = load_genesis(ROOT / "genesis.json")["genesis_hash"]


class DeltaTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.nodes = []

    def tearDown(self):
        for node in self.nodes:
            node.stop()
        self.tmp.cleanup()

    def make_node(self, slug, seed_byte):
        node = GossipNode(
            Identity(bytes([seed_byte]) * 32, GENESIS_HASH),
            Storage(Path(self.tmp.name) / slug / "state.json"),
            host="127.0.0.1", port=0, interval=60)
        node.start()
        self.nodes.append(node)
        return node

    def test_delta_sync_10000_messages_bounded_no_duplicates(self):
        source = self.make_node("source", 1)
        target = self.make_node("target", 2)
        total = 10000
        for index in range(total):
            source.storage.add_message({
                "id": f"{index:064x}", "sender": "aa" * 32,
                "genesis_hash": GENESIS_HASH, "timestamp": 1700000000,
                "payload": f"message {index}", "signature": "bb" * 64,
            })
        source.storage.save()

        # Signature verification is covered by the core tests; here we
        # measure delta transport, paging, and cursor behaviour only.
        original_valid = gossip.valid_message
        gossip.valid_message = lambda message, genesis: True
        frames = []
        original_send = gossip._send_frame
        def counting_send(sock, value):
            frames.append((len(canonical_json(value)) + 1,
                           len(value.get("messages", []))))
            return original_send(sock, value)
        gossip._send_frame = counting_send
        try:
            self.assertTrue(target.sync_with(source.address))
            self.assertEqual(len(target.messages()), total)
            # Every frame respects the 256 KB page cap.
            self.assertTrue(all(size <= 256 * 1024
                                for size, _count in frames))
            self.assertTrue(all(count <= 50
                                for _size, count in frames))
            # Exactly the history crossed once: no duplicate resends.
            self.assertEqual(sum(count for _size, count in frames),
                             total)
            # A second sync transfers no history at all.
            frames.clear()
            self.assertTrue(target.sync_with(source.address))
            self.assertEqual(sum(count for _size, count in frames), 0)
            self.assertEqual(len(target.messages()), total)
        finally:
            gossip.valid_message = original_valid
            gossip._send_frame = original_send

    def test_delta_real_signed_messages_and_cursor_persistence(self):
        source = self.make_node("signed-source", 3)
        target = self.make_node("signed-target", 4)
        for index in range(120):
            source.publish(f"signed {index}")
        self.assertTrue(target.sync_with(source.address))
        self.assertEqual(len(target.messages()), 120)
        cursor = target.storage.get_peer_cursor(source.address, "recv")
        self.assertEqual(cursor, source.messages()[-1]["id"])
        # Cursor survives a storage reload.
        reloaded = Storage(target.storage.path)
        self.assertEqual(
            reloaded.get_peer_cursor(source.address, "recv"), cursor)
        # New message only: one more sync adds exactly one.
        source.publish("one more")
        self.assertTrue(target.sync_with(source.address))
        self.assertEqual(len(target.messages()), 121)

    def test_legacy_sync_frame_still_answered(self):
        node = self.make_node("legacy", 5)
        node.publish("legacy hello")
        frame = {
            "type": "sync", "genesis_hash": GENESIS_HASH,
            "node_id": "legacy-peer", "address": None,
            "peers": [], "messages": [],
        }
        host, port = node.address.rsplit(":", 1)
        with socket.create_connection((host, int(port)), timeout=5) as sock:
            sock.sendall(canonical_json(frame) + b"\n")
            data = b""
            while b"\n" not in data:
                chunk = sock.recv(65536)
                if not chunk:
                    break
                data += chunk
        response = json.loads(data.split(b"\n", 1)[0].decode())
        self.assertEqual(response["type"], "sync")
        self.assertEqual(len(response["messages"]), 1)

    def test_gateway_delta_sync_with_core(self):
        core = self.make_node("core", 6)
        for index in range(120):
            core.publish(f"core {index}")
        gateway = Gateway(
            GENESIS_HASH,
            Storage(Path(self.tmp.name) / "gateway" / "state.json"),
            core_peer=core.address)
        self.assertTrue(gateway.sync_from_core())
        self.assertEqual(len(gateway.storage.messages), 120)
        self.assertTrue(gateway.sync_from_core())
        self.assertEqual(len(gateway.storage.messages), 120)
        cursor = gateway.storage.get_peer_cursor(core.address, "recv")
        self.assertEqual(cursor, core.messages()[-1]["id"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
