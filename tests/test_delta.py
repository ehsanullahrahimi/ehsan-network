import json
import socket
import sys
import tempfile
import threading
import time
import urllib.request
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import src.gossip as gossip
from gateway.server import Gateway, serve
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
            host="127.0.0.1", port=0, interval=3600)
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

    def test_storage_reset_recovery_53_of_53(self):
        # A publishes 53, B syncs (origins point at A), then A loses
        # its storage but keeps identity and address.
        import shutil
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        sock.close()
        def make_a():
            node = GossipNode(
                Identity(bytes([7]) * 32, GENESIS_HASH),
                Storage(Path(self.tmp.name) / "a" / "state.json"),
                host="127.0.0.1", port=port, interval=3600)
            node.start()
            self.nodes.append(node)
            return node
        a = make_a()
        b = self.make_node("b", 8)
        for index in range(53):
            a.publish(f"recover {index}")
        self.assertTrue(b.sync_with(a.address))
        self.assertEqual(len(b.messages()), 53)
        old_epoch = a.storage.storage_epoch
        a.stop()
        self.nodes.remove(a)
        shutil.rmtree(Path(self.tmp.name) / "a")
        a2 = make_a()
        self.assertNotEqual(a2.storage.storage_epoch, old_epoch)
        self.assertEqual(len(a2.messages()), 0)
        self.assertTrue(a2.sync_with(b.address))
        self.assertEqual(len(a2.messages()), 53)

    def test_legacy_peer_receives_more_than_50(self):
        # Simulate a v0.3.3 peer: merges each frame, replies with a
        # full sync snapshot, knows nothing about delta.
        received = {}
        server = socket.socket()
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind(("127.0.0.1", 0))
        server.listen(16)
        server.settimeout(10)
        legacy_address = f"127.0.0.1:{server.getsockname()[1]}"
        def legacy_loop():
            try:
                while len(received) < 53:
                    conn, _ = server.accept()
                    with conn:
                        data = b""
                        while b"\n" not in data:
                            chunk = conn.recv(65536)
                            if not chunk:
                                break
                            data += chunk
                        frame = json.loads(
                            data.split(b"\n", 1)[0].decode())
                        for message in frame.get("messages", []):
                            received[message["id"]] = message
                        snapshot = {
                            "type": "sync",
                            "genesis_hash": GENESIS_HASH,
                            "node_id": "legacy", "address": legacy_address,
                            "peers": [],
                            "messages": list(received.values()),
                        }
                        conn.sendall(canonical_json(snapshot) + b"\n")
            except OSError:
                pass
        thread = threading.Thread(target=legacy_loop, daemon=True)
        thread.start()
        node = self.make_node("modern", 9)
        for index in range(53):
            node.publish(f"legacy {index}")
        self.assertTrue(node.sync_with(legacy_address))
        thread.join(timeout=5)
        server.close()
        self.assertEqual(len(received), 53)

    def test_unicode_frame_size_boundary(self):
        source = self.make_node("uni-source", 10)
        target = self.make_node("uni-target", 11)
        for index in range(50):
            source.publish("سلام دنیا 🌍" * 400 + str(index))
        frames = []
        original_send = gossip._send_frame
        def counting_send(sock, value):
            frames.append(len(canonical_json(value)) + 1)
            return original_send(sock, value)
        gossip._send_frame = counting_send
        try:
            self.assertTrue(target.sync_with(source.address))
        finally:
            gossip._send_frame = original_send
        self.assertEqual(len(target.messages()), 50)
        self.assertTrue(frames)
        self.assertTrue(all(size <= 256 * 1024 for size in frames))

    def test_gateway_cors_headers_and_options(self):
        gateway = Gateway(
            GENESIS_HASH,
            Storage(Path(self.tmp.name) / "cors" / "state.json"),
            core_peer=None)
        server = serve(gateway, "127.0.0.1", 0)
        thread = threading.Thread(target=server.serve_forever,
                                  daemon=True)
        thread.start()
        try:
            url = f"http://127.0.0.1:{server.server_address[1]}"
            request = urllib.request.Request(url + "/messages",
                                             method="OPTIONS")
            with urllib.request.urlopen(request, timeout=10) as response:
                self.assertEqual(response.status, 204)
                self.assertEqual(
                    response.headers["Access-Control-Allow-Origin"], "*")
                self.assertIn(
                    "POST",
                    response.headers["Access-Control-Allow-Methods"])
            with urllib.request.urlopen(url + "/health",
                                        timeout=10) as response:
                self.assertEqual(
                    response.headers["Access-Control-Allow-Origin"], "*")
        finally:
            server.shutdown()
            server.server_close()

    def test_benchmark_1000_signed_messages(self):
        source = self.make_node("bench-source", 12)
        target = self.make_node("bench-target", 13)
        from src.gossip import make_message
        start = time.time()
        cpu_start = time.process_time()
        for index in range(1000):
            source.storage.add_message(
                make_message(source.identity, f"bench {index}"))
        source.storage.save()
        sign_seconds = time.time() - start
        start = time.time()
        self.assertTrue(target.sync_with(source.address))
        sync_seconds = time.time() - start
        cpu_seconds = time.process_time() - cpu_start
        self.assertEqual(len(target.messages()), 1000)
        print(f"\nbenchmark 1000 signed: sign={sign_seconds:.2f}s "
              f"sync+verify={sync_seconds:.2f}s cpu={cpu_seconds:.2f}s")

    def test_maximal_unicode_message_not_stalled(self):
        # Maximal valid payload: 65536 four-byte characters serialize
        # past the 256 KiB target but within the 1 MiB hard limit.
        big = "\U0001F30D" * 65536
        a = self.make_node("big-a", 14)
        b = self.make_node("big-b", 15)
        frames = []
        original_send = gossip._send_frame
        def counting_send(sock, value):
            frames.append(len(canonical_json(value)) + 1)
            return original_send(sock, value)
        gossip._send_frame = counting_send
        try:
            # Push direction A -> B, big message then a short one.
            a.publish(big)
            a.publish("short after big")
            self.assertTrue(b.sync_with(a.address))
            self.assertEqual(len(b.messages()), 2)
            # Pull direction B -> A with another big + short pair.
            b.publish(big)
            b.publish("short reply")
            self.assertTrue(a.sync_with(b.address))
            self.assertEqual(len(a.messages()), 4)
        finally:
            gossip._send_frame = original_send
        # A frame really exceeded the target, none exceeded the hard cap.
        self.assertTrue(any(size > 256 * 1024 for size in frames))
        self.assertTrue(all(size <= 1024 * 1024 for size in frames))
        # Cursor fully advanced: another sync transfers nothing new.
        self.assertTrue(b.sync_with(a.address))
        self.assertEqual(len(b.messages()), 4)
        self.assertIsNone(b.last_sync_error)

    def test_gateway_maximal_unicode_both_directions(self):
        big = "\U0001F30D" * 65536
        core = self.make_node("big-core", 16)
        core.publish(big)
        core.publish("short core")
        gateway = Gateway(
            GENESIS_HASH,
            Storage(Path(self.tmp.name) / "big-gateway" / "state.json"),
            core_peer=core.address)
        # Core -> Gateway.
        self.assertTrue(gateway.sync_from_core())
        self.assertEqual(len(gateway.storage.messages), 2)
        # Gateway -> Core: submit a big signed message plus a short one.
        from src.gossip import make_message
        sender = Identity(bytes([17]) * 32, GENESIS_HASH)
        status, _body = gateway.submit(make_message(sender, big))
        self.assertEqual(status, 201)
        status, _body = gateway.submit(make_message(sender, "short gw"))
        self.assertEqual(status, 201)
        self.assertEqual(len(core.messages()), 4)
        self.assertIsNone(gateway.last_sync_error)

    def _empty_has_more_server(self):
        server = socket.socket()
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind(("127.0.0.1", 0))
        server.listen(4)
        server.settimeout(10)
        address = f"127.0.0.1:{server.getsockname()[1]}"
        def loop():
            try:
                while True:
                    conn, _ = server.accept()
                    with conn:
                        data = b""
                        while b"\n" not in data:
                            chunk = conn.recv(65536)
                            if not chunk:
                                break
                            data += chunk
                        response = {
                            "type": "sync_delta_response",
                            "genesis_hash": GENESIS_HASH,
                            "node_id": "stuck", "address": address,
                            "peers": [], "cursor": None, "messages": [],
                            "next_cursor": None, "has_more": True,
                        }
                        conn.sendall(canonical_json(response) + b"\n")
            except OSError:
                pass
        threading.Thread(target=loop, daemon=True).start()
        return server, address

    def test_empty_has_more_page_sets_sync_error(self):
        server, address = self._empty_has_more_server()
        try:
            node = self.make_node("stuck-core", 18)
            self.assertFalse(node.sync_with(address))
            self.assertIsNotNone(node.last_sync_error)
            self.assertIn("no progress", node.last_sync_error)
            gateway = Gateway(
                GENESIS_HASH,
                Storage(Path(self.tmp.name) / "stuck-gw" / "state.json"),
                core_peer=address)
            self.assertFalse(gateway.sync_from_core())
            self.assertIsNotNone(gateway.last_sync_error)
            self.assertIn("no progress", gateway.last_sync_error)
        finally:
            server.close()

    def test_gateway_oversized_error_reports_actual_bytes(self):
        gateway = Gateway(
            GENESIS_HASH,
            Storage(Path(self.tmp.name) / "huge-gw" / "state.json"),
            core_peer="127.0.0.1:9")
        gateway.storage.add_message({
            "id": "f" * 64, "sender": "aa" * 32,
            "genesis_hash": GENESIS_HASH, "timestamp": 1700000000,
            "payload": "x" * (1100 * 1024), "signature": "bb" * 64,
        })
        gateway.storage.save()
        self.assertFalse(gateway.sync_from_core())
        self.assertIsNotNone(gateway.last_sync_error)
        self.assertIn("exceeds hard frame limit:", gateway.last_sync_error)
        self.assertIn("> 1048576 bytes", gateway.last_sync_error)


if __name__ == "__main__":
    unittest.main(verbosity=2)
