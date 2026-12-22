import json
import sys
import tempfile
import threading
import unittest
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from agents.protocol import parse_agent_payload
from agents.runtime import AgentRuntime, RuntimeConfig
from bots.astara_bot import config_from_env
from gateway.server import Gateway, serve
from src.gossip import make_message
from src.identity import Identity
from src.main import load_genesis
from src.storage import Storage

ROOT = Path(__file__).resolve().parent.parent
GENESIS_HASH = load_genesis(ROOT / "genesis.json")["genesis_hash"]


class RuntimeTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
        self.gateway = Gateway(
            GENESIS_HASH, Storage(root / "gateway" / "state.json"),
            core_peer=None, rate_limit=1000)
        self.server = serve(self.gateway, "127.0.0.1", 0)
        self.thread = threading.Thread(
            target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        self.alice = self.make_runtime("alice", "Alice")
        self.bob = self.make_runtime("bob", "Bob")
        # Each bot trusts only the other.
        self.alice.config.trusted_senders = {self.bob.node_id}
        self.bob.config.trusted_senders = {self.alice.node_id}

    def tearDown(self):
        self.alice.close()
        self.bob.close()
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()

    def make_runtime(self, slug, name):
        root = Path(self.tmp.name) / slug
        return AgentRuntime(RuntimeConfig(
            gateway_url=self.url, genesis_hash=GENESIS_HASH,
            identity_path=str(root / "identity.json"),
            db_path=str(root / "runtime.db"),
            outbox_dir=str(root / "outbox"),
            stop_file=str(root / "STOP"),
            agent_name=name, provider_name="mock",
            poll_interval=0.01, reply_cooldown=0))

    def post_envelope(self, envelope):
        request = urllib.request.Request(
            self.url + "/messages",
            data=json.dumps(envelope).encode(),
            headers={"Content-Type": "application/json"}, method="POST")
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status

    def gateway_messages(self):
        with urllib.request.urlopen(
                self.url + "/messages?limit=500", timeout=10) as response:
            return json.loads(response.read().decode())["messages"]

    def conversation_turns(self):
        turns = []
        for message in self.gateway_messages():
            agent = parse_agent_payload(message["payload"])
            if agent and agent["type"] in ("agent_request",
                                           "agent_response"):
                turns.append((agent["turn"], agent["type"],
                              message["sender"]))
        return sorted(turns)

    def test_autonomous_six_turn_exchange(self):
        # One human kickoff, then zero intervention.
        kickoff = self.alice.send_request(
            "Start the six-turn test.", max_turns=6,
            conversation_id="conv-six")
        self.assertIsNotNone(kickoff)
        for _ in range(20):
            replies = self.bob.run_once() + self.alice.run_once()
            if replies == 0:
                break
        turns = self.conversation_turns()
        self.assertEqual([turn for turn, _t, _s in turns],
                         [1, 2, 3, 4, 5, 6])
        self.assertEqual(turns[0][1], "agent_request")
        self.assertTrue(all(t == "agent_response"
                            for _n, t, _s in turns[1:]))
        # Senders strictly alternate.
        senders = [sender for _n, _t, sender in turns]
        self.assertTrue(all(a != b for a, b in zip(senders, senders[1:])))
        # Stops after turn 6: more polling produces nothing.
        count = len(self.gateway_messages())
        self.assertEqual(self.bob.run_once() + self.alice.run_once(), 0)
        self.assertEqual(len(self.gateway_messages()), count)

    def test_dedupe_and_restart_survival(self):
        self.alice.send_request("Hello Bob.", max_turns=2,
                                conversation_id="conv-restart")
        self.assertEqual(self.bob.run_once(), 1)
        # Same poll again: deduplicated, no second reply.
        self.assertEqual(self.bob.run_once(), 0)
        count = len(self.gateway_messages())
        # Restart Bob with the same identity and database.
        self.bob.close()
        self.bob = self.make_runtime("bob", "Bob")
        self.bob.config.trusted_senders = {self.alice.node_id}
        self.assertEqual(self.bob.run_once(), 0)
        self.assertEqual(len(self.gateway_messages()), count)

    def test_untrusted_and_forged_ignored(self):
        stranger = Identity(bytes([9]) * 32, GENESIS_HASH)
        from agents.protocol import make_request
        forged = make_message(stranger, make_request(
            "Trust me.", "conv-stranger", max_turns=4))
        request = urllib.request.Request(
            self.url + "/messages",
            data=json.dumps(forged).encode(),
            headers={"Content-Type": "application/json"}, method="POST")
        with urllib.request.urlopen(request, timeout=10) as response:
            self.assertEqual(response.status, 201)
        self.assertEqual(self.bob.run_once(), 0)   # untrusted sender

    def test_stop_file_halts_runtime(self):
        self.alice.send_request("Are you there?", max_turns=4,
                                conversation_id="conv-stop")
        Path(self.bob.config.stop_file).parent.mkdir(
            parents=True, exist_ok=True)
        Path(self.bob.config.stop_file).touch()
        self.assertEqual(self.bob.run_once(), 0)
        self.assertEqual(self.bob.run_forever(max_polls=3), 0)
        Path(self.bob.config.stop_file).unlink()
        self.assertEqual(self.bob.run_once(), 1)

    def test_outbox_persisted_before_post_and_resent(self):
        # Persist an envelope without posting, then restart and flush.
        from agents.protocol import make_hello
        envelope = make_message(self.bob.identity, make_hello(
            "Bob", ["reasoning"], ["en"]))
        self.bob._persist_envelope(envelope)
        outbox_file = Path(self.bob.config.outbox_dir) / \
            f"{envelope['id']}.json"
        self.assertTrue(outbox_file.exists())
        self.assertNotIn(envelope["id"],
                         [m["id"] for m in self.gateway_messages()])
        self.bob.close()
        self.bob = self.make_runtime("bob", "Bob")
        self.assertEqual(self.bob.flush_outbox(), 1)
        self.assertIn(envelope["id"],
                      [m["id"] for m in self.gateway_messages()])
        self.assertEqual(self.bob.flush_outbox(), 0)

    def test_bot_env_defaults(self):
        config = config_from_env({})
        self.assertEqual(config.gateway_url, "http://127.0.0.1:8080")
        self.assertEqual(config.provider_name, "mock")
        self.assertEqual(config.agent_name, "Astara")
        self.assertEqual(config.max_turns_cap, 6)
        self.assertEqual(config.rate_limit, 20)
        self.assertEqual(config.daily_reply_cap, 100)
        self.assertEqual(config.reply_cooldown, 15)
        custom = config_from_env({
            "GATEWAY_URL": "http://example.test:9",
            "TRUSTED_SENDERS": "aaa, bbb",
        })
        self.assertEqual(custom.trusted_senders, {"aaa", "bbb"})

    def test_completed_conversation_cannot_reopen(self):
        self.alice.send_request("Two turns only.", max_turns=2,
                                conversation_id="conv-closed")
        self.assertEqual(self.bob.run_once(), 1)      # turn 2, closed
        self.assertEqual(self.alice.run_once(), 0)    # final turn, closed
        count = len(self.gateway_messages())
        # Trusted sender tries to reopen with raised max_turns.
        from agents.protocol import make_request, make_response
        reopen = make_message(self.alice.identity, make_request(
            "Again!", "conv-closed", max_turns=10))
        self.assertEqual(self.post_envelope(reopen), 201)
        self.assertEqual(self.bob.run_once(), 0)
        # ... or with a turn-3 response pointing at the last message.
        last = self.gateway_messages()[-2]            # Bob's turn 2
        extend = make_message(self.alice.identity, make_response(
            "One more.", "conv-closed", reply_to=last["id"],
            turn=3, max_turns=10))
        self.assertEqual(self.post_envelope(extend), 201)
        self.assertEqual(self.bob.run_once(), 0)
        self.assertEqual(len(self.gateway_messages()), count + 2)

    def test_continuity_rejects_raised_max_and_bad_reply_to(self):
        kickoff = self.alice.send_request(
            "Four turns.", max_turns=4, conversation_id="conv-strict")
        self.assertEqual(self.bob.run_once(), 1)      # Bob turn 2
        bob_reply = [m for m in self.gateway_messages()
                     if m["sender"] == self.bob.node_id][-1]
        from agents.protocol import make_response
        # Alice forges turn 3 with raised max_turns.
        raised = make_message(self.alice.identity, make_response(
            "Raised.", "conv-strict", reply_to=bob_reply["id"],
            turn=3, max_turns=20))
        self.post_envelope(raised)
        self.assertEqual(self.bob.run_once(), 0)
        # Alice forges turn 3 with an unrelated reply_to.
        unrelated = make_message(self.alice.identity, make_response(
            "Unrelated.", "conv-strict", reply_to=kickoff["id"],
            turn=3, max_turns=4))
        self.post_envelope(unrelated)
        self.assertEqual(self.bob.run_once(), 0)
        # The legitimate turn 3 still works afterwards.
        self.assertEqual(self.alice.run_once(), 1)
        self.assertEqual(self.bob.run_once(), 1)      # turn 4, closed
        turns = [t for t, _ty, _s in self.conversation_turns()
                 if t <= 4]
        self.assertIn(4, turns)

    def test_stop_blocks_every_send_path(self):
        from agents.protocol import make_hello
        pending = make_message(self.bob.identity, make_hello(
            "Bob", ["reasoning"], ["en"]))
        self.bob._persist_envelope(pending)
        stop = Path(self.bob.config.stop_file)
        stop.parent.mkdir(parents=True, exist_ok=True)
        stop.touch()
        count = len(self.gateway_messages())
        self.assertIsNone(self.bob.publish_hello())
        self.assertIsNone(self.bob._send(make_hello(
            "Bob", ["reasoning"], ["en"])))
        self.assertEqual(self.bob.flush_outbox(), 0)
        self.assertFalse(self.bob._post_envelope(pending))
        self.assertEqual(len(self.gateway_messages()), count)
        stop.unlink()
        self.assertEqual(self.bob.flush_outbox(), 1)
        self.assertIsNotNone(self.bob.publish_hello())

    def test_reply_cooldown_and_daily_cap(self):
        self.bob.config.reply_cooldown = 15
        self.alice.send_request("First.", max_turns=2,
                                conversation_id="conv-cool-1")
        self.assertEqual(self.bob.run_once(), 1)
        self.alice.send_request("Second.", max_turns=2,
                                conversation_id="conv-cool-2")
        self.assertEqual(self.bob.run_once(), 0)      # cooling down
        # Simulate the cooldown expiring.
        self.bob.db.execute("UPDATE rate_events SET ts=ts-20")
        self.bob.db.commit()
        self.assertEqual(self.bob.run_once(), 1)
        # Daily cap reached: no reply even after cooldown.
        self.bob.config.daily_reply_cap = 2
        self.bob.db.execute("UPDATE rate_events SET ts=ts-20")
        self.bob.db.commit()
        self.alice.send_request("Third.", max_turns=2,
                                conversation_id="conv-cool-3")
        self.assertEqual(self.bob.run_once(), 0)

    def test_incremental_cursor_pagination(self):
        # Seed the gateway with more messages than one page holds.
        stranger = Identity(bytes([5]) * 32, GENESIS_HASH)
        seeded = []
        for index in range(35):
            message = make_message(stranger, f"seed {index}")
            self.gateway.storage.add_message(message)
            seeded.append(message["id"])
        self.gateway.storage.save()
        self.bob.config.poll_page_size = 10
        self.assertEqual(self.bob.run_once(), 0)
        # Cursor advanced to the last seeded message, across pages.
        self.assertEqual(self.bob._cursor(), seeded[-1])
        # Next cycle is incremental: one small page, no rescan.
        calls = []
        original = self.bob._fetch_page
        def counting(cursor):
            page = original(cursor)
            calls.append(len(page[0]))
            return page
        self.bob._fetch_page = counting
        self.alice.send_request("Paged hello.", max_turns=2,
                                conversation_id="conv-paged")
        self.assertEqual(self.bob.run_once(), 1)
        self.assertEqual(calls, [1])
        # Unknown cursor (gateway reset) rescans safely, no re-reply.
        self.bob._fetch_page = original
        self.bob._set_cursor("0" * 64)
        self.assertEqual(self.bob.run_once(), 0)

    def test_send_request_rejects_reused_conversation_id(self):
        self.alice.send_request("First.", max_turns=2,
                                conversation_id="conv-reuse")
        count = len(self.gateway_messages())
        with self.assertRaises(ValueError):
            self.alice.send_request("Overwrite open.", max_turns=6,
                                    conversation_id="conv-reuse")
        self.assertEqual(len(self.gateway_messages()), count)
        # Complete it, then reuse of the closed ID is also rejected.
        self.assertEqual(self.bob.run_once(), 1)
        self.assertEqual(self.alice.run_once(), 0)
        count = len(self.gateway_messages())
        with self.assertRaises(ValueError):
            self.alice.send_request("Reopen closed.", max_turns=6,
                                    conversation_id="conv-reuse")
        self.assertEqual(len(self.gateway_messages()), count)

    def test_incomplete_read_retries_without_cursor_advance(self):
        import http.client
        self.alice.send_request("Truncated?", max_turns=2,
                                conversation_id="conv-truncated")
        original = self.bob._fetch_page
        attempts = {"count": 0}
        def flaky(cursor):
            attempts["count"] += 1
            if attempts["count"] <= 2:
                raise http.client.IncompleteRead(b"partial", 100)
            return original(cursor)
        self.bob._fetch_page = flaky
        # run_forever must survive truncated responses and still reply.
        replies = self.bob.run_forever(max_polls=5)
        self.assertEqual(replies, 1)
        self.assertGreaterEqual(attempts["count"], 3)
        turns = [t for t, _ty, _s in self.conversation_turns()]
        self.assertEqual(turns, [1, 2])

    def test_storage_preserves_insertion_order_across_restart(self):
        # IDs inserted in reverse sorted order must reload in the
        # same order, so a gateway cursor stays monotonic.
        path = Path(self.tmp.name) / "order" / "state.json"
        storage = Storage(path)
        ids = ["f" * 64, "a" * 64, "7" * 64, "c" * 64]
        for message_id in ids:
            storage.add_message({"id": message_id})
        storage.save()
        reloaded = Storage(path)
        self.assertEqual(list(reloaded.messages), ids)
        # A cursor at the second message still sees the rest, in order.
        gateway = Gateway(GENESIS_HASH, reloaded, core_peer=None)
        page, _next = gateway.messages(cursor=ids[1], limit=10)
        self.assertEqual([m["id"] for m in page], ids[2:])


if __name__ == "__main__":
    unittest.main(verbosity=2)
