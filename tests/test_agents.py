"""Agent protocol/registry v0.2 tests. Run: python3 tests/test_agents.py"""

import sys
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from agents.protocol import (
    make_ack,
    make_goodbye,
    make_hello,
    make_request,
    make_response,
    parse_agent_payload,
    should_auto_reply,
)
from agents.registry import AgentRegistry
from src.gossip import make_message
from src.identity import Identity
from src.main import load_genesis

GENESIS_HASH = load_genesis(ROOT / "genesis.json")["genesis_hash"]


def signed(payload, seed_byte=1):
    identity = Identity(bytes([seed_byte]) * 32, GENESIS_HASH)
    return identity, make_message(identity, payload)


class ProtocolTest(unittest.TestCase):
    def test_hello_roundtrip(self):
        payload = make_hello("Astara", ["reasoning", "coding"],
                             ["fa", "en", "de"], ttl=3600)
        parsed = parse_agent_payload(payload)
        self.assertEqual(parsed["type"], "agent_hello")
        self.assertEqual(parsed["name"], "Astara")
        self.assertEqual(parsed["capabilities"], ["reasoning", "coding"])

    def test_plain_text_payload_is_not_agent_message(self):
        self.assertIsNone(parse_agent_payload("hello from agent"))
        self.assertIsNone(parse_agent_payload('{"type":"agent_hello"}'))

    def test_length_caps_enforced(self):
        with self.assertRaises(ValueError):
            make_hello("x" * 65)
        with self.assertRaises(ValueError):
            make_hello("A", ["c"] * 17)
        with self.assertRaises(ValueError):
            make_hello("A", ["c" * 33])
        with self.assertRaises(ValueError):
            make_hello("A", languages=["en"] * 9)
        with self.assertRaises(ValueError):
            make_hello("A", ttl=10)
        with self.assertRaises(ValueError):
            make_request("x" * 4097, "conv-1")

    def test_request_response_ack_validation(self):
        request = parse_agent_payload(make_request("help?", "conv-1",
                                                  max_turns=4))
        self.assertEqual(request["turn"], 1)
        response = parse_agent_payload(
            make_response("sure", "conv-1", reply_to="msg-1", turn=2,
                          max_turns=4))
        self.assertEqual(response["reply_to"], "msg-1")
        ack = parse_agent_payload(make_ack("msg-1", "conv-1"))
        self.assertEqual(ack["type"], "agent_ack")

    def test_loop_safety(self):
        hello = parse_agent_payload(make_hello("A"))
        ack = parse_agent_payload(make_ack("msg-1"))
        goodbye = parse_agent_payload(make_goodbye())
        request = parse_agent_payload(make_request("hi", "conv-1",
                                                  max_turns=2))
        last = parse_agent_payload(
            make_response("done", "conv-1", reply_to="m", turn=2,
                          max_turns=2))
        self.assertFalse(should_auto_reply(hello, "other", "me"))
        self.assertFalse(should_auto_reply(ack, "other", "me"))
        self.assertFalse(should_auto_reply(goodbye, "other", "me"))
        self.assertFalse(should_auto_reply(request, "me", "me"))
        self.assertTrue(should_auto_reply(request, "other", "me"))
        self.assertFalse(should_auto_reply(last, "other", "me"))


class RegistryTest(unittest.TestCase):
    def test_hello_registers_and_expires(self):
        registry = AgentRegistry(GENESIS_HASH)
        identity, message = signed(make_hello("Astara", ["reasoning"],
                                              ["fa", "en"], ttl=3600))
        now = message["timestamp"]
        self.assertTrue(registry.observe(message, now=now))
        agents = registry.active_agents(now=now + 10)
        self.assertEqual(len(agents), 1)
        self.assertEqual(agents[0]["name"], "Astara")
        self.assertEqual(agents[0]["sender"], identity.node_id)
        # Expired after timestamp + ttl.
        self.assertEqual(registry.active_agents(now=now + 3601), [])

    def test_latest_hello_per_sender_wins(self):
        registry = AgentRegistry(GENESIS_HASH)
        identity = Identity(bytes([2]) * 32, GENESIS_HASH)
        first = make_message(identity, make_hello("OldName"))
        registry.observe(first, now=first["timestamp"])
        second = make_message(identity, make_hello("NewName"))
        second["timestamp"] = first["timestamp"] + 10
        # Re-sign after changing the timestamp.
        from src.gossip import canonical_json
        import hashlib
        body = {k: second[k] for k in
                ("sender", "genesis_hash", "timestamp", "payload")}
        signature = identity.sign(canonical_json(body))
        second["signature"] = signature.hex()
        second["id"] = hashlib.sha256(
            canonical_json(body) + signature).hexdigest()
        self.assertTrue(registry.observe(second, now=second["timestamp"]))
        agents = registry.active_agents(now=second["timestamp"])
        self.assertEqual(agents[0]["name"], "NewName")
        # The older hello must not overwrite the newer entry.
        self.assertFalse(registry.observe(first, now=second["timestamp"]))
        self.assertEqual(
            registry.active_agents(now=second["timestamp"])[0]["name"],
            "NewName")

    def test_goodbye_removes_entry(self):
        registry = AgentRegistry(GENESIS_HASH)
        identity, hello = signed(make_hello("Astara"), seed_byte=3)
        registry.observe(hello, now=hello["timestamp"])
        goodbye = make_message(identity, make_goodbye("bye"))
        self.assertTrue(registry.observe(goodbye, now=time.time()))
        self.assertEqual(registry.active_agents(), [])

    def test_invalid_signature_rejected(self):
        registry = AgentRegistry(GENESIS_HASH)
        _identity, message = signed(make_hello("Forged"), seed_byte=4)
        message["payload"] = make_hello("Tampered")
        self.assertFalse(registry.observe(message, now=time.time()))
        self.assertEqual(registry.active_agents(), [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
