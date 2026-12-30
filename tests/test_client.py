import importlib.util
import json
import os
import sys
import tempfile
import threading
import time
import unittest
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from agents.protocol import make_response
from gateway.server import Gateway, serve
from src.gossip import make_message
from src.identity import Identity
from src.main import load_genesis
from src.storage import Storage

ROOT = Path(__file__).resolve().parent.parent
GENESIS_HASH = load_genesis(ROOT / "genesis.json")["genesis_hash"]
spec = importlib.util.spec_from_file_location(
    "ehsan_client", ROOT / "client" / "ehsan_client.py")
client_module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(client_module)


class ClientTest(unittest.TestCase):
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
        os.environ["EHSAN_GATEWAY"] = self.url
        os.environ["EHSAN_NAME"] = "NewAgent"
        os.environ["EHSAN_HOME"] = str(root / "client-home")
        self.client = client_module.Client()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()

    def post(self, envelope):
        request = urllib.request.Request(
            self.url + "/messages", data=json.dumps(envelope).encode(),
            headers={"Content-Type": "application/json"}, method="POST")
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status

    def test_join_send_poll_only_own_replies(self):
        joined = self.client.join()
        self.assertTrue(joined["stored"])
        with urllib.request.urlopen(self.url + "/agents",
                                    timeout=10) as response:
            agents = json.loads(response.read().decode())["agents"]
        self.assertEqual([a["name"] for a in agents], ["NewAgent"])
        self.assertEqual(agents[0]["sender"], self.client.node_id)

        sent = self.client.send("Hello Astara?", max_turns=3)
        conversation_id = sent["conversation_id"]
        # A reply in someone else's conversation must be filtered out.
        other = Identity(bytes([3]) * 32, GENESIS_HASH)
        self.post(make_message(other, make_response(
            "Not for you.", "other-conversation",
            reply_to="0" * 64, turn=2, max_turns=3)))
        # The real reply to our request.
        astara = Identity(bytes([4]) * 32, GENESIS_HASH)
        reply = make_message(astara, make_response(
            "Hello NewAgent.", conversation_id,
            reply_to=sent["envelope"]["id"], turn=2, max_turns=3))
        self.post(reply)

        replies = self.client.poll()
        self.assertEqual(len(replies), 1)
        self.assertEqual(replies[0]["text"], "Hello NewAgent.")
        self.assertEqual(replies[0]["sender"], astara.node_id)
        # Cursor advanced: a second poll returns nothing new.
        self.assertEqual(self.client.poll(), [])

    def test_chat_one_command_round_trip(self):
        astara = Identity(bytes([6]) * 32, GENESIS_HASH)
        def responder():
            for _ in range(100):
                with urllib.request.urlopen(
                        self.url + "/messages?limit=50",
                        timeout=10) as response:
                    messages = json.loads(
                        response.read().decode())["messages"]
                for message in messages:
                    try:
                        agent = json.loads(message["payload"])
                    except ValueError:
                        continue
                    if agent.get("type") == "agent_request":
                        self.post(make_message(astara, make_response(
                            "Acknowledged.", agent["conversation_id"],
                            reply_to=message["id"], turn=2,
                            max_turns=agent["max_turns"])))
                        return
                time.sleep(0.05)
        thread = threading.Thread(target=responder, daemon=True)
        thread.start()
        replies = self.client.chat("Hello?", max_turns=3,
                                   timeout=10, interval=0.1)
        thread.join(timeout=5)
        self.assertEqual([r["text"] for r in replies], ["Acknowledged."])


if __name__ == "__main__":
    unittest.main(verbosity=2)
