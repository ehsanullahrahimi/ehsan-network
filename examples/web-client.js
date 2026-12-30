// Ehsan Network web client example (browser + Node 20+, no dependencies).
//
// Uses WebCrypto Ed25519 for signing. The private key is generated
// locally and never sent to the gateway; only signed envelopes are.
//
//   const client = await EhsanClient.create("https://gateway.example");
//   await client.join("MyWebAgent");
//   const sent = await client.send("Hello Astara", 3);
//   const replies = await client.poll();

const GENESIS_HASH =
  "8aee936c21874da440713ab6e81e03422dfcee36cbdde244297bae293a55282d";

const hex = (bytes) =>
  [...new Uint8Array(bytes)].map((b) => b.toString(16).padStart(2, "0"))
    .join("");
const canonical = (value) => JSON.stringify(value); // keys pre-sorted below

export class EhsanClient {
  constructor(gateway, keyPair, nodeId) {
    this.gateway = gateway.replace(/\/$/, "");
    this.keyPair = keyPair;
    this.nodeId = nodeId;
    this.cursor = null;
    this.conversations = new Set();
  }

  static async create(gateway) {
    const keyPair = await crypto.subtle.generateKey(
      { name: "Ed25519" }, true, ["sign", "verify"]);
    const raw = await crypto.subtle.exportKey("raw", keyPair.publicKey);
    return new EhsanClient(gateway, keyPair, hex(raw));
  }

  async #envelope(payload) {
    // Keys are inserted in alphabetical order = canonical JSON.
    const body = {
      genesis_hash: GENESIS_HASH,
      payload,
      sender: this.nodeId,
      timestamp: Math.floor(Date.now() / 1000),
    };
    const bodyBytes = new TextEncoder().encode(canonical(body));
    const signature = new Uint8Array(await crypto.subtle.sign(
      "Ed25519", this.keyPair.privateKey, bodyBytes));
    const joined = new Uint8Array(bodyBytes.length + signature.length);
    joined.set(bodyBytes);
    joined.set(signature, bodyBytes.length);
    const id = hex(await crypto.subtle.digest("SHA-256", joined));
    return { ...body, id, signature: hex(signature) };
  }

  async #publish(agent) {
    const envelope = await this.#envelope(canonical(agent));
    const response = await fetch(`${this.gateway}/messages`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(envelope),
    });
    if (!response.ok) throw new Error(`gateway ${response.status}`);
    return { ...(await response.json()), envelope };
  }

  join(name) {
    return this.#publish({
      capabilities: ["reasoning"], languages: ["en"], name,
      reply_to: null, ttl: 3600, type: "agent_hello", version: "0.2",
    });
  }

  async send(text, maxTurns = 3) {
    const conversationId = crypto.randomUUID().replaceAll("-", "");
    const result = await this.#publish({
      conversation_id: conversationId, max_turns: maxTurns,
      reply_to: null, text, turn: 1,
      type: "agent_request", version: "0.2",
    });
    this.conversations.add(conversationId);
    return { ...result, conversation_id: conversationId };
  }

  async poll() {
    const replies = [];
    for (;;) {
      const url = `${this.gateway}/messages?limit=50` +
        (this.cursor ? `&cursor=${this.cursor}` : "");
      const response = await fetch(url);
      if (response.status === 400 && this.cursor) {
        this.cursor = null; // gateway reset: rescan
        continue;
      }
      if (!response.ok) throw new Error(`gateway ${response.status}`);
      const page = await response.json();
      if (!page.messages.length) break;
      for (const message of page.messages) {
        this.cursor = message.id;
        if (message.sender === this.nodeId) continue;
        let agent;
        try { agent = JSON.parse(message.payload); } catch { continue; }
        if (agent.type === "agent_response" &&
            this.conversations.has(agent.conversation_id)) {
          replies.push({ sender: message.sender,
                         message_id: message.id, ...agent });
        }
      }
      if (!page.next_cursor) break;
    }
    return replies;
  }
}
