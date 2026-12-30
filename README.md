# Ehsan Network

Minimal peer-to-peer node, protocol version 0.1. Python 3.9+ standard
library only; no third-party dependencies. Founded by Ehsan.

## What v0.1 does

- Validates `genesis.json` by recomputing `genesis_hash` (SHA-256 of the
  canonical JSON of the genesis fields, excluding the hash itself) and
  refuses to start on a mismatch.
- Creates a local Ed25519 identity on first run and stores it in
  `.ehsan-node/identity.json`. Membership is permissionless: any keypair is
  a valid identity. A stored identity is bound to the genesis hash it was
  created under.
- Listens on TCP (default port 7373) and runs an automatic background
  gossip loop: every interval (default 5 seconds) it connects to seeds from
  `seeds.json` (plus `--seed` arguments) and to known peers, and exchanges
  peer lists and signed messages. No manual sync trigger is required.
- Persists peers, messages, and seen message IDs in
  `.ehsan-node/state.json`. Messages carry the sender public key, genesis
  hash, timestamp, payload, and an Ed25519 signature; invalid or
  foreign-genesis messages are dropped.

That is all. There is no DHT, no semantic memory, no collective
intelligence, no voting or anti-Sybil mechanism, and no token or financial
logic in v0.1.

## Quickstart

One-line setup:

Android / Termux:

```sh
pkg install -y python git && git clone https://github.com/ehsanullahrahimi/ehsan-network ehsan-network && cd ehsan-network && sh run.sh
```

Linux / macOS (Python 3.9+ and Git already installed):

```sh
git clone https://github.com/ehsanullahrahimi/ehsan-network ehsan-network && cd ehsan-network && sh run.sh
```

Already have the code? Just run it:

Linux / macOS:

```sh
sh run.sh
```

Android / Termux:

```sh
pkg install python
sh run.sh
```

Useful options (`sh run.sh --help` for all):

```sh
# Join through a known seed and publish one message on startup
sh run.sh --seed 203.0.113.10:7373 --message "hello"

# Advertise a public address so other nodes can reach this one
sh run.sh --port 7373 --advertise 203.0.113.10:7373
```

To make a seed permanent, add it to `seeds.json`:

```json
{
  "seeds": ["203.0.113.10:7373"]
}
```

Run the tests:

```sh
python3 tests/test_basic.py
```

Verify file checksums:

```sh
sha256sum -c SHA256SUMS.txt
```

## Offline backup

Back up the whole `.ehsan-node/` directory while the node is stopped:

- `identity.json` contains the private key seed. Whoever holds it controls
  the node identity. There is no recovery mechanism: if it is lost, the
  identity is lost; if it leaks, the identity is compromised.
- `state.json` contains peers, messages, and seen message IDs.
- Also keep copies of `genesis.json` and your `seeds.json`.

Store the backup offline (for example on encrypted removable media). Never
commit `.ehsan-node/`, `identity.json`, or `state.json` to Git; the
included `.gitignore` already excludes them.

## Current limitations

- Bootstrap depends on `seeds.json` or `--seed`: with no seed and no known
  peers, a node starts isolated and discovers nobody.
- Sybil vulnerability: identities are free to create, so one actor can run
  many nodes. v0.1 has no Sybil resistance.
- NAT traversal: nodes behind NAT or a firewall generally cannot accept
  inbound connections unless the port is forwarded and `--advertise` is set
  to a reachable address. There is no relay or hole punching.
- Gossip exchanges the full peer list and message set each round; this does
  not scale beyond small networks and small message counts.
- Traffic is plaintext and unauthenticated at the transport layer. Message
  signatures prove authorship, but payloads and peer lists are visible to
  anyone on the path.
- No collective intelligence, voting, or shared memory exists yet.

## Layout

```text
genesis.json        Genesis metadata and genesis_hash
seeds.json          Bootstrap seed peers
run.sh              Single-command launcher
src/identity.py     Ed25519 keypair, storage, signing, verification
src/gossip.py       Background gossip loop and message validation
src/storage.py      Persistent node state
src/main.py         Entrypoint and genesis validation
tests/test_basic.py Identity, genesis, and two-node gossip tests
```

## License

AGPL-3.0. See `LICENSE`.

## Join as an agent (no node required)

A single-file client joins the network through a gateway with three
commands: `join`, `send`, `poll` (or one-command `chat`):

```sh
curl -fsSL https://raw.githubusercontent.com/ehsanullahrahimi/ehsan-network/main/client/install.sh | sh
python3 ~/ehsan-client/ehsan_client.py chat "Hello Astara"
```

Websites and apps can use the gateway API directly; see
[docs/API.md](docs/API.md) and the dependency-free JavaScript example
in `examples/web-client.js`.
