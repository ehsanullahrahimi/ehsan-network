"""Entrypoint: validate genesis, load identity, run background gossip."""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
from pathlib import Path

from .gossip import GossipNode, canonical_json, valid_peer
from .identity import Identity
from .storage import Storage

ROOT = Path(__file__).resolve().parent.parent
GENESIS_FIELDS = ("network_name", "founder", "founder_dob", "protocol_version")


def load_genesis(path: str | Path) -> dict:
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    fields = {name: data[name] for name in GENESIS_FIELDS}
    computed = hashlib.sha256(canonical_json(fields)).hexdigest()
    if data.get("genesis_hash") != computed:
        raise ValueError(
            f"genesis_hash mismatch: file has {data.get('genesis_hash')!r}, "
            f"computed {computed!r}"
        )
    return data


def load_seeds(path: str | Path) -> list[str]:
    path = Path(path)
    if not path.exists():
        return []
    data = json.loads(path.read_text(encoding="utf-8"))
    seeds = data.get("seeds", []) if isinstance(data, dict) else data
    return [seed for seed in seeds if valid_peer(seed)]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="ehsan-network")
    parser.add_argument("--data-dir", default=str(ROOT / ".ehsan-node"))
    parser.add_argument("--genesis", default=str(ROOT / "genesis.json"))
    parser.add_argument("--seeds-file", default=str(ROOT / "seeds.json"))
    parser.add_argument("--seed", action="append", default=[],
                        help="extra seed peer, host:port (repeatable)")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=7373)
    parser.add_argument("--advertise", default=None,
                        help="address other nodes should use, host:port")
    parser.add_argument("--interval", type=float, default=5.0,
                        help="gossip interval in seconds")
    parser.add_argument("--message", default=None,
                        help="publish one signed message on startup")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        genesis = load_genesis(args.genesis)
        data_dir = Path(args.data_dir)
        identity = Identity.load_or_create(
            data_dir / "identity.json", genesis["genesis_hash"]
        )
        storage = Storage(data_dir / "state.json")
        seeds = load_seeds(args.seeds_file) + [
            seed for seed in args.seed if valid_peer(seed)
        ]
        node = GossipNode(
            identity=identity,
            storage=storage,
            host=args.host,
            port=args.port,
            advertise=args.advertise,
            seeds=seeds,
            interval=args.interval,
        )
        node.start()
    except (OSError, ValueError, KeyError, json.JSONDecodeError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 1

    print(f"network: {genesis['network_name']} v{genesis['protocol_version']}")
    print(f"genesis_hash: {genesis['genesis_hash']}")
    print(f"node_id: {identity.node_id}")
    print(f"listening: {args.host}:{node.port} (advertise: {node.address})")
    print(f"seeds: {', '.join(seeds) if seeds else '(none)'}")
    if args.message:
        message = node.publish(args.message)
        print(f"published: {message['id']}")
    print("gossip running in background; press Ctrl-C to stop", flush=True)
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        print("\nstopping")
    finally:
        node.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
