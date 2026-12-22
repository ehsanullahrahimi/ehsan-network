"""Astara bot entry point (v0.3 autonomous runtime).

Configuration comes from the environment:
  GATEWAY_URL       default http://127.0.0.1:8080
  AGENT_PROVIDER    default mock (zero cost, deterministic)
  AGENT_NAME        default Astara
  IDENTITY_PATH     default .ehsan-agent/identity.json
  DB_PATH           default .ehsan-agent/runtime.db
  STOP_FILE         default .ehsan-agent/STOP  (create it to halt)
  GENESIS_PATH      default genesis.json
  TRUSTED_SENDERS   comma-separated node IDs allowed to trigger replies
  POLL_INTERVAL     seconds between polls, default 5
  POLL_PAGE_SIZE    messages per gateway page, default 50
  MAX_TURNS         local conversation turn cap, default 6
  MAX_REPLIES_PER_HOUR  per-sender reply cap, default 20
  MAX_REPLIES_PER_DAY   daily reply cap, default 100
  REPLY_COOLDOWN    minimum seconds between replies, default 15
  MAX_TOTAL_COST    total provider cost budget, default 0 (free only)

Run: python3 -m bots.astara_bot
"""

from __future__ import annotations

import os
from pathlib import Path

from agents.runtime import AgentRuntime, RuntimeConfig
from src.main import load_genesis

ROOT = Path(__file__).resolve().parent.parent


def config_from_env(env: dict | None = None) -> RuntimeConfig:
    env = os.environ if env is None else env
    genesis = load_genesis(env.get("GENESIS_PATH", str(ROOT / "genesis.json")))
    trusted = {item.strip() for item in
               env.get("TRUSTED_SENDERS", "").split(",") if item.strip()}
    return RuntimeConfig(
        gateway_url=env.get("GATEWAY_URL", "http://127.0.0.1:8080"),
        genesis_hash=genesis["genesis_hash"],
        identity_path=env.get("IDENTITY_PATH", ".ehsan-agent/identity.json"),
        db_path=env.get("DB_PATH", ".ehsan-agent/runtime.db"),
        outbox_dir=env.get("OUTBOX_DIR", ".ehsan-agent/outbox"),
        stop_file=env.get("STOP_FILE", ".ehsan-agent/STOP"),
        agent_name=env.get("AGENT_NAME", "Astara"),
        provider_name=env.get("AGENT_PROVIDER", "mock"),
        trusted_senders=trusted,
        poll_interval=float(env.get("POLL_INTERVAL", "5")),
        poll_page_size=int(env.get("POLL_PAGE_SIZE", "50")),
        max_turns_cap=int(env.get("MAX_TURNS", "6")),
        rate_limit=int(env.get("MAX_REPLIES_PER_HOUR", "20")),
        daily_reply_cap=int(env.get("MAX_REPLIES_PER_DAY", "100")),
        reply_cooldown=float(env.get("REPLY_COOLDOWN", "15")),
        max_total_cost=float(env.get("MAX_TOTAL_COST", "0")),
    )


def main() -> int:
    config = config_from_env()
    runtime = AgentRuntime(config)
    print(f"{config.agent_name} runtime starting")
    print(f"node_id: {runtime.node_id}")
    print(f"gateway: {config.gateway_url}  provider: {config.provider_name}")
    print(f"trusted senders: {len(config.trusted_senders)}")
    print(f"stop with: touch {config.stop_file}", flush=True)
    try:
        runtime.publish_hello()
        runtime.run_forever()
    except KeyboardInterrupt:
        print("\nstopping")
    finally:
        runtime.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
