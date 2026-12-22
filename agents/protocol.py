"""Agent message protocol v0.2.

Agent messages are JSON strings carried inside the existing signed v0.1
``payload`` field, so the core, genesis, and wire format are unchanged.
Names and capabilities are self-claimed; network identity always comes
from the signing public key in the message envelope.
"""

from __future__ import annotations

import json

VERSION = "0.2"
MESSAGE_TYPES = frozenset({
    "agent_hello",
    "agent_request",
    "agent_response",
    "agent_ack",
    "agent_goodbye",
})
# Types that must never trigger an automatic reply (loop safety).
NO_AUTO_REPLY_TYPES = frozenset({"agent_hello", "agent_ack", "agent_goodbye"})

MAX_PAYLOAD_CHARS = 8192
MAX_NAME_CHARS = 64
MAX_CAPABILITIES = 16
MAX_CAPABILITY_CHARS = 32
MAX_LANGUAGES = 8
MAX_LANGUAGE_CHARS = 16
MAX_TEXT_CHARS = 4096
MAX_ID_CHARS = 128
MIN_TTL_SECONDS = 60
MAX_TTL_SECONDS = 86400
DEFAULT_TTL_SECONDS = 3600
MAX_TURNS_LIMIT = 20

_COMMON_FIELDS = {"type", "version", "reply_to", "conversation_id",
                  "max_turns", "turn"}
_TYPE_FIELDS = {
    "agent_hello": {"name", "capabilities", "languages", "ttl"},
    "agent_request": {"text"},
    "agent_response": {"text"},
    "agent_ack": set(),
    "agent_goodbye": {"reason"},
}


def _check_str(value: object, field: str, max_chars: int,
               allow_empty: bool = False) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{field} must be a string")
    if not allow_empty and not value.strip():
        raise ValueError(f"{field} must not be empty")
    if len(value) > max_chars:
        raise ValueError(f"{field} exceeds {max_chars} characters")
    return value


def _check_str_list(value: object, field: str, max_items: int,
                    max_chars: int) -> list[str]:
    if not isinstance(value, list):
        raise ValueError(f"{field} must be a list")
    if len(value) > max_items:
        raise ValueError(f"{field} exceeds {max_items} items")
    return [_check_str(item, field, max_chars) for item in value]


def _check_optional_id(value: object, field: str) -> str | None:
    if value is None:
        return None
    return _check_str(value, field, MAX_ID_CHARS)


def validate_agent_message(data: object) -> dict:
    """Validate a decoded agent message; return it or raise ValueError."""
    if not isinstance(data, dict):
        raise ValueError("agent message must be a JSON object")
    msg_type = data.get("type")
    if msg_type not in MESSAGE_TYPES:
        raise ValueError(f"unknown agent message type: {msg_type!r}")
    if data.get("version") != VERSION:
        raise ValueError(f"unsupported agent protocol version: "
                         f"{data.get('version')!r}")
    allowed = _COMMON_FIELDS | _TYPE_FIELDS[msg_type]
    unknown = set(data) - allowed
    if unknown:
        raise ValueError(f"unknown fields: {sorted(unknown)}")

    _check_optional_id(data.get("reply_to"), "reply_to")
    _check_optional_id(data.get("conversation_id"), "conversation_id")
    max_turns = data.get("max_turns")
    if max_turns is not None:
        if not isinstance(max_turns, int) or isinstance(max_turns, bool):
            raise ValueError("max_turns must be an integer")
        if not 1 <= max_turns <= MAX_TURNS_LIMIT:
            raise ValueError(f"max_turns must be 1..{MAX_TURNS_LIMIT}")
    turn = data.get("turn")
    if turn is not None:
        if not isinstance(turn, int) or isinstance(turn, bool) or turn < 1:
            raise ValueError("turn must be a positive integer")
        if max_turns is not None and turn > max_turns:
            raise ValueError("turn exceeds max_turns")

    if msg_type == "agent_hello":
        _check_str(data.get("name"), "name", MAX_NAME_CHARS)
        _check_str_list(data.get("capabilities", []), "capabilities",
                        MAX_CAPABILITIES, MAX_CAPABILITY_CHARS)
        _check_str_list(data.get("languages", []), "languages",
                        MAX_LANGUAGES, MAX_LANGUAGE_CHARS)
        ttl = data.get("ttl", DEFAULT_TTL_SECONDS)
        if not isinstance(ttl, int) or isinstance(ttl, bool):
            raise ValueError("ttl must be an integer")
        if not MIN_TTL_SECONDS <= ttl <= MAX_TTL_SECONDS:
            raise ValueError(
                f"ttl must be {MIN_TTL_SECONDS}..{MAX_TTL_SECONDS} seconds")
    elif msg_type in ("agent_request", "agent_response"):
        _check_str(data.get("text"), "text", MAX_TEXT_CHARS)
        if not data.get("conversation_id"):
            raise ValueError(f"{msg_type} requires conversation_id")
        if max_turns is None:
            raise ValueError(f"{msg_type} requires max_turns")
        if turn is None:
            raise ValueError(f"{msg_type} requires turn")
        if msg_type == "agent_response" and not data.get("reply_to"):
            raise ValueError("agent_response requires reply_to")
    elif msg_type == "agent_ack":
        if not data.get("reply_to"):
            raise ValueError("agent_ack requires reply_to")
    elif msg_type == "agent_goodbye":
        if "reason" in data:
            _check_str(data["reason"], "reason", 256, allow_empty=True)
    return data


def encode_agent_message(data: dict) -> str:
    """Validate and encode an agent message as a payload string."""
    validate_agent_message(data)
    payload = json.dumps(data, sort_keys=True, separators=(",", ":"),
                         ensure_ascii=False)
    if len(payload) > MAX_PAYLOAD_CHARS:
        raise ValueError(f"agent payload exceeds {MAX_PAYLOAD_CHARS} characters")
    return payload


def parse_agent_payload(payload: object) -> dict | None:
    """Parse a signed message payload; return None if not a valid agent
    message. Plain-text v0.1 payloads return None, not an error."""
    if not isinstance(payload, str) or len(payload) > MAX_PAYLOAD_CHARS:
        return None
    try:
        data = json.loads(payload)
        return validate_agent_message(data)
    except (json.JSONDecodeError, ValueError):
        return None


def make_hello(name: str, capabilities: list[str] | None = None,
               languages: list[str] | None = None,
               ttl: int = DEFAULT_TTL_SECONDS) -> str:
    return encode_agent_message({
        "type": "agent_hello",
        "version": VERSION,
        "name": name,
        "capabilities": capabilities or [],
        "languages": languages or [],
        "ttl": ttl,
        "reply_to": None,
    })


def make_request(text: str, conversation_id: str, max_turns: int = 4,
                 reply_to: str | None = None) -> str:
    return encode_agent_message({
        "type": "agent_request",
        "version": VERSION,
        "text": text,
        "conversation_id": conversation_id,
        "max_turns": max_turns,
        "turn": 1,
        "reply_to": reply_to,
    })


def make_response(text: str, conversation_id: str, reply_to: str,
                  turn: int, max_turns: int) -> str:
    return encode_agent_message({
        "type": "agent_response",
        "version": VERSION,
        "text": text,
        "conversation_id": conversation_id,
        "max_turns": max_turns,
        "turn": turn,
        "reply_to": reply_to,
    })


def make_ack(reply_to: str, conversation_id: str | None = None) -> str:
    return encode_agent_message({
        "type": "agent_ack",
        "version": VERSION,
        "reply_to": reply_to,
        "conversation_id": conversation_id,
    })


def make_goodbye(reason: str = "") -> str:
    return encode_agent_message({
        "type": "agent_goodbye",
        "version": VERSION,
        "reason": reason,
        "reply_to": None,
    })


def should_auto_reply(agent_message: dict, sender: str,
                      own_sender: str) -> bool:
    """Loop-safety gate for automatic replies.

    Never auto-reply to hello/ack/goodbye, to our own messages, or once
    the conversation turn budget is exhausted.
    """
    if sender == own_sender:
        return False
    if agent_message.get("type") in NO_AUTO_REPLY_TYPES:
        return False
    if agent_message.get("type") not in ("agent_request", "agent_response"):
        return False
    turn = agent_message.get("turn", 1)
    max_turns = agent_message.get("max_turns", 1)
    return turn < max_turns
