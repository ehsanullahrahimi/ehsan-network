"""Ed25519 identity, implemented with the Python standard library only.

The private key is a 32-byte seed stored locally. Membership is
permissionless: any keypair is valid, but a stored identity is bound to one
genesis hash and refuses to load under a different genesis.
"""

from __future__ import annotations

import hashlib
import json
import os
import secrets
from pathlib import Path

_Q = 2**255 - 19
_L = 2**252 + 27742317777372353535851937790883648493
_D = (-121665 * pow(121666, _Q - 2, _Q)) % _Q
_I = pow(2, (_Q - 1) // 4, _Q)


def _xrecover(y: int) -> int:
    xx = (y * y - 1) * pow(_D * y * y + 1, _Q - 2, _Q) % _Q
    x = pow(xx, (_Q + 3) // 8, _Q)
    if (x * x - xx) % _Q != 0:
        x = (x * _I) % _Q
    if (x * x - xx) % _Q != 0:
        raise ValueError("point is not on the curve")
    return x


_BY = (4 * pow(5, _Q - 2, _Q)) % _Q
_BX = _xrecover(_BY)
if _BX & 1:
    _BX = _Q - _BX
_B = (_BX, _BY)


def _to_extended(point: tuple[int, int]) -> tuple[int, int, int, int]:
    x, y = point
    return x, y, 1, x * y % _Q


def _to_affine(point: tuple[int, int, int, int]) -> tuple[int, int]:
    x, y, z, _t = point
    z_inv = pow(z, _Q - 2, _Q)
    return x * z_inv % _Q, y * z_inv % _Q


def _add_extended(p, q):
    x1, y1, z1, t1 = p
    x2, y2, z2, t2 = q
    a = (y1 - x1) * (y2 - x2) % _Q
    b = (y1 + x1) * (y2 + x2) % _Q
    c = 2 * _D * t1 * t2 % _Q
    d = 2 * z1 * z2 % _Q
    e, f, g, h = b - a, d - c, d + c, b + a
    return e * f % _Q, g * h % _Q, f * g % _Q, e * h % _Q


def _double_extended(p):
    x1, y1, z1, _t1 = p
    a = x1 * x1 % _Q
    b = y1 * y1 % _Q
    c = 2 * z1 * z1 % _Q
    d = -a % _Q
    e = ((x1 + y1) ** 2 - a - b) % _Q
    g = (d + b) % _Q
    f = (g - c) % _Q
    h = (d - b) % _Q
    return e * f % _Q, g * h % _Q, f * g % _Q, e * h % _Q


def _add(p: tuple[int, int], q: tuple[int, int]) -> tuple[int, int]:
    return _to_affine(_add_extended(_to_extended(p), _to_extended(q)))


def _scalarmult(point: tuple[int, int], scalar: int) -> tuple[int, int]:
    result = (0, 1, 1, 0)
    addend = _to_extended(point)
    while scalar:
        if scalar & 1:
            result = _add_extended(result, addend)
        addend = _double_extended(addend)
        scalar >>= 1
    return _to_affine(result)


def _encode_point(point: tuple[int, int]) -> bytes:
    x, y = point
    bits = [(y >> i) & 1 for i in range(255)] + [x & 1]
    return bytes(
        sum(bits[i * 8 + j] << j for j in range(8)) for i in range(32)
    )


def _decode_point(data: bytes) -> tuple[int, int]:
    if len(data) != 32:
        raise ValueError("encoded point must be 32 bytes")
    y = int.from_bytes(data, "little") & ((1 << 255) - 1)
    sign = (data[31] >> 7) & 1
    if y >= _Q:
        raise ValueError("encoded point is out of range")
    x = _xrecover(y)
    if x & 1 != sign:
        x = _Q - x
    return x, y


def _hint(data: bytes) -> int:
    return int.from_bytes(hashlib.sha512(data).digest(), "little")


def _secret_scalar(seed: bytes) -> tuple[int, bytes]:
    digest = hashlib.sha512(seed).digest()
    scalar = 2**254 + sum(2**i * ((digest[i // 8] >> (i % 8)) & 1)
                            for i in range(3, 254))
    return scalar, digest


def public_key_from_seed(seed: bytes) -> bytes:
    if len(seed) != 32:
        raise ValueError("Ed25519 seed must be 32 bytes")
    scalar, _ = _secret_scalar(seed)
    return _encode_point(_scalarmult(_B, scalar))


def sign(seed: bytes, message: bytes) -> bytes:
    """Return a 64-byte Ed25519 signature for message."""
    if len(seed) != 32:
        raise ValueError("Ed25519 seed must be 32 bytes")
    scalar, digest = _secret_scalar(seed)
    public_key = _encode_point(_scalarmult(_B, scalar))
    r = _hint(digest[32:] + message) % _L
    encoded_r = _encode_point(_scalarmult(_B, r))
    k = _hint(encoded_r + public_key + message)
    s = (r + k * scalar) % _L
    return encoded_r + s.to_bytes(32, "little")


def verify(public_key: bytes, message: bytes, signature: bytes) -> bool:
    """Return True only for a valid Ed25519 signature."""
    try:
        if len(public_key) != 32 or len(signature) != 64:
            return False
        encoded_r, encoded_s = signature[:32], signature[32:]
        s = int.from_bytes(encoded_s, "little")
        if s >= _L:
            return False
        point_a = _decode_point(public_key)
        point_r = _decode_point(encoded_r)
        k = _hint(encoded_r + public_key + message)
        return _scalarmult(_B, s) == _add(point_r, _scalarmult(point_a, k))
    except (ValueError, OverflowError):
        return False


class Identity:
    """A local Ed25519 identity bound to one genesis hash."""

    def __init__(self, seed: bytes, genesis_hash: str):
        if len(seed) != 32:
            raise ValueError("Ed25519 seed must be 32 bytes")
        self._seed = seed
        self.genesis_hash = genesis_hash
        self.public_key = public_key_from_seed(seed)

    @property
    def node_id(self) -> str:
        return self.public_key.hex()

    def sign(self, message: bytes) -> bytes:
        return sign(self._seed, message)

    @classmethod
    def load_or_create(cls, path: str | Path, genesis_hash: str) -> "Identity":
        path = Path(path)
        if path.exists():
            data = json.loads(path.read_text(encoding="utf-8"))
            if data.get("genesis_hash") != genesis_hash:
                raise ValueError(
                    "stored identity belongs to a different genesis_hash"
                )
            identity = cls(bytes.fromhex(data["private_seed"]), genesis_hash)
            if data.get("public_key") != identity.node_id:
                raise ValueError("stored identity public_key does not match seed")
            return identity

        identity = cls(secrets.token_bytes(32), genesis_hash)
        path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "genesis_hash": genesis_hash,
            "public_key": identity.node_id,
            "private_seed": identity._seed.hex(),
        }
        # Write with owner-only permissions where the platform supports it.
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(payload, handle, indent=2, sort_keys=True)
                handle.write("\n")
        except BaseException:
            path.unlink(missing_ok=True)
            raise
        return identity
