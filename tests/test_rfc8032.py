import os
import sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import unittest
from src.identity import public_key_from_seed, sign, verify


class TestRFC8032(unittest.TestCase):
    def test_vector_1_empty_message(self):
        seed = bytes.fromhex(
            "9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60"
        )
        expected_pk = bytes.fromhex(
            "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"
        )
        expected_sig = bytes.fromhex(
            "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e06522490155"
            "5fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b"
        )
        msg = b""

        pk = public_key_from_seed(seed)
        sig = sign(seed, msg)

        self.assertEqual(pk, expected_pk)
        self.assertEqual(sig, expected_sig)
        self.assertTrue(verify(pk, msg, sig))
        self.assertFalse(verify(pk, b"\x00", sig))
        bad_sig = bytearray(sig)
        bad_sig[0] ^= 0x01
        self.assertFalse(verify(pk, msg, bytes(bad_sig)))


if __name__ == "__main__":
    unittest.main()
