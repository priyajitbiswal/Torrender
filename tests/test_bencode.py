"""Unit tests for the bencode encoder and decoder."""

import unittest

from torrender.bencode import BencodeError, bdecode, bencode


class TestBencode(unittest.TestCase):
    """Verify bencode encoding, decoding, and validation rules."""

    def test_integers_round_trip(self) -> None:
        for number in (0, 42, -7, 1_000_000):
            encoded = bencode(number)
            self.assertEqual(bdecode(encoded), number)

    def test_bytes_and_strings(self) -> None:
        self.assertEqual(bencode(b"spam"), b"4:spam")
        self.assertEqual(bdecode(b"4:spam"), b"spam")
        self.assertEqual(bencode("hello"), b"5:hello")
        self.assertEqual(bencode(b""), b"0:")
        self.assertEqual(bdecode(b"0:"), b"")

    def test_list_and_sorted_dict_keys(self) -> None:
        payload = {"z": [1, b"two"], "a": {"inner": 99}}
        encoded = bencode(payload)
        # Keys must be sorted: 'a' before 'z'
        self.assertTrue(encoded.startswith(b"d1:ad"))
        decoded = bdecode(encoded)
        self.assertEqual(decoded, {b"a": {b"inner": 99}, b"z": [1, b"two"]})

    def test_rejects_booleans(self) -> None:
        with self.assertRaises(BencodeError):
            bencode(True)
        with self.assertRaises(BencodeError):
            bencode(False)

    def test_rejects_malformed_inputs(self) -> None:
        invalid_samples = [
            b"",
            b"ie",
            b"i-0e",
            b"i03e",
            b"i42",
            b"5:hi",
            b"l3:abce_extra",
            b"4:spamEXTRA",
            b"d3:keye",
        ]
        for sample in invalid_samples:
            with self.subTest(sample=sample):
                with self.assertRaises(BencodeError):
                    bdecode(sample)


if __name__ == "__main__":
    unittest.main()
