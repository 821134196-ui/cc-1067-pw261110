"""Framing and dictionary decode tests."""

from __future__ import annotations

import unittest
import zlib

from harness import __all__ as _  # noqa: F401  (puts src/ on sys.path)
from dictbroker.codec import (
    _HEADER,
    CorruptFrame,
    FrameCodec,
    FrameKind,
    NeedDictionary,
    dict_fingerprint,
)


class FrameRoundTrip(unittest.TestCase):
    def test_full_frame_round_trips_without_any_dictionary(self):
        body = b'{"hello":"world"}'
        raw = FrameCodec.encode_msg(body, seq=7)
        frame, end = FrameCodec.parse(raw)
        self.assertEqual(end, len(raw))
        self.assertIs(frame.kind, FrameKind.MSG)
        self.assertFalse(frame.compressed)
        self.assertEqual(frame.seq, 7)
        self.assertEqual(frame.decode(), body)

    def test_dictionary_frame_round_trips(self):
        dictionary = b'{"warehouse":"rotterdam-3","carrier":"GLOBALEX"}'
        body = b'{"warehouse":"rotterdam-3","qty":4}'
        raw = FrameCodec.encode_msg(
            body,
            seq=3,
            zdict=dictionary,
            gen=2,
            fingerprint=dict_fingerprint(dictionary),
        )
        frame, _ = FrameCodec.parse(raw)
        self.assertTrue(frame.compressed)
        self.assertEqual(frame.gen, 2)
        self.assertEqual(frame.decode(lambda g, f: dictionary), body)

    def test_dictionary_frame_is_much_smaller_than_full_frame(self):
        dictionary = (b"draught:" * 40 + b"packed for export " * 20)
        body = b"packed for export packed for export packed for export"
        full = FrameCodec.encode_msg(body, seq=0)
        with_dict = FrameCodec.encode_msg(
            body, seq=0, zdict=dictionary, gen=1, fingerprint=1
        )
        self.assertLess(len(with_dict), len(full))

    def test_missing_dictionary_raises_need_dictionary(self):
        body = b"some body"
        raw = FrameCodec.encode_msg(body, seq=0, zdict=b"abc", gen=5, fingerprint=9)
        frame, _ = FrameCodec.parse(raw)
        with self.assertRaises(NeedDictionary) as ctx:
            frame.decode(lambda g, f: None)
        self.assertEqual(ctx.exception.gen, 5)

    def test_wrong_dictionary_is_detected(self):
        body = b"the quick brown fox jumps over the lazy dog" * 3
        raw = FrameCodec.encode_msg(
            body, seq=0, zdict=b"the quick brown fox " * 8, gen=1, fingerprint=1
        )
        frame, _ = FrameCodec.parse(raw)
        with self.assertRaises(CorruptFrame):
            frame.decode(lambda g, f: b"completely unrelated bytes " * 8)

    def test_crc_catches_corrupted_body(self):
        body = b"payload that must stay intact"
        raw = bytearray(FrameCodec.encode_msg(body, seq=0))
        raw[-3] ^= 0xFF
        frame, _ = FrameCodec.parse(bytes(raw))
        with self.assertRaises(CorruptFrame):
            frame.decode()

    def test_truncated_stream_is_an_error_not_a_short_body(self):
        body = b"x" * 5000
        raw = FrameCodec.encode_msg(body, seq=0, zdict=b"x" * 200, gen=1, fingerprint=1)
        frame, _ = FrameCodec.parse(raw)
        cut = frame._replace(payload=frame.payload[:-10]) if hasattr(frame, "_replace") else None
        del cut
        from dataclasses import replace

        short = replace(frame, payload=frame.payload[:-10])
        with self.assertRaises(CorruptFrame):
            short.decode(lambda g, f: b"x" * 200)

    def test_dictionary_block_round_trips_and_checks_fingerprint(self):
        raw_dict = b'{"region":"emea-north"}' * 100
        block = FrameCodec.encode_dict(3, raw_dict, seq=42)
        gen, seq, fp, got = FrameCodec.parse_dict(block)
        self.assertEqual((gen, seq, fp), (3, 42, dict_fingerprint(raw_dict)))
        self.assertEqual(got, raw_dict)

    def test_dictionary_block_survives_bitflip_detection(self):
        raw_dict = b"abcdefgh" * 200
        block = bytearray(FrameCodec.encode_dict(1, raw_dict, seq=0))
        block[-5] ^= 0x01
        with self.assertRaises(CorruptFrame):
            FrameCodec.parse_dict(bytes(block))

    def test_control_frame_encodes_and_parses(self):
        block = FrameCodec.encode_control(4)
        frame, end = FrameCodec.parse(block)
        self.assertEqual(end, len(block))
        self.assertIs(frame.kind, FrameKind.CONTROL)
        self.assertEqual(frame.gen, 4)
        self.assertEqual(frame.ulen, 0)

    def test_wrong_magic_is_rejected(self):
        raw = bytearray(FrameCodec.encode_msg(b"hi", seq=0))
        raw[0] = 0
        with self.assertRaises(CorruptFrame):
            FrameCodec.parse(bytes(raw))

    def test_oversized_dictionary_is_rejected(self):
        with self.assertRaises(ValueError):
            FrameCodec.encode_dict(1, b"x" * 32769, seq=0)

    def test_generation_zero_compressed_frame_is_rejected(self):
        body = b"body"
        c = zlib.compressobj(6, zlib.DEFLATED, -15)
        payload = c.compress(body) + c.flush()
        raw = (
            _HEADER.pack(0xD8B7, FrameKind.MSG, 1, 0, 0, 0, zlib.crc32(body))
            + bytes([len(body), len(payload)])
            + payload
        )
        with self.assertRaises(CorruptFrame):
            FrameCodec.parse(raw)


if __name__ == "__main__":
    unittest.main()
