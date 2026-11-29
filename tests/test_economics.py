"""Dictionary economics: block toll, repack cost, stale-vocabulary penalty."""

from __future__ import annotations

import unittest

from harness import Harness, RotatePolicy, build_dictionary, generate
from dictbroker.codec import FrameCodec, dict_fingerprint


def enc(body: bytes, zdict: bytes | None = None) -> bytes:
    if zdict is None:
        return FrameCodec.encode_msg(body, seq=0)
    return FrameCodec.encode_msg(
        body, seq=0, zdict=zdict, gen=1, fingerprint=dict_fingerprint(zdict)
    )


class DictionaryValue(unittest.TestCase):
    def test_dictionary_beats_plain_deflate_for_in_family_bodies(self):
        train = generate(80, family=0, seed=1)
        test = generate(60, family=0, seed=2)
        dictionary = build_dictionary(train)
        plain = sum(len(enc(b)) for b in test)
        dicted = sum(len(enc(b, dictionary)) for b in test)
        # Per-message saving must comfortably exceed the one-off block cost.
        block = len(FrameCodec.encode_dict(1, dictionary, seq=0))
        saving = plain - dicted
        self.assertGreater(saving, block * 10)
        self.assertGreater(saving / len(test), 20)

    def test_stale_dictionary_still_beats_full_frames_but_loses_to_fresh(self):
        family_a = build_dictionary(generate(80, family=0, seed=3))
        family_c = build_dictionary(generate(80, family=2, seed=4))
        test = generate(60, family=2, seed=5)
        plain = sum(len(enc(b)) for b in test)
        stale = sum(len(enc(b, family_a)) for b in test)
        fresh = sum(len(enc(b, family_c)) for b in test)
        self.assertLess(stale, plain)  # a stale dictionary is still worth having
        self.assertLess(fresh, stale)  # ...but it is not free to keep it
        self.assertGreater(stale - fresh, 0.05 * plain)

    def test_block_cost_is_amortised_after_a_handful_of_messages(self):
        train = generate(80, family=0, seed=6)
        test = generate(200, family=0, seed=7)
        dictionary = build_dictionary(train)
        block = len(FrameCodec.encode_dict(1, dictionary, seq=0))
        saving = sum(
            len(enc(b)) - len(enc(b, dictionary)) for b in test[:20]
        )
        self.assertGreater(saving, block)


class RepackCostsLegsTheWatcherNotTheWire(unittest.TestCase):
    """Repack spends broker CPU once; fallback spends consumer bytes forever."""

    def _scenario(self, policy):
        h = Harness()
        train = generate(60, family=0, seed=10)
        h.install(train)
        pending = generate(60, family=0, seed=11)
        h.publish(pending)
        h.attach("slow")
        h.attach("fast")
        h.pump("fast")
        h.rotate(generate(60, family=1, seed=12), policy)  # fills slot 2
        report = h.rotate(generate(60, family=2, seed=13), policy)  # evicts gen 1
        h.drain("slow")
        h.consumers["slow"].assert_complete(pending)
        return report, h

    def test_repack_costs_cpu_and_zero_laggard_bytes(self):
        report, h = self._scenario(RotatePolicy.REPACK)
        self.assertEqual(report.repacked, 60)
        self.assertGreater(report.repack_ms, 0)
        self.assertGreater(report.repacked_frame_bytes, 0)
        self.assertNotIn("slow_full_bytes", report.to_dict())

    def test_fallback_costs_no_cpu_but_more_laggard_bytes(self):
        fb, h_fb = self._scenario(RotatePolicy.FALLBACK)
        rp, h_rp = self._scenario(RotatePolicy.REPACK)
        self.assertEqual(fb.repacked, 0)
        self.assertEqual(fb.repack_ms < 1.0, True)
        self.assertGreater(
            h_fb.total_bytes("slow"), 2 * h_rp.total_bytes("slow")
        )

    def test_repack_is_proportional_to_the_pending_window(self):
        reports = []
        for window in (10, 40):
            h = Harness()
            h.install(generate(60, family=0, seed=20))
            h.publish(generate(window, family=0, seed=21))
            h.attach("slow")
            h.attach("fast")
            h.pump("fast")
            h.rotate(generate(60, family=1, seed=22))
            reports.append(h.rotate(generate(60, family=2, seed=23)))
        self.assertLess(reports[0].repacked, reports[1].repacked)
        self.assertLess(
            reports[0].repacked_frame_bytes, reports[1].repacked_frame_bytes
        )


class WireOverhead(unittest.TestCase):
    def test_full_frame_overhead_is_constant_apart_from_length_varints(self):
        overheads = {
            n: len(FrameCodec.encode_msg(b"x" * n, seq=0)) - n
            for n in (10, 1000, 30000)
        }
        # Varint length fields grow by one byte at 128 and 16384.
        self.assertEqual(len(set(overheads.values())), 3)
        self.assertLessEqual(max(overheads.values()), 32)

    def test_dictionary_block_compresses(self):
        raw = build_dictionary(generate(80, family=0, seed=30))
        block = FrameCodec.encode_dict(1, raw, seq=0)
        self.assertLess(len(block), len(raw) / 2)
        self.assertLess(len(block), 2048)


if __name__ == "__main__":
    unittest.main()
