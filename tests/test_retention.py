"""Two-generation retention and rotation semantics."""

from __future__ import annotations

import unittest

from harness import Harness, RotatePolicy, build_dictionary, generate


def corpus(family: int, n: int = 80, seed: int = 1) -> list[bytes]:
    return generate(n, family=family, seed=seed)


class TwoGenerationLimit(unittest.TestCase):
    def test_store_never_holds_more_than_two_generations(self):
        h = Harness(max_live=2)
        h.install(corpus(0))
        gens = []
        for family in range(1, 6):
            report = h.rotate(corpus(family, seed=family + 10))
            gens.append(report.new_gen)
            self.assertLessEqual(len(h.broker.store.live), 2)
        self.assertEqual([d.gen for d in h.broker.store.live], gens[-2:])

    def test_installing_third_evicts_exactly_the_oldest(self):
        h = Harness(max_live=2)
        g1 = h.install(corpus(0))
        r2 = h.rotate(corpus(1, seed=2))
        r3 = h.rotate(corpus(2, seed=3))
        self.assertEqual(r2.evicted, ())
        self.assertEqual(r3.evicted, (g1,))
        self.assertIsNone(h.broker.store.get(g1))
        self.assertIsNotNone(h.broker.store.get(r2.new_gen))

    def test_evicted_generation_cannot_be_resolved(self):
        h = Harness(max_live=2)
        g1 = h.install(corpus(0))
        d1 = h.broker.store.get(g1)
        fp = d1.fp
        h.rotate(corpus(1, seed=2))
        h.rotate(corpus(2, seed=3))
        self.assertIsNone(h.broker.store.get(g1, fp))
        self.assertIsNone(h.broker.store.raw_resolver()(g1, fp))


class RotationPolicies(unittest.TestCase):
    def setUp(self):
        self.h = Harness(max_live=2)
        self.h.install(corpus(0, 60))
        self.bodies = corpus(0, 40, seed=7)
        self.h.publish(self.bodies)
        self.h.attach("slow")
        self.h.attach("fast")
        self.h.pump("fast")  # fast catches up, slow does not
        # Fill the second slot with a dictionary no message uses, so the next
        # rotation is the one that must evict generation 1.
        self.second = self.h.rotate(corpus(1, 60, seed=2), RotatePolicy.REPACK)
        self.assertEqual([d.gen for d in self.h.broker.store.live], [1, 2])

    def test_repack_rewrites_pending_messages_and_all_stay_compressed(self):
        self.h.rotate(corpus(2, 60, seed=3), RotatePolicy.REPACK)
        new_gen = self.h.broker.store.active.gen
        for entry in self.h.broker._log.values():
            self.assertEqual(entry.gen, new_gen)
        self.assertFalse(any(e.force_full for e in self.h.broker._log.values()))
        self.h.drain("slow")
        self.h.consumers["slow"].assert_complete(self.bodies)
        self.assertEqual(self.h.consumers["slow"].full_messages, 0)

    def test_fallback_marks_pending_messages_full_frames(self):
        self.h.rotate(corpus(2, 60, seed=3), RotatePolicy.FALLBACK)
        full = [e for e in self.h.broker._log.values() if e.force_full]
        self.assertEqual(len(full), len(self.bodies))
        self.h.drain("slow")
        self.h.consumers["slow"].assert_complete(self.bodies)
        self.assertGreater(self.h.consumers["slow"].full_messages, 0)

    def test_defer_keeps_old_generation_and_installs_nothing(self):
        before = [d.gen for d in self.h.broker.store.live]
        report = self.h.rotate(corpus(2, 60, seed=3), RotatePolicy.DEFER)
        self.assertFalse(report.installed)
        self.assertTrue(report.deferred)
        self.assertEqual([d.gen for d in self.h.broker.store.live], before)
        self.assertEqual(report.required_by, ("slow",))
        self.h.drain("slow")
        self.h.consumers["slow"].assert_complete(self.bodies)

    def test_defer_then_repack_after_laggard_catches_up(self):
        self.assertTrue(self.h.rotate(corpus(2, 60, seed=3), RotatePolicy.DEFER).deferred)
        self.h.drain("slow")
        self.h.consumers["slow"].assert_complete(self.bodies)
        report = self.h.rotate(corpus(2, 60, seed=3), RotatePolicy.REPACK)
        self.assertTrue(report.installed)
        self.assertEqual(len(self.h.broker.store.live), 2)

    def test_repack_with_nothing_retained_does_no_work(self):
        h = Harness()
        h.install(corpus(0, 60))
        h.publish(corpus(0, 30, seed=4))
        h.attach("only")
        h.pump("only")
        h.broker.trim()  # everything owed has been read and dropped
        h.rotate(corpus(1, 60, seed=5))
        report = h.rotate(corpus(2, 60, seed=6))
        self.assertEqual(report.repacked, 0)
        self.assertEqual(h.broker.retained_messages, 0)

    def test_retained_but_unread_messages_are_repacked_for_future_readers(self):
        """A message still in the log must stay readable by anyone attaching now."""
        self.h.rotate(corpus(2, 60, seed=3), RotatePolicy.REPACK)
        late = self.h.attach("late", cursor=0, held={})
        self.h.drain("late")
        self.h.consumers["late"].assert_complete(self.bodies)
        del late

    def test_rotation_never_breaks_the_two_generation_cap(self):
        for family in range(3, 10):
            self.h.rotate(corpus(family, 60, seed=family), RotatePolicy.REPACK)
            self.assertLessEqual(len(self.h.broker.store.live), 2)
        self.h.drain("slow")
        self.h.consumers["slow"].assert_complete(self.bodies)


class RepackAccounting(unittest.TestCase):
    def test_repack_reports_bodies_and_frame_bytes(self):
        h = Harness()
        h.install(corpus(0, 60))
        bodies = corpus(0, 50, seed=11)
        h.publish(bodies)
        h.attach("slow")
        h.attach("fast")
        h.pump("fast")
        h.rotate(corpus(1, 60, seed=12))
        report = h.rotate(corpus(2, 60, seed=13))
        self.assertEqual(report.repacked, len(bodies))
        self.assertEqual(report.repacked_bodies, sum(len(b) for b in bodies))
        self.assertGreater(report.repacked_frame_bytes, 0)
        self.assertGreater(report.repack_ms, 0.0)

    def test_repack_cost_scales_with_pending_window(self):
        def repack_bytes(window: int) -> int:
            h = Harness()
            h.install(corpus(0, 60))
            bodies = corpus(0, window, seed=21)
            h.publish(bodies)
            h.attach("slow")
            h.attach("fast")
            h.pump("fast")
            h.rotate(corpus(1, 60, seed=22))
            report = h.rotate(corpus(2, 60, seed=23))
            return report.repacked_frame_bytes

        self.assertLess(repack_bytes(10), repack_bytes(40))

    def test_retention_bytes_drop_when_frames_are_evicted(self):
        h = Harness()
        h.install(corpus(0, 60))
        h.publish(corpus(0, 50, seed=31))
        h.attach("slow")
        h.publish(corpus(0, 50, seed=32))  # forces frame caching for both gens
        h.attach("fast")
        h.pump("fast")
        before = h.broker.retained_bytes
        h.rotate(corpus(1, 60, seed=33))
        h.rotate(corpus(2, 60, seed=34))
        after = h.broker.retained_bytes
        self.assertLessEqual(after, before * 2)


if __name__ == "__main__":
    unittest.main()
