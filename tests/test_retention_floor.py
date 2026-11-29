"""Retention floor and cursor validation."""

from __future__ import annotations

import unittest

from harness import Harness, RotatePolicy, generate


class Trim(unittest.TestCase):
    def setUp(self):
        self.h = Harness()
        self.h.install(generate(60, family=0, seed=1))
        self.bodies = generate(100, family=0, seed=2)
        self.h.publish(self.bodies)
        self.h.attach("slow")
        self.h.attach("fast")

    def test_trim_moves_the_floor_to_the_slowest_cursor(self):
        self.h.pump("fast")
        self.h.pump("slow", max_messages=40)
        floor = self.h.broker.consumer("slow").cursor
        dropped = self.h.broker.trim()
        self.assertEqual(dropped, floor)
        self.assertEqual(self.h.broker.base_seq, floor)
        self.assertEqual(self.h.broker.retained_messages, len(self.bodies) - floor)

    def test_trim_with_no_consumers_drops_nothing(self):
        self.h.broker.detach("fast")
        self.h.broker.detach("slow")
        self.assertEqual(self.h.broker.trim(), 0)
        self.assertEqual(self.h.broker.retained_messages, len(self.bodies))

    def test_attach_below_the_floor_is_refused(self):
        self.h.pump("slow", max_messages=50)
        self.h.broker.detach("fast")
        self.h.broker.trim()
        self.assertGreater(self.h.broker.base_seq, 0)
        with self.assertRaises(Exception) as ctx:
            self.h.broker.attach("late", cursor=0, held={})
        self.assertIn("below retained floor", str(ctx.exception))

    def test_truncated_consumer_recovers_within_retention(self):
        self.h.pump("slow", max_messages=50)
        self.h.broker.trim()
        floor = self.h.broker.base_seq
        h = Harness()
        # Rebuild the same stream in a fresh harness: the consumer restarts at
        # the retention floor and must decode from there.
        h.install(generate(60, family=0, seed=1))
        h.publish(self.bodies)
        h.attach("slow", cursor=floor)
        h.drain("slow")
        h.consumers["slow"].assert_complete(self.bodies[floor:])

    def test_trim_frees_bytes(self):
        self.h.pump("slow", max_messages=60)
        self.h.pump("fast")
        before = self.h.broker.retained_bytes
        self.h.broker.trim()
        self.assertLess(self.h.broker.retained_bytes, before)


class CursorValidation(unittest.TestCase):
    def test_cursor_past_the_tail_is_refused(self):
        h = Harness()
        h.install(generate(40, family=0, seed=3))
        h.publish(generate(10, family=0, seed=4))
        with self.assertRaises(Exception):
            h.broker.attach("ahead", cursor=11, held={})

    def test_attach_at_tail_receives_only_new_messages(self):
        h = Harness()
        h.install(generate(40, family=0, seed=5))
        old = generate(10, family=0, seed=6)
        h.publish(old)
        h.attach("tail", cursor="tail")
        new = generate(5, family=0, seed=7)
        h.publish(new)
        h.drain("tail")
        h.consumers["tail"].assert_complete(new)

    def test_duplicate_attach_replaces_state(self):
        h = Harness()
        h.install(generate(40, family=0, seed=8))
        bodies = generate(20, family=0, seed=9)
        h.publish(bodies)
        h.attach("c")
        h.pump("c", max_messages=5)
        h.attach("c", cursor=h.broker.base_seq)
        h.consumers["c"].bodies.clear()
        h.consumers["c"].seqs.clear()
        h.drain("c")
        h.consumers["c"].assert_complete(bodies)


class RetentionAndRotationInteraction(unittest.TestCase):
    def test_trim_before_rotation_avoids_repacking_served_messages(self):
        h = Harness()
        h.install(generate(60, family=0, seed=10))
        bodies = generate(80, family=0, seed=11)
        h.publish(bodies)
        h.attach("only")
        h.pump("only", max_messages=70)
        h.rotate(generate(60, family=1, seed=12))  # gen 2, no eviction
        h.drain("only")  # catches up on the remaining 10
        h.broker.trim()
        self.assertEqual(h.broker.retained_messages, 0)
        report = h.rotate(generate(60, family=2, seed=13))
        self.assertEqual(report.repacked, 0)
        h.consumers["only"].assert_complete(bodies)

    def test_repack_only_touches_messages_still_retained(self):
        h = Harness()
        h.install(generate(60, family=0, seed=14))
        bodies = generate(60, family=0, seed=15)
        h.publish(bodies)
        h.attach("slow")
        h.attach("fast")
        h.pump("fast")
        h.pump("slow", max_messages=50)
        h.broker.trim()  # 50 served, 10 retained
        h.rotate(generate(60, family=1, seed=16))
        report = h.rotate(generate(60, family=2, seed=17))
        self.assertEqual(report.repacked, 10)


if __name__ == "__main__":
    unittest.main()
