"""Fast/slow consumers across rotations and restarts, byte-for-byte."""

from __future__ import annotations

import unittest

from harness import (
    Harness,
    RotatePolicy,
    build_dictionary,
    generate,
    generate_timeline,
)


def timeline(phases: int = 3, size: int = 120, seed: int = 1):
    msgs = generate_timeline([size] * phases, families=list(range(phases)), seed=seed)
    return msgs, [m.body for m in msgs]


class FastAndSlow(unittest.TestCase):
    def _run(self, policy: RotatePolicy, *, seed: int = 1):
        msgs, bodies = timeline(phases=3, size=120, seed=seed)
        h = Harness()
        h.install(bodies[:40])
        h.attach("slow")
        h.attach("fast")
        rotations = []
        for m in msgs:
            if m.seq and m.seq % 120 == 0:
                h.broker.trim()
                rotations.append(h.rotate(bodies[m.seq - 60 : m.seq], policy))
            h.broker.publish(m.body)
            if m.seq % 3 == 0:
                h.pump("fast")
            if m.seq % 40 == 0:
                h.pump("slow", max_messages=5)  # slow falls far behind
        h.drain("fast")
        h.drain("slow")
        return h, bodies, rotations

    def test_both_consumers_decode_every_byte_under_every_policy(self):
        for policy in RotatePolicy:
            with self.subTest(policy=policy):
                h, bodies, _ = self._run(policy)
                h.consumers["fast"].assert_complete(bodies)
                h.consumers["slow"].assert_complete(bodies)
                self.assertEqual(h.consumers["fast"].decode_errors, 0)
                self.assertEqual(h.consumers["slow"].decode_errors, 0)
                self.assertEqual(h.broker.unexpected_full_fallbacks, 0)

    def test_repack_keeps_slow_consumer_fully_compressed(self):
        h, bodies, _ = self._run(RotatePolicy.REPACK)
        self.assertEqual(h.consumers["slow"].full_messages, 0)

    def test_fallback_costs_the_slow_consumer_full_frames(self):
        repack, _, _ = self._run(RotatePolicy.REPACK)
        fallback, _, _ = self._run(RotatePolicy.FALLBACK)
        self.assertGreater(fallback.consumers["slow"].full_messages, 0)
        self.assertGreater(
            fallback.total_bytes("slow"),
            repack.total_bytes("slow"),
            "fallback must cost the laggard more wire bytes than repack",
        )

    def test_fast_consumer_unaffected_by_slow_consumers_lag(self):
        repack, _, _ = self._run(RotatePolicy.REPACK)
        fallback, _, _ = self._run(RotatePolicy.FALLBACK)
        self.assertEqual(
            repack.total_bytes("fast"),
            fallback.total_bytes("fast"),
            "a caught-up consumer should not pay for another consumer's lag",
        )

    def test_defer_keeps_everything_compressed_but_delays_the_new_dictionary(self):
        h, bodies, rotations = self._run(RotatePolicy.DEFER)
        self.assertTrue(any(r.deferred for r in rotations))
        self.assertEqual(h.consumers["slow"].full_messages, 0)
        h.consumers["slow"].assert_complete(bodies)


class ConsumerRestart(unittest.TestCase):
    def test_restart_without_dictionaries_recovers_from_resent_blocks(self):
        _, bodies = timeline(phases=2, size=100, seed=4)
        h = Harness()
        h.install(bodies[:40])
        h.attach("c")
        for body in bodies[:60]:
            h.broker.publish(body)
        h.pump("c", max_messages=30)

        cursor = h.broker.consumer("c").cursor
        h.consumers["c"].restart(keep_dictionaries=False, keep_fingerprints=True)
        h.broker.detach("c")
        h.attach("c", cursor=cursor)
        for body in bodies[60:]:
            h.broker.publish(body)
        h.drain("c")
        h.consumers["c"].assert_complete(bodies)
        self.assertGreaterEqual(h.consumers["c"].dict_frames, 2)

    def test_restart_after_generation_was_retired_gets_a_control_frame(self):
        _, bodies = timeline(phases=3, size=100, seed=5)
        h = Harness()
        h.install(bodies[:40])
        h.attach("c")
        for body in bodies[:50]:
            h.broker.publish(body)
        h.pump("c", max_messages=10)
        old_gen = h.broker.store.active.gen
        held = h.consumers["c"].held_fingerprints()

        # Consumer goes away holding gen 1.
        h.broker.detach("c")
        cursor = 10
        # Meanwhile three more generations come and go; gen 1 is retired.
        for family in (1, 2, 3):
            h.broker.trim_to(cursor)
            h.rotate(bodies[100:160], RotatePolicy.FALLBACK)
        self.assertIsNone(h.broker.store.get(old_gen))

        h.attach("c", cursor=cursor, held=held)
        h.consumers["c"].restart(keep_dictionaries=True)
        for body in bodies[50:]:
            h.broker.publish(body)
        h.drain("c")
        h.consumers["c"].assert_complete(bodies)
        self.assertGreaterEqual(h.consumers["c"].control_frames, 1)

    def test_fingerprint_mismatch_forces_a_fresh_block(self):
        _, bodies = timeline(phases=1, size=80, seed=6)
        h = Harness()
        h.install(bodies[:40])
        h.attach("c")
        for body in bodies:
            h.broker.publish(body)
        h.pump("c", max_messages=10)
        cursor = h.broker.consumer("c").cursor
        gen = h.broker.store.active.gen
        h.broker.detach("c")
        h.consumers["c"].restart(keep_dictionaries=False, keep_fingerprints=True)
        # Pretend the consumer remembers a *different* dictionary for this gen.
        h.consumers["c"].fingerprints[gen] = 0xDEADBEEF
        h.attach("c", cursor=cursor, held=h.consumers["c"].held_fingerprints())
        h.drain("c")
        h.consumers["c"].assert_complete(bodies)
        self.assertGreaterEqual(h.consumers["c"].dict_frames, 1)


class BrokerRestart(unittest.TestCase):
    def test_broker_restart_mid_rotation_preserves_bytes_and_generations(self):
        msgs, bodies = timeline(phases=3, size=100, seed=7)
        h = Harness()
        h.install(bodies[:40])
        h.attach("fast")
        h.attach("slow")
        for m in msgs:
            if m.seq and m.seq % 100 == 0:
                h.broker.trim()
                h.rotate(bodies[m.seq - 50 : m.seq], RotatePolicy.REPACK)
            h.broker.publish(m.body)
            if m.seq % 3 == 0:
                h.pump("fast")
            if m.seq % 25 == 0:
                h.pump("slow", max_messages=3)
            if m.seq == 150:
                state = h.broker.export_state()
                h.broker = type(h.broker).import_state(state)
        h.drain("fast")
        h.drain("slow")
        h.consumers["fast"].assert_complete(bodies)
        h.consumers["slow"].assert_complete(bodies)
        self.assertLessEqual(len(h.broker.store.live), 2)

    def test_restart_keeps_queued_dictionary_blocks(self):
        _, bodies = timeline(phases=2, size=80, seed=8)
        h = Harness()
        h.install(bodies[:40])
        h.attach("c")
        for body in bodies[:50]:
            h.broker.publish(body)
        h.pump("c", max_messages=10)
        h.rotate(bodies[40:80], RotatePolicy.REPACK)  # block queued, not sent
        state = h.broker.export_state()
        self.assertTrue(state["consumers"]["c"]["outbox"])
        h.broker = type(h.broker).import_state(state)
        for body in bodies[50:]:
            h.broker.publish(body)
        h.drain("c")
        h.consumers["c"].assert_complete(bodies)


if __name__ == "__main__":
    unittest.main()
