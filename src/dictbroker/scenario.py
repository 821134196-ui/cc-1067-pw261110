"""End-to-end scenario: fast and slow consumers through rotation + restarts.

Each run uses one rotation policy so the policies can be compared on identical
input.  A run:

1. trains a first dictionary, attaches a fast and a slow consumer;
2. publishes a four-phase timeline whose vocabulary shifts at each boundary;
3. rotates the dictionary at every boundary (trimming the log to the slow
   consumer's cursor first, so repack cost is exactly "what is still owed");
4. restarts the fast consumer (loses raw dictionaries, keeps its cursor) at
   ``restart_at``, then restarts the *broker process* at ``broker_restart_at``;
5. drains to the end and checks that both consumers decoded every body, in
   order, byte for byte.

The JSON report separates message bytes from dictionary/control bytes and
says what each rotation actually did.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time

from .broker import Broker, RotatePolicy
from .codec import FrameCodec, FrameKind
from .consumer import Consumer
from .workload import build_dictionary, generate_timeline

POLICIES = (RotatePolicy.REPACK, RotatePolicy.FALLBACK, RotatePolicy.DEFER)


def sha(bodies: list[bytes]) -> str:
    h = hashlib.sha256()
    for b in bodies:
        h.update(len(b).to_bytes(4, "big"))
        h.update(b)
    return h.hexdigest()


class Run:
    """One broker + two consumers + traffic accounting."""

    def __init__(self, policy: RotatePolicy, *, dict_limit: int) -> None:
        self.policy = policy
        self.dict_limit = dict_limit
        self.broker = Broker(max_live=2)
        self.consumers = {"fast": Consumer("fast"), "slow": Consumer("slow")}
        self.message_bytes = {"fast": 0, "slow": 0}
        self.protocol_bytes = {"fast": 0, "slow": 0}
        self.dict_blocks = {"fast": 0, "slow": 0}
        self.control_frames = {"fast": 0, "slow": 0}
        self.rotations: list[dict] = []
        self.events: list[str] = []

    # ------------------------------------------------------------------
    def start(self, training: list[bytes], cursor: int = 0) -> None:
        d = self.broker.install_initial(build_dictionary(training, limit=self.dict_limit))
        for name in self.consumers:
            self.broker.attach(
                name, cursor=cursor, held={d.gen: d.fp}, rehydrate=True
            )

    def _accept(self, name: str, frames: list[bytes]) -> int:
        delivered = 0
        for raw in frames:
            kind = FrameCodec.kind_of(raw)
            if kind is FrameKind.MSG:
                self.message_bytes[name] += len(raw)
                delivered += 1
            else:
                self.protocol_bytes[name] += len(raw)
                if kind is FrameKind.DICT:
                    self.dict_blocks[name] += 1
                else:
                    self.control_frames[name] += 1
        self.consumers[name].receive(frames)
        return delivered

    def pump(self, name: str, *, max_messages: int | None = None) -> int:
        d = self.broker.deliver(name, max_messages=max_messages)
        return self._accept(name, d.frames) if d.frames else 0

    def rotate(self, raw: bytes, *, at_seq: int) -> dict:
        self.broker.trim()  # only repack what is genuinely still owed
        report = self.broker.rotate(raw, policy=self.policy)
        row = {"at_seq": at_seq, **report.to_dict()}
        self.rotations.append(row)
        return row

    # ------------------------------------------------------------------
    def restart_consumer(self, name: str, *, keep_dictionaries: bool) -> None:
        state = self.broker.consumer(name)
        cursor = state.cursor
        meta = self.consumers[name].restart(
            keep_dictionaries=keep_dictionaries, keep_fingerprints=True
        )
        self.broker.detach(name)
        self.broker.attach(
            name,
            cursor=max(cursor, meta["cursor"]),
            held=meta["held"],
            rehydrate=True,
        )
        self.events.append(
            f"consumer {name} restarted at seq {cursor} "
            f"(dicts kept={'yes' if keep_dictionaries else 'no'})"
        )

    def restart_broker(self) -> None:
        state = self.broker.export_state()
        self.broker = Broker.import_state(state)
        self.events.append(
            f"broker restarted at seq {self.broker.next_seq}; live gens "
            f"{[d.gen for d in self.broker.store.live]}"
        )

    def totals(self, name: str) -> dict:
        msg = self.message_bytes[name]
        proto = self.protocol_bytes[name]
        c = self.consumers[name]
        return {
            **c.cost(),
            "message_bytes": msg,
            "protocol_bytes": proto,
            "total_bytes": msg + proto,
            "dict_blocks_received": self.dict_blocks[name],
            "control_frames_received": self.control_frames[name],
        }


def run(
    policy: RotatePolicy | str = RotatePolicy.REPACK,
    *,
    seed: int = 1,
    phases: int = 4,
    phase: int = 300,
    fast_every: int = 3,
    slow_every: int = 450,
    dict_limit: int = 8192,
    restart_at: int = 450,
    broker_restart_at: int = 700,
    verbose: bool = False,
) -> dict:
    policy = RotatePolicy(policy)
    timeline = generate_timeline([phase] * phases, families=list(range(phases)), seed=seed)
    bodies = [m.body for m in timeline]

    r = Run(policy, dict_limit=dict_limit)
    r.start(bodies[:60])

    for i, msg in enumerate(timeline):
        if i and i % phase == 0:
            # Train on the incoming phase: vocabulary rollouts are known ahead
            # of time, so the dictionary is ready when the boundary is crossed.
            sample = bodies[i : min(len(bodies), i + 80)]
            row = r.rotate(build_dictionary(sample, limit=dict_limit), at_seq=i)
            if verbose:
                print(
                    f"[{policy.value}] rotate@{i}: installed={row['installed']} "
                    f"new={row['new_gen']} evicted={row['evicted']} "
                    f"repacked={row['repacked']} fell_back={row['fell_back']} "
                    f"deferred={row['deferred']} resident={row['resident_gens']}",
                    file=sys.stderr,
                )

        r.broker.publish(msg.body)

        if i % fast_every == 0:
            r.pump("fast")
        if i % slow_every == 0:
            r.pump("slow", max_messages=slow_every // 6)

        if i == restart_at:
            r.restart_consumer("fast", keep_dictionaries=False)
        if i == broker_restart_at:
            r.restart_broker()

    # Drain: fast keeps up with everything; slow finishes at its own pace.
    guard = 0
    while guard < 10_000:
        guard += 1
        fast_pending = r.broker.pending("fast") or r.broker.consumer("fast").outbox
        slow_pending = r.broker.pending("slow") or r.broker.consumer("slow").outbox
        if not fast_pending and not slow_pending:
            break
        r.pump("fast")
        r.pump("slow", max_messages=30)

    fast, slow = r.consumers["fast"], r.consumers["slow"]
    fast.assert_complete(bodies)
    slow.assert_complete(bodies)

    raw_total = sum(len(b) for b in bodies)
    report = {
        "policy": policy.value,
        "input": {
            "messages": len(bodies),
            "raw_bytes": raw_total,
            "avg_body_bytes": round(raw_total / len(bodies), 1),
            "phases": phases,
            "phase_size": phase,
            "seed": seed,
            "dict_limit": dict_limit,
            "max_live": r.broker.store.max_live,
        },
        "correctness": {
            "raw_sha256": sha(bodies),
            "fast_sha256": sha(fast.bodies),
            "slow_sha256": sha(slow.bodies),
            "fast_ok": fast.bodies == bodies,
            "slow_ok": slow.bodies == bodies,
        },
        "volume": {
            name: {
                **r.totals(name),
                "wire_ratio_vs_raw": round(
                    raw_total / max(1, r.totals(name)["total_bytes"]), 2
                ),
            }
            for name in ("fast", "slow")
        },
        "rotations": r.rotations,
        "events": r.events,
        "broker": {
            "installed": r.broker.store.installed,
            "evicted": r.broker.store.evicted,
            "live_gens": [d.gen for d in r.broker.store.live],
            "retained_messages": r.broker.retained_messages,
            "retained_bytes": r.broker.retained_bytes,
            "peak_retained_bytes": r.broker.max_retained_bytes,
        },
    }
    return report


def break_even(*, seed: int = 1, phase: int = 300, dict_limit: int = 8192) -> dict:
    """Measure repack cost against the two alternatives on real bodies.

    For a lagging consumer holding ``W`` pending messages:

    * ``repack``: recompress each pending body under the new dictionary;
    * ``keep``: retain the old generation, so nothing is rewritten, but the
      slot is not free and future publishes use stale vocabulary;
    * ``full``: retire and send the pending window as full frames.

    Also reports the dictionary block cost itself, and how many messages must
    flow before the block's bytes are repaid (the real reason "repack" often
    beats "carry the dictionary": the block is a fixed toll, the repack is
    proportional to the lag).
    """
    timeline = generate_timeline([phase] * 4, families=[0, 1, 2, 3], seed=seed)
    bodies = [m.body for m in timeline]
    old = build_dictionary(bodies[:60], limit=dict_limit)
    # The trainer runs offline on a sample of the *incoming* window (region
    # rollouts are known in advance), which is the realistic way to get an
    # up-to-date dictionary at the boundary.
    new = build_dictionary(bodies[phase : phase + 80], limit=dict_limit)

    def enc(body: bytes, zdict: bytes, gen: int, fp: int) -> bytes:
        return FrameCodec.encode_msg(body, seq=0, zdict=zdict, gen=gen, fingerprint=fp)

    def timed(fn) -> tuple[int, float]:
        t0 = time.perf_counter_ns()
        n = fn()
        return n, (time.perf_counter_ns() - t0) / 1e6

    windows = [w for w in (25, 50, 100, 200, 400) if w <= phase]
    rows = []
    for window in windows:
        pending = bodies[phase - window : phase]
        full_bytes, _ = timed(lambda: sum(len(FrameCodec.encode_msg(b, seq=0)) for b in pending))
        keep_bytes, keep_ms = timed(lambda: sum(len(enc(b, old, 1, 1)) for b in pending))
        repack_bytes, repack_ms = timed(lambda: sum(len(enc(b, new, 2, 2)) for b in pending))
        block = FrameCodec.encode_dict(2, new, seq=0)
        rows.append(
            {
                "pending_messages": window,
                "full_frame_bytes": full_bytes,
                "keep_old_gen_bytes": keep_bytes,
                "repack_new_gen_bytes": repack_bytes,
                "repack_extra_vs_keep": repack_bytes - keep_bytes,
                "full_extra_vs_keep": full_bytes - keep_bytes,
                "repack_cpu_ms": round(repack_ms, 3),
                "keep_cpu_ms": round(keep_ms, 3),
                "dict_block_bytes": len(block),
            }
        )

    # What DEFER really costs: publishing under an old generation whose
    # vocabulary no longer matches the stream.
    steady = bodies[phase + 100 : phase + 300]
    old_for_phase = old  # generation 1, trained on family 0
    new_for_phase = new  # generation trained on family 1
    fresh_bytes, fresh_ms = timed(
        lambda: sum(len(enc(b, new_for_phase, 4, 4)) for b in steady)
    )
    stale_bytes, stale_ms = timed(
        lambda: sum(len(enc(b, old_for_phase, 1, 1)) for b in steady)
    )
    plain_bytes = sum(len(FrameCodec.encode_msg(b, seq=0)) for b in steady)
    saving_per_msg = (plain_bytes - fresh_bytes) / len(steady)
    block_bytes = len(FrameCodec.encode_dict(2, new, seq=0))
    stale_penalty = (stale_bytes - fresh_bytes) / len(steady)
    for row in rows:
        row["messages_to_amortise_block"] = (
            round(block_bytes / saving_per_msg, 1) if saving_per_msg > 0 else None
        )
        # Repacking costs this much extra on the pending window; holding the
        # generation costs ``stale_penalty`` on every message published while
        # it is held.  Crossover = messages the laggard can stay behind.
        extra = row["repack_extra_vs_keep"]
        row["defer_break_even_messages"] = (
            round(extra / stale_penalty, 1) if stale_penalty > 0 else None
        )
    return {
        "saving_per_message_bytes": round(saving_per_msg, 2),
        "dict_block_bytes": block_bytes,
        "stale_vocabulary": {
            "messages_measured": len(steady),
            "fresh_dict_bytes": fresh_bytes,
            "stale_dict_bytes": stale_bytes,
            "full_frame_bytes": plain_bytes,
            "stale_penalty_bytes_per_message": round(stale_penalty, 2),
            "fresh_cpu_ms": round(fresh_ms, 3),
            "stale_cpu_ms": round(stale_ms, 3),
        },
        "rows": rows,
    }


def compare_policies(runs: dict[str, dict]) -> dict:
    """Policy comparison on identical traffic."""
    if "repack" not in runs:
        return {}
    base = runs["repack"]
    out = {}
    for name, run in runs.items():
        slow = run["volume"]["slow"]
        fast = run["volume"]["fast"]
        out[name] = {
            "slow_total_bytes": slow["total_bytes"],
            "fast_total_bytes": fast["total_bytes"],
            "slow_full_messages": slow["full_messages"],
            "slow_ratio_vs_raw": slow["wire_ratio_vs_raw"],
            "deferred_rotations": sum(1 for r in run["rotations"] if r["deferred"]),
            "repacked_messages": sum(r["repacked"] for r in run["rotations"]),
            "repack_cpu_ms": round(sum(r["repack_ms"] for r in run["rotations"]), 3),
            "slow_extra_vs_repack": slow["total_bytes"]
            - base["volume"]["slow"]["total_bytes"],
            "fast_extra_vs_repack": fast["total_bytes"]
            - base["volume"]["fast"]["total_bytes"],
            "peak_retained_bytes": run["broker"]["peak_retained_bytes"],
        }
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="dictionary rotation scenario")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--phase", type=int, default=300)
    ap.add_argument("--slow-every", type=int, default=450)
    ap.add_argument("--fast-every", type=int, default=3)
    ap.add_argument("--dict-limit", type=int, default=8192)
    ap.add_argument("--restart-at", type=int, default=450)
    ap.add_argument("--broker-restart-at", type=int, default=700)
    ap.add_argument("--policy", choices=[p.value for p in POLICIES], default=None)
    ap.add_argument("--all-policies", action="store_true")
    ap.add_argument("--break-even", action="store_true")
    ap.add_argument("--verbose", action="store_true")
    args = ap.parse_args(argv)

    selected = (
        [RotatePolicy(args.policy)]
        if args.policy
        else list(POLICIES)
        if args.all_policies
        else [RotatePolicy.REPACK]
    )
    reports = {
        p.value: run(
            p,
            seed=args.seed,
            phase=args.phase,
            slow_every=args.slow_every,
            fast_every=args.fast_every,
            dict_limit=args.dict_limit,
            restart_at=args.restart_at,
            broker_restart_at=args.broker_restart_at,
            verbose=args.verbose,
        )
        for p in selected
    }
    out: dict = {"runs": reports}
    if len(reports) > 1:
        out["compare"] = compare_policies(reports)
    if args.break_even:
        out["break_even"] = break_even(
            seed=args.seed, phase=args.phase, dict_limit=args.dict_limit
        )
    print(json.dumps(out, indent=2))
    ok = all(
        r["correctness"]["fast_ok"] and r["correctness"]["slow_ok"]
        for r in reports.values()
    )
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
