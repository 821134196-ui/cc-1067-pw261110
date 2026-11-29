"""Broker-side dictionary-compressed log and per-consumer delivery.

Model
-----
* Messages are appended to a retained log.  Each carries the dictionary
  generation that was active when it was published (``gen=0`` before any
  dictionary: those always travel as full frames).  A dictionary only ever
  compresses *message* bodies; the dictionary block itself is compressed
  without one.
* Dictionaries and messages travel as independent frames.  A dictionary block
  is queued to a consumer before any message that needs it; a CONTROL frame
  retires a generation only after every message that needed it.  A consumer
  that reads its stream in order therefore never needs a generation it has
  already dropped.  ``ConsumerState.resident`` counts blocks *delivered*;
  blocks still in ``outbox`` are pending.  The broker only compresses a
  message for a consumer that holds the block, so the invariant is checked,
  not assumed.
* At most ``max_live`` (default 2) generations are resident.  Installing a
  third retires the oldest.  Anything still retained in the log that was
  compressed under the retiring generation must be dealt with, and the
  rotation policy decides how:

  ``REPACK``    Rewrite those messages under the new generation.  Costs one
                recompression per pending body at rotation time; every
                consumer keeps dictionary-ratio bytes.
  ``FALLBACK``  Mark those messages full-frame.  No recompression; laggards
                pay raw-size bytes for their whole pending window.
  ``DEFER``     Do not install the new dictionary yet, and keep publishing
                under the old one, as long as some consumer is still owed
                messages it can only decode with the old generation.  No
                repack CPU and no full-frame bytes; the price is that new
                messages are compressed with stale vocabulary until the
                laggard catches up.  If nobody is blocked, DEFER installs
                immediately and falls the affected messages back.

* A consumer that disconnects and comes back is trusted for its cursor; the
  broker re-sends whatever dictionary blocks it is missing (including blocks
  still queued when a broker process restarts).  Generations it believes in
  but the broker has dropped are announced with a CONTROL frame.
"""

from __future__ import annotations

import base64
import time
from collections import OrderedDict, deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Iterable

from .codec import FrameCodec, FrameKind
from .dictionary import Dictionary, DictionaryStore


class BrokerError(Exception):
    pass


class NotSubscribed(BrokerError):
    pass


class CursorOutOfRange(BrokerError):
    pass


class DeliveryMode(str, Enum):
    DICT = "dict"
    FULL = "full"


class RotatePolicy(str, Enum):
    REPACK = "repack"
    FALLBACK = "fallback"
    DEFER = "defer"


@dataclass
class _Entry:
    seq: int
    body: bytes
    gen: int
    force_full: bool = False
    repacked_from: int | None = None
    _frames: dict[str, bytes] = field(default_factory=dict, repr=False)

    def __repr__(self) -> str:
        return f"_Entry(seq={self.seq}, len={len(self.body)}, gen={self.gen})"

    def cached(self, mode: DeliveryMode) -> bytes | None:
        return self._frames.get(mode.value)

    def cache(self, mode: DeliveryMode, frame: bytes) -> bytes:
        self._frames[mode.value] = frame
        return frame

    def drop_frames(self) -> None:
        self._frames.clear()


@dataclass
class ConsumerStats:
    messages: int = 0
    message_bytes: int = 0
    dict_messages: int = 0
    full_messages: int = 0
    protocol_frames: int = 0
    protocol_bytes: int = 0


@dataclass
class ConsumerState:
    name: str
    cursor: int
    # generation -> fingerprint of dictionary blocks *delivered* to the
    # consumer.  A block still sitting in ``outbox`` is not counted, so the
    # broker never compresses a message against a dictionary the consumer has
    # not actually received.
    resident: dict[int, int] = field(default_factory=dict)
    prefer_full: bool = False
    outbox: deque[bytes] = field(default_factory=deque, repr=False)
    stats: ConsumerStats = field(default_factory=ConsumerStats)

    def holds(self, gen: int, fp: int) -> bool:
        return self.resident.get(gen) == fp

    def queued_dict_gens(self) -> set[int]:
        return {
            FrameCodec.parse_dict(raw)[0]
            for raw in self.outbox
            if FrameCodec.kind_of(raw) is FrameKind.DICT
        }

    def holds_or_pending(self, gen: int, fp: int) -> bool:
        """True if the consumer has the block, or will get it before messages."""
        return self.holds(gen, fp) or gen in self.queued_dict_gens()


@dataclass
class Delivery:
    frames: list[bytes]
    seqs: list[int]
    modes: list[DeliveryMode]
    protocol_bytes: int
    message_bytes: int

    @property
    def wire_bytes(self) -> int:
        return self.protocol_bytes + self.message_bytes


@dataclass
class RotationReport:
    requested_gen: int
    installed: bool
    new_gen: int | None = None
    evicted: tuple[int, ...] = ()
    policy: str = ""
    repacked: int = 0
    repacked_bodies: int = 0
    repacked_frame_bytes: int = 0
    repack_ms: float = 0.0
    fell_back: int = 0
    deferred: bool = False
    required_by: tuple[str, ...] = ()
    resident_gens: tuple[int, ...] = ()
    note: str = ""

    def to_dict(self) -> dict:
        return {
            "requested_gen": self.requested_gen,
            "installed": self.installed,
            "new_gen": self.new_gen,
            "evicted": list(self.evicted),
            "policy": self.policy,
            "repacked": self.repacked,
            "repacked_bodies": self.repacked_bodies,
            "repacked_frame_bytes": self.repacked_frame_bytes,
            "repack_ms": round(self.repack_ms, 4),
            "fell_back": self.fell_back,
            "deferred": self.deferred,
            "required_by": list(self.required_by),
            "resident_gens": list(self.resident_gens),
            "note": self.note,
        }


class Broker:
    def __init__(self, max_live: int = 2) -> None:
        self.store = DictionaryStore(max_live=max_live)
        self._log: "OrderedDict[int, _Entry]" = OrderedDict()
        self._base_seq = 0
        self._next_seq = 0
        self._consumers: dict[str, ConsumerState] = {}
        self._rotations: list[RotationReport] = []
        self._max_retained_bytes = 0
        # Safety net for the outbox ordering invariant; see ``_frame_for``.
        self.unexpected_full_fallbacks = 0

    # ------------------------------------------------------------------
    # queries
    # ------------------------------------------------------------------
    @property
    def base_seq(self) -> int:
        return self._base_seq

    @property
    def next_seq(self) -> int:
        return self._next_seq

    @property
    def active_gen(self) -> int:
        d = self.store.active
        return d.gen if d is not None else 0

    @property
    def retained_messages(self) -> int:
        return len(self._log)

    @property
    def retained_bytes(self) -> int:
        return sum(len(e.body) for e in self._log.values()) + sum(
            len(f) for e in self._log.values() for f in e._frames.values()
        )

    @property
    def max_retained_bytes(self) -> int:
        return self._max_retained_bytes

    @property
    def rotations(self) -> tuple[RotationReport, ...]:
        return tuple(self._rotations)

    def consumer(self, name: str) -> ConsumerState:
        try:
            return self._consumers[name]
        except KeyError as exc:
            raise NotSubscribed(name) from exc

    def pending(self, name: str) -> int:
        return self._next_seq - self.consumer(name).cursor

    # ------------------------------------------------------------------
    # publishing / dictionaries
    # ------------------------------------------------------------------
    def install_initial(self, raw: bytes) -> Dictionary:
        if self._next_seq != 0 or self.store.live:
            raise BrokerError("initial dictionary must be installed before publishing")
        d, _ = self.store.install(raw, 0)
        self._max_retained_bytes = max(self._max_retained_bytes, self.retained_bytes)
        return d

    def publish(self, body: bytes) -> int:
        if not isinstance(body, (bytes, bytearray, memoryview)):
            raise TypeError("body must be bytes")
        seq = self._next_seq
        self._log[seq] = _Entry(seq=seq, body=bytes(body), gen=self.active_gen)
        self._next_seq += 1
        self._max_retained_bytes = max(self._max_retained_bytes, self.retained_bytes)
        return seq

    def publish_many(self, bodies: Iterable[bytes]) -> list[int]:
        return [self.publish(b) for b in bodies]

    def rotate(
        self,
        raw: bytes,
        *,
        policy: RotatePolicy | str = RotatePolicy.REPACK,
    ) -> RotationReport:
        policy = RotatePolicy(policy)
        victim = self.store.eviction_candidate()
        report = RotationReport(
            requested_gen=self.store.next_gen(),
            installed=False,
            policy=policy.value,
            resident_gens=tuple(d.gen for d in self.store.live),
        )

        affected = [e for e in self._log.values() if victim and e.gen == victim.gen]
        # Who would lose dictionary-ratio decoding if ``victim`` retired?
        # "Holds" means the block is delivered or queued ahead of messages;
        # a consumer that attached after the rotation never had it and will
        # read the affected window as full frames either way.
        required_by = sorted(
            {
                name
                for name, st in self._consumers.items()
                if victim is not None
                and st.holds_or_pending(victim.gen, victim.fp)
                and any(e.seq >= st.cursor for e in affected)
            }
        )
        report.required_by = tuple(required_by)

        if victim is not None and affected and policy is RotatePolicy.DEFER:
            if required_by:
                report.deferred = True
                report.note = (
                    f"gen {victim.gen} still backs {len(affected)} retained "
                    f"message(s) held by {', '.join(required_by)}; new "
                    "dictionary not installed"
                )
                self._rotations.append(report)
                return report
            report.note = (
                f"gen {victim.gen} backs {len(affected)} retained message(s) "
                "that no consumer is holding; installing without repacking"
            )

        start = time.perf_counter_ns()
        new_dict, evicted = self.store.install(raw, self._next_seq)
        evicted_gens = {d.gen for d in evicted}
        report.installed = True
        report.new_gen = new_dict.gen
        report.evicted = tuple(sorted(evicted_gens))

        # Frames compressed under an evicted generation are unusable forever.
        for e in self._log.values():
            if e.gen in evicted_gens:
                e.drop_frames()

        if policy is RotatePolicy.REPACK:
            for e in affected:
                if e.force_full or e.gen not in evicted_gens:
                    continue
                old = e.gen
                e.gen = new_dict.gen
                frame = FrameCodec.encode_msg(
                    e.body,
                    seq=e.seq,
                    zdict=new_dict.raw,
                    gen=new_dict.gen,
                    fingerprint=new_dict.fp,
                )
                e.cache(DeliveryMode.DICT, frame)
                e.repacked_from = old
                report.repacked += 1
                report.repacked_bodies += len(e.body)
                report.repacked_frame_bytes += len(frame)
        elif policy is RotatePolicy.FALLBACK or policy is RotatePolicy.DEFER:
            # FALLBACK: always.  DEFER: only on the path where nobody was
            # blocked, so the eviction goes ahead and those messages travel
            # full-frame rather than staying unreadable.
            for e in affected:
                if not e.force_full:
                    e.force_full = True
                    e.drop_frames()
                    report.fell_back += 1
        report.repack_ms = (time.perf_counter_ns() - start) / 1e6
        report.resident_gens = tuple(d.gen for d in self.store.live)

        # Retirement notices first, then the new block: everything the
        # consumer must know before the first message that uses it.
        for st in self._consumers.values():
            st.resident.pop(new_dict.gen, None)
            for g in report.evicted:
                st.resident.pop(g, None)
            for g in report.evicted:
                st.outbox.append(FrameCodec.encode_control(g))
            st.outbox.append(new_dict.block)

        self._rotations.append(report)
        return report

    # ------------------------------------------------------------------
    # consumers
    # ------------------------------------------------------------------
    def attach(
        self,
        name: str,
        *,
        cursor: int | None = None,
        held: dict[int, int] | None = None,
        rehydrate: bool = True,
        prefer_full: bool = False,
    ) -> ConsumerState:
        """Attach (or re-attach) a consumer at ``cursor``.

        ``held`` maps generation -> fingerprint of dictionaries the consumer
        still has.  Live generations it lacks (or whose fingerprint differs, or
        that ``rehydrate`` says to re-send) are queued as dictionary blocks;
        generations the broker has dropped are queued as control frames.
        """
        if name in self._consumers:
            self.detach(name)
        if cursor is None:
            cursor = self._base_seq
        if cursor < self._base_seq:
            raise CursorOutOfRange(
                f"cursor {cursor} below retained floor {self._base_seq}"
            )
        if cursor > self._next_seq:
            raise CursorOutOfRange(f"cursor {cursor} beyond tail {self._next_seq}")
        state = ConsumerState(
            name=name, cursor=cursor, resident=dict(held or {}), prefer_full=prefer_full
        )
        self._consumers[name] = state
        self._resync(state, rehydrate=rehydrate)
        return state

    def _resync(self, state: ConsumerState, *, rehydrate: bool) -> None:
        """Queue what the consumer needs before its next message frame.

        Drops generations the broker no longer has (control frame), and sends
        the block for every live generation the consumer lacks -- or for all
        of them when ``rehydrate`` says the consumer lost its raw bytes.
        Duplicate blocks already queued are collapsed, so a reconnect during a
        rotation burst does not multiply dictionary traffic.
        """
        live = {d.gen: d for d in self.store.live}
        for gen in list(state.resident):
            if gen not in live:
                state.outbox.append(FrameCodec.encode_control(gen))
                del state.resident[gen]
        queued = set()
        for raw in state.outbox:
            if FrameCodec.kind_of(raw) is FrameKind.DICT:
                queued.add(FrameCodec.parse_dict(raw)[0])
        for d in self.store.live:
            if d.gen in queued:
                continue
            if state.holds(d.gen, d.fp) and not rehydrate:
                continue
            state.outbox.append(d.block)

    def detach(self, name: str) -> None:
        self._consumers.pop(name, None)

    def deliver(
        self,
        name: str,
        *,
        max_messages: int | None = None,
        max_frames: int | None = None,
    ) -> Delivery:
        """Hand the consumer its next protocol frames and message frames."""
        state = self.consumer(name)
        frames: list[bytes] = []
        seqs: list[int] = []
        modes: list[DeliveryMode] = []
        protocol_bytes = 0
        message_bytes = 0

        while state.outbox and (max_frames is None or len(frames) < max_frames):
            raw = state.outbox.popleft()
            frames.append(raw)
            protocol_bytes += len(raw)
            state.stats.protocol_frames += 1
            state.stats.protocol_bytes += len(raw)
            if FrameCodec.kind_of(raw) is FrameKind.DICT:
                gen, _seq, fp, _raw = FrameCodec.parse_dict(raw)
                state.resident[gen] = fp

        while state.cursor < self._next_seq:
            if max_frames is not None and len(frames) >= max_frames:
                break
            if max_messages is not None and len(seqs) >= max_messages:
                break
            entry = self._log[state.cursor]
            frame, mode = self._frame_for(state, entry)
            frames.append(frame)
            seqs.append(entry.seq)
            modes.append(mode)
            message_bytes += len(frame)
            state.stats.messages += 1
            state.stats.message_bytes += len(frame)
            if mode is DeliveryMode.DICT:
                state.stats.dict_messages += 1
            else:
                state.stats.full_messages += 1
            state.cursor += 1

        return Delivery(
            frames=frames,
            seqs=seqs,
            modes=modes,
            protocol_bytes=protocol_bytes,
            message_bytes=message_bytes,
        )

    def _frame_for(
        self, state: ConsumerState, entry: _Entry
    ) -> tuple[bytes, DeliveryMode]:
        if not state.prefer_full and not entry.force_full and entry.gen:
            d = self.store.get(entry.gen)
            if d is None:
                # Rotation guarantees this cannot happen for retained entries.
                raise BrokerError(
                    f"entry {entry.seq} references retired generation {entry.gen}; "
                    "rotation should have repacked or fallen it back"
                )
            if not state.holds(d.gen, d.fp):
                # The outbox ordering invariant says this is unreachable.  If
                # it ever fires, correctness still wins: a full frame decodes
                # anywhere.  The counter keeps the anomaly visible.
                self.unexpected_full_fallbacks += 1
                return self._full_frame(entry), DeliveryMode.FULL
            frame = entry.cached(DeliveryMode.DICT)
            if frame is None:
                frame = entry.cache(
                    DeliveryMode.DICT,
                    FrameCodec.encode_msg(
                        entry.body,
                        seq=entry.seq,
                        zdict=d.raw,
                        gen=d.gen,
                        fingerprint=d.fp,
                    ),
                )
            return frame, DeliveryMode.DICT
        return self._full_frame(entry), DeliveryMode.FULL

    def _full_frame(self, entry: _Entry) -> bytes:
        frame = entry.cached(DeliveryMode.FULL)
        if frame is None:
            frame = entry.cache(
                DeliveryMode.FULL, FrameCodec.encode_msg(entry.body, seq=entry.seq)
            )
        return frame

    # ------------------------------------------------------------------
    # retention
    # ------------------------------------------------------------------
    def trim(self) -> int:
        """Drop messages every attached consumer has been served.

        With no attached consumers nothing is dropped: a future reader may
        attach at the oldest retained sequence.
        """
        if not self._consumers:
            return 0
        floor = min(s.cursor for s in self._consumers.values())
        return self.trim_to(floor)

    def trim_to(self, floor: int) -> int:
        dropped = 0
        while self._log and self._base_seq < floor:
            del self._log[self._base_seq]
            self._base_seq += 1
            dropped += 1
        return dropped

    # ------------------------------------------------------------------
    # serialization (broker process restart)
    # ------------------------------------------------------------------
    def export_state(self) -> dict:
        return {
            "max_live": self.store.max_live,
            "base_seq": self._base_seq,
            "next_seq": self._next_seq,
            "next_gen": self.store.next_gen(),
            "live": [
                {
                    "gen": d.gen,
                    "install_seq": d.install_seq,
                    "raw": base64.b64encode(d.raw).decode("ascii"),
                }
                for d in self.store.live
            ],
            "log": [
                {
                    "seq": e.seq,
                    "gen": e.gen,
                    "force_full": e.force_full,
                    "repacked_from": e.repacked_from,
                    "body": base64.b64encode(e.body).decode("ascii"),
                }
                for e in self._log.values()
            ],
            "consumers": {
                n: {
                    "cursor": s.cursor,
                    "resident": dict(s.resident),
                    "prefer_full": s.prefer_full,
                    # Pending protocol frames are part of the consumer's view
                    # of the world.  Dropping them would force full frames
                    # until the next rotation, so they survive a restart.
                    "outbox": [base64.b64encode(f).decode("ascii") for f in s.outbox],
                }
                for n, s in self._consumers.items()
            },
            "rotations": [r.to_dict() for r in self._rotations],
        }

    @classmethod
    def import_state(cls, state: dict) -> "Broker":
        broker = cls(max_live=state["max_live"])
        broker._base_seq = state["base_seq"]
        broker._next_seq = state["next_seq"]
        broker.store._next_gen = state["next_gen"]
        for item in state["live"]:
            d = Dictionary(
                gen=item["gen"],
                raw=base64.b64decode(item["raw"]),
                install_seq=item["install_seq"],
            )
            broker.store._live[d.gen] = d
            broker.store.installed += 1
        for item in state["log"]:
            broker._log[item["seq"]] = _Entry(
                seq=item["seq"],
                body=base64.b64decode(item["body"]),
                gen=item["gen"],
                force_full=item["force_full"],
                repacked_from=item.get("repacked_from"),
            )
        for name, info in state["consumers"].items():
            broker._consumers[name] = ConsumerState(
                name=name,
                cursor=info["cursor"],
                resident={int(k): v for k, v in info["resident"].items()},
                prefer_full=info.get("prefer_full", False),
                outbox=deque(
                    base64.b64decode(f) for f in info.get("outbox", [])
                ),
            )
        for r in state.get("rotations", []):
            broker._rotations.append(
                RotationReport(
                    requested_gen=r["requested_gen"],
                    installed=r["installed"],
                    new_gen=r["new_gen"],
                    evicted=tuple(r["evicted"]),
                    policy=r.get("policy", ""),
                    repacked=r["repacked"],
                    repacked_bodies=r.get("repacked_bodies", 0),
                    repacked_frame_bytes=r.get("repacked_frame_bytes", 0),
                    repack_ms=r["repack_ms"],
                    fell_back=r["fell_back"],
                    deferred=r["deferred"],
                    required_by=tuple(r["required_by"]),
                    resident_gens=tuple(r.get("resident_gens", ())),
                    note=r["note"],
                )
            )
        broker._max_retained_bytes = broker.retained_bytes
        return broker
