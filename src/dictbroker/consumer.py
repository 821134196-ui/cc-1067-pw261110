"""Consumer-side simulation: applies dictionary blocks, decodes, checks bytes.

A :class:`Consumer` implements the receiver contract the broker assumes:

* DICT frames install a generation (fingerprint verified before use);
* CONTROL frames drop a generation, and the consumer refuses to decode a
  compressed frame whose generation it no longer holds -- it raises
  :class:`~dictbroker.codec.NeedDictionary` instead of guessing;
* MSG frames are decoded, length- and CRC-checked, and compared against the
  expected body when the driver supplies one.

The consumer keeps its own counters, so a test can assert the two things the
design promises: both sides agree on the bytes, and the wire volume is what we
think it is.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field

from .codec import (
    CorruptFrame,
    Frame,
    FrameCodec,
    FrameKind,
    NeedDictionary,
    dict_fingerprint,
)


class ConsumerError(Exception):
    pass


@dataclass
class Consumer:
    name: str
    dictionaries: dict[int, bytes] = field(default_factory=dict)
    fingerprints: dict[int, int] = field(default_factory=dict)
    bodies: list[bytes] = field(default_factory=list)
    seqs: list[int] = field(default_factory=list)

    # traffic as handed over by the broker
    received_bytes: int = 0
    protocol_frames: int = 0
    protocol_bytes: int = 0
    dict_frames: int = 0
    control_frames: int = 0
    message_bytes: int = 0
    dict_messages: int = 0
    full_messages: int = 0

    # decode accounting
    decode_errors: int = 0
    decode_cpu_ns: int = 0

    # ---------------------------------------------------------------- state
    def holds(self, gen: int) -> bool:
        return gen in self.dictionaries

    def install(self, gen: int, raw: bytes, fp: int | None = None) -> None:
        actual = dict_fingerprint(raw)
        if fp is not None and actual != fp:
            raise ConsumerError(
                f"dictionary {gen} fingerprint {actual:08x} != announced {fp:08x}"
            )
        self.dictionaries[gen] = raw
        self.fingerprints[gen] = actual

    def retire(self, gen: int) -> None:
        self.dictionaries.pop(gen, None)
        self.fingerprints.pop(gen, None)

    def held_fingerprints(self) -> dict[int, int]:
        return dict(self.fingerprints)

    # -------------------------------------------------------------- receive
    def receive(self, frames: list[bytes] | bytes) -> None:
        """Apply protocol frames; message frames are applied as they arrive.

        DICT and CONTROL frames must be applied in stream order, because a
        later message may depend on them.  Messages are decoded immediately:
        the consumer has no queue between transport and application, which is
        the simplest receiver that still needs the ordering guarantee.
        """
        if isinstance(frames, (bytes, bytearray)):
            frames = [frames]
        for raw in frames:
            kind = FrameCodec.kind_of(raw)
            self.protocol_frames += 1 if kind is not FrameKind.MSG else 0
            self.received_bytes += len(raw)
            frame, _ = FrameCodec.parse(raw)
            if frame.kind is FrameKind.DICT:
                self.dict_frames += 1
                self.protocol_bytes += len(raw)
                gen, _seq, fp, dictionary = FrameCodec.parse_dict(raw)
                self.install(gen, dictionary, fp)
            elif frame.kind is FrameKind.CONTROL:
                self.control_frames += 1
                self.protocol_bytes += len(raw)
                self.retire(frame.gen)
            else:
                if frame.compressed:
                    self.dict_messages += 1
                else:
                    self.full_messages += 1
                self.message_bytes += len(raw)
                self.decode(frame)

    def _resolve(self, gen: int, fp: int) -> bytes | None:
        if self.fingerprints.get(gen) != fp:
            return None
        return self.dictionaries.get(gen)

    def decode(self, frame: Frame) -> bytes:
        start = time.perf_counter_ns()
        try:
            body = frame.decode(self._resolve)
        except (NeedDictionary, CorruptFrame) as exc:
            self.decode_errors += 1
            self.decode_cpu_ns += time.perf_counter_ns() - start
            raise ConsumerError(f"{self.name}: {exc}") from exc
        self.decode_cpu_ns += time.perf_counter_ns() - start
        self.bodies.append(body)
        self.seqs.append(frame.seq)
        return body

    # -------------------------------------------------------------- restart
    def restart(
        self,
        *,
        keep_dictionaries: bool = True,
        keep_fingerprints: bool = True,
    ) -> dict:
        """Lose in-flight frames; optionally lose raw dictionaries too."""
        if not keep_dictionaries:
            self.dictionaries.clear()
            if not keep_fingerprints:
                self.fingerprints.clear()
        return {
            "cursor": (self.seqs[-1] + 1) if self.seqs else 0,
            "held": self.held_fingerprints(),
        }

    # ----------------------------------------------------------- assertions
    def assert_prefix(self, expected: list[bytes]) -> None:
        if self.bodies != expected[: len(self.bodies)]:
            for i, (got, want) in enumerate(zip(self.bodies, expected)):
                if got != want:
                    raise AssertionError(
                        f"{self.name}: decoded body {i} differs\n"
                        f"  got : {got[:120]!r}\n  want: {want[:120]!r}"
                    )
            raise AssertionError(
                f"{self.name}: decoded {len(self.bodies)} bodies, "
                f"expected a prefix of {len(expected)}"
            )

    def assert_complete(self, expected: list[bytes]) -> None:
        if self.bodies != expected:
            self.assert_prefix(expected)
            raise AssertionError(
                f"{self.name}: decoded {len(self.bodies)}/{len(expected)} bodies"
            )

    def cost(self) -> dict:
        return {
            "name": self.name,
            "received_bytes": self.received_bytes,
            "protocol_bytes": self.protocol_bytes,
            "message_bytes": self.message_bytes,
            "dict_frames": self.dict_frames,
            "control_frames": self.control_frames,
            "dict_messages": self.dict_messages,
            "full_messages": self.full_messages,
            "bodies": len(self.bodies),
            "decode_errors": self.decode_errors,
            "decode_cpu_ms": round(self.decode_cpu_ns / 1e6, 3),
        }
