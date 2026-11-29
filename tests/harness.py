"""Shared test harness: broker, consumers and an ordered pump."""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from dictbroker.broker import Broker, DeliveryMode, RotatePolicy  # noqa: E402
from dictbroker.codec import FrameCodec, FrameKind  # noqa: E402
from dictbroker.consumer import Consumer  # noqa: E402
from dictbroker.workload import build_dictionary, generate, generate_timeline  # noqa: E402


class Harness:
    """A broker plus named consumers with traffic accounting."""

    def __init__(self, *, max_live: int = 2, dict_limit: int = 8192) -> None:
        self.broker = Broker(max_live=max_live)
        self.dict_limit = dict_limit
        self.consumers: dict[str, Consumer] = {}
        self.message_bytes: dict[str, int] = {}
        self.protocol_bytes: dict[str, int] = {}

    # -- setup -------------------------------------------------------
    def install(self, samples: list[bytes]) -> int:
        d = self.broker.install_initial(
            build_dictionary(samples, limit=self.dict_limit)
        )
        return d.gen

    def attach(self, name: str, *, cursor: int | str | None = None, held=None, rehydrate=True):
        """Attach a consumer at ``cursor`` (default: the retained floor).

        ``cursor="tail"`` starts at the current end of the log.
        """
        if name not in self.consumers:
            self.consumers[name] = Consumer(name)
            self.message_bytes[name] = 0
            self.protocol_bytes[name] = 0
        if held is None:
            held = dict(self.consumers[name].fingerprints)
        if cursor == "tail":
            cursor = self.broker.next_seq
        elif cursor is None:
            cursor = self.broker.base_seq
        return self.broker.attach(
            name, cursor=cursor, held=held, rehydrate=rehydrate
        )

    def publish(self, bodies) -> list[int]:
        return self.broker.publish_many(bodies)

    # -- traffic -----------------------------------------------------
    def pump(self, name: str, *, max_messages: int | None = None) -> list[int]:
        d = self.broker.deliver(name, max_messages=max_messages)
        if not d.frames:
            return []
        for raw in d.frames:
            if FrameCodec.kind_of(raw) is FrameKind.MSG:
                self.message_bytes[name] += len(raw)
            else:
                self.protocol_bytes[name] += len(raw)
        self.consumers[name].receive(d.frames)
        return d.seqs

    def drain(self, name: str, *, chunk: int = 100) -> None:
        guard = 0
        while guard < 100_000:
            guard += 1
            got = self.pump(name, max_messages=chunk)
            if not got and not self.broker.consumer(name).outbox:
                return
        raise AssertionError(f"{name} did not drain")

    def total_bytes(self, name: str) -> int:
        return self.message_bytes[name] + self.protocol_bytes[name]

    def rotate(self, samples: list[bytes], policy=RotatePolicy.REPACK) -> dict:
        return self.broker.rotate(
            build_dictionary(samples, limit=self.dict_limit), policy=policy
        )


__all__ = [
    "Harness",
    "Broker",
    "Consumer",
    "RotatePolicy",
    "DeliveryMode",
    "build_dictionary",
    "generate",
    "generate_timeline",
]
