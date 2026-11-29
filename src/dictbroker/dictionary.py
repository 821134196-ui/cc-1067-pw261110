"""Dictionary store with a hard two-generation retention limit.

A :class:`Dictionary` is the raw byte string a deflate stream may reference
plus the metadata consumer-side bookkeeping needs.  :class:`DictionaryStore`
holds at most ``max_live`` of them.  Installation goes through
:meth:`DictionaryStore.install`, which evicts oldest-first and reports what it
dropped.  Retirement policy (repack the pending messages, or tell laggards to
read full frames) lives in the broker, because only the broker knows the log.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .codec import MAX_DICT_BYTES, FrameCodec, dict_fingerprint


class DictionaryTooLarge(ValueError):
    pass


@dataclass
class Dictionary:
    gen: int
    raw: bytes
    install_seq: int
    fp: int = 0
    retired: bool = False
    _block: bytes | None = field(default=None, repr=False, compare=False)

    def __post_init__(self) -> None:
        if len(self.raw) > MAX_DICT_BYTES:
            raise DictionaryTooLarge(
                f"{len(self.raw)} bytes; deflate dictionaries cap at {MAX_DICT_BYTES}"
            )
        if not self.fp:
            self.fp = dict_fingerprint(self.raw)

    @property
    def nbytes(self) -> int:
        return len(self.raw)

    @property
    def block(self) -> bytes:
        """Wire bytes of the DICT frame carrying this dictionary."""
        if self._block is None:
            self._block = FrameCodec.encode_dict(
                self.gen, self.raw, seq=self.install_seq
            )
        return self._block


class DictionaryStore:
    """At most ``max_live`` resident generations; the newest is ``active``."""

    def __init__(self, max_live: int = 2) -> None:
        if max_live < 1:
            raise ValueError("max_live must be >= 1")
        self.max_live = max_live
        self._live: dict[int, Dictionary] = {}
        self._next_gen = 1
        # production counters
        self.installed = 0
        self.evicted = 0

    # -- queries ---------------------------------------------------------
    @property
    def live(self) -> tuple[Dictionary, ...]:
        return tuple(self._live[g] for g in sorted(self._live))

    @property
    def active(self) -> Dictionary | None:
        if not self._live:
            return None
        return self._live[max(self._live)]

    def get(self, gen: int, fp: int | None = None) -> Dictionary | None:
        d = self._live.get(gen)
        if d is None:
            return None
        if fp is not None and fp != d.fp:
            return None
        return d

    def raw_resolver(self):
        """Resolver for :meth:`Frame.decode` against the live set."""

        def resolve(gen: int, fp: int) -> bytes | None:
            d = self.get(gen, fp)
            return d.raw if d is not None else None

        return resolve

    def eviction_candidate(self) -> Dictionary | None:
        """The generation that would retire if another were installed now."""
        if len(self._live) < self.max_live:
            return None
        return self._live[min(self._live)]

    def next_gen(self) -> int:
        return self._next_gen

    # -- mutation --------------------------------------------------------
    def install(
        self,
        raw: bytes,
        install_seq: int,
    ) -> tuple[Dictionary, tuple[Dictionary, ...]]:
        """Install ``raw`` as the newest generation.

        Evicts oldest-first until a slot is free.  Returns the new dictionary
        and the evicted ones.  Retirement policy lives in the broker, so this
        method never refuses.
        """
        victims: list[Dictionary] = []
        while len(self._live) - len(victims) >= self.max_live:
            victims.append([d for d in self.live if d not in victims][0])
        for victim in victims:
            del self._live[victim.gen]
            victim.retired = True
            self.evicted += 1
        d = Dictionary(gen=self._next_gen, raw=raw, install_seq=install_seq)
        self._next_gen += 1
        self._live[d.gen] = d
        self.installed += 1
        return d, tuple(victims)

    def discard(self, gen: int) -> None:
        self._live.pop(gen, None)
