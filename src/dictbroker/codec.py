"""Wire framing for dictionary-compressed message blocks.

Three frame kinds:

``DICT``
    A dictionary block.  Carries the generation id, the log sequence at which
    the block was installed, the fingerprint of the *raw* dictionary bytes and
    the zlib-compressed dictionary.  A consumer must apply this block before
    it can decode any ``MSG`` frame that names the same generation.

``MSG``
    One message body.  Either compressed with the receiver's dictionary
    (``compressed=True``), or carried whole (``compressed=False``).  Full
    frames are the escape hatch: any consumer can decode them without any
    dictionary, which is what makes it safe to retire a generation.

``CONTROL``
    Generation-retirement notice.  ``gen`` names a generation the broker has
    dropped; the receiver must drop it too, because no future message will be
    decodable with it.  Carried with an empty payload.  It is ordered after
    every message that still needed that generation, so a receiver that
    processes frames in order never discards a dictionary too early.

Layout (all integers big-endian, lengths as LEB128 varints)::

    magic   u16   0xD8B7
    kind    u8    0 = MSG, 1 = DICT, 2 = CONTROL
    flags   u8    bit0 = payload is dictionary-compressed (MSG only)
    gen     u16   dictionary generation (0 for full frames)
    seq     u64   log sequence (MSG: message seq, DICT: install seq)
    fp      u32   fingerprint of the raw dictionary bytes (0 for full frames)
    crc     u32   CRC-32 of the *uncompressed* body
    ulen    varint
    plen    varint
    payload plen bytes

The header is 22-24 bytes.  A production broker would batch many small
bodies into one frame to amortise it; this codec keeps one body per frame so
delivery volume stays easy to attribute, and the benchmark counts the header
in every figure it reports.
"""

from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass
from enum import IntEnum
from typing import Callable

MAGIC = 0xD8B7
_HEADER = struct.Struct(">HBBHQII")  # magic, kind, flags, gen, seq, fp, crc
_HEADER_LEN = _HEADER.size  # 22

# zlib uses at most the last 32 KiB of a dictionary.
MAX_DICT_BYTES = 32768

_RESOLVER = Callable[[int, int], "bytes | None"]


class FrameKind(IntEnum):
    MSG = 0
    DICT = 1
    CONTROL = 2


class CodecError(Exception):
    """Base class for decoding failures."""


class NeedDictionary(CodecError):
    """The frame names a generation this decoder does not hold."""

    def __init__(self, gen: int, fp: int):
        super().__init__(f"dictionary generation {gen} (fp {fp:08x}) not resident")
        self.gen = gen
        self.fp = fp


class CorruptFrame(CodecError):
    """Header, payload or checksum is damaged, or the body is truncated."""


class UnknownFrame(CodecError):
    """Frame of a kind this build does not understand."""


def encode_varint(value: int) -> bytes:
    if value < 0:
        raise ValueError("varint cannot be negative")
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def decode_varint(buf: bytes | memoryview, offset: int) -> tuple[int, int]:
    """Return ``(value, new_offset)``.  Raises CorruptFrame on bad encoding."""
    shift = 0
    value = 0
    for _ in range(10):
        if offset >= len(buf):
            raise CorruptFrame("truncated varint")
        byte = buf[offset]
        offset += 1
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return value, offset
        shift += 7
    raise CorruptFrame("varint too long")


def dict_fingerprint(raw: bytes) -> int:
    return zlib.crc32(raw) & 0xFFFFFFFF


def _compress(body: bytes, zdict: bytes = b"") -> bytes:
    compressor = zlib.compressobj(
        6, zlib.DEFLATED, -15, 8, zlib.Z_DEFAULT_STRATEGY, zdict
    )
    return compressor.compress(body) + compressor.flush()


@dataclass(frozen=True)
class Frame:
    """A parsed frame plus the number of wire bytes it occupied."""

    kind: FrameKind
    gen: int
    seq: int
    fp: int
    compressed: bool
    crc: int
    ulen: int
    payload: bytes
    wire_len: int

    def decode(self, resolver: _RESOLVER | None = None) -> bytes:
        """Decode the body.

        ``resolver`` is ``(gen, fp) -> raw dict bytes | None``; it is consulted
        only for dictionary-compressed frames.  Full frames never need it.
        """
        if not self.compressed:
            body = self.payload
        else:
            raw = resolver(self.gen, self.fp) if resolver is not None else None
            if raw is None:
                raise NeedDictionary(self.gen, self.fp)
            try:
                decompressor = zlib.decompressobj(-15, zdict=raw)
                body = decompressor.decompress(self.payload) + decompressor.flush()
                if not decompressor.eof:
                    raise CorruptFrame("truncated deflate stream")
            except zlib.error as exc:
                raise CorruptFrame(f"deflate failed: {exc}") from exc
        if len(body) != self.ulen:
            raise CorruptFrame(f"length {len(body)} != declared {self.ulen}")
        if zlib.crc32(body) & 0xFFFFFFFF != self.crc:
            raise CorruptFrame("checksum mismatch")
        return body


class FrameCodec:
    """Encodes and parses the two frame kinds."""

    @staticmethod
    def encode_msg(
        body: bytes,
        *,
        seq: int,
        zdict: bytes | None = None,
        gen: int = 0,
        fingerprint: int | None = None,
    ) -> bytes:
        crc = zlib.crc32(body) & 0xFFFFFFFF
        if zdict is None:
            flags, payload, gen, fingerprint = 0, body, 0, 0
        else:
            if fingerprint is None:
                raise ValueError("dictionary frames need the dictionary fingerprint")
            flags, payload = 1, _compress(body, zdict)
        header = _HEADER.pack(
            MAGIC, FrameKind.MSG, flags, gen, seq, fingerprint or 0, crc
        )
        return (
            header
            + encode_varint(len(body))
            + encode_varint(len(payload))
            + payload
        )

    @staticmethod
    def encode_dict(gen: int, raw: bytes, *, seq: int) -> bytes:
        """Encode one dictionary block.  ``raw`` is the dictionary itself."""
        if len(raw) > MAX_DICT_BYTES:
            raise ValueError(f"dictionary exceeds {MAX_DICT_BYTES} bytes")
        if not 0 < gen < 1 << 16:
            raise ValueError("generation id must fit in u16")
        payload = _compress(raw)
        header = _HEADER.pack(
            MAGIC,
            FrameKind.DICT,
            0,
            gen,
            seq,
            dict_fingerprint(raw),
            zlib.crc32(raw) & 0xFFFFFFFF,
        )
        return (
            header
            + encode_varint(len(raw))
            + encode_varint(len(payload))
            + payload
        )

    @staticmethod
    def encode_control(gen: int, reason: int = 0) -> bytes:
        """Announce that generation ``gen`` has been retired."""
        if not 0 < gen < 1 << 16:
            raise ValueError("generation id must fit in u16")
        return (
            _HEADER.pack(MAGIC, FrameKind.CONTROL, 0, gen, 0, 0, reason)
            + encode_varint(0)
            + encode_varint(0)
        )

    @staticmethod
    def frame_len(buf: bytes | memoryview, offset: int = 0) -> int | None:
        """Length of the frame starting at ``offset``, or None if incomplete."""
        if len(buf) - offset < _HEADER_LEN:
            return None
        magic = struct.unpack_from(">H", buf, offset)[0]
        if magic != MAGIC:
            raise CorruptFrame(f"bad magic {magic:#06x} at offset {offset}")
        pos = offset + _HEADER_LEN
        ulen, pos = decode_varint(buf, pos)
        plen, pos = decode_varint(buf, pos)
        del ulen
        total = (pos - offset) + plen
        if len(buf) - offset < total:
            return None
        return total

    @staticmethod
    def parse(buf: bytes | memoryview, offset: int = 0) -> tuple[Frame, int]:
        """Parse exactly one frame.  Returns ``(frame, next_offset)``."""
        total = FrameCodec.frame_len(buf, offset)
        if total is None:
            raise CorruptFrame("incomplete frame")
        magic, kind, flags, gen, seq, fp, crc = _HEADER.unpack_from(buf, offset)
        if magic != MAGIC:
            raise CorruptFrame("bad magic")
        try:
            frame_kind = FrameKind(kind)
        except ValueError as exc:
            raise CorruptFrame(f"unknown frame kind {kind}") from exc
        if frame_kind is FrameKind.DICT and flags:
            raise CorruptFrame("DICT frame cannot be dictionary-compressed")
        if frame_kind is FrameKind.MSG and gen == 0 and flags:
            raise CorruptFrame("dictionary-compressed message without generation")
        pos = offset + _HEADER_LEN
        ulen, pos = decode_varint(buf, pos)
        plen, pos = decode_varint(buf, pos)
        if frame_kind is FrameKind.CONTROL and (flags or ulen or plen or gen == 0):
            raise CorruptFrame("malformed control frame")
        payload = bytes(buf[pos : pos + plen])
        if len(payload) != plen:
            raise CorruptFrame("truncated payload")
        return Frame(
            kind=frame_kind,
            gen=gen,
            seq=seq,
            fp=fp,
            compressed=bool(flags & 1),
            crc=crc,
            ulen=ulen,
            payload=payload,
            wire_len=total,
        ), offset + total

    @staticmethod
    def parse_dict(frame_bytes: bytes) -> tuple[int, int, int, bytes]:
        """Parse and inflate a DICT frame.  Returns ``(gen, seq, fp, raw)``."""
        frame, _ = FrameCodec.parse(frame_bytes)
        if frame.kind is not FrameKind.DICT:
            raise CorruptFrame("not a dictionary frame")
        try:
            decompressor = zlib.decompressobj(-15)
            raw = decompressor.decompress(frame.payload) + decompressor.flush()
        except zlib.error as exc:
            raise CorruptFrame(f"dictionary inflate failed: {exc}") from exc
        if len(raw) != frame.ulen:
            raise CorruptFrame("dictionary length mismatch")
        if dict_fingerprint(raw) != frame.fp:
            raise CorruptFrame("dictionary fingerprint mismatch")
        return frame.gen, frame.seq, frame.fp, raw

    @staticmethod
    def kind_of(frame_bytes: bytes) -> FrameKind:
        """Peek at the frame kind without parsing the payload."""
        if len(frame_bytes) < 3:
            raise CorruptFrame("short frame")
        kind = frame_bytes[2]
        try:
            return FrameKind(kind)
        except ValueError as exc:
            raise CorruptFrame(f"unknown frame kind {kind}") from exc
