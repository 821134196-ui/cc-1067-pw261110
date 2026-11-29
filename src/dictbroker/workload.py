"""Deterministic workload: message families, dictionary building, scenarios.

The corpus is JSON-shaped order.shipment events.  Vocabulary shifts between
families (region names, warehouse names, note phrases) while boilerplate stays
shared.  That mirrors the real case: a dictionary trained on the old
vocabulary still helps, but less than one trained on the new vocabulary.
"""

from __future__ import annotations

import hashlib
import random
from dataclasses import dataclass

_TEMPLATE = (
    b'{"event":"order.shipment","schema":"v3","order_id":"ORD-%08d",'
    b'"sku":"ACME-%05d","name":"Industrial Widget X","qty":%d,'
    b'"region":"%s","warehouse":"%s","carrier":"GLOBALEX","service":"%s",'
    b'"notes":["%s","%s","%s"],"tenant":"northwind-logistics",'
    b'"ts":"2026-11-29T12:%02d:%02dZ",'
    b'"attributes":{"fragile":false,"temperature_controlled":true,"hazmat":false},'
    b'"manifests":[{"line":1,"weight_kg":%d,"dims_cm":[40,30,20]},'
    b'{"line":2,"weight_kg":%d,"dims_cm":[30,20,15]}]}\n'
)

FAMILIES = [
    dict(
        region=[b"emea-north", b"emea-south", b"emea-west"],
        warehouse=[b"rotterdam-3", b"hamburg-2", b"antwerp-1"],
        note=[
            b"packed for export",
            b"priority restock",
            b"standard pallet",
            b"crossdock transfer",
            b"driver briefed",
            b"seal checked",
        ],
    ),
    dict(
        region=[b"apac-east", b"apac-south", b"apac-west"],
        warehouse=[b"singapore-1", b"busan-4", b"shenzhen-2"],
        note=[
            b"customs hold cleared",
            b"ocean freight",
            b"air priority",
            b"reefer container",
            b"bill of lading issued",
            b"port authority stamp",
        ],
    ),
    dict(
        region=[b"amer-east", b"amer-gulf", b"amer-west"],
        warehouse=[b"newark-7", b"houston-2", b"oakland-5"],
        note=[
            b"domestic ground",
            b"expedited",
            b"backorder split",
            b"liftgate required",
            b"appointment window",
            b"residential delivery",
        ],
    ),
    dict(
        region=[b"latam-north", b"latam-central", b"latam-south"],
        warehouse=[b"monterrey-2", b"santos-6", b"callao-3"],
        note=[
            b"rail transfer",
            b"port congestion",
            b"bonded warehouse",
            b"customs broker assigned",
            b"drayage scheduled",
            b"inspection complete",
        ],
    ),
]

SERVICES = [b"standard", b"express", b"economy"]


@dataclass(frozen=True)
class Message:
    seq: int
    body: bytes
    family: int


def message_body(family: int, rng: random.Random) -> bytes:
    vocab = FAMILIES[family % len(FAMILIES)]
    notes = vocab["note"]
    return _TEMPLATE % (
        rng.randrange(10**8),
        rng.randrange(10000),
        rng.choice((1, 2, 4, 8, 12)),
        rng.choice(vocab["region"]),
        rng.choice(vocab["warehouse"]),
        rng.choice(SERVICES),
        # Three phrase slots per message: vocabulary dominates the body, as
        # it does in real telemetry, so a stale dictionary visibly hurts.
        rng.choice(notes),
        rng.choice(notes),
        rng.choice(notes),
        rng.randrange(60),
        rng.randrange(60),
        rng.randrange(1, 40),
        rng.randrange(1, 20),
    )


def generate(count: int, *, family: int = 0, seed: int = 1) -> list[bytes]:
    rng = random.Random(seed)
    return [message_body(family, rng) for _ in range(count)]


def generate_timeline(
    phase_sizes: list[int],
    *,
    families: list[int] | None = None,
    seed: int = 1,
) -> list[Message]:
    """A single stream whose vocabulary changes at phase boundaries."""
    families = families or list(range(len(phase_sizes)))
    rng = random.Random(seed)
    out: list[Message] = []
    seq = 0
    for phase, size in enumerate(phase_sizes):
        fam = families[phase % len(families)]
        for _ in range(size):
            out.append(Message(seq=seq, body=message_body(fam, rng), family=fam))
            seq += 1
    return out


def build_dictionary(
    samples: list[bytes],
    *,
    limit: int = 8192,
) -> bytes:
    """Cheap dictionary trainer.

    Real trainers (zstd ``--train``, COVER) score substrings by expected
    frequency; this one concatenates the most recent samples and keeps a
    window, cut on a record boundary so the kept bytes start at a whole
    message.  Enough to exercise the mechanics and the cost trade-off.
    """
    blob = b"".join(samples)
    if len(blob) <= limit:
        return blob
    window = blob[-limit:]
    cut = window.find(b"\n")
    if 0 <= cut < len(window) - 1:
        window = window[cut + 1 :]
    return window


def digest(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()[:16]
