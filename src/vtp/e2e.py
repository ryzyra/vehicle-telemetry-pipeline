"""End-to-end (E2E) message protection: alive counter + CRC8.

Modelled on AUTOSAR E2E Profile 1, which production ECUs use to detect
corrupted, repeated, or lost frames on safety-relevant signals:

* byte 6, low nibble  -> 4-bit alive counter, incremented every transmission
* byte 7              -> CRC-8/SAE-J1850 over the 2-byte frame ID + bytes 0..6

Including the frame ID in the CRC (the "data ID") means a frame that is
valid for one message can't be mistaken for another.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum

COUNTER_BYTE = 6
CHECKSUM_BYTE = 7
COUNTER_MODULO = 16

_POLY = 0x1D


def _build_table() -> list[int]:
    table = []
    for byte in range(256):
        crc = byte
        for _ in range(8):
            crc = ((crc << 1) ^ _POLY) if crc & 0x80 else (crc << 1)
        table.append(crc & 0xFF)
    return table


_TABLE = _build_table()


def crc8_sae_j1850(data: bytes) -> int:
    crc = 0xFF
    for byte in data:
        crc = _TABLE[crc ^ byte]
    return crc ^ 0xFF


def compute_checksum(frame_id: int, data: bytes | bytearray) -> int:
    return crc8_sae_j1850(frame_id.to_bytes(2, "little") + bytes(data[:CHECKSUM_BYTE]))


def protect(frame_id: int, data: bytearray, counter: int) -> bytearray:
    """Write the alive counter and checksum into an 8-byte payload in place."""
    data[COUNTER_BYTE] = (data[COUNTER_BYTE] & 0xF0) | (counter % COUNTER_MODULO)
    data[CHECKSUM_BYTE] = compute_checksum(frame_id, data)
    return data


class E2EStatus(str, Enum):
    OK = "ok"
    FIRST = "first"
    CHECKSUM_ERROR = "checksum_error"
    REPEATED = "repeated"
    COUNTER_JUMP = "counter_jump"


@dataclass
class E2EResult:
    status: E2EStatus
    lost_frames: int = 0

    @property
    def valid(self) -> bool:
        return self.status in (E2EStatus.OK, E2EStatus.FIRST, E2EStatus.COUNTER_JUMP)


@dataclass
class E2EChecker:
    """Receiver-side state machine that validates frames per frame ID."""

    _last_counter: dict[int, int] = field(default_factory=dict)

    def check(self, frame_id: int, data: bytes | bytearray) -> E2EResult:
        if len(data) <= CHECKSUM_BYTE or data[CHECKSUM_BYTE] != compute_checksum(frame_id, data):
            return E2EResult(E2EStatus.CHECKSUM_ERROR)

        counter = data[COUNTER_BYTE] & 0x0F
        last = self._last_counter.get(frame_id)
        self._last_counter[frame_id] = counter
        if last is None:
            return E2EResult(E2EStatus.FIRST)

        delta = (counter - last) % COUNTER_MODULO
        if delta == 1:
            return E2EResult(E2EStatus.OK)
        if delta == 0:
            return E2EResult(E2EStatus.REPEATED)
        return E2EResult(E2EStatus.COUNTER_JUMP, lost_frames=delta - 1)

    def reset(self, frame_id: int) -> None:
        self._last_counter.pop(frame_id, None)
