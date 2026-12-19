"""SAE J2012 diagnostic trouble codes (DTCs).

A DTC like ``P0A7E`` is transmitted as two bytes:

    bits 15-14  system      (00=P powertrain, 01=C chassis, 10=B body, 11=U network)
    bits 13-12  first digit (0 = SAE-defined, 1 = manufacturer-specific, ...)
    bits 11-0   three hex digits
"""

from __future__ import annotations

_SYSTEMS = "PCBU"

DESCRIPTIONS = {
    "P0A7E": "Hybrid/EV Battery Pack Over Temperature",
    "P0A2F": "Drive Motor 'A' Temperature Too High",
    "U0111": "Lost Communication With Battery Energy Control Module 'A'",
}


def encode_dtc(code: str) -> int:
    code = code.strip().upper()
    if len(code) != 5 or code[0] not in _SYSTEMS or code[1] not in "0123":
        raise ValueError(f"invalid DTC: {code!r}")
    return (_SYSTEMS.index(code[0]) << 14) | (int(code[1]) << 12) | int(code[2:], 16)


def decode_dtc(raw: int) -> str:
    if not 0 <= raw <= 0xFFFF:
        raise ValueError(f"DTC must fit in 16 bits: {raw}")
    return f"{_SYSTEMS[raw >> 14]}{(raw >> 12) & 0x3}{raw & 0xFFF:03X}"


def describe(code: str) -> str:
    return DESCRIPTIONS.get(code, "Unknown DTC")
