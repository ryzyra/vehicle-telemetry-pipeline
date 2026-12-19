import pytest

from vtp.dtc import decode_dtc, encode_dtc


@pytest.mark.parametrize(("code", "raw"), [("P0A7E", 0x0A7E), ("P0A2F", 0x0A2F), ("U0111", 0xC111), ("B1234", 0x9234)])
def test_dtc_round_trip(code, raw):
    assert encode_dtc(code) == raw
    assert decode_dtc(raw) == code


@pytest.mark.parametrize("bad", ["X0123", "P4123", "P01", "P0G00"])
def test_invalid_dtc_rejected(bad):
    with pytest.raises(ValueError):
        encode_dtc(bad)
