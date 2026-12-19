import pytest

from vtp import load_dbc
from vtp.e2e import CHECKSUM_BYTE, COUNTER_BYTE, E2EChecker, E2EStatus, crc8_sae_j1850, protect


def _frame(counter: int, frame_id: int = 0x100) -> bytearray:
    return protect(frame_id, bytearray([0x1F, 0x40, 0, 0, 0, 0, 0, 0]), counter)


def test_crc8_matches_sae_j1850_check_value():
    assert crc8_sae_j1850(b"123456789") == 0x4B


def test_dbc_layout_matches_e2e_byte_positions():
    for msg in load_dbc().messages:
        counter = msg.get_signal_by_name("AliveCounter")
        checksum = msg.get_signal_by_name("Checksum")
        assert (counter.start, counter.length) == (COUNTER_BYTE * 8, 4), msg.name
        assert (checksum.start, checksum.length) == (CHECKSUM_BYTE * 8, 8), msg.name


def test_sequential_counters_are_ok_including_wraparound():
    checker = E2EChecker()
    statuses = [checker.check(0x100, _frame(c % 16)).status for c in range(14, 20)]
    assert statuses == [E2EStatus.FIRST] + [E2EStatus.OK] * 5


@pytest.mark.parametrize("bit", range(CHECKSUM_BYTE * 8))
def test_every_single_bit_flip_is_detected(bit):
    data = _frame(3)
    data[bit // 8] ^= 1 << (bit % 8)
    assert E2EChecker().check(0x100, data).status is E2EStatus.CHECKSUM_ERROR


def test_frame_valid_for_one_id_is_rejected_for_another():
    assert E2EChecker().check(0x120, _frame(0, frame_id=0x100)).status is E2EStatus.CHECKSUM_ERROR


def test_counter_jump_reports_lost_frames_and_repeat_is_rejected():
    checker = E2EChecker()
    checker.check(0x100, _frame(5))
    jump = checker.check(0x100, _frame(9))
    assert (jump.status, jump.lost_frames, jump.valid) == (E2EStatus.COUNTER_JUMP, 3, True)
    repeat = checker.check(0x100, _frame(9))
    assert (repeat.status, repeat.valid) == (E2EStatus.REPEATED, False)
