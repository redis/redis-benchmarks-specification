# Regression tests for the startup consumer-group reset.
#
# The old behaviour was XGROUP SETID <stream> <group> "$" on every process start, which
# discarded every undelivered entry -- including work queued seconds earlier -- while
# leaving last-delivered-id *past* the destroyed entries, so the loss looked like a
# delivery. These tests pin the two properties that matter: recent work survives a
# restart, and the position never moves backwards.
from unittest.mock import MagicMock

import redis.exceptions

from redis_benchmarks_specification.__common__.startup_backlog import (
    DEFAULT_MAX_STARTUP_BACKLOG_AGE_SECONDS,
    bounded_reset_id,
    count_skipped,
    group_last_delivered_id,
    reset_group_to_bounded_backlog,
)

NOW_MS = 1_796_956_253_000
HOUR_MS = 3_600_000


def _conn(last_delivered, now_ms=NOW_MS, group="grp"):
    conn = MagicMock()
    conn.xinfo_groups.return_value = [
        {"name": group, "last-delivered-id": last_delivered}
    ]
    conn.time.return_value = (now_ms // 1000, (now_ms % 1000) * 1000)
    conn.xrange.return_value = []
    return conn


def test_bounded_reset_id_skips_only_work_older_than_the_window():
    # Group is 10 days behind: reposition to the cutoff, not to "$".
    last_delivered = "{}-0".format(NOW_MS - 240 * HOUR_MS)
    new_id = bounded_reset_id(last_delivered, 86400, NOW_MS)
    assert new_id == "{}-0".format(NOW_MS - 86400 * 1000)


def test_bounded_reset_id_leaves_a_recent_backlog_alone():
    # This is the case that used to destroy jobs: the group is only an hour behind, so
    # everything queued behind it is live work and must survive.
    last_delivered = "{}-0".format(NOW_MS - HOUR_MS)
    assert bounded_reset_id(last_delivered, 86400, NOW_MS) is None


def test_bounded_reset_id_never_moves_the_position_backwards():
    # A group already past the cutoff must not be rewound -- that would redeliver
    # finished work.
    last_delivered = "{}-5".format(NOW_MS - 60_000)
    assert bounded_reset_id(last_delivered, 86400, NOW_MS) is None


def test_bounded_reset_id_handles_a_group_that_never_delivered():
    assert bounded_reset_id("0-0", 86400, NOW_MS) == "{}-0".format(
        NOW_MS - 86400 * 1000
    )


def test_group_last_delivered_id_decodes_bytes_and_matches_by_name():
    conn = MagicMock()
    conn.xinfo_groups.return_value = [
        {"name": b"other", "last-delivered-id": b"1-0"},
        {"name": b"grp", "last-delivered-id": b"1796956253009-7"},
    ]
    assert group_last_delivered_id(conn, "stream", "grp") == "1796956253009-7"


def test_group_last_delivered_id_returns_none_for_unknown_group():
    conn = MagicMock()
    conn.xinfo_groups.return_value = [{"name": "other", "last-delivered-id": "1-0"}]
    assert group_last_delivered_id(conn, "stream", "grp") is None


def test_reset_repositions_a_stale_group_and_reports_the_skip():
    last_delivered = "{}-0".format(NOW_MS - 240 * HOUR_MS)
    conn = _conn(last_delivered)
    conn.xrange.return_value = [("a", {}), ("b", {})]

    new_id = reset_group_to_bounded_backlog(conn, "stream", "grp", max_age_seconds=86400)

    assert new_id == "{}-0".format(NOW_MS - 86400 * 1000)
    conn.xgroup_setid.assert_called_once_with("stream", "grp", id=new_id)


def test_reset_is_a_no_op_when_every_queued_entry_is_inside_the_window():
    conn = _conn("{}-0".format(NOW_MS - HOUR_MS))

    assert reset_group_to_bounded_backlog(conn, "stream", "grp") is None
    conn.xgroup_setid.assert_not_called()


def test_reset_window_of_zero_preserves_the_whole_backlog():
    conn = _conn("1-0")

    assert reset_group_to_bounded_backlog(conn, "stream", "grp", max_age_seconds=0) is None
    conn.xgroup_setid.assert_not_called()


def test_reset_tolerates_a_missing_group():
    conn = MagicMock()
    conn.xinfo_groups.side_effect = redis.exceptions.ResponseError("NOGROUP no such key")

    assert reset_group_to_bounded_backlog(conn, "stream", "grp") is None
    conn.xgroup_setid.assert_not_called()


def test_count_skipped_excludes_the_already_delivered_entry():
    conn = MagicMock()
    conn.xrange.return_value = [("a", {})]

    assert count_skipped(conn, "stream", "100-0", "200-0") == 1
    _, kwargs = conn.xrange.call_args
    assert kwargs["min"] == "(100-0"


def test_count_skipped_caps_the_report_instead_of_scanning_forever():
    conn = MagicMock()
    conn.xrange.return_value = [("x", {})] * 1001

    assert count_skipped(conn, "stream", "100-0", "200-0") == ">1000"


def test_default_window_is_longer_than_any_normal_job():
    # A runner mid-suite routinely leaves work queued for hours; the window has to be
    # comfortably past that or the fix does not fix anything.
    assert DEFAULT_MAX_STARTUP_BACKLOG_AGE_SECONDS >= 12 * 3600
