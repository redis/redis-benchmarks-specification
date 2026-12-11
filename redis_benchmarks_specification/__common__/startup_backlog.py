"""Startup consumer-group repositioning that cannot silently destroy queued work.

Why this module exists
----------------------
Both the builder and the self-contained coordinator used to run, on *every* process
start::

    conn.xgroup_setid(stream, group, id="$")

The intent is legitimate: a runner that has been down for weeks should not wake up and
replay an ancient backlog. The effect was not. ``$`` means "the id of the newest entry in
the stream right now", so the reset discards **everything** that is undelivered, including
work queued seconds ago by someone who is waiting for its results.

That failure is invisible from the outside, and worse, it actively impersonates success:
after the SETID the group's ``last-delivered-id`` is *past* the destroyed entries, so every
diagnostic that asks "was my job delivered?" answers yes. The job never ran, no series were
written, and no log line anywhere names the entries that were dropped. Jobs queued against a
runner that restarts on a daily timer were therefore lost at a rate set by the restart timer
rather than by anything about the job.

The fix keeps the original intent and drops the collateral damage: move the group forward to
a *time-bounded* position instead of to ``$``, and say out loud how much is being skipped.

    new_id = max(current_last_delivered_id, now_ms - max_age_seconds)

Taking the max is what makes this safe in the ordinary case: the position never moves
backwards, so an already-delivered entry is never redelivered. Entries newer than the cutoff
survive the restart and get processed; entries older than it are skipped exactly as before.
"""

import logging

import redis

# A runner mid-suite can legitimately leave work queued for many hours, so the window has to
# be comfortably longer than the longest normal job. A day is well past that and still far
# short of the multi-week backlogs the reset exists to discard.
DEFAULT_MAX_STARTUP_BACKLOG_AGE_SECONDS = 86400

# Counting the skipped range is a diagnostic, not the job. Cap it so a multi-week backlog
# cannot turn a startup path into a full stream scan.
_SKIP_COUNT_CAP = 1000


def group_last_delivered_id(conn, stream, group):
    """The group's current last-delivered-id, or None when the group does not exist."""
    for group_info in conn.xinfo_groups(stream):
        name = group_info["name"]
        if isinstance(name, bytes):
            name = name.decode()
        if name != group:
            continue
        last_delivered = group_info["last-delivered-id"]
        if isinstance(last_delivered, bytes):
            last_delivered = last_delivered.decode()
        return last_delivered
    return None


def bounded_reset_id(last_delivered, max_age_seconds, now_ms):
    """Return the id to XGROUP SETID to, or None when the group should be left alone.

    None means "nothing to do": the group is already at or past the cutoff, so repositioning
    it could only move it backwards and redeliver finished work.
    """
    cutoff_ms = now_ms - int(max_age_seconds * 1000)
    last_delivered_ms = 0
    if last_delivered is not None:
        last_delivered_ms = int(last_delivered.split("-")[0])
    if last_delivered_ms >= cutoff_ms:
        return None
    return "{}-0".format(cutoff_ms)


def count_skipped(conn, stream, last_delivered, new_id):
    """How many undelivered entries this reposition is about to skip over.

    Reported so that a discard is never again silent.
    """
    start = "-" if last_delivered is None else "({}".format(last_delivered)
    try:
        entries = conn.xrange(stream, min=start, max=new_id, count=_SKIP_COUNT_CAP + 1)
    except redis.exceptions.ResponseError:
        return None
    if len(entries) > _SKIP_COUNT_CAP:
        return ">{}".format(_SKIP_COUNT_CAP)
    return len(entries)


def reset_group_to_bounded_backlog(
    conn,
    stream,
    group,
    max_age_seconds=DEFAULT_MAX_STARTUP_BACKLOG_AGE_SECONDS,
    label="consumer",
):
    """Move ``group`` forward past work older than ``max_age_seconds``, and only that work."""
    if max_age_seconds <= 0:
        logging.info(
            f"Backlog window disabled (max_age_seconds={max_age_seconds}); leaving "
            f"{label} group {group} position on stream {stream} untouched"
        )
        return None

    try:
        last_delivered = group_last_delivered_id(conn, stream, group)
        if last_delivered is None:
            logging.info(f"{label.capitalize()} group {group} does not exist yet")
            return None

        seconds, microseconds = conn.time()
        now_ms = int(seconds) * 1000 + int(microseconds) // 1000
        new_id = bounded_reset_id(last_delivered, max_age_seconds, now_ms)
        if new_id is None:
            logging.info(
                f"Leaving {label} group {group} position on stream {stream} untouched "
                f"(last-delivered {last_delivered}): its whole backlog is newer than "
                f"{max_age_seconds}s, so every queued entry is still eligible to run"
            )
            return None

        skipped = count_skipped(conn, stream, last_delivered, new_id)
        conn.xgroup_setid(stream, group, id=new_id)
        logging.info(
            f"Reset {label} group {group} position on stream {stream} from "
            f"{last_delivered} to {new_id}, skipping {skipped} entries older than "
            f"{max_age_seconds}s. Anything queued inside that window is preserved."
        )
        return new_id

    except redis.exceptions.ResponseError as e:
        if "NOGROUP" in str(e):
            logging.info(f"{label.capitalize()} group {group} does not exist yet")
        else:
            logging.warning(f"Error resetting {label} group position: {e}")
    except Exception as e:
        logging.error(f"Unexpected error resetting {label} group position: {e}")
    return None
