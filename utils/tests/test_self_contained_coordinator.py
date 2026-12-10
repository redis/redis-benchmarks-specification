import os
from unittest.mock import Mock

import docker
import pytest
import redis
from requests.exceptions import ConnectionError as RequestsConnectionError
from requests.exceptions import ReadTimeout
from urllib3.exceptions import ReadTimeoutError
import yaml
from pathlib import Path

from redisbench_admin.utils.remote import get_overall_dashboard_keynames
from redisbench_admin.utils.utils import get_ts_metric_name
import logging

from redis_benchmarks_specification.__common__.env import (
    STREAM_KEYNAME_NEW_BUILD_EVENTS,
)
from redis_benchmarks_specification.__common__.spec import (
    extract_client_cpu_limit,
    extract_client_container_image,
    extract_client_tool,
)
from redis_benchmarks_specification.__common__.timeseries import (
    jsonpath_field_chain,
    merge_default_and_config_metrics,
)
from redis_benchmarks_specification.__self_contained_coordinator__.self_contained_coordinator import (
    data_prepopulation_step,
    self_contained_coordinator_blocking_read,
    stop_and_remove_container_safe,
)
from redis_benchmarks_specification.__self_contained_coordinator__.docker import (
    start_redis_container,
)

from redis_benchmarks_specification.__self_contained_coordinator__.runners import (
    build_runners_consumer_group_create,
    get_runners_consumer_group_name,
)
from redis_benchmarks_specification.__self_contained_coordinator__.cpuset import (
    generate_cpuset_cpus,
)
from redis_benchmarks_specification.__setups__.topologies import get_topologies
from utils.tests.test_data.api_builder_common import flow_1_and_2_api_builder_checks


from redis_benchmarks_specification.__self_contained_coordinator__.docker import (
    confirm_bgsave_completed,
    prepare_bgsave_results,
    generate_standalone_redis_server_args,
    generate_cluster_redis_server_args,
    server_knows_config,
    CLUSTER_BUS_PORT_PROTECTED_MODE,
    inject_persistence_metrics,
    inject_replication_sync_metrics,
    keyspacelen_mismatch,
    spin_up_redis_replicas,
    spin_docker_cluster_redis,
    wait_for_bgsave_completion,
    wait_for_bgsave_topology_unsafe,
)


def test_inject_replication_sync_metrics_with_replicas():
    """Both ReplicationFullSyncSecondsV2 and ReplicationFullSyncCountDuringBench
    should be injected when replicas exist and sync times are non-empty."""
    results = {"ALL STATS": {"Totals": {"Ops/sec": 100000.0}}}
    ok = inject_replication_sync_metrics(results, [3.5, 4.2, 2.1], 2)
    assert ok is True
    totals = results["ALL STATS"]["Totals"]
    # Max sync time across replicas (slowest replica gates the topology)
    assert totals["ReplicationFullSyncSecondsV2"] == 4.2
    assert totals["ReplicationFullSyncCountDuringBench"] == 2
    # Existing metrics not clobbered
    assert totals["Ops/sec"] == 100000.0


def test_inject_replication_sync_metrics_no_replicas():
    """When no replicas were spun up, ReplicationFullSyncSecondsV2 is omitted
    but ReplicationFullSyncCountDuringBench is still set to 0."""
    results = {"ALL STATS": {"Totals": {"Ops/sec": 50000.0}}}
    ok = inject_replication_sync_metrics(results, [], 0)
    assert ok is True
    totals = results["ALL STATS"]["Totals"]
    assert "ReplicationFullSyncSecondsV2" not in totals
    assert totals["ReplicationFullSyncCountDuringBench"] == 0
    assert totals["Ops/sec"] == 50000.0


def test_inject_replication_sync_metrics_creates_missing_keys():
    """The function should create ALL STATS / Totals if they don't exist."""
    results = {}
    ok = inject_replication_sync_metrics(results, [1.5], 1)
    assert ok is True
    assert "ALL STATS" in results
    assert "Totals" in results["ALL STATS"]
    assert results["ALL STATS"]["Totals"]["ReplicationFullSyncSecondsV2"] == 1.5
    assert results["ALL STATS"]["Totals"]["ReplicationFullSyncCountDuringBench"] == 1


def test_inject_replication_sync_metrics_invalid_input():
    """Non-dict results should be rejected gracefully (return False)."""
    assert inject_replication_sync_metrics(None, [1.0], 0) is False
    assert inject_replication_sync_metrics("not a dict", [1.0], 0) is False
    assert inject_replication_sync_metrics([], [1.0], 0) is False


def test_inject_replication_sync_metrics_count_only_during_bench():
    """A backlog overflow during a write-heavy benchmark on an existing
    replica should bump ReplicationFullSyncCountDuringBench even when the
    initial sync time was already captured."""
    results = {"ALL STATS": {"Totals": {}}}
    ok = inject_replication_sync_metrics(results, [2.0], 5)
    assert ok is True
    totals = results["ALL STATS"]["Totals"]
    assert totals["ReplicationFullSyncSecondsV2"] == 2.0
    assert totals["ReplicationFullSyncCountDuringBench"] == 5


def test_wait_for_bgsave_completion_returns_immediately_when_done():
    """If rdb_bgsave_in_progress is already 0, return (True, ~0) without polling."""
    conn = Mock()
    conn.info.return_value = {"rdb_bgsave_in_progress": 0}
    completed, elapsed = wait_for_bgsave_completion(conn, bgsave_timeout_seconds=5)
    assert completed is True
    assert elapsed < 1.0
    conn.info.assert_called_with("persistence")


def test_wait_for_bgsave_completion_missing_key_keeps_polling_not_done():
    """A persistence INFO missing rdb_bgsave_in_progress entirely (e.g. a
    non-Redis-INFO-shape server) must NOT be treated as "finished" --
    that's the same .get()-defaulting shape inject_persistence_metrics()
    was fixed to avoid. Missing means unknown, so keep polling until the
    timeout bounds it, rather than falsely declaring completion on the
    first poll."""
    conn = Mock()
    conn.info.return_value = {"some_other_field": 1}
    completed, elapsed = wait_for_bgsave_completion(conn, bgsave_timeout_seconds=0.5)
    assert completed is False
    assert elapsed >= 0.5


def test_wait_for_bgsave_completion_polls_until_done():
    """Should keep polling while in progress, then return True once it clears."""
    conn = Mock()
    conn.info.side_effect = [
        {"rdb_bgsave_in_progress": 1},
        {"rdb_bgsave_in_progress": 1},
        {"rdb_bgsave_in_progress": 0},
    ]
    completed, elapsed = wait_for_bgsave_completion(conn, bgsave_timeout_seconds=5)
    assert completed is True
    assert conn.info.call_count == 3


def test_wait_for_bgsave_completion_times_out():
    """A BGSAVE that never clears within the timeout returns (False, >=timeout)."""
    conn = Mock()
    conn.info.return_value = {"rdb_bgsave_in_progress": 1}
    completed, elapsed = wait_for_bgsave_completion(conn, bgsave_timeout_seconds=0.5)
    assert completed is False
    assert elapsed >= 0.5


def test_wait_for_bgsave_completion_tolerates_info_errors():
    """A transient INFO error should not crash the poll loop -- keep retrying."""
    conn = Mock()
    conn.info.side_effect = [
        redis.exceptions.ConnectionError("boom"),
        {"rdb_bgsave_in_progress": 0},
    ]
    completed, elapsed = wait_for_bgsave_completion(conn, bgsave_timeout_seconds=5)
    assert completed is True


def test_wait_for_bgsave_completion_gives_up_after_consecutive_errors():
    """A dead connection should bail out after max_consecutive_errors rather
    than retrying silently for the full timeout."""
    conn = Mock()
    conn.info.side_effect = redis.exceptions.ConnectionError("dead")
    completed, elapsed = wait_for_bgsave_completion(
        conn, bgsave_timeout_seconds=300, max_consecutive_errors=3
    )
    assert completed is False
    assert conn.info.call_count == 3


def test_wait_for_bgsave_completion_error_streak_resets_on_success():
    """A transient error followed by a real reading resets the error streak --
    a single blip should not count toward the consecutive-error bail-out."""
    conn = Mock()
    conn.info.side_effect = [
        redis.exceptions.ConnectionError("blip"),
        {"rdb_bgsave_in_progress": 1},
        redis.exceptions.ConnectionError("blip"),
        {"rdb_bgsave_in_progress": 0},
    ]
    completed, elapsed = wait_for_bgsave_completion(
        conn, bgsave_timeout_seconds=5, max_consecutive_errors=2
    )
    assert completed is True
    assert conn.info.call_count == 4


def test_confirm_bgsave_completed_when_save_time_advanced_and_status_ok():
    """The happy path: rdb_last_save_time advanced and status is ok."""
    info_after = {
        "aof_enabled": 0,
        "rdb_last_save_time": 200,
        "rdb_last_bgsave_status": "ok",
    }
    assert confirm_bgsave_completed(100, info_after, "") is True


def test_confirm_bgsave_completed_false_when_save_time_unchanged():
    """No BGSAVE ran in the window (e.g. the client command never landed) --
    rdb_last_save_time stayed the same as the pre-run snapshot."""
    info_after = {
        "aof_enabled": 0,
        "rdb_last_save_time": 100,
        "rdb_last_bgsave_status": "ok",
    }
    assert confirm_bgsave_completed(100, info_after, "") is False


def test_confirm_bgsave_completed_false_when_status_not_ok():
    """rdb_last_save_time advancing alone is not enough -- a failed/killed
    BGSAVE child can still leave rdb_bgsave_in_progress==0."""
    info_after = {
        "aof_enabled": 0,
        "rdb_last_save_time": 200,
        "rdb_last_bgsave_status": "err",
    }
    assert confirm_bgsave_completed(100, info_after, "") is False


def test_confirm_bgsave_completed_false_on_missing_before_snapshot():
    """A failed pre-run snapshot (before is None) must not silently pass --
    there's nothing to compare rdb_last_save_time against."""
    info_after = {
        "aof_enabled": 0,
        "rdb_last_save_time": 200,
        "rdb_last_bgsave_status": "ok",
    }
    assert confirm_bgsave_completed(None, info_after, "") is False


def test_confirm_bgsave_completed_false_on_missing_after_info():
    """A failed post-run info() call (after is None) must not silently pass."""
    assert confirm_bgsave_completed(100, None) is False


def test_confirm_bgsave_completed_false_when_aof_enabled():
    """aof_enabled must be falsy: an AOF rewrite calls redisFork() same as
    BGSAVE, so it could be the fork latest_fork_usec actually reflects,
    misattributed as "the BGSAVE fork". Otherwise-happy-path inputs."""
    info_after = {
        "rdb_last_save_time": 200,
        "rdb_last_bgsave_status": "ok",
        "aof_enabled": 1,
    }
    assert confirm_bgsave_completed(100, info_after, "") is False


def test_confirm_bgsave_completed_false_when_save_points_configured():
    """A non-empty save-points config means periodic autosave could have
    written the RDB (and satisfied the rdb_last_save_time check) on its own
    schedule, independent of the client's explicit BGSAVE. Otherwise-happy-
    path inputs."""
    info_after = {
        "aof_enabled": 0,
        "rdb_last_save_time": 200,
        "rdb_last_bgsave_status": "ok",
    }
    assert confirm_bgsave_completed(100, info_after, "3600 1 300 100") is False


def test_confirm_bgsave_completed_true_with_explicit_empty_save_points():
    """An explicitly-fetched, empty save-points config (Redis's own "save
    points disabled" representation) must not be treated as unsafe -- this
    is the expected value for a spec that pins save: '""' and is the
    normal, safe case, not a missing-data one."""
    info_after = {
        "aof_enabled": 0,
        "rdb_last_save_time": 200,
        "rdb_last_bgsave_status": "ok",
    }
    assert confirm_bgsave_completed(100, info_after, "") is True


def test_inject_persistence_metrics_reads_from_given_server_info():
    """RdbLastBgsaveTimeSec/RdbLastForkUsec come from the server_info dict the
    caller passes in -- no info() call of its own. latest_fork_usec lives in
    the *stats* section, not persistence (confirmed against src/server.c),
    so the caller must pass a plain/default info() result covering both."""
    server_info = {
        "rdb_last_bgsave_time_sec": 12,
        "latest_fork_usec": 345678,
    }
    results = {"ALL STATS": {"Totals": {"Ops/sec": 1.0}}}
    ok = inject_persistence_metrics(results, server_info)
    assert ok is True
    totals = results["ALL STATS"]["Totals"]
    assert totals["RdbLastBgsaveTimeSec"] == 12
    assert totals["RdbLastForkUsec"] == 345678
    # Existing metrics not clobbered
    assert totals["Ops/sec"] == 1.0


def test_inject_persistence_metrics_creates_missing_keys():
    """The function should create ALL STATS / Totals if they don't exist."""
    server_info = {
        "rdb_last_bgsave_time_sec": 5,
        "latest_fork_usec": 1000,
    }
    results = {}
    ok = inject_persistence_metrics(results, server_info)
    assert ok is True
    assert results["ALL STATS"]["Totals"]["RdbLastBgsaveTimeSec"] == 5
    assert results["ALL STATS"]["Totals"]["RdbLastForkUsec"] == 1000


def test_inject_persistence_metrics_invalid_input():
    """Non-dict results or server_info should be rejected gracefully (return
    False), not raise -- covers both a failed pre-run results_dict and a
    failed post-run info() call (server_info=None) upstream."""
    server_info = {"rdb_last_bgsave_time_sec": 1, "latest_fork_usec": 1}
    assert inject_persistence_metrics(None, server_info) is False
    assert inject_persistence_metrics("not a dict", server_info) is False
    assert inject_persistence_metrics([], server_info) is False
    assert inject_persistence_metrics({}, None) is False
    assert inject_persistence_metrics({}, "not a dict") is False


def test_inject_persistence_metrics_missing_key_returns_false_not_sentinel():
    """A server_info missing either source key must return False, NOT
    silently inject -1 -- that's Redis's own "no save yet" sentinel, and
    confirm_bgsave_completed() only gates on rdb_last_save_time/
    rdb_last_bgsave_status, never on these two fields, so a caller relying
    on .get(key, -1) here would export -1 as a real datapoint on any
    server_info shape missing one of them (e.g. a non-Redis server)."""
    results = {}
    assert inject_persistence_metrics(results, {"latest_fork_usec": 100}) is False
    assert results == {}

    results = {}
    assert inject_persistence_metrics(results, {"rdb_last_bgsave_time_sec": 5}) is False
    assert results == {}

    results = {}
    assert inject_persistence_metrics(results, {}) is False
    assert results == {}


def test_preload_before_replica_flag_in_20m_spec():
    """The 20M-keys replica-only test spec must set preload_before_replica=true.

    Without this flag the coordinator spins up replicas BEFORE preload, which
    means the full sync transfers an empty primary (sync time ~0s) and the
    20 GB dataset propagates via the replication stream instead. The whole
    point of this benchmark is to measure full-sync time on the loaded
    dataset, so the flag must be present.
    """
    spec_path = (
        "./redis_benchmarks_specification/test-suites/"
        "memtier_benchmark-20Mkeys-load-string-with-1KiB-values-replica-only.yml"
    )
    with open(spec_path, "r") as yml_file:
        benchmark_config = yaml.safe_load(yml_file)
    assert (
        benchmark_config["dbconfig"].get("preload_before_replica") is True
    ), "20M replica-only spec must set preload_before_replica: true"
    # Sanity-check that the spec has a preload_tool — the flag is meaningless
    # without one.
    assert "preload_tool" in benchmark_config["dbconfig"]
    # And that it ONLY targets replica topologies
    for topology in benchmark_config["redis-topologies"]:
        assert (
            "replicas" in topology
        ), f"20M replica-only spec must use only replica topologies, got {topology}"


def test_wait_for_bgsave_topology_unsafe_plain_oss_standalone_is_safe():
    assert (
        wait_for_bgsave_topology_unsafe(
            setup_type="oss-standalone", replica_count=0, topology_unmapped=False
        )
        is False
    )


def test_wait_for_bgsave_topology_unsafe_multi_primary():
    assert (
        wait_for_bgsave_topology_unsafe(
            setup_type="oss-cluster", replica_count=0, topology_unmapped=False
        )
        is True
    )


def test_wait_for_bgsave_topology_unsafe_has_replicas():
    assert (
        wait_for_bgsave_topology_unsafe(
            setup_type="oss-standalone", replica_count=1, topology_unmapped=False
        )
        is True
    )


def test_wait_for_bgsave_topology_unsafe_unmapped_fails_safe():
    """The default (setup_type, replica_count) an unmapped topology name
    reaches this function with -- ("oss-standalone", 0) -- must not be
    treated as safe just because those defaults happen to look benign."""
    assert (
        wait_for_bgsave_topology_unsafe(
            setup_type="oss-standalone", replica_count=0, topology_unmapped=True
        )
        is True
    )


def test_keyspacelen_mismatch_nothing_declared_is_never_a_mismatch():
    assert keyspacelen_mismatch(None, 42) is False
    assert keyspacelen_mismatch(None, None) is False


def test_keyspacelen_mismatch_matching_count_is_not_a_mismatch():
    assert keyspacelen_mismatch(12000000, 12000000) is False


def test_keyspacelen_mismatch_under_loaded_preload_is_a_mismatch():
    assert keyspacelen_mismatch(12000000, 11999999) is True


def test_keyspacelen_mismatch_unreadable_dbsize_is_a_mismatch_when_expected():
    """actual=None (DBSIZE couldn't be read) must not silently pass as
    verified when a count was declared -- "unknown" is not "matches"."""
    assert keyspacelen_mismatch(12000000, None) is True


def test_jsonpath_field_chain_flat_child():
    assert jsonpath_field_chain('$."ALL STATS".Totals.RdbLastBgsaveTimeSec') == [
        "ALL STATS",
        "Totals",
        "RdbLastBgsaveTimeSec",
    ]


def test_jsonpath_field_chain_nested_child_is_not_the_last_field():
    """The immediate child of Totals for a nested metric is the dict key
    ("Percentile Latencies"), not the leaf field ("p50.00") -- this is
    the distinction the export-time Totals filter in
    self_contained_coordinator.py needs jsonpath_field_chain() for
    instead of filtering on the last field: filtering on the leaf would delete
    "Percentile Latencies" from results_dict["ALL STATS"]["Totals"]
    entirely, since that's the key actually sitting there."""
    chain = jsonpath_field_chain('$."ALL STATS".Totals."Percentile Latencies"."p50.00"')
    assert chain == ["ALL STATS", "Totals", "Percentile Latencies", "p50.00"]
    assert chain[chain.index("Totals") + 1] == "Percentile Latencies"


def test_jsonpath_field_chain_unparseable_returns_none():
    assert jsonpath_field_chain("not a jsonpath [[[") is None


def test_jsonpath_field_chain_accepts_dict_form_like_extract_results_table():
    """exporter.redistimeseries.metrics entries can be the dict form
    {jsonpath: targets} -- extract_results_table() (__common__/timeseries.py)
    already supports it via list(jsonpath.keys())[0]; jsonpath_field_chain()
    must read the same shape the same way, or every dict-form entry
    silently resolves to no chain at all."""
    chain = jsonpath_field_chain(
        {'$."ALL STATS".Totals.RdbLastBgsaveTimeSec': {"some": "target"}}
    )
    assert chain == ["ALL STATS", "Totals", "RdbLastBgsaveTimeSec"]


def test_jsonpath_field_chain_empty_dict_returns_none():
    assert jsonpath_field_chain({}) is None


def test_merge_default_and_config_metrics_does_not_mutate_default_metrics():
    """merge_default_and_config_metrics() must return a new list, not mutate
    the caller's default_metrics in place -- default_metrics is built once
    per coordinator process and threaded through every test
    (self_contained_coordinator.py), so an in-place .extend() here leaked
    each spec's own exporter metrics into every later spec's export for the
    rest of that process's lifetime (redis/redis-benchmarks-specification#550),
    and, once a spec's own results table is printed more than once in the
    same run (a wait_for_bgsave spec re-printing after metric injection),
    into that same spec's own subsequent call too -- doubling its exported
    metrics rather than leaving them stable."""
    default_metrics = ["Ops/sec"]
    benchmark_config = {
        "exporter": {"redistimeseries": {"metrics": ["$.Extra.Metric"]}}
    }
    _, merged_once = merge_default_and_config_metrics(
        benchmark_config, default_metrics, None
    )
    assert default_metrics == [
        "Ops/sec"
    ], "default_metrics must be unchanged after the call"
    assert merged_once == ["Ops/sec", "$.Extra.Metric"]

    # A second call with the same (unmodified) default_metrics must produce
    # the same result, not accumulate a duplicate from the first call.
    _, merged_twice = merge_default_and_config_metrics(
        benchmark_config, default_metrics, None
    )
    assert merged_twice == ["Ops/sec", "$.Extra.Metric"]


def test_bgsave_duration_spec_wiring_matches_injector():
    """The BGSAVE-duration spec must set wait_for_bgsave: true (without it,
    RdbLastBgsaveTimeSec/RdbLastForkUsec are never injected and the exporter
    has nothing to push -- BGSAVE's client-observed latency is fork time,
    not save time, so there's no other source for these metrics),
    skip_throughput_floor: true (without it, validate_benchmark_metrics()'s
    <1 QPS floor gates on the single BGSAVE fork-ack reply, which scales
    with resident memory and has no principled floor), and its exporter
    jsonpaths must end in the exact keys inject_persistence_metrics()
    writes -- there's nothing else checking any of this, and a typo on
    either side lands in a silent, no-exception fallback (the floor no
    longer skipped; empty export for the metric keys). The spec
    deliberately does NOT set bgsave_timeout_seconds -- it takes
    wait_for_bgsave_completion()'s 300s default rather than a tighter
    bound sized off a local-server-only measurement (see the dbconfig
    comment on wait_for_bgsave)."""
    spec_path = (
        "./redis_benchmarks_specification/test-suites/"
        "memtier_benchmark-12Mkeys-string-1KiB-bgsave-duration.yml"
    )
    with open(spec_path, "r") as yml_file:
        benchmark_config = yaml.safe_load(yml_file)
    assert (
        benchmark_config["dbconfig"].get("wait_for_bgsave") is True
    ), "BGSAVE-duration spec must set wait_for_bgsave: true"
    assert (
        benchmark_config["dbconfig"].get("skip_throughput_floor") is True
    ), "BGSAVE-duration spec must set skip_throughput_floor: true"
    metrics = benchmark_config["exporter"]["redistimeseries"]["metrics"]
    # Exact match, not endswith(): a prefix typo like $."ALL_STATS" (underscore
    # instead of the space inject_persistence_metrics() actually writes under)
    # would still satisfy an endswith() check while exporting nothing -- the
    # same silent, no-exception fallback this test exists to catch.
    assert (
        '$."ALL STATS".Totals.RdbLastBgsaveTimeSec' in metrics
    ), "exporter must export the exact jsonpath inject_persistence_metrics() writes RdbLastBgsaveTimeSec under"
    assert (
        '$."ALL STATS".Totals.RdbLastForkUsec' in metrics
    ), "exporter must export the exact jsonpath inject_persistence_metrics() writes RdbLastForkUsec under"
    # The two asserts above pin the YAML side against hardcoded literals --
    # they'd stay green through a rename on inject_persistence_metrics()'s
    # side (e.g. RdbLastBgsaveTimeSec -> RdbLastBgSaveTimeSec) since nothing
    # here calls it. Actually run it and derive the real keys it writes, so
    # a rename on either side breaks this test rather than silently
    # producing an empty export (the exact gap self_contained_coordinator.py's
    # export-time Totals filter has its own hard-fail for, on the coordinator
    # side -- this pins the same contract at the spec-authoring layer).
    injected_results = {}
    assert (
        inject_persistence_metrics(
            injected_results,
            {"rdb_last_bgsave_time_sec": 26, "latest_fork_usec": 349000},
        )
        is True
    )
    injected_keys = set(injected_results["ALL STATS"]["Totals"].keys())
    for jsonpath in metrics:
        chain = jsonpath_field_chain(jsonpath)
        assert chain and chain[0] == "ALL STATS" and "Totals" in chain, (
            f'{jsonpath!r} must be rooted at "ALL STATS".Totals -- '
            "the coordinator's export-time filter only ever keeps keys "
            "matching that shape"
        )
        totals_idx = chain.index("Totals")
        assert totals_idx + 1 < len(chain), f"{jsonpath!r} has no field after Totals"
        declared_key = chain[totals_idx + 1]
        assert declared_key in injected_keys, (
            f"{jsonpath!r} declares Totals key {declared_key!r}, but "
            f"inject_persistence_metrics() actually writes {injected_keys!r} -- "
            "a real run would export nothing for this metric"
        )


def test_replication_sync_spec_wiring_matches_injector():
    """Every spec exporting a ReplicationFullSync* jsonpath must use a Totals
    key inject_replication_sync_metrics() actually writes. A rename on either
    side otherwise exports an empty series with no exception, and a spec that
    exports the sync-seconds key must be a replica topology spec that
    preloads before the replica starts (otherwise it times an empty sync)."""
    import glob

    injected = {}
    assert inject_replication_sync_metrics(injected, [1.0], 0) is True
    injected_keys = set(injected["ALL STATS"]["Totals"].keys())
    assert "ReplicationFullSyncSecondsV2" in injected_keys

    checked = []
    for path in sorted(glob.glob("./redis_benchmarks_specification/test-suites/*.yml")):
        with open(path, "r") as yml_file:
            try:
                cfg = yaml.safe_load(yml_file)
            except yaml.YAMLError:
                continue
        if not isinstance(cfg, dict):
            continue
        metrics = ((cfg.get("exporter") or {}).get("redistimeseries") or {}).get(
            "metrics"
        ) or []
        sync_metrics = [m for m in metrics if "ReplicationFullSync" in m]
        if not sync_metrics:
            continue
        checked.append(path)
        for jsonpath in sync_metrics:
            chain = jsonpath_field_chain(jsonpath)
            assert chain and chain[0] == "ALL STATS" and "Totals" in chain, jsonpath
            declared_key = chain[chain.index("Totals") + 1]
            assert declared_key in injected_keys, (
                f"{path}: {jsonpath!r} declares {declared_key!r} but the "
                f"injector writes {injected_keys!r}"
            )
        if any("ReplicationFullSyncSecondsV2" in m for m in sync_metrics):
            assert cfg["dbconfig"].get("preload_before_replica") is True, path
    assert checked, "no spec declares a ReplicationFullSync* metric"


def test_preload_before_replica_default_off():
    """Existing replica test specs must not have preload_before_replica set.

    This guards against accidentally enabling the new ordering for tests
    that were tuned for the historical "preload after replica" behavior.
    """
    import glob

    spec_files = glob.glob("./redis_benchmarks_specification/test-suites/*.yml")
    # The only spec that should have the flag is the 20M one we just added.
    enabled_specs = []
    for path in spec_files:
        with open(path, "r") as yml_file:
            try:
                cfg = yaml.safe_load(yml_file)
            except yaml.YAMLError:
                continue
        if not isinstance(cfg, dict):
            continue
        dbconfig = cfg.get("dbconfig") or {}
        if isinstance(dbconfig, list):
            # Some legacy specs use a list-of-dicts format for dbconfig
            merged = {}
            for entry in dbconfig:
                if isinstance(entry, dict):
                    merged.update(entry)
            dbconfig = merged
        if dbconfig.get("preload_before_replica") is True:
            enabled_specs.append(os.path.basename(path))
    expected = {
        "memtier_benchmark-20Mkeys-load-string-with-1KiB-values-replica-only.yml",
        "memtier_benchmark-20Mkeys-fullsync-raw-1KiB-random-load-disabled.yml",
        "memtier_benchmark-20Mkeys-fullsync-raw-1KiB-random-load-on-empty-db.yml",
        "memtier_benchmark-20Mkeys-fullsync-raw-1KiB-repeated-load-disabled.yml",
        "memtier_benchmark-20Mkeys-fullsync-raw-1KiB-repeated-load-on-empty-db.yml",
        "memtier_benchmark-20Mkeys-load-string-with-1KiB-values-replica-only-no-rdbcomp.yml",
        "memtier_benchmark-20Mkeys-load-string-with-1KiB-values-replica-only-parallel-fullsync-02.yml",
        "memtier_benchmark-20Mkeys-load-string-with-1KiB-values-replica-only-parallel-fullsync-04.yml",
        "memtier_benchmark-20Mkeys-load-string-with-1KiB-values-replica-only-parallel-fullsync-04-16cpu.yml",
        "memtier_benchmark-20Mkeys-load-string-with-1KiB-values-replica-only-parallel-fullsync-08-16cpu.yml",
        "memtier_benchmark-3Mkeys-string-set-1KiB-pipeline-10.yml",
        "memtier_benchmark-3Mkeys-string-set-1KiB-pipeline-10-rate-limited-40Kops.yml",
        "memtier_benchmark-140Kkeys-load-string-with-128KiB-values-randomdata-replica-only.yml",
        "memtier_benchmark-20Mkeys-fullsync-raw-1KiB-random-rdb-channel-load-disabled.yml",
        "memtier_benchmark-20Mkeys-fullsync-raw-1KiB-random-rdb-channel-load-on-empty-db.yml",
    }
    assert (
        set(enabled_specs) == expected
    ), f"Unexpected specs with preload_before_replica enabled: {enabled_specs}"


def test_extract_client_cpu_limit():
    with open(
        "./utils/tests/test_data/test-suites/redis-benchmark-full-suite-1Mkeys-100B.yml",
        "r",
    ) as yml_file:
        benchmark_config = yaml.safe_load(yml_file)
        client_cpu_limit = extract_client_cpu_limit(benchmark_config)
        # we use a benchmark spec with smaller CPU limit for client given github machines only contain 2 cores
        # and we need 1 core for DB and another for CLIENT
        assert client_cpu_limit == 1


def test_extract_client_container_image():
    with open(
        "./utils/tests/test_data/test-suites/redis-benchmark-full-suite-1Mkeys-100B.yml",
        "r",
    ) as yml_file:
        benchmark_config = yaml.safe_load(yml_file)
        client_container_image = extract_client_container_image(benchmark_config)
        assert client_container_image == "redis:6.2.4"

    with open(
        "./redis_benchmarks_specification/test-suites/memtier_benchmark-1Mkeys-100B-expire-use-case.yml",
        "r",
    ) as yml_file:
        benchmark_config = yaml.safe_load(yml_file)
        client_container_image = extract_client_container_image(benchmark_config)
        assert client_container_image == "redislabs/memtier_benchmark:edge"


def test_extract_client_tool():
    with open(
        "./utils/tests/test_data/test-suites/redis-benchmark-full-suite-1Mkeys-100B.yml",
        "r",
    ) as yml_file:
        benchmark_config = yaml.safe_load(yml_file)
        client_tool = extract_client_tool(benchmark_config)
        assert client_tool == "redis-benchmark"

    with open(
        "./redis_benchmarks_specification/test-suites/memtier_benchmark-1Mkeys-100B-expire-use-case.yml",
        "r",
    ) as yml_file:
        benchmark_config = yaml.safe_load(yml_file)
        client_tool = extract_client_tool(benchmark_config)
        assert client_tool == "memtier_benchmark"


@pytest.fixture
def preload_container():
    container = Mock(id="0123456789ab")
    container.name = "preload"
    return container


def _run_preload_step(container):
    docker_client = Mock()
    docker_client.containers.run.return_value = container
    data_prepopulation_step(
        benchmark_config={
            "dbconfig": {
                "preload_tool": {
                    "run_image": "memtier:test",
                    "tool": "memtier_benchmark",
                }
            }
        },
        benchmark_tool_workdir="/mnt/client",
        client_cpuset_cpus="0",
        docker_client=docker_client,
        git_hash="test-hash",
        port=6379,
        temporary_dir="/tmp/preload",
        test_name="preload-timeout-regression",
        redis_password=None,
    )


def test_preload_nonzero_exit_preserves_status_and_usage(preload_container):
    usage = b"Usage: memtier_benchmark [options]\n--request-timeout <milliseconds>\n"
    preload_container.wait.return_value = {"StatusCode": 2}
    preload_container.logs.side_effect = [b"", usage]
    preload_container.kill.side_effect = docker.errors.APIError("409 Conflict")

    with pytest.raises(docker.errors.ContainerError) as error:
        _run_preload_step(preload_container)

    assert error.value.exit_status == 2
    assert error.value.stderr == usage.decode("utf-8")
    preload_container.kill.assert_not_called()
    preload_container.remove.assert_called_once_with(force=True)


@pytest.mark.parametrize(
    ("wait_error", "kill_error"),
    [
        (ReadTimeout("wait timed out"), RequestsConnectionError("daemon disconnected")),
        (
            RequestsConnectionError(ReadTimeoutError(None, "/wait", "read timed out")),
            docker.errors.APIError("409 Conflict"),
        ),
    ],
    ids=["direct-read-timeout", "response-body-read-timeout"],
)
def test_preload_wait_timeout_survives_kill_error(
    preload_container, wait_error, kill_error
):
    preload_container.wait.side_effect = wait_error
    preload_container.logs.return_value = b"preload output"
    preload_container.kill.side_effect = kill_error

    with pytest.raises(TimeoutError, match="Preload container timed out") as error:
        _run_preload_step(preload_container)

    assert error.value.__cause__ is wait_error
    preload_container.logs.assert_called_once_with(stdout=True, stderr=True)
    preload_container.kill.assert_called_once_with()
    preload_container.remove.assert_called_once_with(force=True)


def test_preload_wait_connection_error_is_not_a_timeout(preload_container):
    wait_error = RequestsConnectionError("connection closed before timeout")
    preload_container.wait.side_effect = wait_error

    with pytest.raises(RequestsConnectionError) as error:
        _run_preload_step(preload_container)

    assert error.value is wait_error
    preload_container.kill.assert_not_called()
    preload_container.remove.assert_called_once_with(force=True)


def test_generate_cpuset_cpus():
    db_cpuset_cpus, current_cpu_pos = generate_cpuset_cpus(2.0, 0)
    assert db_cpuset_cpus == "0,1"

    db_cpuset_cpus, current_cpu_pos = generate_cpuset_cpus(3, current_cpu_pos)
    assert db_cpuset_cpus == "2,3,4"


def run_coordinator_tests():
    run_coordinator = True
    TST_RUNNER_X = os.getenv("TST_RUNNER_X", "0")
    if TST_RUNNER_X == "0":
        run_coordinator = False
    return run_coordinator


def test_self_contained_coordinator_blocking_read():
    try:
        if run_coordinator_tests():
            conn = redis.StrictRedis(port=6379)
            conn.ping()
            expected_datapoint_ts = None
            conn.flushall()
            build_variant_name, reply_fields = flow_1_and_2_api_builder_checks(conn)
            if b"git_timestamp_ms" in reply_fields:
                expected_datapoint_ts = int(reply_fields[b"git_timestamp_ms"].decode())
            if b"git_timestamp_ms" in reply_fields:
                expected_datapoint_ts = int(reply_fields[b"git_timestamp_ms"].decode())
            if "git_timestamp_ms" in reply_fields:
                expected_datapoint_ts = int(reply_fields["git_timestamp_ms"])

            assert conn.exists(STREAM_KEYNAME_NEW_BUILD_EVENTS)
            assert conn.xlen(STREAM_KEYNAME_NEW_BUILD_EVENTS) > 0
            running_platform = "fco-ThinkPad-T490"

            build_runners_consumer_group_create(conn, running_platform, "0")
            datasink_conn = redis.StrictRedis(port=6379)
            rts = datasink_conn.ts()
            docker_client = docker.from_env()
            home = str(Path.home())
            stream_id = ">"
            topologies_map = get_topologies(
                "./redis_benchmarks_specification/setups/topologies/topologies.yml"
            )
            # we use a benchmark spec with smaller CPU limit for client given github machines only contain 2 cores
            # and we need 1 core for DB and another for CLIENT
            testsuite_spec_files = [
                "./utils/tests/test_data/test-suites/redis-benchmark-full-suite-1Mkeys-100B.yml"
            ]
            (
                result,
                stream_id,
                number_processed_streams,
                _,
            ) = self_contained_coordinator_blocking_read(
                conn,
                True,
                docker_client,
                home,
                stream_id,
                datasink_conn,
                testsuite_spec_files,
                topologies_map,
                running_platform,
                False,
                [],
            )
            assert result == True
            assert number_processed_streams == 1
            # ensure we're able to aknowledge the consumed message
            assert (
                conn.xinfo_consumers(
                    STREAM_KEYNAME_NEW_BUILD_EVENTS,
                    get_runners_consumer_group_name(running_platform),
                )[0]["pending"]
                == 0
            )
            tf_github_org = "redis"
            tf_github_repo = "redis"
            test_name = "redis-benchmark-full-suite-1Mkeys-100B"
            tf_triggering_env = "ci"
            deployment_type = "oss-standalone"
            deployment_name = "oss-standalone"
            metric_name = "rps"
            use_metric_context_path = True
            metric_context_path = "MSET"

            ts_key_name = get_ts_metric_name(
                "by.branch",
                "unstable",
                tf_github_org,
                tf_github_repo,
                deployment_name,
                deployment_type,
                test_name,
                tf_triggering_env,
                metric_name,
                metric_context_path,
                use_metric_context_path,
                build_variant_name,
                running_platform,
            )

            assert ts_key_name.encode() in conn.keys()
            assert len(rts.range(ts_key_name, 0, "+")) == 1
            if expected_datapoint_ts is not None:
                assert rts.range(ts_key_name, 0, "+")[0][0] == expected_datapoint_ts
            (
                prefix,
                testcases_setname,
                deployment_name_setname,
                tsname_project_total_failures,
                tsname_project_total_success,
                running_platforms_setname,
                build_variant_setname,
                testcases_metric_context_path_setname,
                testcases_and_metric_context_path_setname,
                project_archs_setname,
                project_oss_setname,
                project_branches_setname,
                project_versions_setname,
                project_compilers_setname,
            ) = get_overall_dashboard_keynames(
                tf_github_org,
                tf_github_repo,
                tf_triggering_env,
                build_variant_name,
                running_platform,
                test_name,
            )

            assert datasink_conn.exists(testcases_setname)
            assert datasink_conn.exists(running_platforms_setname)
            assert datasink_conn.exists(build_variant_setname)
            assert datasink_conn.exists(testcases_and_metric_context_path_setname)
            assert datasink_conn.exists(testcases_metric_context_path_setname)
            assert build_variant_name.encode() in datasink_conn.smembers(
                build_variant_setname
            )
            assert test_name.encode() in datasink_conn.smembers(testcases_setname)
            assert running_platform.encode() in datasink_conn.smembers(
                running_platforms_setname
            )
            testcases_and_metric_context_path_members = [
                x.decode()
                for x in datasink_conn.smembers(
                    testcases_and_metric_context_path_setname
                )
            ]
            metric_context_path_members = [
                x.decode()
                for x in datasink_conn.smembers(testcases_metric_context_path_setname)
            ]
            assert len(testcases_and_metric_context_path_members) == len(
                metric_context_path_members
            )

            assert [x.decode() for x in datasink_conn.smembers(testcases_setname)] == [
                test_name
            ]

            assert "amd64".encode() in datasink_conn.smembers(project_archs_setname)
            assert "debian-bookworm".encode() in datasink_conn.smembers(
                project_oss_setname
            )
            assert "gcc".encode() in datasink_conn.smembers(project_compilers_setname)
            assert build_variant_name.encode() in datasink_conn.smembers(
                build_variant_setname
            )
            assert running_platform.encode() in datasink_conn.smembers(
                running_platforms_setname
            )

            assert len(datasink_conn.smembers(project_archs_setname)) == 1
            assert len(datasink_conn.smembers(project_oss_setname)) == 1
            assert len(datasink_conn.smembers(project_compilers_setname)) == 1
            assert len(datasink_conn.smembers(build_variant_setname)) == 1
            assert len(datasink_conn.smembers(running_platforms_setname)) == 1
            assert len(datasink_conn.smembers(testcases_setname)) == 1
            assert len(datasink_conn.smembers(project_branches_setname)) == 1
            assert len(datasink_conn.smembers(project_versions_setname)) == 0

    except redis.exceptions.ConnectionError:
        pass


def test_start_redis_container():
    temporary_dir = os.getenv("TST_BINARY_REDIS_DIR", "")
    if temporary_dir == "":
        return

    mnt_point = "/mnt/redis/"
    executable = f"{mnt_point}redis-server"
    redis_proc_start_port = 6379
    current_cpu_pos = 0
    ceil_db_cpu_limit = 1
    redis_configuration_parameters = None
    redis_arguments = ""
    docker_client = docker.from_env()
    redis_containers = []

    redis_password = "test_password_123"
    command = generate_standalone_redis_server_args(
        executable,
        redis_proc_start_port,
        mnt_point,
        redis_configuration_parameters,
        redis_arguments,
        redis_password,
    )
    command_str = " ".join(command)
    db_cpuset_cpus, current_cpu_pos = generate_cpuset_cpus(
        ceil_db_cpu_limit, current_cpu_pos
    )
    run_image = "gcc:8.5"
    redis_container = start_redis_container(
        command_str,
        db_cpuset_cpus,
        docker_client,
        mnt_point,
        redis_containers,
        run_image,
        temporary_dir,
    )
    r = redis.StrictRedis(port=redis_proc_start_port, password=redis_password)
    try:
        r.ping()
    except redis.exceptions.ConnectionError:
        # Access and print the logs
        logs = redis_container.logs().decode("utf-8")
        logging.error("Container failed. Here are the logs:")
        logging.error(logs)
        raise
    redis_container.remove()


def test_spin_up_redis_replicas():
    """Test replica deployment using the official redis:8.6 Docker image."""
    run_image = "redis:8.6"
    mnt_point = ""
    executable = "redis-server"
    primary_port = 6399
    current_cpu_pos = 0
    redis_configuration_parameters = None
    redis_arguments = ""
    docker_client = docker.from_env()
    redis_containers = []
    redis_password = "test_password_123"
    temporary_dir = ""

    # Start primary
    command = generate_standalone_redis_server_args(
        executable,
        primary_port,
        mnt_point,
        redis_configuration_parameters,
        redis_arguments,
        redis_password,
    )
    command_str = " ".join(command)
    db_cpuset_cpus, current_cpu_pos = generate_cpuset_cpus(1, current_cpu_pos)
    primary_container = start_redis_container(
        command_str,
        db_cpuset_cpus,
        docker_client,
        mnt_point,
        redis_containers,
        run_image,
        temporary_dir,
    )
    try:
        r = redis.StrictRedis(port=primary_port, password=redis_password)
        r.ping()

        # Start 1 replica
        (
            replica_conns,
            current_cpu_pos,
            sync_times_seconds,
        ) = spin_up_redis_replicas(
            1,
            primary_port,
            current_cpu_pos,
            docker_client,
            redis_containers,
            run_image,
            temporary_dir,
            mnt_point,
            1,
            redis_configuration_parameters,
            redis_arguments,
            redis_password,
        )
        assert len(replica_conns) == 1
        replica_info = replica_conns[0].info("replication")
        assert replica_info["role"] == "slave"
        assert replica_info["master_link_status"] == "up"

        primary_info = r.info("replication")
        assert primary_info["connected_slaves"] == 1

        # Validate the sync_times_seconds return value
        assert isinstance(sync_times_seconds, list)
        assert len(sync_times_seconds) == 1
        assert isinstance(sync_times_seconds[0], float)
        # Empty primary, sync should complete in well under 30 seconds
        assert 0.0 <= sync_times_seconds[0] < 30.0
        logging.info(
            "Replica sync time captured: {:.3f}s".format(sync_times_seconds[0])
        )

        # Validate that the master exposes sync_full counter
        # (used by the coordinator's ReplicationFullSyncCountDuringBench metric).
        # Note: sync_full is in the "stats" section (server.stat_sync_full),
        # not the replication section.
        primary_stats = r.info("stats")
        assert (
            "sync_full" in primary_stats
        ), "Master stats info should expose sync_full counter"
        assert (
            int(primary_stats["sync_full"]) >= 1
        ), "Master should report at least 1 full sync after replica connect"

        # Shutdown replicas then primary
        for rc in replica_conns:
            try:
                rc.shutdown(nosave=True)
            except redis.exceptions.ConnectionError:
                pass
        r.shutdown(nosave=True)
    except Exception:
        # Print logs on failure
        for c in redis_containers:
            try:
                logs = c.logs().decode("utf-8")
                logging.error(f"Container logs: {logs}")
            except Exception:
                pass
        raise
    finally:
        for c in redis_containers:
            try:
                c.stop()
                c.remove()
            except Exception:
                pass


def test_generate_cluster_redis_server_args():
    """Cluster server args must include --cluster-enabled yes and a unique
    nodes config file per port."""
    command = generate_cluster_redis_server_args(
        "/mnt/redis/redis-server",
        6379,
        "/mnt/redis/",
        None,
        "",
        None,
    )
    assert "/mnt/redis/redis-server" in command
    assert "--cluster-enabled" in command
    idx = command.index("--cluster-enabled")
    assert command[idx + 1] == "yes"
    assert "--cluster-config-file" in command
    idx2 = command.index("--cluster-config-file")
    assert command[idx2 + 1] == "nodes-6379.conf"
    assert "--cluster-node-timeout" in command
    idx3 = command.index("--cluster-node-timeout")
    assert command[idx3 + 1] == "5000"
    # Must also contain the standalone args (port, dir)
    assert "--port" in command
    port_idx = command.index("--port")
    assert command[port_idx + 1] == "6379"


def test_generate_cluster_redis_server_args_with_password():
    """Cluster args with a password must include --requirepass."""
    command = generate_cluster_redis_server_args(
        "redis-server",
        6380,
        "",
        None,
        "",
        "secret123",
    )
    assert "--cluster-enabled" in command
    assert "--requirepass" in command
    pw_idx = command.index("--requirepass")
    assert command[pw_idx + 1] == "secret123"
    cfg_idx = command.index("--cluster-config-file")
    assert command[cfg_idx + 1] == "nodes-6380.conf"


def test_generate_cluster_redis_server_args_unique_per_port():
    """Each port must get a unique cluster config filename."""
    ports = [6379, 6380, 6381]
    config_files = []
    for port in ports:
        cmd = generate_cluster_redis_server_args(
            "redis-server", port, "", None, "", None
        )
        idx = cmd.index("--cluster-config-file")
        config_files.append(cmd[idx + 1])
    # All config files must be unique
    assert len(set(config_files)) == len(ports)
    assert config_files == ["nodes-6379.conf", "nodes-6380.conf", "nodes-6381.conf"]


def test_cluster_yaml_spec_get():
    """The cluster GET test suite YAML must reference the correct topology."""
    spec_path = (
        "./redis_benchmarks_specification/test-suites/"
        "memtier_benchmark-1Mkeys-string-get-10B-cluster.yml"
    )
    with open(spec_path, "r") as yml_file:
        benchmark_config = yaml.safe_load(yml_file)
    assert "oss-cluster-3-primaries" in benchmark_config["redis-topologies"]
    assert "get" in benchmark_config["tested-commands"]
    assert benchmark_config["clientconfig"]["tool"] == "memtier_benchmark"
    # --cluster-mode is injected programmatically, not in the YAML arguments
    assert (
        "--cluster-mode"
        not in benchmark_config["dbconfig"]["preload_tool"]["arguments"]
    )


def test_cluster_yaml_spec_set():
    """The cluster SET test suite YAML must reference the correct topology
    and should NOT have a preload tool (it IS the preload)."""
    spec_path = (
        "./redis_benchmarks_specification/test-suites/"
        "memtier_benchmark-1Mkeys-load-string-with-10B-values-cluster.yml"
    )
    with open(spec_path, "r") as yml_file:
        benchmark_config = yaml.safe_load(yml_file)
    assert "oss-cluster-3-primaries" in benchmark_config["redis-topologies"]
    assert "set" in benchmark_config["tested-commands"]
    assert benchmark_config["clientconfig"]["tool"] == "memtier_benchmark"
    # SET workload doesn't need preload
    assert "preload_tool" not in benchmark_config.get("dbconfig", {})


def test_cluster_mode_injected_programmatically():
    """--cluster-mode must NOT be in cluster YAML arguments but MUST be
    injected by prepare_memtier_benchmark_parameters when
    oss_cluster_api_enabled is True."""
    from redis_benchmarks_specification.__self_contained_coordinator__.clients import (
        prepare_memtier_benchmark_parameters,
    )

    cluster_specs = [
        "./redis_benchmarks_specification/test-suites/"
        "memtier_benchmark-1Mkeys-string-get-10B-cluster.yml",
        "./redis_benchmarks_specification/test-suites/"
        "memtier_benchmark-10Mkeys-string-get-set-1-10-512B-cluster.yml",
    ]
    for spec_path in cluster_specs:
        with open(spec_path, "r") as yml_file:
            benchmark_config = yaml.safe_load(yml_file)

        # YAML must not contain --cluster-mode (neither client nor preload)
        client_args = benchmark_config["clientconfig"].get("arguments", "")
        assert (
            "--cluster-mode" not in client_args
        ), f"--cluster-mode should not be in clientconfig.arguments of {spec_path}"
        preload_args = (
            benchmark_config.get("dbconfig", {})
            .get("preload_tool", {})
            .get("arguments", "")
        )
        assert (
            "--cluster-mode" not in preload_args
        ), f"--cluster-mode should not be in preload_tool.arguments of {spec_path}"

        # When oss_cluster_api_enabled=True, --cluster-mode IS added
        _, cmd_str = prepare_memtier_benchmark_parameters(
            benchmark_config["clientconfig"],
            "memtier_benchmark",
            6379,
            "localhost",
            "out.json",
            True,
        )
        assert "--cluster-mode" in cmd_str, (
            f"--cluster-mode must be injected when oss_cluster_api_enabled=True "
            f"for {spec_path}"
        )

        # When oss_cluster_api_enabled=False, --cluster-mode is NOT added
        _, cmd_str = prepare_memtier_benchmark_parameters(
            benchmark_config["clientconfig"],
            "memtier_benchmark",
            6379,
            "localhost",
            "out.json",
            False,
        )
        assert "--cluster-mode" not in cmd_str, (
            f"--cluster-mode must NOT be injected when oss_cluster_api_enabled=False "
            f"for {spec_path}"
        )


def test_standalone_mode_no_cluster_flag():
    """Standalone test suites must never get --cluster-mode injected."""
    from redis_benchmarks_specification.__self_contained_coordinator__.clients import (
        prepare_memtier_benchmark_parameters,
    )

    spec_path = (
        "./redis_benchmarks_specification/test-suites/"
        "memtier_benchmark-1Mkeys-100B-expire-use-case.yml"
    )
    with open(spec_path, "r") as yml_file:
        benchmark_config = yaml.safe_load(yml_file)

    _, cmd_str = prepare_memtier_benchmark_parameters(
        benchmark_config["clientconfig"],
        "memtier_benchmark",
        6379,
        "localhost",
        "out.json",
        False,
    )
    assert "--cluster-mode" not in cmd_str


def test_spin_docker_cluster_redis():
    """Integration test: spin up a 3-primary Redis cluster using Docker,
    verify cluster_state:ok, slot coverage, and CLUSTER MEET."""
    run_image = "redis:8.0"
    mnt_point = ""
    primary_port = 7379
    current_cpu_pos = 0
    ceil_db_cpu_limit = 3
    redis_configuration_parameters = None
    redis_containers = []
    redis_password = None
    temporary_dir = ""
    primary_count = 3
    docker_client = docker.from_env()

    try:
        (
            cluster_conns,
            current_cpu_pos,
        ) = spin_docker_cluster_redis(
            primary_count,
            ceil_db_cpu_limit,
            current_cpu_pos,
            docker_client,
            redis_configuration_parameters,
            redis_containers,
            primary_port,
            run_image,
            temporary_dir,
            mnt_point=mnt_point,
            redis_arguments="",
            password=redis_password,
        )

        # Should have 3 connections
        assert len(cluster_conns) == 3

        # All nodes should be reachable
        for conn in cluster_conns:
            conn.ping()

        # Check cluster_state:ok on all nodes
        for i, conn in enumerate(cluster_conns):
            cluster_info = conn.execute_command("CLUSTER", "INFO")
            if isinstance(cluster_info, bytes):
                cluster_info = cluster_info.decode()
            assert (
                "cluster_state:ok" in cluster_info
            ), f"Node {i} (port {primary_port + i}) not in cluster_state:ok"

        # Verify all 16384 slots are covered
        cluster_info = cluster_conns[0].execute_command("CLUSTER", "INFO")
        if isinstance(cluster_info, bytes):
            cluster_info = cluster_info.decode()
        assert "cluster_slots_ok:16384" in cluster_info

        # Verify each node knows about all 3 nodes
        nodes_raw = cluster_conns[0].execute_command("CLUSTER", "NODES")
        if isinstance(nodes_raw, bytes):
            nodes_raw = nodes_raw.decode()
        node_lines = [l for l in nodes_raw.strip().split("\n") if l.strip()]
        assert (
            len(node_lines) == 3
        ), f"Expected 3 nodes in CLUSTER NODES, got {len(node_lines)}"

        # Verify we can write a key using a cluster-aware client
        rc = redis.RedisCluster(
            host="localhost", port=primary_port, password=redis_password
        )
        rc.set("test_cluster_key", "value")
        assert rc.get("test_cluster_key") == b"value"
        rc.close()

        # Shutdown all nodes
        for conn in cluster_conns:
            try:
                conn.shutdown(nosave=True)
            except redis.exceptions.ConnectionError:
                pass
    except Exception:
        for c in redis_containers:
            try:
                logs = c.logs().decode("utf-8")
                logging.error(f"Container logs: {logs}")
            except Exception:
                pass
        raise
    finally:
        for c in redis_containers:
            try:
                c.stop()
                c.remove()
            except Exception:
                pass


def test_stop_and_remove_container_safe_not_found():
    """NotFound (container already gone) is treated as success."""

    class FakeContainer:
        id = "fake-id"
        image = "fake-image"

        def stop(self):
            raise docker.errors.NotFound("container gone")

        def remove(self):
            raise AssertionError("remove() should not be called after NotFound")

    # Must not raise.
    stop_and_remove_container_safe(FakeContainer(), "Test")


def test_stop_and_remove_container_safe_409_already_in_progress():
    """Regression test for v0.3.0 oss-cluster-3-primaries teardown race.

    When a container is started with ``auto_remove=True`` (which the
    cluster spin-up helpers do for primaries and replicas), Docker begins
    removing the container automatically when it stops. The explicit
    ``.remove()`` call that this coordinator makes a moment later hits a
    409 Conflict with body "removal of container X is already in
    progress". docker-py raises ``docker.errors.APIError`` rather than
    ``NotFound``, and previously this aborted the entire stream
    processing — the coordinator logged the traceback and silently
    ACK'd the stream as "filtered/skipped", so 0/N benchmark runs
    actually produced data.

    The helper must swallow that specific 409 path and let teardown
    complete.
    """

    class FakeAPIError(docker.errors.APIError):
        def __init__(self):
            super().__init__(
                "409 Client Error: Conflict",
                response=None,
                explanation=("removal of container abc123 is already in progress"),
            )

        def __str__(self):
            return (
                "409 Client Error for http+docker://localhost/v1.47/"
                "containers/abc123?v=False&link=False&force=False: "
                'Conflict ("removal of container abc123 is already in '
                'progress")'
            )

    calls = {"stop": 0, "remove": 0}

    class FakeContainer:
        id = "abc123"
        image = "fake-image"

        def stop(self):
            calls["stop"] += 1

        def remove(self):
            calls["remove"] += 1
            raise FakeAPIError()

    # Must not raise.
    stop_and_remove_container_safe(FakeContainer(), "DB")
    assert calls["stop"] == 1
    assert calls["remove"] == 1


def test_stop_and_remove_container_safe_other_api_error_is_swallowed():
    """Unexpected APIError is logged but not raised — teardown is best-effort."""

    class FakeAPIError(docker.errors.APIError):
        def __init__(self):
            super().__init__(
                "500 Internal Server Error",
                response=None,
                explanation="boom",
            )

        def __str__(self):
            return "500 Internal Server Error: boom"

    class FakeContainer:
        id = "zzz"
        image = "fake-image"

        def stop(self):
            pass

        def remove(self):
            raise FakeAPIError()

    # Must not raise — teardown must never abort the stream.
    stop_and_remove_container_safe(FakeContainer(), "Client")


def test_server_knows_config_detects_the_literal(tmp_path):
    """The probe is a byte scan of the artifact -- config names reach the binary
    as string literals, so this answers without starting a server."""
    knows = tmp_path / "redis-server"
    knows.write_bytes(
        b"\x7fELF padding" + CLUSTER_BUS_PORT_PROTECTED_MODE.encode() + b"\x00more"
    )
    predates = tmp_path / "old-redis-server"
    predates.write_bytes(b"\x7fELF padding cluster-enabled protected-mode\x00more")

    assert server_knows_config(str(knows), CLUSTER_BUS_PORT_PROTECTED_MODE) is True
    assert server_knows_config(str(predates), CLUSTER_BUS_PORT_PROTECTED_MODE) is False


def test_server_knows_config_missing_artifact_is_false(tmp_path):
    """An unreadable artifact must not fail the run, and must not add the
    waiver: absent-config behaviour is the safe default."""
    assert (
        server_knows_config(
            str(tmp_path / "does-not-exist"), CLUSTER_BUS_PORT_PROTECTED_MODE
        )
        is False
    )


def test_generate_cluster_redis_server_args_waiver_off_by_default():
    """Default must be byte-identical to the pre-change output, so commits that
    predate the config keep starting (they abort on unknown directives)."""
    without = generate_cluster_redis_server_args(
        "redis-server", 6379, "", None, "", None
    )
    explicit_off = generate_cluster_redis_server_args(
        "redis-server", 6379, "", None, "", None, False
    )
    assert without == explicit_off
    assert "--{}".format(CLUSTER_BUS_PORT_PROTECTED_MODE) not in without


def test_generate_cluster_redis_server_args_waiver_on():
    """With the waiver the node can start without tls-cluster, which is what
    every test-suite needs (none of them set tls-cluster)."""
    command = generate_cluster_redis_server_args(
        "redis-server", 6379, "", None, "", None, True
    )
    flag = "--{}".format(CLUSTER_BUS_PORT_PROTECTED_MODE)
    assert flag in command
    assert command[command.index(flag) + 1] == "no"
    # still a cluster node
    assert command[command.index("--cluster-enabled") + 1] == "yes"


def test_generate_cluster_redis_server_args_waiver_respects_explicit_config():
    """A test-suite that sets the config itself must not get a duplicate flag,
    and an explicit tls-cluster yes already satisfies the server's check."""
    flag = "--{}".format(CLUSTER_BUS_PORT_PROTECTED_MODE)

    explicit_config = generate_cluster_redis_server_args(
        "redis-server",
        6379,
        "",
        {CLUSTER_BUS_PORT_PROTECTED_MODE: "yes"},
        "",
        None,
        True,
    )
    assert explicit_config.count(flag) == 1
    assert explicit_config[explicit_config.index(flag) + 1] == "yes"

    with_tls = generate_cluster_redis_server_args(
        "redis-server", 6379, "", {"tls-cluster": "yes"}, "", None, True
    )
    assert flag not in with_tls


def test_bgsave_confirmation_rejects_missing_attribution_data():
    info = {"rdb_last_save_time": 200, "rdb_last_bgsave_status": "ok"}
    assert not confirm_bgsave_completed(100, info, "")
    info["aof_enabled"] = 0
    assert not confirm_bgsave_completed(100, info, None)
    assert confirm_bgsave_completed(100, info, "")


def test_persistence_injection_rejects_sentinels_without_partial_mutation():
    for duration, fork_usec in [(-1, 2), (1, -1), (1, "bad"), (float("nan"), 1)]:
        result = {"ALL STATS": {"Totals": {"existing": 1}}}
        assert not inject_persistence_metrics(
            result,
            {
                "rdb_last_bgsave_time_sec": duration,
                "latest_fork_usec": fork_usec,
            },
        )
        assert result == {"ALL STATS": {"Totals": {"existing": 1}}}


def test_prepare_bgsave_results_success_failure_and_filtering():
    from copy import deepcopy

    conn = Mock()
    conn.info.return_value = {
        "rdb_bgsave_in_progress": 0,
        "rdb_last_save_time": 200,
        "rdb_last_bgsave_status": "ok",
        "aof_enabled": 0,
        "rdb_last_bgsave_time_sec": 25,
        "latest_fork_usec": 100,
    }
    conn.config_get.return_value = {"save": ""}
    config = {
        "dbconfig": {"skip_throughput_floor": True},
        "exporter": {
            "redistimeseries": {
                "metrics": ['$."ALL STATS".Totals.RdbLastBgsaveTimeSec']
            }
        },
    }
    original = {"ALL STATS": {"Totals": {"Ops/sec": 10}}}
    result = deepcopy(original)
    assert prepare_bgsave_results(conn, result, config, 100)
    assert result == {"ALL STATS": {"Totals": {"RdbLastBgsaveTimeSec": 25}}}
    for flag in (False, "false", "no", "0"):
        config["dbconfig"]["skip_throughput_floor"] = flag
        result = deepcopy(original)
        assert prepare_bgsave_results(conn, result, config, 100)
        assert result["ALL STATS"]["Totals"]["Ops/sec"] == 10
    conn.info.return_value["rdb_last_bgsave_status"] = "err"
    result = deepcopy(original)
    assert not prepare_bgsave_results(conn, result, config, 100)
    assert result == original
    conn.info.return_value["rdb_last_bgsave_status"] = "ok"
    conn.config_get.return_value = {}
    assert not prepare_bgsave_results(conn, result, config, 100)
    conn.config_get.side_effect = redis.ConnectionError("unavailable")
    assert not prepare_bgsave_results(conn, result, config, 100)


def test_prepare_bgsave_results_empty_or_nonmatching_allowlist_rejected():
    conn = Mock()
    conn.info.return_value = {
        "rdb_bgsave_in_progress": 0,
        "rdb_last_save_time": 200,
        "rdb_last_bgsave_status": "ok",
        "aof_enabled": 0,
        "rdb_last_bgsave_time_sec": 25,
        "latest_fork_usec": 100,
    }
    conn.config_get.return_value = {"save": ""}
    for metrics in (
        [],
        ['$."ALL STATS".Totals.missing'],
        ['$."BEST RUN RESULTS".Totals."Ops/sec"'],
    ):
        config = {
            "dbconfig": {"skip_throughput_floor": True},
            "exporter": {"redistimeseries": {"metrics": metrics}},
        }
        assert not prepare_bgsave_results(conn, {}, config, 100)


def test_wait_for_bgsave_late_info_cannot_pass_deadline():
    from unittest.mock import patch

    conn = Mock()
    conn.info.return_value = {"rdb_bgsave_in_progress": 0}
    with patch(
        "redis_benchmarks_specification.__self_contained_coordinator__.docker.time.monotonic",
        side_effect=[0, 0, 2],
    ):
        assert wait_for_bgsave_completion(conn, 1) == (False, 2)


def _spin_single_node_cluster(tmp_path, artifact_bytes):
    """Run spin_docker_cluster_redis against a fake artifact; return the command
    handed to the container."""
    from unittest.mock import MagicMock, patch

    (tmp_path / "redis-server").write_bytes(artifact_bytes)
    node = MagicMock()
    node.execute_command.return_value = "cluster_state:ok"
    with patch(
        "redis_benchmarks_specification.__self_contained_coordinator__.docker.start_redis_container"
    ) as start, patch(
        "redis_benchmarks_specification.__self_contained_coordinator__.docker.redis.StrictRedis",
        return_value=node,
    ):
        spin_docker_cluster_redis(
            1,
            1,
            0,
            Mock(),
            {},
            [],
            6379,
            "redis:latest",
            str(tmp_path),
        )
    return start.call_args[0][0]


def test_spin_docker_cluster_redis_waives_only_when_the_build_knows_the_config(
    tmp_path,
):
    """End to end through the probe: the waiver reaches the container command
    line for a build that has the config, and is absent for one that predates it."""
    flag = "--{}".format(CLUSTER_BUS_PORT_PROTECTED_MODE)

    newer = tmp_path / "newer"
    newer.mkdir()
    cmd = _spin_single_node_cluster(
        newer, b"\x7fELF" + CLUSTER_BUS_PORT_PROTECTED_MODE.encode() + b"\x00"
    )
    assert flag in cmd

    older = tmp_path / "older"
    older.mkdir()
    cmd = _spin_single_node_cluster(older, b"\x7fELF cluster-enabled\x00")
    assert flag not in cmd
