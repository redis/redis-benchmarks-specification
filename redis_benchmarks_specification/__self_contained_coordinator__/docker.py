import logging
import math
import time

import docker
import redis

from redis_benchmarks_specification.__common__.env import parse_bool
from redis_benchmarks_specification.__common__.timeseries import jsonpath_field_chain

from redis_benchmarks_specification.__self_contained_coordinator__.cpuset import (
    generate_cpuset_cpus,
)


def inject_replication_sync_metrics(
    results_dict, replica_sync_times_seconds, sync_full_during_benchmark
):
    """Inject replication full-sync metrics into a memtier-style results_dict.

    Adds two metrics under results_dict["ALL STATS"]["Totals"]:
    - ReplicationFullSyncSecondsV2: max sync time across replicas (initial topology setup)
    - ReplicationFullSyncCountDuringBench: count of full syncs during benchmark window

    Returns True on success, False on failure. Safe to call with None or
    non-dict results_dict (returns False).
    """
    if not isinstance(results_dict, dict):
        return False
    try:
        if "ALL STATS" not in results_dict:
            results_dict["ALL STATS"] = {}
        if "Totals" not in results_dict["ALL STATS"]:
            results_dict["ALL STATS"]["Totals"] = {}
        if replica_sync_times_seconds:
            results_dict["ALL STATS"]["Totals"]["ReplicationFullSyncSecondsV2"] = max(
                replica_sync_times_seconds
            )
        results_dict["ALL STATS"]["Totals"]["ReplicationFullSyncCountDuringBench"] = (
            int(sync_full_during_benchmark)
        )
        return True
    except Exception as e:
        logging.warning("Failed to inject sync metrics: {}".format(e))
        return False


def declared_sync_keyspacelen(dbconfig, preload_already_done):
    """Key count the full-sync validation should enforce, or None.

    The count is only meaningful when the dataset was preloaded before the
    replica was started (preload_before_replica); otherwise the primary is
    empty at sync time and the declared dbconfig.check.keyspacelen (which
    describes the post-preload dataset) must not be enforced.
    """
    if not preload_already_done:
        return None
    return (dbconfig.get("check") or {}).get("keyspacelen")


def retry_primary_probe(probe, attempts=3):
    """Run a primary-side validation read, retrying transient timeouts.

    The probes are issued outside the timed REPLICAOF..link-up interval, so
    retrying cannot change a measured duration. A busy primary (e.g. INFO right
    after shipping a ~20 GB RDB) may exceed the 1 s socket bound once; the last
    error is re-raised so an unreadable primary still fails the sample.
    """
    for attempt in range(attempts):
        try:
            return probe()
        except (redis.TimeoutError, redis.BusyLoadingError):
            if attempt == attempts - 1:
                raise
            time.sleep(0.2)


def measure_replica_full_sync(
    replica_conn, primary_port, timeout=600, poll_interval=0.05
):
    """Time an explicit REPLICAOF through the first observed usable link.

    Startup/PING is outside the interval. The measurement includes the command,
    handshake, configured diskless delay, transfer and loading. Observation delay
    includes polling, INFO latency and any timeout/reconnect gaps; this is not
    an exact server event timestamp.
    A fresh, empty standalone replica prevents reuse of a previous replication ID.
    The caller must configure finite socket timeouts on this connection.
    """
    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("Replication timeout must be finite and positive")
    if not math.isfinite(poll_interval) or poll_interval <= 0:
        raise ValueError("Replication poll interval must be finite and positive")
    if (
        replica_conn.info("replication").get("role") != "master"
        or replica_conn.dbsize() != 0
    ):
        raise ValueError(
            "Initial full-sync timing requires a fresh empty standalone replica"
        )
    start = time.monotonic()
    replica_conn.execute_command("REPLICAOF", "localhost", primary_port)
    while True:
        if time.monotonic() - start >= timeout:
            raise TimeoutError("Initial replica full sync exceeded its deadline")
        try:
            info = replica_conn.info("replication")
        except (redis.TimeoutError, redis.BusyLoadingError):
            # Loading a large RDB can temporarily delay or reject INFO. Keep the
            # original deadline; a late response must not create a valid sample.
            info = {}
        elapsed = time.monotonic() - start
        if elapsed >= timeout:
            raise TimeoutError("Initial replica full sync exceeded its deadline")
        if (
            info.get("role") == "slave"
            and info.get("master_link_status") == "up"
            and info.get("master_sync_in_progress") == 0
        ):
            return elapsed
        time.sleep(min(poll_interval, timeout - elapsed))


def wait_for_bgsave_completion(
    redis_conn, bgsave_timeout_seconds=300, max_consecutive_errors=10
):
    """Poll INFO persistence until rdb_bgsave_in_progress clears, or timeout.

    BGSAVE forks and replies immediately -- the client-observed latency is
    just fork time, not save time. Use this after issuing BGSAVE (or after a
    client run that issued it) to block until the background save Redis is
    actually running has finished, so rdb_last_bgsave_time_sec/
    latest_fork_usec reflect the save just triggered rather than a stale
    prior one (or a still-in-flight one).

    NOTE: rdb_bgsave_in_progress==0 on its own does not prove a BGSAVE ran
    during this call -- it also reads 0 before any save has ever started.
    Callers that need to confirm a save actually happened in the measured
    window should additionally compare rdb_last_save_time (or
    rdb_last_bgsave_status) from before/after, the same way the
    replication-sync path diffs sync_full.

    Returns:
        tuple: (completed: bool, elapsed_seconds: float)
    """
    if not math.isfinite(bgsave_timeout_seconds) or bgsave_timeout_seconds <= 0:
        raise ValueError("BGSAVE timeout must be finite and positive")
    start = time.monotonic()
    poll_interval = 0.2  # 200ms -- BGSAVE durations of interest are seconds+
    consecutive_errors = 0
    while True:
        elapsed = time.monotonic() - start
        if elapsed >= bgsave_timeout_seconds:
            return False, elapsed
        try:
            persistence_info = redis_conn.info("persistence")
            elapsed = time.monotonic() - start
            if elapsed >= bgsave_timeout_seconds:
                return False, elapsed
            consecutive_errors = 0
            # Deliberately NOT persistence_info.get("rdb_bgsave_in_progress", 0)
            # -- the same .get()-defaulting shape inject_persistence_metrics()
            # was fixed to avoid, for the same non-Redis-INFO-shape reason.
            # A missing key here means "unknown", not "finished": keep
            # polling (safe direction, since the timeout still bounds it)
            # rather than falsely declaring completion on the very first
            # poll against a server whose INFO doesn't have this field.
            if (
                "rdb_bgsave_in_progress" in persistence_info
                and int(persistence_info["rdb_bgsave_in_progress"]) == 0
            ):
                return True, elapsed
        except Exception as e:
            consecutive_errors += 1
            logging.warning(
                "Error polling INFO persistence while waiting for BGSAVE "
                "({}/{} consecutive): {}".format(
                    consecutive_errors, max_consecutive_errors, e
                )
            )
            if consecutive_errors >= max_consecutive_errors:
                logging.warning(
                    "Giving up on BGSAVE wait after {} consecutive INFO errors "
                    "(connection likely dead)".format(consecutive_errors)
                )
                return False, elapsed
        time.sleep(
            min(
                poll_interval,
                max(0, bgsave_timeout_seconds - (time.monotonic() - start)),
            )
        )


def confirm_bgsave_completed(
    rdb_last_save_time_before, info_after, save_points_config=None
):
    """Return True only if INFO shows a BGSAVE genuinely completed
    successfully since the pre-run snapshot, under conditions where the
    exported metrics can actually be attributed to that BGSAVE.

    wait_for_bgsave_completion() returning True (rdb_bgsave_in_progress==0)
    does not on its own prove a save ran in the measured window -- that
    field also reads 0 before any save has ever started, e.g. a fresh
    container with save "" and no BGSAVE issued yet. Without this check, a
    missing/failed client run would still export Redis's own "no save yet"
    sentinel (rdb_last_bgsave_time_sec==-1) as if it were a real datapoint.

    Requires rdb_last_save_time to have strictly advanced past the pre-run
    snapshot AND rdb_last_bgsave_status to be "ok" (not e.g. an OOM'd or
    signal-killed child, which leaves rdb_bgsave_in_progress==0 too).

    Also requires the two remaining conditions inject_persistence_metrics()'s
    own docstring names as the reason latest_fork_usec is unambiguous ("no
    AOF, no replicas" -- the caller is responsible for the replica half via
    wait_for_bgsave_topology_unsafe(), checked before this ever runs):

    - aof_enabled must be explicitly present and zero. AOF rewrites call redisFork() same as
      BGSAVE, so an AOF rewrite landing in the measured window could be the
      fork latest_fork_usec actually reflects, misattributed as "the BGSAVE
      fork". (AOF rewrites do NOT touch rdb_last_save_time -- only
      RDB-writing events do -- so this confound is specific to
      RdbLastForkUsec's correctness, not this function's other check.)
    - save_points_config must be a fetched empty/whitespace-only string
      (Redis's own "save points disabled" representation). A non-empty
      config means periodic autosave is active and could have written the
      RDB (and therefore satisfied the rdb_last_save_time check above) on
      its own schedule, independent of the client's explicit BGSAVE --
      exactly the same "some other trigger, not the client's BGSAVE"
      confound the replica check exists to rule out.

    The completion timestamp has whole-second resolution. Saves completing in
    the same second as the pre-run value fail closed; use multi-second datasets.
    The caller must use bounded socket reads for all persistence probes.

    Args:
        rdb_last_save_time_before: rdb_last_save_time captured before the
            client run, or None if the snapshot itself failed.
        info_after: dict from a post-run info() call (any section that
            includes rdb_last_save_time, rdb_last_bgsave_status, and
            aof_enabled -- an unscoped info() call has all three), or None
            if that call failed.
        save_points_config: the server's live `save` config value (e.g.
            from CONFIG GET save), or an empty string if disabled; missing data fails confirmation.
            Not part of INFO output, so callers must fetch it separately
            (e.g. alongside info_after, since save points aren't expected
            to change mid-run for a wait_for_bgsave spec).
    """
    if rdb_last_save_time_before is None or info_after is None:
        return False
    rdb_last_save_time_after = info_after.get("rdb_last_save_time")
    if rdb_last_save_time_after is None:
        return False
    if info_after.get("aof_enabled") != 0:
        return False
    if not isinstance(save_points_config, str) or save_points_config.strip():
        return False
    return (
        rdb_last_save_time_after > rdb_last_save_time_before
        and info_after.get("rdb_last_bgsave_status") == "ok"
    )


def wait_for_bgsave_topology_unsafe(setup_type, replica_count, topology_unmapped):
    """Return True if a topology is unsafe for dbconfig.wait_for_bgsave.

    confirm_bgsave_completed() and inject_persistence_metrics() only ever
    read primary_conns[0], and inject_persistence_metrics()'s own docstring
    calls out "no AOF, no replicas" as the reason latest_fork_usec is
    unambiguous. Three cases make that assumption unsafe:

    - Multi-primary (setup_type != "oss-standalone", e.g. oss-cluster):
      would confirm and export just node 0's save under the whole test's
      name while every other primary's save stays unmeasured.
    - Has replicas (replica_count > 0): a replica full sync forks and
      overwrites latest_fork_usec, or (on a --save-configured variant) a
      periodic autosave can satisfy confirm_bgsave_completed() on its own
      -- neither is the BGSAVE the spec issued.
    - Unmapped (topology_unmapped=True, i.e. the topology name isn't in
      topologies_map at all): nothing is actually known about its
      primaries/replicas, so it can't be assumed safe just because the
      caller's setup_type/replica_count defaults happen to look benign.

    Positive framing (checking for known-unsafe conditions rather than a
    known-safe allowlist of exactly "oss-standalone") so a future topology
    type this function hasn't been taught about still fails safe -- which
    is also why topology_unmapped is a separate, explicit argument rather
    than folded into setup_type: the caller's own setup_type/replica_count
    defaults (("oss-standalone", 0), matching what the actual
    oss-standalone topology reports) would otherwise be indistinguishable
    from a real oss-standalone topology and pass this check regardless.
    """
    return topology_unmapped or setup_type != "oss-standalone" or replica_count > 0


def keyspacelen_mismatch(expected_keyspacelen, actual_keyspacelen):
    """Return True if a declared dbconfig.check.keyspacelen doesn't match
    an observed DBSIZE.

    For most specs an under-loaded preload shows up as anomalous
    throughput. It wouldn't for a wait_for_bgsave spec: a reduced dataset may save faster, so a truncated preload
    would just look like a smaller, "improved" BGSAVE, with
    confirm_bgsave_completed()/inject_persistence_metrics() both still
    succeeding. This closes that gap.

    expected_keyspacelen=None (nothing declared) is never a mismatch.
    actual_keyspacelen=None (DBSIZE couldn't be read) IS a mismatch
    whenever a count was expected -- "unknown" doesn't pass as
    "verified", the same principle wait_for_bgsave_completion() and
    confirm_bgsave_completed() apply to their own missing-INFO-key cases.
    """
    if expected_keyspacelen is None:
        return False
    return actual_keyspacelen != expected_keyspacelen


def inject_persistence_metrics(results_dict, server_info):
    """Inject the most recent BGSAVE's duration/fork-time into a results_dict.

    Adds under results_dict["ALL STATS"]["Totals"]:
    - RdbLastBgsaveTimeSec: rdb_last_bgsave_time_sec (INFO persistence section)
    - RdbLastForkUsec: latest_fork_usec (INFO *stats* section, not persistence
      -- confirmed against src/server.c, where it's emitted alongside
      keyspace_hits/expired_keys, not the rdb_*/aof_* fields). NOTE:
      latest_fork_usec is "the last fork of any kind" (redisFork() updates
      it for AOF rewrites, diskless replica syncs, and module forks too),
      not specifically the last BGSAVE's fork -- only accurate as "the
      BGSAVE fork" when the caller has otherwise ensured nothing else could
      have forked in the measured window (e.g. this spec's oss-standalone
      + save "" + no AOF + no replicas).

    Args:
        results_dict: dict to inject into (created/extended in place).
        server_info: a dict from a prior info() call (no section argument,
            so both the persistence and stats sections are present) --
            takes the caller's already-fetched dict rather than issuing its
            own info() round-trip, so confirm_bgsave_completed() (if used)
            and this injection read the exact same snapshot rather than two
            separate ones a moment apart.

    Callers should call wait_for_bgsave_completion() (and ideally
    confirm_bgsave_completed()) first, otherwise these fields may reflect a
    stale prior BGSAVE or one still in progress.

    Returns True on success, False on failure. Safe to call with None or
    non-dict results_dict/server_info (returns False). Also returns False
    (injecting nothing) if either source key is absent from server_info --
    deliberately NOT defaulting to -1 for a missing key, since that's
    Redis's own "no save yet" sentinel and confirm_bgsave_completed() does
    not check these two specific fields, only rdb_last_save_time/
    rdb_last_bgsave_status. A non-Redis-semantics server (this coordinator
    also launches other server types with different INFO shapes) or a
    future Redis INFO shape that dropped either field would otherwise
    inject -1 as if it were a real datapoint.
    """
    if not isinstance(results_dict, dict) or not isinstance(server_info, dict):
        return False
    if (
        "rdb_last_bgsave_time_sec" not in server_info
        or "latest_fork_usec" not in server_info
    ):
        logging.warning(
            "Failed to inject persistence metrics: server_info is missing "
            "rdb_last_bgsave_time_sec and/or latest_fork_usec"
        )
        return False
    try:
        duration = int(server_info["rdb_last_bgsave_time_sec"])
        fork_usec = int(server_info["latest_fork_usec"])
        if duration < 0 or fork_usec < 0:
            return False
        if "ALL STATS" not in results_dict:
            results_dict["ALL STATS"] = {}
        if "Totals" not in results_dict["ALL STATS"]:
            results_dict["ALL STATS"]["Totals"] = {}
        results_dict["ALL STATS"]["Totals"]["RdbLastBgsaveTimeSec"] = duration
        results_dict["ALL STATS"]["Totals"]["RdbLastForkUsec"] = fork_usec
        return True
    except Exception as e:
        logging.warning("Failed to inject persistence metrics: {}".format(e))
        return False


def prepare_bgsave_results(
    redis_conn, results_dict, benchmark_config, save_time_before
):
    """Return whether this save has trustworthy, explicitly selected metrics.

    The caller exports only on True and always tears down the run's containers.
    Probe connections must have finite socket timeouts.
    """
    config = benchmark_config.get("dbconfig", {})
    completed, _ = wait_for_bgsave_completion(
        redis_conn, config.get("bgsave_timeout_seconds", 300)
    )
    if not completed:
        return False
    try:
        info = redis_conn.info()
        save_points = redis_conn.config_get("save").get("save")
        if not confirm_bgsave_completed(save_time_before, info, save_points):
            return False
        if not inject_persistence_metrics(results_dict, info):
            return False
        if parse_bool(config.get("skip_throughput_floor", False), default=False):
            declared = (
                benchmark_config.get("exporter", {})
                .get("redistimeseries", {})
                .get("metrics", [])
            )
            allowed = set()
            for path in declared:
                chain = jsonpath_field_chain(path)
                if chain and len(chain) > 2 and chain[:2] == ["ALL STATS", "Totals"]:
                    allowed.add(chain[2])
            totals = results_dict["ALL STATS"]["Totals"]
            filtered = {key: value for key, value in totals.items() if key in allowed}
            if not filtered:
                return False
            # A repeated memtier client may produce additional default throughput
            # sections. This opt-in supports the single-save result shape only.
            if any(
                key in results_dict
                for key in (
                    "BEST RUN RESULTS",
                    "WORST RUN RESULTS",
                    "AGGREGATED AVERAGE RESULTS",
                )
            ):
                return False
            results_dict["ALL STATS"]["Totals"] = filtered
        return True
    except (redis.RedisError, KeyError, TypeError, ValueError):
        return False


def generate_standalone_dragonfly_server_args(
    binary,
    port,
    dbdir,
    configuration_parameters=None,
    redis_arguments="",
    password=None,
):
    """Build a launch command for a Dragonfly server (gflags-based CLI).

    Dragonfly parses its flags with Abseil/gflags and ABORTS on any unknown flag, so we
    cannot pass the redis-style args (``--protected-mode``, ``--logfile``, ``--save``,
    ``--maxmemory-policy``, ``--io-threads`` ...). We emit only valid Dragonfly gflags and
    translate / drop the redis ``configuration-parameters`` accordingly. Snapshotting to a
    file is disabled (``--dbfilename=``) and the server is pinned to a single proactor
    thread by default so a standalone run is comparable to single-threaded redis-server
    (a topology may override via a ``--proactor_threads=N`` token in ``redis_arguments``).
    """
    # Allow a topology to override the proactor-thread count; default to 1 (apples-to-apples
    # vs single-threaded redis-server). Accept both the gflags "=" form (--proactor_threads=N)
    # and the space form (--proactor_threads N); warn loudly if a proactor override is present
    # but un-parseable so a benchmark never silently runs on the wrong thread count.
    proactor_threads = "1"
    if redis_arguments != "":
        toks = redis_arguments.split(" ")
        parsed = False
        for i, tok in enumerate(toks):
            if tok.startswith("--proactor_threads="):
                proactor_threads = tok.split("=", 1)[1]
                parsed = True
            elif tok == "--proactor_threads" and i + 1 < len(toks):
                proactor_threads = toks[i + 1]
                parsed = True
        if "proactor_threads" in redis_arguments and not parsed:
            logging.warning(
                "redis_arguments contains 'proactor_threads' but no value was parsed; "
                "defaulting Dragonfly to --proactor_threads=1. redis_arguments=%r",
                redis_arguments,
            )
    command = [
        binary,
        "--port",
        "{}".format(port),
        "--logtostderr",  # replaces redis --logfile
        "--proactor_threads={}".format(proactor_threads),
        "--dbfilename=",  # no snapshot file (the Dragonfly analogue of redis save "")
        "--version_check=false",  # disable the once-a-day phone-home (jitter / egress dep)
        "--default_lua_flags=allow-undeclared-keys",  # tolerate EVAL-based init_commands
    ]
    if password is not None and password != "":
        command.extend(["--requirepass", password])
        logging.info("Dragonfly server will be started with password authentication")
    if dbdir != "":
        command.extend(["--dir", dbdir])
    # Translate the handful of redis config params that have a Dragonfly equivalent; all
    # other redis-only params are silently dropped so Dragonfly does not abort on startup.
    dragonfly_param_map = {"maxmemory": "maxmemory"}
    if configuration_parameters is not None:
        for parameter, parameter_value in configuration_parameters.items():
            if parameter in dragonfly_param_map:
                command.append(
                    "--{}={}".format(dragonfly_param_map[parameter], parameter_value)
                )
            else:
                logging.info(
                    "Dropping redis-only config parameter '{}' for Dragonfly launch".format(
                        parameter
                    )
                )
    return command


def generate_standalone_redis_server_args(
    binary,
    port,
    dbdir,
    configuration_parameters=None,
    redis_arguments="",
    password=None,
    server_name="redis",
):
    # Dragonfly speaks RESP/port-6379 but uses a gflags CLI that aborts on redis-style
    # flags — dispatch to a server-specific arg generator. Default path (redis/valkey,
    # which share redis-server semantics) is unchanged.
    if server_name == "dragonfly":
        return generate_standalone_dragonfly_server_args(
            binary,
            port,
            dbdir,
            configuration_parameters,
            redis_arguments,
            password,
        )
    added_params = ["port", "protected-mode", "dir", "requirepass", "logfile"]
    # start redis-server
    command = [
        binary,
        "--protected-mode",
        "no",
        "--port",
        "{}".format(port),
    ]

    # Add password authentication if provided
    if password is not None and password != "":
        command.extend(["--requirepass", password])
        logging.info("Redis server will be started with password authentication")
    if dbdir != "":
        command.extend(["--dir", dbdir])
        command.extend(["--logfile", f"{dbdir}redis.log"])
    if configuration_parameters is not None:
        for parameter, parameter_value in configuration_parameters.items():
            if parameter not in added_params:
                # YAML loads unquoted numbers (maxmemory: 268435456) as int;
                # the argv is later " ".join-ed, so pass every value as text.
                command.extend(
                    [
                        "--{}".format(parameter),
                        str(parameter_value),
                    ]
                )
    if redis_arguments != "":
        redis_arguments_arr = redis_arguments.split(" ")
        logging.info(f"adding redis arguments {redis_arguments_arr}")
        command.extend(redis_arguments_arr)
    return command


def teardown_containers(redis_containers, container_type):
    for container in redis_containers:
        try:
            container.stop()
        except docker.errors.NotFound:
            logging.info(
                "When trying to stop {} container with id {} and image {} it was already stopped".format(
                    container_type, container.id, container.image
                )
            )
            pass


def spin_docker_standalone_redis(
    ceil_db_cpu_limit,
    current_cpu_pos,
    docker_client,
    redis_configuration_parameters,
    redis_containers,
    redis_proc_start_port,
    run_image,
    temporary_dir,
    password=None,
):
    mnt_point = "/mnt/redis/"
    command = generate_standalone_redis_server_args(
        "{}redis-server".format(mnt_point),
        redis_proc_start_port,
        mnt_point,
        redis_configuration_parameters,
        "",
        password,
    )
    command_str = " ".join(command)
    db_cpuset_cpus, current_cpu_pos = generate_cpuset_cpus(
        ceil_db_cpu_limit, current_cpu_pos
    )
    logging.info(
        "Running redis-server on docker image {} (cpuset={}) with the following args: {}".format(
            run_image, db_cpuset_cpus, command_str
        )
    )
    container = docker_client.containers.run(
        image=run_image,
        volumes={
            temporary_dir: {"bind": mnt_point, "mode": "rw"},
        },
        auto_remove=True,
        privileged=True,
        working_dir=mnt_point,
        command=command_str,
        network_mode="host",
        detach=True,
        cpuset_cpus=db_cpuset_cpus,
        pid_mode="host",
    )
    redis_containers.append(container)
    return current_cpu_pos


# Upstream redis added the `cluster-bus-port-protected-mode` boolean config
# (default 1). When cluster mode is on and `tls-cluster` is off, the server now
# refuses to start:
#
#     *** FATAL CONFIG FILE ERROR ***
#     cluster-bus-port-protected-mode is enabled but tls-cluster is disabled [...]
#
# No test-suite sets `tls-cluster`, so every cluster node we launch trips it and
# the only symptom is a bare ConnectionError from r.ping(): the fatal goes to
# stderr, the `--logfile` we pass stays 0 bytes, and start_redis_container()
# runs with auto_remove=True so the container is gone before anyone can look.
#
# The waiver (`--cluster-bus-port-protected-mode no`) cannot be passed
# unconditionally, because we benchmark commits on BOTH sides of that change:
# a build predating the config treats the unknown directive as a module config
# and aborts with "Unresolved Configuration(s) Detected [...] aborting". So
# resolve it per artifact instead of per branch.
CLUSTER_BUS_PORT_PROTECTED_MODE = "cluster-bus-port-protected-mode"


def server_knows_config(binary_path, config_name):
    """True if `binary_path` has `config_name` in its config table.

    Config names reach the binary as string literals via createBoolConfig() and
    friends, so a byte scan of the artifact answers this without starting a
    server -- no throwaway container, no port to allocate, no startup race. We
    are handed the host-side path, before the binary is bind-mounted into the
    run image.

    Unreadable artifact => False, i.e. omit the waiver and keep the behaviour
    we have today on builds that predate the config.
    """
    try:
        with open(binary_path, "rb") as f:
            return config_name.encode() in f.read()
    except OSError as e:
        logging.warning(
            "Could not probe {} for config {!r} ({}); assuming the config is "
            "absent.".format(binary_path, config_name, e)
        )
        return False


def generate_cluster_redis_server_args(
    binary,
    port,
    dbdir,
    configuration_parameters=None,
    redis_arguments="",
    password=None,
    waive_cluster_bus_port_protection=False,
):
    """Generate redis-server args with cluster mode enabled.

    `waive_cluster_bus_port_protection` should be the result of
    server_knows_config(<host-side binary>, CLUSTER_BUS_PORT_PROTECTED_MODE).
    Kept as a parameter rather than probed here so this stays a pure function of
    its arguments, and so the probe runs once per run instead of once per node.
    """
    command = generate_standalone_redis_server_args(
        binary, port, dbdir, configuration_parameters, redis_arguments, password
    )
    command.extend(
        [
            "--cluster-enabled",
            "yes",
            "--cluster-config-file",
            "nodes-{}.conf".format(port),
            "--cluster-node-timeout",
            "5000",
        ]
    )
    # Never override what a test-suite asked for: an explicit
    # cluster-bus-port-protected-mode would be duplicated, and an explicit
    # `tls-cluster yes` already satisfies the server's check.
    explicit = configuration_parameters or {}
    already_set = CLUSTER_BUS_PORT_PROTECTED_MODE in explicit or str(
        explicit.get("tls-cluster", "")
    ).lower() in ("yes", "1", "true")
    if waive_cluster_bus_port_protection and not already_set:
        command.extend(["--{}".format(CLUSTER_BUS_PORT_PROTECTED_MODE), "no"])
    return command


def start_redis_container(
    command_str,
    db_cpuset_cpus,
    docker_client,
    mnt_point,
    redis_containers,
    run_image,
    temporary_dir,
    auto_remove=False,
):
    """Start a Redis container with the given configuration.

    Used for standalone, cluster, and replica container startup.
    """
    logging.info(
        "Running redis-server on docker image {} (cpuset={}) with the following args: {}".format(
            run_image, db_cpuset_cpus, command_str
        )
    )
    volumes = {}
    if mnt_point != "":
        volumes = {temporary_dir: {"bind": mnt_point, "mode": "rw"}}
        logging.info(f"setting volume as follow: {volumes}. working_dir={mnt_point}")
    container = docker_client.containers.run(
        image=run_image,
        volumes=volumes,
        auto_remove=auto_remove,
        privileged=True,
        working_dir=mnt_point,
        command=command_str,
        network_mode="host",
        detach=True,
        cpuset_cpus=db_cpuset_cpus,
        pid_mode="host",
    )
    time.sleep(5)
    redis_containers.append(container)
    return container


def spin_docker_cluster_redis(
    primary_count,
    ceil_db_cpu_limit,
    current_cpu_pos,
    docker_client,
    redis_configuration_parameters,
    redis_containers,
    redis_proc_start_port,
    run_image,
    temporary_dir,
    mnt_point="/mnt/redis/",
    redis_arguments="",
    password=None,
    server_name="redis",
):
    """Start N Redis instances in cluster mode and form a cluster.

    Returns:
        tuple: (cluster_conns, current_cpu_pos)
    """
    # gflags-based servers (e.g. dragonfly) are standalone-only for now. The cluster path
    # emits redis-style flags (--cluster-enabled ...) such a server aborts on, and uses a
    # bare PING. Fail loudly rather than silently mis-launch / hang.
    if server_name == "dragonfly":
        raise NotImplementedError(
            "server_name='{}' is only supported for standalone topologies; "
            "cluster mode is not yet implemented for gflags-based servers.".format(
                server_name
            )
        )
    executable = "{}{}-server".format(mnt_point, server_name)
    # mnt_point is the in-container path; the artifact itself lives in
    # temporary_dir on the host, which is what we can actually read here.
    waive_cluster_bus_port_protection = server_knows_config(
        "{}/{}-server".format(temporary_dir.rstrip("/"), server_name),
        CLUSTER_BUS_PORT_PROTECTED_MODE,
    )
    if waive_cluster_bus_port_protection:
        logging.info(
            "This build knows {}; passing the waiver so cluster nodes can start "
            "without tls-cluster.".format(CLUSTER_BUS_PORT_PROTECTED_MODE)
        )
    per_node_cpu = max(1, ceil_db_cpu_limit // primary_count)
    cluster_conns = []

    # Start each cluster node
    for i in range(primary_count):
        node_port = redis_proc_start_port + i
        node_redis_arguments = redis_arguments
        # Per-node filenames to avoid conflicts
        if i > 0:
            node_redis_arguments = (
                (
                    "{} --dbfilename cluster-node-{}-dump.rdb"
                    " --appendfilename cluster-node-{}-appendonly.aof"
                    " --logfile cluster-node-{}-redis.log"
                )
                .format(redis_arguments, node_port, node_port, node_port)
                .strip()
            )
        command = generate_cluster_redis_server_args(
            executable,
            node_port,
            mnt_point if mnt_point else "",
            redis_configuration_parameters,
            node_redis_arguments,
            password,
            waive_cluster_bus_port_protection,
        )
        command_str = " ".join(command)
        db_cpuset_cpus, current_cpu_pos = generate_cpuset_cpus(
            per_node_cpu, current_cpu_pos
        )
        logging.info(
            "Starting cluster node {}/{} on port {} (cpuset={})".format(
                i + 1, primary_count, node_port, db_cpuset_cpus
            )
        )
        start_redis_container(
            command_str,
            db_cpuset_cpus,
            docker_client,
            mnt_point,
            redis_containers,
            run_image,
            temporary_dir,
            auto_remove=True,
        )
        r = redis.StrictRedis(port=node_port, password=password)
        r.ping()
        cluster_conns.append(r)

    # CLUSTER MEET: make all nodes aware of each other via node 0
    first = cluster_conns[0]
    for i in range(1, primary_count):
        node_port = redis_proc_start_port + i
        first.execute_command("CLUSTER", "MEET", "127.0.0.1", str(node_port))
        logging.info("CLUSTER MEET 127.0.0.1 {}".format(node_port))

    # Distribute 16384 slots evenly across primaries
    slots_per_node = 16384 // primary_count
    for i, conn in enumerate(cluster_conns):
        start_slot = i * slots_per_node
        end_slot = ((i + 1) * slots_per_node - 1) if i < primary_count - 1 else 16383
        # Batch ADDSLOTS in groups of 500 to avoid arg-length limits
        batch_size = 500
        slot = start_slot
        while slot <= end_slot:
            batch_end = min(slot + batch_size - 1, end_slot)
            slot_args = [str(s) for s in range(slot, batch_end + 1)]
            conn.execute_command("CLUSTER", "ADDSLOTS", *slot_args)
            slot = batch_end + 1
        logging.info(
            "Assigned slots [{}-{}] to node {} (port {})".format(
                start_slot, end_slot, i, redis_proc_start_port + i
            )
        )

    _wait_for_cluster_ready(cluster_conns)
    return cluster_conns, current_cpu_pos


def _wait_for_cluster_ready(cluster_conns):
    # Slot gossip can reach the first primary before its peers are ready.
    timeout = 60
    poll_interval = 0.5
    start = time.monotonic()
    while True:
        elapsed = time.monotonic() - start
        if elapsed >= timeout:
            raise RuntimeError(
                "Cluster did not reach 'ok' state within {}s".format(timeout)
            )
        for conn in cluster_conns:
            cluster_info = conn.execute_command("CLUSTER", "INFO")
            if isinstance(cluster_info, bytes):
                cluster_info = cluster_info.decode()
            if "cluster_state:ok" not in cluster_info.splitlines():
                break
        else:
            logging.info(
                "Cluster is ready (cluster_state:ok) after {:.1f}s".format(elapsed)
            )
            return
        time.sleep(poll_interval)


def spin_up_redis_replicas(
    replica_count,
    primary_port,
    current_cpu_pos,
    docker_client,
    redis_containers,
    run_image,
    temporary_dir,
    mnt_point,
    replica_cpu_limit,
    redis_configuration_parameters,
    redis_arguments,
    password,
    replication_sync_timeout=600,
    server_name="redis",
    expected_keyspacelen=None,
):
    """Start replica Redis containers and configure replication to the primary.

    Returns:
        tuple: (replica_conns, current_cpu_pos, sync_times_seconds)

    sync_times_seconds is a list of float seconds, one per replica, measuring
    elapsed time from explicit REPLICAOF to the first observed usable link.
    Replicas synchronize serially; this is not a concurrent fan-out measurement.
    Failures raise and must never be exported as durations.

    The primary's sync_full counter is primary-wide, not per-replica. It is
    sampled immediately before and after each replica's timed sync, so the
    window only ever contains that replica's sync; any other full sync in the
    window (an earlier replica re-syncing, a failed PSYNC retry, another
    client) makes the delta differ from 1 and fails the sample. That is
    deliberately conservative: with more than one replica a spurious extra
    full sync fails the run rather than being attributed to one replica.
    """
    # gflags-based servers (e.g. dragonfly) are standalone-only for now; replica topologies
    # pass redis-style --replicaof/--masterauth flags such a server aborts on. Fail loudly.
    if server_name == "dragonfly":
        raise NotImplementedError(
            "server_name='{}' is only supported for standalone topologies; "
            "replica mode is not yet implemented for gflags-based servers.".format(
                server_name
            )
        )
    replica_conns = []
    sync_times_seconds = []
    for i in range(1, replica_count + 1):
        replica_port = primary_port + i
        # Defer replication until the process is ready, so container startup
        # cannot hide the beginning (or all) of a short full sync.
        # Keep the replicaof argv marker used by process-role classifiers while
        # disabling replication until the timed REPLICAOF command below.
        replica_redis_arguments = "{} --replicaof no one".format(
            redis_arguments
        ).strip()
        if password is not None and password != "":
            replica_redis_arguments += " --masterauth {}".format(password)
        replica_redis_arguments += (
            " --dbfilename replica-port-{}-dump.rdb"
            " --appendfilename replica-port-{}-appendonly.aof"
            " --logfile replica-port-{}-redis.log"
        ).format(replica_port, replica_port, replica_port)
        command = generate_standalone_redis_server_args(
            "{}{}-server".format(mnt_point, server_name),
            replica_port,
            mnt_point,
            redis_configuration_parameters,
            replica_redis_arguments,
            password,
        )
        command_str = " ".join(command)
        db_cpuset_cpus, current_cpu_pos = generate_cpuset_cpus(
            replica_cpu_limit, current_cpu_pos
        )
        logging.info(
            "Starting replica {}/{} on port {} (cpuset={})".format(
                i, replica_count, replica_port, db_cpuset_cpus
            )
        )
        start_redis_container(
            command_str,
            db_cpuset_cpus,
            docker_client,
            mnt_point,
            redis_containers,
            run_image,
            temporary_dir,
            auto_remove=True,
        )
        replica_r = redis.StrictRedis(port=replica_port, password=password)
        timing_conn = redis.StrictRedis(
            port=replica_port,
            password=password,
            socket_timeout=1,
            socket_connect_timeout=1,
        )
        primary_timing_conn = redis.StrictRedis(
            port=primary_port,
            password=password,
            socket_timeout=1,
            socket_connect_timeout=1,
        )
        try:
            timing_conn.ping()
            if expected_keyspacelen is not None and keyspacelen_mismatch(
                expected_keyspacelen,
                retry_primary_probe(primary_timing_conn.dbsize),
            ):
                raise ValueError(
                    "Primary key count does not match the declared full-sync dataset"
                )
            full_syncs_before = retry_primary_probe(
                lambda: primary_timing_conn.info("stats")["sync_full"]
            )
            sync_seconds = measure_replica_full_sync(
                timing_conn, primary_port, replication_sync_timeout
            )
            full_syncs_after = retry_primary_probe(
                lambda: primary_timing_conn.info("stats")["sync_full"]
            )
            if full_syncs_after - full_syncs_before != 1:
                raise ValueError(
                    "Initial-sync sample did not contain exactly one full sync"
                )
            if expected_keyspacelen is not None and keyspacelen_mismatch(
                expected_keyspacelen, timing_conn.dbsize()
            ):
                raise ValueError(
                    "Replica key count does not match the declared full-sync dataset"
                )
        finally:
            timing_conn.close()
            primary_timing_conn.close()
        logging.info("Replica %s initial full sync completed in %.3fs", i, sync_seconds)
        sync_times_seconds.append(sync_seconds)
        replica_conns.append(replica_r)
    return replica_conns, current_cpu_pos, sync_times_seconds
