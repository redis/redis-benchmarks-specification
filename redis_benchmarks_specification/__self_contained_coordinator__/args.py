import argparse
import math
import os
from redis_benchmarks_specification.__common__.log_rotation import (
    add_log_rotation_args,
)
from redis_benchmarks_specification.__common__.env import (
    MACHINE_CPU_COUNT,
    SPECS_PATH_SETUPS,
    SPECS_PATH_TEST_SUITES,
    DATASINK_RTS_HOST,
    DATASINK_RTS_PORT,
    DATASINK_RTS_AUTH,
    DATASINK_RTS_USER,
    DATASINK_RTS_PUSH,
    MACHINE_NAME,
    GH_REDIS_SERVER_HOST,
    GH_REDIS_SERVER_PORT,
    GH_REDIS_SERVER_AUTH,
    GH_REDIS_SERVER_USER,
    PROFILERS_ENABLED,
    PROFILERS,
    PROFILERS_DEFAULT,
    ALLOWED_PROFILERS,
)
from redis_benchmarks_specification.__common__.datadir import add_datadir_arguments
from redis_benchmarks_specification.__common__.startup_backlog import (
    DEFAULT_MAX_STARTUP_BACKLOG_AGE_SECONDS,
)
from redis_benchmarks_specification.__self_contained_coordinator__.idle_shutdown import (
    DEFAULT_IDLE_SHUTDOWN_MINUTES,
)

PERFORMANCE_GH_TOKEN = os.getenv("PERFORMANCE_GH_TOKEN", None)


def _positive_minutes(value):
    minutes = float(value)
    if not math.isfinite(minutes) or minutes <= 0:
        raise argparse.ArgumentTypeError("must be finite and greater than 0")
    return minutes


def create_self_contained_coordinator_args(project_name):
    parser = argparse.ArgumentParser(
        description=project_name,
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--version",
        action="version",
        version=project_name,
        help="Show version information and exit",
    )
    parser.add_argument("--event_stream_host", type=str, default=GH_REDIS_SERVER_HOST)
    parser.add_argument("--event_stream_port", type=int, default=GH_REDIS_SERVER_PORT)
    parser.add_argument("--event_stream_pass", type=str, default=GH_REDIS_SERVER_AUTH)
    parser.add_argument("--event_stream_user", type=str, default=GH_REDIS_SERVER_USER)
    parser.add_argument("--github_token", type=str, default=PERFORMANCE_GH_TOKEN)
    parser.add_argument(
        "--cpu-count",
        type=int,
        default=MACHINE_CPU_COUNT,
        help="Specify how much of the available CPU resources the coordinator can use.",
    )
    parser.add_argument(
        "--runner-capabilities",
        type=str,
        default="",
        help="Comma-separated capabilities qualified by the runner operator (for example local-disk). Trigger fields cannot grant them.",
    )
    parser.add_argument("--redis_proc_start_port", type=int, default=6379)
    parser.add_argument("--cpuset_start_pos", type=int, default=0)
    parser.add_argument(
        "--platform-name",
        type=str,
        default=MACHINE_NAME,
        help="Specify the running platform name. By default it will use the machine name.",
    )
    parser.add_argument(
        "--logname", type=str, default=None, help="logname to write the logs to"
    )
    add_log_rotation_args(parser)
    parser.add_argument(
        "--consumer-start-id",
        type=str,
        default=">",
    )
    parser.add_argument(
        "--consumer-id",
        type=int,
        default=1,
        help="Consumer id for consumer group for platform",
    )
    parser.add_argument(
        "--consumer-pos",
        type=int,
        default=1,
        help="Consumer pos for consumer group for platform",
    )

    parser.add_argument(
        "--setups-folder",
        type=str,
        default=SPECS_PATH_SETUPS,
        help="Setups folder, containing the build environment variations sub-folder that we use to trigger different build artifacts",
    )
    parser.add_argument(
        "--test-suites-folder",
        type=str,
        default=SPECS_PATH_TEST_SUITES,
        help="Test suites folder, containing the different test variations",
    )
    parser.add_argument(
        "--test",
        type=str,
        default="",
        help="specify a test to run. By default will run all the tests"
        + " present in the folder specified in --test-suites-folder.",
    )
    parser.add_argument(
        "--tests-regexp",
        type=str,
        default=".*",
        help="Interpret PATTERN as a regular expression to filter test names",
    )
    parser.add_argument(
        "--datasink_redistimeseries_host", type=str, default=DATASINK_RTS_HOST
    )
    parser.add_argument(
        "--datasink_redistimeseries_port", type=int, default=DATASINK_RTS_PORT
    )
    parser.add_argument(
        "--datasink_redistimeseries_pass", type=str, default=DATASINK_RTS_AUTH
    )
    parser.add_argument(
        "--datasink_redistimeseries_user", type=str, default=DATASINK_RTS_USER
    )
    parser.add_argument(
        "--datasink_push_results_redistimeseries",
        default=DATASINK_RTS_PUSH,
        action="store_true",
        help="uploads the results to RedisTimeSeries. Proper credentials are required",
    )
    parser.add_argument("--profilers", type=str, default=PROFILERS)
    parser.add_argument(
        "--enable-profilers",
        default=PROFILERS_ENABLED,
        action="store_true",
        help="Enable Identifying On-CPU and Off-CPU Time using perf/ebpf/vtune tooling. "
        + "By default the chosen profilers are {}".format(PROFILERS_DEFAULT)
        + "Full list of profilers: {}".format(ALLOWED_PROFILERS)
        + "Only available on x86 Linux platform and kernel version >= 4.9",
    )
    parser.add_argument(
        "--grafana-profile-dashboard",
        type=str,
        default="https://benchmarksredisio.grafana.net/d/uRPZar57k/ci-profiler-viewer",
    )
    parser.add_argument(
        "--docker-air-gap",
        default=False,
        action="store_true",
        help="Read the docker images from redis keys.",
    )
    parser.add_argument(
        "--verbose",
        default=False,
        action="store_true",
        help="Run in verbose mode.",
    )
    parser.add_argument(
        "--override-memtier-test-time",
        default=0,
        type=int,
        help="override memtier test-time for each benchmark. By default will preserve test time specified in test spec",
    )
    parser.add_argument(
        "--defaults_filename",
        type=str,
        default="{}/defaults.yml".format(SPECS_PATH_TEST_SUITES),
        help="specify the defaults file containing spec topologies, common metric extractions,etc...",
    )
    parser.add_argument(
        "--arch", type=str, default="amd64", help="arch to build artifacts"
    )
    parser.add_argument(
        "--tests-priority-lower-limit",
        type=int,
        default=0,
        help="Run a subset of the tests based uppon a preset priority. By default runs all tests.",
    )
    parser.add_argument(
        "--tests-priority-upper-limit",
        type=int,
        default=100000,
        help="Run a subset of the tests based uppon a preset priority. By default runs all tests.",
    )
    parser.add_argument(
        "--topology",
        type=str,
        default="",
        help="Filter tests to run only with the specified topology (e.g. oss-standalone)",
    )
    parser.add_argument(
        "--exclusive-hardware",
        default=False,
        action="store_true",
        help="Enable exclusive hardware mode. Kills all memtier processes and stops all docker containers before and after each test.",
    )
    parser.add_argument(
        "--http-port",
        type=int,
        default=8080,
        help="Port for HTTP server endpoints (/ping health check and /reset-queue POST endpoint).",
    )
    parser.add_argument(
        "--http-auth-username",
        type=str,
        default=None,
        help="Username for HTTP endpoint authentication. HTTP server is disabled if not provided.",
    )
    parser.add_argument(
        "--http-auth-password",
        type=str,
        default=None,
        help="Password for HTTP endpoint authentication. HTTP server is disabled if not provided.",
    )
    parser.add_argument(
        "--skip-clear-pending-on-startup",
        default=False,
        action="store_true",
        help="Skip automatically clearing pending messages and repositioning the consumer group on startup. By default, this consumer's pending messages are cleared and the group is moved past work older than --max-startup-backlog-age-seconds.",
    )
    parser.add_argument(
        "--max-startup-backlog-age-seconds",
        type=int,
        default=DEFAULT_MAX_STARTUP_BACKLOG_AGE_SECONDS,
        help="On startup, skip queued work older than this many seconds instead of discarding the entire queue. Work queued inside the window survives a restart. Set to 0 to preserve the whole backlog.",
    )
    parser.add_argument(
        "--explicit-only",
        default=False,
        action="store_true",
        help="Explicit-only mode: only process stream entries that have a "
        "target_platform field matching this runner's platform name. "
        "Untargeted entries (no target_platform field) are skipped. "
        "Useful for dedicated runners that should only run on-demand work.",
    )
    parser.add_argument(
        "--idle-shutdown",
        metavar="MINUTES",
        type=_positive_minutes,
        nargs="?",
        const=DEFAULT_IDLE_SHUTDOWN_MINUTES,
        default=None,
        help="Shut the host down after the runner has gone this many minutes without running a benchmark. "
        "Passing the flag without a value uses {} minutes. Disabled when the flag is not given. "
        "Entries skipped for other platforms do not count as activity.".format(
            DEFAULT_IDLE_SHUTDOWN_MINUTES
        ),
    )
    add_datadir_arguments(parser)
    return parser
