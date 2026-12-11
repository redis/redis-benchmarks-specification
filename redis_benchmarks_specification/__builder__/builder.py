import argparse
import datetime
import io
import json
import logging
import stat
import tempfile
import time
import traceback
import shutil
import docker
import redis
import os
from zipfile import ZipFile, ZipInfo

from redis_benchmarks_specification.__builder__.schema import (
    get_build_config,
    get_build_config_metadata,
)
from redis_benchmarks_specification.__common__.builder_schema import (
    get_branch_version_from_test_details,
)
from redis_benchmarks_specification.__common__.startup_backlog import (
    DEFAULT_MAX_STARTUP_BACKLOG_AGE_SECONDS,
    reset_group_to_bounded_backlog,
)
from redis_benchmarks_specification.__common__.stream_contract import (
    read_stream_field,
)
from redis_benchmarks_specification.__common__.env import (
    STREAM_KEYNAME_GH_EVENTS_COMMIT,
    GH_REDIS_SERVER_HOST,
    GH_REDIS_SERVER_PORT,
    GH_REDIS_SERVER_AUTH,
    LOG_FORMAT,
    LOG_DATEFMT,
    LOG_LEVEL,
    SPECS_PATH_SETUPS,
    STREAM_GH_EVENTS_COMMIT_BUILDERS_CG,
    STREAM_KEYNAME_NEW_BUILD_EVENTS,
    get_arch_specific_stream_name,
    REDIS_HEALTH_CHECK_INTERVAL,
    REDIS_SOCKET_TIMEOUT,
    REDIS_BINS_EXPIRE_SECS,
    redis_long_blocking_read_keepalive_options,
)
from redis_benchmarks_specification.__common__.github import (
    check_github_available_and_actionable,
    generate_build_finished_pr_comment,
    update_comment_if_needed,
    create_new_pr_comment,
    generate_build_started_pr_comment,
)
from redis_benchmarks_specification.__common__.package import (
    populate_with_poetry_data,
    get_version_string,
)
from redis_benchmarks_specification.__common__.datadir import (
    DatadirError,
    add_datadir_arguments,
    datadir_is_explicit,
    private_run_root,
    resolve_datadir,
)

PERFORMANCE_GH_TOKEN = os.getenv("PERFORMANCE_GH_TOKEN", None)


def clear_pending_messages_for_builder_consumer(conn, builder_group, builder_id):
    """Clear all pending messages for a specific builder consumer on startup"""
    consumer_name = f"{builder_group}-proc#{builder_id}"

    try:
        # Get pending messages for this specific consumer
        pending_info = conn.xpending_range(
            STREAM_KEYNAME_GH_EVENTS_COMMIT,
            builder_group,
            min="-",
            max="+",
            count=1000,  # Get up to 1000 pending messages
            consumername=consumer_name,
        )

        if pending_info:
            message_ids = [msg["message_id"] for msg in pending_info]
            logging.info(
                f"Found {len(message_ids)} pending messages for builder consumer {consumer_name}. Clearing them..."
            )

            # Acknowledge all pending messages to clear them
            ack_count = conn.xack(
                STREAM_KEYNAME_GH_EVENTS_COMMIT, builder_group, *message_ids
            )

            logging.info(
                f"Successfully cleared {ack_count} pending messages for builder consumer {consumer_name}"
            )
        else:
            logging.info(
                f"No pending messages found for builder consumer {consumer_name}"
            )

    except redis.exceptions.ResponseError as e:
        if "NOGROUP" in str(e):
            logging.info(f"Builder consumer group {builder_group} does not exist yet")
        else:
            logging.warning(f"Error clearing pending messages: {e}")
    except Exception as e:
        logging.error(f"Unexpected error clearing pending messages: {e}")


def reset_builder_consumer_group_to_latest(
    conn, builder_group, max_age_seconds=DEFAULT_MAX_STARTUP_BACKLOG_AGE_SECONDS
):
    """Skip commits older than max_age_seconds, and only those.

    Previously this set the group to "$", which also discarded every commit queued while a
    builder happened to be restarting -- the never-explained "requests lost between the
    commits stream and builds:<arch>" failure. See __common__/startup_backlog.py.
    """
    reset_group_to_bounded_backlog(
        conn,
        STREAM_KEYNAME_GH_EVENTS_COMMIT,
        builder_group,
        max_age_seconds=max_age_seconds,
        label="builder",
    )


class ZipFileWithPermissions(ZipFile):
    def _extract_member(self, member, targetpath, pwd):
        if not isinstance(member, ZipInfo):
            member = self.getinfo(member)

        targetpath = super()._extract_member(member, targetpath, pwd)

        attr = member.external_attr >> 16
        if attr != 0:
            if stat.S_ISLNK(attr):
                # git-style symlink zip encoding: the "file" super() just wrote
                # contains the link target string, not real content — swap it
                # for an actual symlink. (Written by the submodule-aware archive
                # path in builder_schema.py; a plain `git archive`/GitHub zip
                # never sets this bit today, so this is a no-op for those.)
                with open(targetpath, "rb") as f:
                    link_target = f.read().decode("utf-8")
                os.remove(targetpath)
                os.symlink(link_target, targetpath)
            else:
                os.chmod(targetpath, attr)
        return targetpath


def main():
    _, _, project_version = populate_with_poetry_data()
    project_name = "redis-benchmarks-spec builder"
    parser = argparse.ArgumentParser(
        description=get_version_string(project_name, project_version),
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--logname", type=str, default=None, help="logname to write the logs to"
    )
    parser.add_argument(
        "--arch", type=str, default="amd64", help="arch to build artifacts"
    )
    parser.add_argument(
        "--builder-group",
        type=str,
        default=STREAM_GH_EVENTS_COMMIT_BUILDERS_CG,
        help="Consumer group name to read from the stream",
    )
    parser.add_argument(
        "--builder-id",
        type=str,
        default="1",
        help="Consumer id to read from the stream",
    )
    parser.add_argument(
        "--setups-folder",
        type=str,
        default=SPECS_PATH_SETUPS,
        help="Setups folder, containing the build environment variations sub-folder that we use to trigger different build artifacts",
    )
    parser.add_argument(
        "--consumer-start-id",
        type=str,
        default=">",
    )
    parser.add_argument(
        "--docker-air-gap",
        default=False,
        action="store_true",
        help="Store the docker images in redis keys.",
    )
    parser.add_argument("--github_token", type=str, default=PERFORMANCE_GH_TOKEN)
    parser.add_argument("--pull-request", type=str, default=None, nargs="?", const="")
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
    add_datadir_arguments(parser, holds_server_data=False)
    args = parser.parse_args()
    if args.logname is not None:
        print("Writting log to {}".format(args.logname))
        logging.basicConfig(
            filename=args.logname,
            filemode="a",
            format=LOG_FORMAT,
            datefmt=LOG_DATEFMT,
            level=LOG_LEVEL,
        )
    else:
        # logging settings
        logging.basicConfig(
            format=LOG_FORMAT,
            level=LOG_LEVEL,
            datefmt=LOG_DATEFMT,
        )

    # Resolved before ANY stream mutation. A bad --datadir must abort while the
    # process is still inert: the consumer-group reset below ACKs pending
    # messages and skips to the stream tail, so validating after it would
    # discard the fleet's queued work on every supervisor restart.
    try:
        datadir = resolve_datadir(args)
        # The private 0700 parent is interposed ONLY for an explicitly requested
        # datadir. $HOME is already 0700 and already worked, so defaulting
        # deployments keep byte-identical behaviour and gain no new startup
        # failure mode.
        builder_datadir = (
            private_run_root(datadir) if datadir_is_explicit(args) else datadir
        )
    except DatadirError as e:
        logging.error(str(e))
        exit(1)
    logging.info(get_version_string(project_name, project_version))
    builders_folder = os.path.abspath(args.setups_folder + "/builders")
    logging.info("Using package dir {} for inner file paths".format(builders_folder))
    different_build_specs = os.listdir(builders_folder)
    logging.info(
        "Using the following build specs folder {}, containing {} different specs.".format(
            builders_folder, len(different_build_specs)
        )
    )

    logging.info(
        "Using redis available at: {}:{} to read the event streams".format(
            GH_REDIS_SERVER_HOST, GH_REDIS_SERVER_PORT
        )
    )
    try:
        conn = redis.StrictRedis(
            host=GH_REDIS_SERVER_HOST,
            port=GH_REDIS_SERVER_PORT,
            decode_responses=False,  # dont decode due to zip archive
            password=GH_REDIS_SERVER_AUTH,
            health_check_interval=REDIS_HEALTH_CHECK_INTERVAL,
            socket_connect_timeout=REDIS_SOCKET_TIMEOUT,
            socket_keepalive=True,
            socket_keepalive_options=redis_long_blocking_read_keepalive_options(),
        )
        conn.ping()
    except redis.exceptions.ConnectionError as e:
        logging.error(
            "Unable to connect to redis available at: {}:{} to read the event streams".format(
                GH_REDIS_SERVER_HOST, GH_REDIS_SERVER_PORT
            )
        )
        logging.error("Error message {}".format(e.__str__()))
        exit(1)

    arch = args.arch
    logging.info("Building for arch: {}".format(arch))

    build_spec_image_prefetch(builders_folder, different_build_specs)

    builder_group = args.builder_group
    builder_id = args.builder_id
    if builder_group is None:
        builder_group = STREAM_GH_EVENTS_COMMIT_BUILDERS_CG
    if builder_id is None:
        builder_id = "1"

    builder_consumer_group_create(conn, builder_group)

    # Clear pending messages and reset consumer group position by default (unless explicitly skipped)
    if not args.skip_clear_pending_on_startup:
        logging.info(
            "Clearing pending messages and resetting builder consumer group position on startup (default behavior)"
        )
        clear_pending_messages_for_builder_consumer(conn, builder_group, builder_id)
        reset_builder_consumer_group_to_latest(
            conn, builder_group, args.max_startup_backlog_age_seconds
        )
    else:
        logging.info(
            "Skipping pending message cleanup and builder consumer group reset as requested"
        )

    if args.github_token is not None:
        logging.info("detected a github token. will update as much as possible!!! =)")

    previous_id = args.consumer_start_id
    while True:
        try:
            previous_id, new_builds_count, _ = builder_process_stream(
                builders_folder,
                conn,
                different_build_specs,
                previous_id,
                args.docker_air_gap,
                arch,
                args.github_token,
                builder_group,
                builder_id,
                builder_datadir,
            )
        except Exception as e:
            logging.error(f"Builder stream processing error: {e}")
            traceback.print_exc()
            # Sleep before retrying to avoid tight error loop
            time.sleep(10)


def builder_consumer_group_create(
    conn, builder_group=STREAM_GH_EVENTS_COMMIT_BUILDERS_CG, id="$"
):
    try:
        conn.xgroup_create(
            STREAM_KEYNAME_GH_EVENTS_COMMIT,
            builder_group,
            mkstream=True,
            id=id,
        )
        logging.info(
            "Created consumer group named {} to distribute work.".format(builder_group)
        )
    except redis.exceptions.ResponseError:
        logging.info("Consumer group named {} already existed.".format(builder_group))


def check_benchmark_build_comment(comments):
    res = False
    pos = -1
    for n, comment in enumerate(comments):
        body = comment.body
        if "CE Performance Automation : step 1 of 2" in body:
            res = True
            pos = n
    return res, pos


def builder_process_stream(
    builders_folder,
    conn,
    different_build_specs,
    previous_id,
    docker_air_gap=False,
    arch="amd64",
    github_token=None,
    builder_group=None,
    builder_id=None,
    builder_datadir=None,
):
    if builder_datadir is None:
        # No silent fallback to the home directory: that is the exact behaviour
        # --datadir exists to remove, and a caller reaching here has skipped
        # resolve_datadir() entirely.
        raise DatadirError(
            "builder_process_stream requires builder_datadir; call "
            "resolve_datadir(args) and pass the result."
        )
    new_builds_count = 0
    auto_approve_github_comments = True
    build_stream_fields_arr = []
    if builder_group is None:
        builder_group = STREAM_GH_EVENTS_COMMIT_BUILDERS_CG
    if builder_id is None:
        builder_id = "1"
    consumer_name = "{}-proc#{}".format(builder_group, builder_id)
    logging.info(
        f"Entering blocking read waiting for work. building for arch: {arch}. Using consumer id {consumer_name}"
    )
    newTestInfo = conn.xreadgroup(
        builder_group,
        consumer_name,
        {STREAM_KEYNAME_GH_EVENTS_COMMIT: previous_id},
        count=1,
        block=0,
    )

    if len(newTestInfo[0]) < 2 or len(newTestInfo[0][1]) < 1:
        previous_id = ">"
    else:
        streamId, testDetails = newTestInfo[0][1][0]
        logging.info("Received work . Stream id {}.".format(streamId))
        # commit = None
        # commited_date = ""
        # tag = ""
        # Explicit timeout: docker-py's client-wide default is 60s, applied to
        # every API call that doesn't pass its own override. A busy shared
        # Docker host can exceed 60s for an ordinary, fast call, so a longer
        # client-wide default avoids spurious ReadTimeout failures under load.
        docker_client = docker.from_env(timeout=300)

        build_request_arch = None
        if b"arch" in testDetails:
            build_request_arch = testDetails[b"arch"].decode()
        elif b"build_arch" in testDetails:
            build_request_arch = testDetails[b"build_arch"].decode()
        else:
            logging.info("No arch info found on the stream.")
        if build_request_arch is not None and build_request_arch != arch:
            logging.info(
                "skipping build request given requested build arch {}!={}".format(
                    build_request_arch, arch
                )
            )
            # Acknowledge the message even though we're skipping it.
            # Must ACK against the same group that XREADGROUP delivered from,
            # otherwise XACK is a silent no-op (returns 0) and the entry stays
            # in the PEL forever.
            ack_reply = conn.xack(
                STREAM_KEYNAME_GH_EVENTS_COMMIT,
                builder_group,
                streamId,
            )
            if type(ack_reply) == bytes:
                ack_reply = ack_reply.decode()
            if ack_reply == "1" or ack_reply == 1:
                logging.info(
                    "Successfully acknowledged build variation stream with id {} (filtered by arch).".format(
                        streamId
                    )
                )
            else:
                logging.error(
                    "Unable to acknowledge build variation stream with id {}. XACK reply {}".format(
                        streamId, ack_reply
                    )
                )
            return previous_id, new_builds_count, build_stream_fields_arr
        else:
            logging.info(
                "No arch info found on the stream. Using default arch {}.".format(arch)
            )
            build_request_arch = arch

        home = builder_datadir
        if b"git_hash" in testDetails:
            git_hash = testDetails[b"git_hash"]
            logging.info("Received commit hash specifier {}.".format(git_hash))
            logging.info(f"Received the following build stream: {testDetails}.")
            binary_zip_key = testDetails[b"zip_archive_key"]
            logging.info(
                "Retriving zipped source from key {}.".format(
                    testDetails[b"zip_archive_key"]
                )
            )
            buffer = conn.get(binary_zip_key)
            git_timestamp_ms = None
            use_git_timestamp = False
            commit_datetime = "n/a"
            if b"commit_datetime" in testDetails:
                commit_datetime = testDetails[b"commit_datetime"].decode()
            commit_summary = "n/a"
            if b"commit_summary" in testDetails:
                commit_summary = testDetails[b"commit_summary"].decode()
            git_branch, git_version = get_branch_version_from_test_details(testDetails)
            if b"use_git_timestamp" in testDetails:
                use_git_timestamp = bool(testDetails[b"use_git_timestamp"])
            if b"git_timestamp_ms" in testDetails:
                git_timestamp_ms = int(testDetails[b"git_timestamp_ms"].decode())
            tests_regexp = ".*"
            if b"tests_regexp" in testDetails:
                tests_regexp = testDetails[b"tests_regexp"].decode()
            # None, not a default: these are forwarded onto the builds stream, and writing a
            # default there is indistinguishable from an operator having asked for it -- which
            # would let this producer silently override the coordinator's own
            # --tests-priority-* flags on every run. Absence has to stay absence.
            tests_priority_upper_limit, _ = read_stream_field(
                testDetails, "tests_priority_upper_limit", cast=int
            )
            tests_priority_lower_limit, _ = read_stream_field(
                testDetails, "tests_priority_lower_limit", cast=int
            )
            tests_groups_regexp = ".*"
            if b"tests_groups_regexp" in testDetails:
                tests_groups_regexp = testDetails[b"tests_groups_regexp"].decode()

            # Hand-rolled byte-key membership-check-then-decode extraction is exactly the
            # pattern that let override_deployment_regexp silently go missing here before
            # (present on the incoming stream entry, but never read into a variable) --
            # route both through the shared, declared-field helper instead.
            deployment_name_regexp, matched_dnr = read_stream_field(
                testDetails, "deployment_name_regexp", default=".*"
            )
            if matched_dnr is not None:
                logging.info(
                    f"detected deployment_name_regexp on build stream: {deployment_name_regexp}"
                )

            override_deployment_regexp, matched_odr = read_stream_field(
                testDetails, "override_deployment_regexp", default=""
            )
            if matched_odr is not None:
                logging.info(
                    f"detected override_deployment_regexp on build stream: {override_deployment_regexp}"
                )

            command_regexp = ".*"
            if b"command_regexp" in testDetails:
                command_regexp = testDetails[b"command_regexp"].decode()
                logging.info(
                    f"detected command_regexp on build stream: {command_regexp}"
                )

            github_org = "redis"
            if b"github_org" in testDetails:
                github_org = testDetails[b"github_org"].decode()
                logging.info(f"detected github_org info on build stream {github_org}")

            github_repo = "redis"
            if b"github_repo" in testDetails:
                github_repo = testDetails[b"github_repo"].decode()
                logging.info(f"detected github_repo info on build stream {github_repo}")

            # github updates
            is_actionable_pr = False
            contains_regression_comment = False
            github_pr = None
            old_regression_comment_body = ""
            pr_link = ""
            regression_comment = ""
            pull_request = None
            if b"pull_request" in testDetails:
                pull_request = testDetails[b"pull_request"].decode()
                logging.info(f"Detected PR info in builder. PR: {pull_request}")
                verbose = True

                fn = check_benchmark_build_comment
                (
                    contains_regression_comment,
                    github_pr,
                    is_actionable_pr,
                    old_regression_comment_body,
                    pr_link,
                    regression_comment,
                ) = check_github_available_and_actionable(
                    fn, github_token, pull_request, "redis", "redis", verbose
                )
            for build_spec in different_build_specs:
                build_config, id = get_build_config(builders_folder + "/" + build_spec)
                build_config_metadata = get_build_config_metadata(build_config)

                build_image = build_config["build_image"]
                build_arch = build_config["arch"]
                if build_arch != arch:
                    logging.info(
                        "skipping build spec {} given arch {}!={}".format(
                            build_spec, build_arch, arch
                        )
                    )
                    continue
                run_image = build_image
                if "run_image" in build_config:
                    run_image = build_config["run_image"]
                if docker_air_gap:
                    store_airgap_image_redis(conn, docker_client, run_image)

                compiler = build_config["compiler"]
                cpp_compiler = build_config["cpp_compiler"]
                build_os = build_config["os"]

                build_artifacts = ["redis-server"]
                if "build_artifacts" in build_config:
                    build_artifacts = build_config["build_artifacts"]
                if b"build_artifacts" in testDetails:
                    new_build_artifacts = (
                        testDetails[b"build_artifacts"].decode().split(",")
                    )
                    logging.info(
                        f"overriding default build artifacts {build_artifacts} by {new_build_artifacts}"
                    )
                    build_artifacts = new_build_artifacts
                build_vars_str = ""
                if "env" in build_config:
                    if build_config["env"] is not None:
                        for k, v in build_config["env"].items():
                            build_vars_str += '{}="{}" '.format(k, v)

                temporary_dir = tempfile.mkdtemp(dir=home)
                logging.info(
                    "Using local temporary dir to persist redis build artifacts. Path: {}".format(
                        temporary_dir
                    )
                )
                z = ZipFileWithPermissions(io.BytesIO(buffer))
                z.extractall(temporary_dir)
                redis_dir = os.listdir(temporary_dir + "/")[0]
                # Not every server source tree has a top-level deps/ dir (e.g. CMake-based
                # source trees). Guard so the listdir doesn't abort the build; deps_list is
                # only consumed by the (currently commented-out) make-based deps path.
                deps_path = temporary_dir + "/" + redis_dir + "/deps"
                deps_dir = os.listdir(deps_path) if os.path.isdir(deps_path) else []
                deps_list = [
                    "hiredis",
                    "jemalloc",
                    "linenoise",
                    "lua",
                ]
                if "fast_float" in deps_dir:
                    deps_list.append("fast_float")
                if "hdr_histogram" in deps_dir:
                    deps_list.append("hdr_histogram")
                if "fpconv" in deps_dir:
                    deps_list.append("fpconv")
                redis_temporary_dir = temporary_dir + "/" + redis_dir + "/"
                logging.info("Using redis temporary dir {}".format(redis_temporary_dir))
                # build_command = "bash -c 'make Makefile.dep && cd ./deps && CXX={} CC={} make {} {} -j && cd .. && CXX={} CC={} make {} {} -j'".format(
                #     cpp_compiler,
                #     compiler,
                #     " ".join(deps_list),
                #     build_vars_str,
                #     cpp_compiler,
                #     compiler,
                #     "redis-server",
                #     build_vars_str,
                # )
                build_command = "sh -c 'make -j'"
                if "build_command" in build_config:
                    build_command = build_config["build_command"]
                if b"build_command" in testDetails:
                    build_command = testDetails[b"build_command"].decode()
                server_name = "redis"
                if b"server_name" in testDetails:
                    server_name = testDetails[b"server_name"].decode()

                # Per-build wall-clock cap for the container build step. Defaults to 600s;
                # heavier source builds (large C++/CMake trees) can opt into a larger budget
                # via --build_timeout without affecting existing make-based builds.
                build_timeout_secs = 600
                if b"build_timeout" in testDetails:
                    try:
                        build_timeout_secs = int(testDetails[b"build_timeout"].decode())
                    except (ValueError, AttributeError):
                        build_timeout_secs = 600
                    # Guard against a 0/negative override that would make container.wait
                    # time out immediately (or behave undefined).
                    if build_timeout_secs <= 0:
                        build_timeout_secs = 600

                # Check if artifacts already exist before building
                prefix = f"build_spec={build_spec}/github_org={github_org}/github_repo={github_repo}/git_branch={str(git_branch)}/git_version={str(git_version)}/git_hash={str(git_hash)}"

                # Create a comprehensive build signature that includes all build-affecting parameters
                import hashlib

                build_signature_parts = [
                    str(id),  # build config ID
                    str(build_command),  # build command
                    str(build_vars_str),  # environment variables
                    str(compiler),  # compiler
                    str(cpp_compiler),  # C++ compiler
                    str(build_image),  # build image
                    str(build_os),  # OS
                    str(build_arch),  # architecture
                    ",".join(sorted(build_artifacts)),  # artifacts list
                ]
                build_signature = hashlib.sha256(
                    ":".join(build_signature_parts).encode()
                ).hexdigest()[:16]

                # Check if all artifacts already exist
                all_artifacts_exist = True
                artifact_keys = {}
                for artifact in build_artifacts:
                    bin_key = f"zipped:artifacts:{prefix}:{id}:{build_signature}:{artifact}.zip"
                    artifact_keys[artifact] = bin_key
                    if not conn.exists(bin_key):
                        all_artifacts_exist = False
                        break

                if all_artifacts_exist:
                    logging.info(
                        f"Artifacts for {git_hash}:{id} with build signature {build_signature} already exist, reusing them"
                    )
                    # Skip build and reuse existing artifacts
                    build_stream_fields, result = generate_benchmark_stream_request(
                        id,
                        conn,
                        run_image,
                        build_arch,
                        testDetails,
                        build_os,
                        build_artifacts,
                        build_command,
                        build_config_metadata,
                        build_image,
                        build_vars_str,
                        compiler,
                        cpp_compiler,
                        git_branch,
                        git_hash,
                        git_timestamp_ms,
                        git_version,
                        pull_request,
                        None,  # redis_temporary_dir not needed for reuse
                        tests_groups_regexp,
                        tests_priority_lower_limit,
                        tests_priority_upper_limit,
                        tests_regexp,
                        command_regexp,
                        use_git_timestamp,
                        server_name,
                        github_org,
                        github_repo,
                        artifact_keys,  # Pass existing artifact keys
                        deployment_name_regexp,
                        override_deployment_regexp,
                    )
                    # Add to benchmark stream even when reusing artifacts
                    if result is True:
                        arch_specific_stream = get_arch_specific_stream_name(build_arch)
                        logging.info(
                            f"Adding reused build work to architecture-specific stream: {arch_specific_stream}"
                        )
                        benchmark_stream_id = conn.xadd(
                            arch_specific_stream, build_stream_fields
                        )
                        logging.info(
                            "successfully reused build variant {} for redis git_sha {}. Stream id: {}".format(
                                id, git_hash, benchmark_stream_id
                            )
                        )
                        streamId_decoded = streamId.decode()
                        benchmark_stream_id_decoded = benchmark_stream_id.decode()
                        builder_list_completed = (
                            f"builder:{streamId_decoded}:builds_completed"
                        )
                        conn.lpush(builder_list_completed, benchmark_stream_id_decoded)
                        conn.expire(builder_list_completed, REDIS_BINS_EXPIRE_SECS)
                        logging.info(
                            f"Adding information of build->benchmark stream info in list {builder_list_completed}. Adding benchmark stream id: {benchmark_stream_id_decoded}"
                        )
                        build_stream_fields_arr.append(build_stream_fields)
                        new_builds_count = new_builds_count + 1
                    continue  # Skip to next build spec

                logging.info(
                    f"Building artifacts for {git_hash}:{id} with build signature {build_signature}"
                )

                build_start_datetime = datetime.datetime.utcnow()
                logging.info(
                    "Using the following build command {}.".format(build_command)
                )
                if is_actionable_pr:
                    logging.info(
                        f"updating on github we'll start the build at {build_start_datetime}"
                    )
                    comment_body = generate_build_started_pr_comment(
                        build_start_datetime,
                        commit_datetime,
                        commit_summary,
                        git_branch,
                        git_hash,
                        tests_groups_regexp,
                        tests_priority_lower_limit,
                        tests_priority_upper_limit,
                        tests_regexp,
                    )
                    if contains_regression_comment:
                        update_comment_if_needed(
                            auto_approve_github_comments,
                            comment_body,
                            old_regression_comment_body,
                            regression_comment,
                            verbose,
                        )
                    else:
                        regression_comment = create_new_pr_comment(
                            auto_approve_github_comments,
                            comment_body,
                            github_pr,
                            pr_link,
                        )

                try:
                    container = docker_client.containers.run(
                        image=build_image,
                        volumes={
                            redis_temporary_dir: {
                                "bind": "/mnt/redis/",
                                "mode": "rw",
                            },
                        },
                        auto_remove=False,
                        privileged=True,
                        working_dir="/mnt/redis/",
                        command=build_command,
                        detach=True,
                    )
                    try:
                        result = container.wait(
                            timeout=build_timeout_secs
                        )  # default 10 min; override via --build_timeout
                        exit_code = result.get("StatusCode", -1)
                        if exit_code != 0:
                            logs = container.logs(tail=50).decode(
                                "utf-8", errors="replace"
                            )
                            logging.error(
                                f"Docker build failed (exit {exit_code}): {logs}"
                            )
                            # ACK the message to prevent stuck-pending loop
                            try:
                                conn.xack(
                                    STREAM_KEYNAME_GH_EVENTS_COMMIT,
                                    builder_group,
                                    streamId,
                                )
                            except Exception:
                                pass
                            shutil.rmtree(temporary_dir, ignore_errors=True)
                            continue
                    finally:
                        try:
                            container.remove(force=True)
                        except Exception:
                            pass
                except Exception as e:
                    logging.error(f"Build failed for {git_hash}: {e}")
                    # ACK the failed message to prevent stuck-pending loop
                    try:
                        conn.xack(
                            STREAM_KEYNAME_GH_EVENTS_COMMIT,
                            builder_group,
                            streamId,
                        )
                    except Exception:
                        pass
                    shutil.rmtree(temporary_dir, ignore_errors=True)
                    continue
                build_end_datetime = datetime.datetime.utcnow()
                build_duration = build_end_datetime - build_start_datetime
                build_duration_secs = build_duration.total_seconds()

                build_stream_fields, result = generate_benchmark_stream_request(
                    id,
                    conn,
                    run_image,
                    build_arch,
                    testDetails,
                    build_os,
                    build_artifacts,
                    build_command,
                    build_config_metadata,
                    build_image,
                    build_vars_str,
                    compiler,
                    cpp_compiler,
                    git_branch,
                    git_hash,
                    git_timestamp_ms,
                    git_version,
                    pull_request,
                    redis_temporary_dir,
                    tests_groups_regexp,
                    tests_priority_lower_limit,
                    tests_priority_upper_limit,
                    tests_regexp,
                    command_regexp,
                    use_git_timestamp,
                    server_name,
                    github_org,
                    github_repo,
                    None,  # existing_artifact_keys - None for new builds
                    deployment_name_regexp,
                    override_deployment_regexp,
                )
                if result is True:
                    arch_specific_stream = get_arch_specific_stream_name(build_arch)
                    logging.info(
                        f"Adding new build work to architecture-specific stream: {arch_specific_stream}"
                    )
                    benchmark_stream_id = conn.xadd(
                        arch_specific_stream, build_stream_fields
                    )
                    logging.info(
                        "sucessfully built build variant {} for redis git_sha {}. Stream id: {}".format(
                            id, git_hash, benchmark_stream_id
                        )
                    )
                    streamId_decoded = streamId.decode()
                    benchmark_stream_id_decoded = benchmark_stream_id.decode()
                    builder_list_completed = (
                        f"builder:{streamId_decoded}:builds_completed"
                    )
                    conn.lpush(builder_list_completed, benchmark_stream_id_decoded)
                    conn.expire(builder_list_completed, REDIS_BINS_EXPIRE_SECS)
                    logging.info(
                        f"Adding information of build->benchmark stream info in list {builder_list_completed}. Adding benchmark stream id: {benchmark_stream_id_decoded}"
                    )
                    benchmark_stream_ids = [benchmark_stream_id_decoded]

                    if is_actionable_pr:
                        logging.info(
                            f"updating on github that the build finished after {build_duration_secs} seconds"
                        )
                        comment_body = generate_build_finished_pr_comment(
                            benchmark_stream_ids,
                            commit_datetime,
                            commit_summary,
                            git_branch,
                            git_hash,
                            tests_groups_regexp,
                            tests_priority_lower_limit,
                            tests_priority_upper_limit,
                            tests_regexp,
                            build_start_datetime,
                            build_duration_secs,
                        )
                        if contains_regression_comment:
                            update_comment_if_needed(
                                auto_approve_github_comments,
                                comment_body,
                                old_regression_comment_body,
                                regression_comment,
                                verbose,
                            )
                        else:
                            create_new_pr_comment(
                                auto_approve_github_comments,
                                comment_body,
                                github_pr,
                                pr_link,
                            )
                shutil.rmtree(temporary_dir, ignore_errors=True)
                new_builds_count = new_builds_count + 1
                build_stream_fields_arr.append(build_stream_fields)
            ack_reply = conn.xack(
                STREAM_KEYNAME_GH_EVENTS_COMMIT,
                builder_group,
                streamId,
            )
            if type(ack_reply) == bytes:
                ack_reply = ack_reply.decode()
            if ack_reply == "1" or ack_reply == 1:
                logging.info(
                    "Sucessfully acknowledge build variation stream with id {}.".format(
                        streamId
                    )
                )
            else:
                logging.error(
                    "Unable to acknowledge build variation stream with id {}. XACK reply {}".format(
                        streamId, ack_reply
                    )
                )
        else:
            logging.error("Missing commit information within received message.")
    return previous_id, new_builds_count, build_stream_fields_arr


def store_airgap_image_redis(conn, docker_client, run_image):
    airgap_key = "docker:air-gap:{}".format(run_image)
    logging.info(
        "DOCKER AIR GAP: storing run image named: {} in redis key {}".format(
            run_image, airgap_key
        )
    )
    # 7 days expire
    binary_exp_secs = 24 * 60 * 60 * 7
    if conn.exists(airgap_key):
        logging.info(
            f"DOCKER AIRGAP KEY ALREADY EXISTS: {airgap_key}. Updating only the expire time"
        )
        conn.expire(airgap_key, binary_exp_secs)
    else:
        run_image_binary_stream = io.BytesIO()
        run_image_docker = docker_client.images.get(run_image)
        for chunk in run_image_docker.save():
            run_image_binary_stream.write(chunk)
        res_airgap = conn.set(
            airgap_key,
            run_image_binary_stream.getbuffer(),
            ex=binary_exp_secs,
        )
        logging.info(
            "DOCKER AIR GAP: result of set bin data to {}: {}".format(
                airgap_key, res_airgap
            )
        )


def generate_benchmark_stream_request(
    id,
    conn,
    run_image,
    build_arch,
    testDetails,
    build_os,
    build_artifacts=[],
    build_command=None,
    build_config_metadata=None,
    build_image=None,
    build_vars_str=None,
    compiler=None,
    cpp_compiler=None,
    git_branch=None,
    git_hash=None,
    git_timestamp_ms=None,
    git_version=None,
    pull_request=None,
    redis_temporary_dir=None,
    tests_groups_regexp=".*",
    tests_priority_lower_limit=None,
    tests_priority_upper_limit=None,
    tests_regexp=".*",
    command_regexp=".*",
    use_git_timestamp=False,
    server_name="redis",
    github_org="redis",
    github_repo="redis",
    existing_artifact_keys=None,
    deployment_name_regexp=".*",
    override_deployment_regexp="",
):
    build_stream_fields = {
        "id": id,
        "use_git_timestamp": str(use_git_timestamp),
        "run_image": run_image,
        "os": build_os,
        "arch": build_arch,
        "build_artifacts": ",".join(build_artifacts),
        "tests_regexp": tests_regexp,
        "tests_groups_regexp": tests_groups_regexp,
        "command_regexp": command_regexp,
        "server_name": server_name,
        "github_org": github_org,
        "github_repo": github_repo,
    }
    # Omitted when absent, following the optional-field pattern below. Writing a default here
    # would be indistinguishable from an operator request and would override the coordinator's own
    # --tests-priority-* flags on every run.
    if tests_priority_upper_limit is not None:
        build_stream_fields["tests_priority_upper_limit"] = tests_priority_upper_limit
    if tests_priority_lower_limit is not None:
        build_stream_fields["tests_priority_lower_limit"] = tests_priority_lower_limit
    if deployment_name_regexp != ".*":
        build_stream_fields["deployment_name_regexp"] = deployment_name_regexp
    if override_deployment_regexp != "":
        build_stream_fields["override_deployment_regexp"] = override_deployment_regexp
    if build_config_metadata is not None:
        build_stream_fields["metadata"] = json.dumps(build_config_metadata)
    if compiler is not None:
        build_stream_fields["compiler"] = compiler
    if cpp_compiler is not None:
        build_stream_fields["cpp_compiler"] = cpp_compiler
    if build_vars_str is not None:
        build_stream_fields["build_vars"] = build_vars_str
    if build_command is not None:
        logging.info(f"adding build_command: {build_command}")
        build_stream_fields["build_command"] = build_command
    if build_image is not None:
        build_stream_fields["build_image"] = build_image
    else:
        build_stream_fields["build_image"] = run_image
    if git_hash is not None:
        build_stream_fields["git_hash"] = git_hash
    if pull_request is not None:
        build_stream_fields["pull_request"] = pull_request
    if git_branch is not None:
        build_stream_fields["git_branch"] = git_branch
    if git_version is not None:
        build_stream_fields["git_version"] = git_version
    if git_timestamp_ms is not None:
        build_stream_fields["git_timestamp_ms"] = git_timestamp_ms

    if existing_artifact_keys is not None:
        # Use existing artifact keys (for reuse case)
        for artifact in build_artifacts:
            bin_key = existing_artifact_keys[artifact]
            build_stream_fields[artifact] = bin_key
            # Get the length from the existing artifact
            bin_artifact_len = conn.strlen(bin_key)
            build_stream_fields["{}_len_bytes".format(artifact)] = bin_artifact_len
    else:
        # Build new artifacts and store them
        prefix = f"github_org={github_org}/github_repo={github_repo}/git_branch={str(git_branch)}/git_version={str(git_version)}/git_hash={str(git_hash)}"

        # Create build signature for new artifacts
        import hashlib

        build_signature_parts = [
            str(id),  # build config ID
            str(build_command),  # build command
            str(build_vars_str),  # environment variables
            str(compiler),  # compiler
            str(cpp_compiler),  # C++ compiler
            str(build_image),  # build image
            str(build_os),  # OS
            str(build_arch),  # architecture
            ",".join(sorted(build_artifacts)),  # artifacts list
        ]
        build_signature = hashlib.sha256(
            ":".join(build_signature_parts).encode()
        ).hexdigest()[:16]

        for artifact in build_artifacts:
            bin_key = f"zipped:artifacts:{prefix}:{id}:{build_signature}:{artifact}.zip"
            if artifact == "redisearch.so":
                bin_artifact = open(
                    f"{redis_temporary_dir}modules/redisearch/src/bin/linux-x64-release/search-community/{artifact}",
                    "rb",
                ).read()
            else:
                bin_artifact = open(f"{redis_temporary_dir}src/{artifact}", "rb").read()
            bin_artifact_len = len(bytes(bin_artifact))
            assert bin_artifact_len > 0
            conn.set(bin_key, bytes(bin_artifact), ex=REDIS_BINS_EXPIRE_SECS)
            build_stream_fields[artifact] = bin_key
            build_stream_fields["{}_len_bytes".format(artifact)] = bin_artifact_len
    result = True
    if b"platform" in testDetails:
        build_stream_fields["platform"] = testDetails[b"platform"]
    if b"target_platform" in testDetails:
        build_stream_fields["target_platform"] = testDetails[b"target_platform"]
    return build_stream_fields, result


def build_spec_image_prefetch(builders_folder, different_build_specs):
    logging.info("checking build spec requirements")
    already_checked_images = []
    hub_pulled_images = 0
    # Explicit timeout: docker-py's client-wide default is 60s, applied to
    # every API call that doesn't pass its own override. A busy shared Docker
    # host can exceed 60s for an ordinary, fast call, so a longer client-wide
    # default avoids spurious ReadTimeout failures under load.
    client = docker.from_env(timeout=300)
    for build_spec in different_build_specs:
        build_config, id = get_build_config(builders_folder + "/" + build_spec)
        if build_config["kind"] == "docker":
            build_image = build_config["build_image"]
            hub_pulled_images = check_docker_image_available(
                already_checked_images, build_image, client, hub_pulled_images, id
            )
            if "run_image" in build_config:
                run_image = build_config["run_image"]
                hub_pulled_images = check_docker_image_available(
                    already_checked_images, run_image, client, hub_pulled_images, id
                )
    return already_checked_images, hub_pulled_images


def check_docker_image_available(
    already_checked_images, build_image, client, hub_pulled_images, id
):
    if build_image not in already_checked_images:
        logging.info(
            "Build {} requirement: checking docker image {} is available.".format(
                id, build_image
            )
        )
        local_images = [
            x.tags[0] for x in client.images.list(filters={"reference": build_image})
        ]
        if build_image not in local_images:
            logging.info(
                "Build {} requirement: docker image {} is not available locally. Fetching it from hub".format(
                    id, build_image
                )
            )
            client.images.pull(build_image)
            hub_pulled_images = hub_pulled_images + 1
        else:
            logging.info(
                "Build {} requirement: docker image {} is available locally.".format(
                    id, build_image
                )
            )
        already_checked_images.append(build_image)
    else:
        logging.info(
            "Build {} requirement: docker image {} availability was already checked.".format(
                id, build_image
            )
        )
    return hub_pulled_images
