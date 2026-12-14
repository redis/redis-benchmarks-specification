#  BSD 3-Clause License
#
#  Copyright (c) 2021., Redis Labs Modules
#  All rights reserved.
#
import shlex
from pathlib import Path

import pytest
import yaml

from redis_benchmarks_specification.__common__.spec import (
    extract_build_variant_variations,
)


def test_extract_build_variant_variations():
    with open(
        "./utils/tests/test_data/test-suites/redis-benchmark-full-suite-1Mkeys-100B.yml",
        "r",
    ) as yml_file:
        benchmark_config = yaml.safe_load(yml_file)
        build_variants = extract_build_variant_variations(benchmark_config)
        assert build_variants == None


@pytest.mark.parametrize("policy", ["allkeys-lru", "allkeys-random", "volatile-lru"])
def test_eviction_preload_visits_one_disjoint_3m_key_range(policy):
    path = Path("redis_benchmarks_specification/test-suites") / (
        f"memtier_benchmark-3Mkeys-string-set-eviction-{policy}.yml"
    )
    config = yaml.safe_load(path.read_text())
    preload = shlex.split(config["dbconfig"]["preload_tool"]["arguments"])
    workload = shlex.split(config["clientconfig"]["arguments"])

    assert preload[preload.index("--command-key-pattern") + 1] == "P"
    connections = int(preload[preload.index("-t") + 1]) * int(
        preload[preload.index("-c") + 1]
    )
    requests = int(preload[preload.index("-n") + 1])
    first_key = int(preload[preload.index("--key-minimum") + 1])
    last_key = int(preload[preload.index("--key-maximum") + 1])

    assert connections * requests == last_key - first_key + 1 == 3_000_000
    assert last_key < int(workload[workload.index("--key-minimum") + 1])

    with open(
        "./redis_benchmarks_specification/test-suites/memtier_benchmark-1Mkeys-100B-expire-use-case.yml",
        "r",
    ) as yml_file:
        benchmark_config = yaml.safe_load(yml_file)
        build_variants = extract_build_variant_variations(benchmark_config)
        assert "gcc:15.2.0-amd64-debian-bookworm-default" in build_variants


def test_extract_redis_dbconfig_parameters():
    with open(
        "./redis_benchmarks_specification/test-suites/memtier_benchmark-1Mkeys-100B-expire-use-case.yml",
        "r",
    ) as yml_file:
        benchmark_config = yaml.safe_load(yml_file)
        build_variants = extract_build_variant_variations(benchmark_config)
        assert "gcc:15.2.0-amd64-debian-bookworm-default" in build_variants
