#!/usr/bin/env python3
#
# Copyright 2025 Telefonaktiebolaget LM Ericsson
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

import pytest
import logging
from ecc_config import EcchronosConfig
from conftest import (
    run_ecctool_state_nodes,
    run_ecctool_schedules,
    assert_nodes_size_is_equal,
    assert_schedules_size_is_equal,
    wait_for_ecctool_row_count,
)

logger = logging.getLogger(__name__)

DEFAULT_WAIT_TIME_IN_SECS = 120

# Diagnostics for topology changes that ecChronos does not pick up (e.g. a missing onRemove on
# Cassandra 6.0): driver DEBUG for control-connection events and node metadata handling, and
# TRACE for the events Cassandra sends to clients.
DRIVER_DEBUG_LOGGERS = [
    "com.datastax.oss.driver.internal.core.control",
    "com.datastax.oss.driver.internal.core.metadata",
]
CASSANDRA_EVENT_LOGGER = "org.apache.cassandra.transport.Server"

# Max time to wait for ecChronos's view to catch up with a topology change.
# Only delays a failing run, not a passing one.
ECCHRONOS_CONVERGE_TIMEOUT_IN_SECS = 180


@pytest.mark.dependency(name="test_install_cassandra_cluster")
def test_install_cassandra_cluster(install_cassandra_cluster):
    assert install_cassandra_cluster.verify_node_count(4)


@pytest.mark.dependency(name="test_install_ecchronos", depends=["test_install_cassandra_cluster"])
def test_install_ecchronos(install_cassandra_cluster, test_environment):
    test_environment.start_ecchronos(
        cassandra_network=install_cassandra_cluster.network,
        ecchronos_config=EcchronosConfig(debug_loggers=DRIVER_DEBUG_LOGGERS),
    )
    test_environment.wait_for_ecchronos_ready()
    out = wait_for_ecctool_row_count(run_ecctool_state_nodes, 4, timeout_in_secs=ECCHRONOS_CONVERGE_TIMEOUT_IN_SECS)
    assert_nodes_size_is_equal(out, 4)
    out = wait_for_ecctool_row_count(run_ecctool_schedules, 42, timeout_in_secs=ECCHRONOS_CONVERGE_TIMEOUT_IN_SECS)
    assert_schedules_size_is_equal(out, 42)


@pytest.mark.dependency(name="test_add_node", depends=["test_install_ecchronos"])
def test_add_node(install_cassandra_cluster, test_environment):
    install_cassandra_cluster.add_node()
    install_cassandra_cluster._wait_for_nodes_to_be_up(5, DEFAULT_WAIT_TIME_IN_SECS * 1000)
    assert install_cassandra_cluster.verify_node_count(5)
    out = wait_for_ecctool_row_count(run_ecctool_state_nodes, 5, timeout_in_secs=ECCHRONOS_CONVERGE_TIMEOUT_IN_SECS)
    assert_nodes_size_is_equal(out, 5)
    out = wait_for_ecctool_row_count(run_ecctool_schedules, 52, timeout_in_secs=ECCHRONOS_CONVERGE_TIMEOUT_IN_SECS)
    assert_schedules_size_is_equal(out, 52)


@pytest.mark.dependency(name="test_remove_node", depends=["test_add_node"])
def test_remove_node(install_cassandra_cluster, test_environment):
    install_cassandra_cluster.set_log_level_on_all_nodes(CASSANDRA_EVENT_LOGGER, "TRACE")
    install_cassandra_cluster.stop_extra_node()
    install_cassandra_cluster._wait_for_nodes_to_be_up(4, DEFAULT_WAIT_TIME_IN_SECS * 1000)
    assert install_cassandra_cluster.verify_node_count(4)
    out = wait_for_ecctool_row_count(run_ecctool_state_nodes, 4, timeout_in_secs=ECCHRONOS_CONVERGE_TIMEOUT_IN_SECS)
    assert_nodes_size_is_equal(out, 4)
    out = wait_for_ecctool_row_count(run_ecctool_schedules, 42, timeout_in_secs=ECCHRONOS_CONVERGE_TIMEOUT_IN_SECS)
    assert_schedules_size_is_equal(out, 42)
