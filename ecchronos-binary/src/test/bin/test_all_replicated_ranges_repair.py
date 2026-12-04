#!/usr/bin/env python3
#
# Copyright 2026 Telefonaktiebolaget LM Ericsson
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

"""Integration test of the ALL_REPLICATED_RANGES repair type against a real 4 node, 2 datacenter cluster.

The type runs one repair session per node that repairs every range the node replicates, with the replicas in all
datacenters, where PRIMARY_RANGE only repairs the primary ranges. The point of it is that a table can be repaired by
running it on the nodes of one ecChronos instance, so most of this test is about that.

The cluster has two nodes in each datacenter, and the test keyspace is replicated {datacenter1: 2, datacenter2: 1}.
Every node of datacenter1 therefore replicates every token range, and every range has exactly one replica in
datacenter2. What the test shows, in order:
  * a table configured as all_replicated_ranges is scheduled as ALL_REPLICATED_RANGES on every node, and a scheduled
    cycle runs to completion
  * Cassandra repaired more than primary ranges: according to system_distributed.parent_repair_history, started with
    primaryRange=false, both nodes of datacenter1 repaired every range and so did one node of datacenter2, where a
    primary range repair gives every range exactly one coordinator
  * ecChronos recorded the repairs in ecchronos.repair_history as ALL_REPLICATED_RANGES rows with the whole ring marker,
    and no row of any other type
  * after a restart the last repair is read back from that history, which is read for its own repair type
  * an on-demand repair of ONE node of datacenter1 repairs every range of the table, which no primary range repair of
    one node does, and every one of its sessions has a node of datacenter2 as participant. That is what makes it
    possible to repair a table from one instance
  * a repair of all the nodes creates exactly one job per node, and is not coordinated with vnode repair: it completes
    while every lock a vnode repair can take is held
  * the repair needs the table lock and the lock of every datacenter, also the datacenter of the other nodes than the
    coordinator: it does not complete while the test holds any one of them, and completes once the lock is released.
    These are the locks of PRIMARY_RANGE, which this type shares
  * an on-demand repair can choose its datacenters: --random_datacenters 0 repairs the datacenter of the coordinator
    only, Cassandra gets that as the dataCenters option, no node of the other datacenter takes part and its lock is not
    needed; --datacenters adds the listed ones, and a name that is not a datacenter is left out

The locks are held by the test itself, in ecchronos.lock, the way another ecChronos instance would hold them. Locks
only exist while a repair runs, so watching the lock table could never prove which locks a repair takes.

The tests depend on each other and share one agent, see the dependency names. The cqlsh and ecctool output parsing and
the checks live in primary_range_repair_lib.py, which is unit tested without a cluster.
"""

import json
import logging
import time
import uuid

import pytest

import global_variables as global_vars
import incremental_repair_lib as irl
import primary_range_repair_lib as lib
from conftest import get_repairs_json, run_ecctool, run_repair_json
from ecc_config import EcchronosConfig

logger = logging.getLogger(__name__)

# A new keyspace for every run. The history Cassandra keeps for it in system_distributed outlives the keyspace, so a
# fixed name would mix the repairs of earlier runs into this one.
KEYSPACE = f"arr_repair_{uuid.uuid4().hex[:8]}"
TABLE = "data"
REPAIR_TYPE = lib.REPAIR_TYPE_ALL_REPLICATED_RANGES

EXPECTED_NODES = 4
# datacenter1:2, datacenter2:1 -> the table lives on all 4 nodes, one schedule per node.
EXPECTED_SCHEDULES = 4
DC1 = global_vars.DC1
DC2 = global_vars.DC2
DATACENTERS = [DC1, DC2]
# Two nodes per datacenter. With a replication factor of 2 in datacenter1, that is what makes every node of it a
# replica of every range, which the test of one node relies on.
EXPECTED_NODES_PER_DATACENTER = 2

AGENT_SUFFIX = "all-replicated-ranges"
CONTAINER_NAME = f"ecchronos-agent-{AGENT_SUFFIX}"
# The agent always runs on one fixed slot. Agents that earlier suites in the same pytest session left running hold it.
AGENT_BIND_PORT = 8080
AGENT_IP = global_vars.ECC_CONTAINER_IP

# Long enough that the scheduled repair runs exactly once during the test, also with the lock tests that take a while.
REPAIR_INTERVAL_MINUTES = 240
SCHEDULE_DISCOVERY_TIMEOUT_SECONDS = 300
CYCLE_TIMEOUT_SECONDS = 900
ON_DEMAND_TIMEOUT_SECONDS = 900
HISTORY_TIMEOUT_SECONDS = 180
POLL_INTERVAL_SECONDS = 10

# While a lock is held, the on-demand repair is watched for as long as the repair needed to complete unhindered, but at
# least MIN and at most MAX seconds.
MIN_BLOCK_SECONDS = 90
MAX_BLOCK_SECONDS = 240
# The test's locks are not renewed, so they must outlive the time they are held. The TTL also removes them if the test
# dies before it releases them.
LOCK_TTL_MARGIN_SECONDS = 120
LOCK_TAKE_TIMEOUT_SECONDS = 300
LOCK_RETRY_SECONDS = 10
# The repair is recorded in the history just before the job notes the time, so the two differ by a few seconds.
RESTART_TOLERANCE_MS = 60_000

TERMINAL_FAILURES = ("FAILED", "ERROR")

# State handed from one test to the next. ranges are the token ranges every coordinator of the scheduled cycle repaired
# together, which is every range of the table, and coordinator is the node the on-demand repairs of one node run on.
_STATE = {
    "started_at_ms": None,
    "node_ids": [],
    "table_id": None,
    "nodes": [],
    "coordinator": None,
    "ranges": set(),
    "unblocked_seconds": None,
}


# ==================================================================================
# Helpers
# ==================================================================================


def _config(single_session_locks_per_datacenter=None):
    """Only the test table is all_replicated_ranges, the other tables stay as they are. system_auth and ecchronos are
    disabled, so the test table is the only schedule that matters. The datacenter locks have the agent's default of one
    slot, unless single_session_locks_per_datacenter says otherwise."""
    return EcchronosConfig(
        instance_name=CONTAINER_NAME,
        schedule_keyspaces=irl.repair_schedule_keyspaces(KEYSPACE, TABLE, REPAIR_TYPE, REPAIR_INTERVAL_MINUTES),
        single_session_locks_per_datacenter=single_session_locks_per_datacenter,
    )


def _schedules():
    return irl.schedules_for(KEYSPACE, TABLE, container_name=CONTAINER_NAME)


def _wait_until(produce, timeout_seconds, description):
    """Call produce until it returns something other than None or False, and return that. Fail on timeout."""
    deadline = time.monotonic() + timeout_seconds
    while True:
        value = produce()
        if value:
            return value
        if time.monotonic() >= deadline:
            raise AssertionError(f"Timed out after {timeout_seconds}s waiting for {description}")
        time.sleep(POLL_INTERVAL_SECONDS)


def _wait_for_schedules():
    def produce():
        schedules = _schedules()
        if len(schedules) >= EXPECTED_SCHEDULES:
            return schedules
        logger.info(
            "Waiting for %s.%s schedules: have %s, want %s", KEYSPACE, TABLE, len(schedules), EXPECTED_SCHEDULES
        )
        return None

    return _wait_until(
        produce, SCHEDULE_DISCOVERY_TIMEOUT_SECONDS, f"{EXPECTED_SCHEDULES} schedules for {KEYSPACE}.{TABLE}"
    )


def _stop_all_agents(test_environment):
    """Stop and remove every tracked agent so the fixed slot (IP and port) is free to reuse, including an agent an
    earlier suite of the same pytest session left running."""
    stopped = False
    for container in list(test_environment.instances):
        try:
            container.stop()
            container.remove()
        except Exception as exc:  # noqa: BLE001  # pylint: disable=broad-except
            logger.warning("Could not stop agent %s: %s", getattr(container, "name", "?"), exc)
        test_environment.instances.remove(container)
        stopped = True
    # Let the ring drop the retired heartbeat before a new agent reuses the address.
    if stopped:
        time.sleep(5)


def _start_agent(install_cassandra_cluster, test_environment, single_session_locks_per_datacenter=None):
    _stop_all_agents(test_environment)
    test_environment.start_ecchronos(
        suffix=AGENT_SUFFIX,
        cassandra_network=install_cassandra_cluster.network,
        ecchronos_config=_config(single_session_locks_per_datacenter),
        bind_port=AGENT_BIND_PORT,
        fixed_ipv4_address=AGENT_IP,
    )
    test_environment.wait_for_ecchronos_ready()


def _create_table_id(cluster):
    out = cluster.run_cql(
        f"SELECT JSON id FROM system_schema.tables WHERE keyspace_name='{KEYSPACE}' AND table_name='{TABLE}';"
    )
    rows = lib.parse_json_rows(out)
    assert len(rows) == 1, f"Expected one table {KEYSPACE}.{TABLE}, got {out!r}"
    return lib.require_uuid(rows[0]["id"])


def _cluster_nodes(cluster):
    """The nodes of the cluster with their host id, address and datacenter. The address is the one Cassandra records
    as coordinator and participant of a repair."""
    local = lib.parse_json_rows(
        cluster.run_cql("SELECT JSON host_id, broadcast_address, data_center FROM system.local;")
    )
    peers = lib.parse_json_rows(cluster.run_cql("SELECT JSON host_id, peer, data_center FROM system.peers_v2;"))
    return lib.cluster_nodes(local, peers)


def _history_rows_by_node(cluster, table_id, node_ids):
    """The rows ecChronos wrote to ecchronos.repair_history for each node. CONSISTENCY ALL, because ecChronos writes
    with LOCAL_QUORUM and the row may not have reached the other datacenter yet."""
    rows = {}
    for node_id in node_ids:
        out = cluster.run_cql(
            "CONSISTENCY ALL; SELECT JSON repair_type, status, range_begin, range_end FROM ecchronos.repair_history "
            f"WHERE table_id={lib.require_uuid(table_id)} AND node_id={lib.require_uuid(node_id)};"
        )
        rows[node_id] = lib.parse_json_rows(out)
    return rows


def _history_rows(cluster):
    """The repair sessions Cassandra recorded for the test table in system_distributed.repair_history, with the repair
    they belong to, its coordinator, and the replicas that took part in the session.

    This is not a list of the repaired ranges. A session has one row for each of its ranges, but they all have the id of
    the session as key, so only the last range written is left. A node with vnodes repairs hundreds of ranges in a few
    sessions, so the ranges are read from the parent repair history, see _cassandra_repairs.
    """
    out = cluster.run_cql(
        "CONSISTENCY ALL; SELECT JSON id, parent_id, coordinator, participants, status FROM "
        f"system_distributed.repair_history WHERE keyspace_name='{KEYSPACE}' AND columnfamily_name='{TABLE}';"
    )
    return lib.parse_json_rows(out)


def _parent_rows(cluster, parent_ids):
    """The parent repairs of parent_ids in system_distributed.parent_repair_history: all the ranges that were requested
    and the ones that were repaired, and the options the repair was started with, such as primaryRange."""
    if not parent_ids:
        return []
    ids = ", ".join(lib.require_uuid(parent_id) for parent_id in parent_ids)
    out = cluster.run_cql(
        "CONSISTENCY ALL; SELECT JSON parent_id, requested_ranges, successful_ranges, options FROM "
        f"system_distributed.parent_repair_history WHERE parent_id IN ({ids});"
    )
    return lib.parse_json_rows(out)


def _cassandra_repairs(cluster):
    """The repairs of the test table that Cassandra recorded, as (repairs, sessions): the repairs with coordinator,
    ranges and options, see lib.parent_repairs, and the rows of their sessions, for who took part."""
    sessions = _history_rows(cluster)
    parents = _parent_rows(cluster, sorted({row["parent_id"] for row in sessions}))
    return lib.parent_repairs(sessions, parents), sessions


def _scheduled_repairs(cluster):
    """The repairs of the scheduled cycle, once every node has coordinated one that repaired all it asked for and
    nothing changes any more. Cassandra writes its history while and just after a repair, so a read straight after the
    last repair may not have all of it."""
    previous = {"repairs": None}

    def produce():
        repairs, _ = _cassandra_repairs(cluster)
        done = [repair for repair in repairs if repair["requested"] and repair["requested"] == repair["successful"]]
        for repair in repairs:
            if repair not in done:
                logger.info(
                    "Repair %s by %s has repaired %s of the %s ranges it requested so far",
                    repair["parent_id"],
                    repair["coordinator"],
                    len(repair["successful"]),
                    len(repair["requested"]),
                )
        stable = len({repair["coordinator"] for repair in done}) >= EXPECTED_NODES and done == previous["repairs"]
        previous["repairs"] = done
        return done if stable else None

    return _wait_until(produce, HISTORY_TIMEOUT_SECONDS, f"the repairs of {EXPECTED_NODES} coordinators in the history")


# --- locks held by the test -------------------------------------------------------


def _release_locks(cluster, resources, holder):
    """Release the locks holder holds. Locks someone else holds, or that expired, are left alone."""
    out = cluster.run_cql(lib.lock_delete_script(resources, holder))
    results = lib.lwt_results(out)
    logger.info("Released %s of %s locks held by the test", sum(results), len(resources))


def _hold_locks(cluster, resources, holder, ttl_seconds, require_all=True):
    """Take locks in ecchronos.lock the way ecChronos does. Returns how many were taken.

    With require_all every resource must end up held by the test: if some are held by someone else, the ones taken are
    released and the attempt is repeated until it works or LOCK_TAKE_TIMEOUT_SECONDS has passed. Without it, a
    resource that is already held by someone else counts as held, which is all that matters when the point is that
    nothing in the set is free.
    """
    deadline = time.monotonic() + LOCK_TAKE_TIMEOUT_SECONDS
    while True:
        out = cluster.run_cql(lib.lock_insert_script(resources, holder, ttl_seconds))
        results = lib.lwt_results(out)
        assert len(results) == len(resources), f"Expected {len(resources)} lock results, got {results} from {out!r}"
        if all(results) or not require_all:
            logger.info("Holding %s of %s locks, the rest are held by others", sum(results), len(resources))
            return sum(results)
        _release_locks(cluster, resources, holder)
        if time.monotonic() >= deadline:
            raise AssertionError(f"Could not take the locks {resources}, others hold {results}")
        logger.info("Locks %s are held by someone else, retrying in %ss", resources, LOCK_RETRY_SECONDS)
        time.sleep(LOCK_RETRY_SECONDS)


# --- on-demand repairs --------------------------------------------------------------


def _start_on_demand_repair(node_id=None, extra_args=()):
    """Run an all replicated ranges repair of the test table, on one node or, without node_id, on every node, with
    extra_args such as the datacenters to repair. Returns the job ids."""
    target = ["--node", node_id] if node_id else ["--all"]
    created = run_repair_json(
        ["--keyspace", KEYSPACE, "--table", TABLE, "--repair_type", "all_replicated_ranges"]
        + target
        + list(extra_args),
        container_name=CONTAINER_NAME,
    )
    irl.assert_all_repair_type(created, REPAIR_TYPE, "on-demand repair", KEYSPACE, TABLE)
    job_ids = [row["job_id"] for row in created]
    assert len(set(job_ids)) == len(job_ids), f"Duplicate job ids {job_ids}"
    # Every node repairs what it replicates, so there is exactly one job per node asked for and no more.
    expected_jobs = 1 if node_id else EXPECTED_NODES
    assert len(job_ids) == expected_jobs, f"Expected {expected_jobs} jobs, got {len(job_ids)}"
    hosts = {row["host_id"] for row in created}
    assert len(hosts) == expected_jobs, f"Expected the jobs on {expected_jobs} nodes, got {hosts}"
    if node_id:
        assert hosts == {node_id}, f"Asked for node {node_id}, got jobs on {hosts}"
    return job_ids


def _statuses(job_ids):
    rows = {
        row["job_id"]: row
        for row in get_repairs_json(
            ["--keyspace", KEYSPACE, "--table", TABLE, "-c", "50"], container_name=CONTAINER_NAME
        )
    }
    statuses = []
    for job_id in job_ids:
        row = rows.get(job_id)
        if row is not None:
            assert (
                row["repair_type"] == REPAIR_TYPE
            ), f"On-demand job {job_id} ran as {row['repair_type']}, expected {REPAIR_TYPE}"
        statuses.append(row["status"] if row is not None else None)
    return statuses


def _wait_for_completion(job_ids):
    def produce():
        statuses = _statuses(job_ids)
        failed = [status for status in statuses if status in TERMINAL_FAILURES]
        assert not failed, f"On-demand all replicated ranges repair ended in {failed}"
        logger.info("On-demand all replicated ranges repair: %s", statuses)
        return all(status == "COMPLETED" for status in statuses)

    started = time.monotonic()
    _wait_until(produce, ON_DEMAND_TIMEOUT_SECONDS, "the on-demand all replicated ranges repairs to complete")
    return time.monotonic() - started


def _assert_none_complete_for(job_ids, seconds, reason):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        statuses = _statuses(job_ids)
        finished = [status for status in statuses if status == "COMPLETED" or status in TERMINAL_FAILURES]
        assert not finished, f"The repair finished although {reason}: {statuses}"
        time.sleep(POLL_INTERVAL_SECONDS)
    logger.info("No repair finished in %ss while %s", seconds, reason)


def _block_window_seconds():
    """How long to watch a blocked repair: as long as an unhindered one needed, within limits."""
    unblocked = _STATE["unblocked_seconds"] or MIN_BLOCK_SECONDS
    return int(max(MIN_BLOCK_SECONDS, min(MAX_BLOCK_SECONDS, unblocked)))


def _repair_is_blocked_by(cluster, resource):
    """Hold resource, start an on-demand repair of the coordinator, and show that it does not complete until resource
    is released. The coordinator is in datacenter1, so a lock of datacenter2 is one the repair needs only because the
    replicas of the other datacenter take part."""
    window = _block_window_seconds()
    holder = str(uuid.uuid4())
    _hold_locks(cluster, [resource], holder, ttl_seconds=window + LOCK_TTL_MARGIN_SECONDS)
    try:
        job_ids = _start_on_demand_repair(_STATE["coordinator"]["host_id"])
        _assert_none_complete_for(job_ids, window, f"the lock {resource} is held")
    finally:
        _release_locks(cluster, [resource], holder)
    elapsed = _wait_for_completion(job_ids)
    logger.info("The repair completed %.0fs after %s was released", elapsed, resource)


def _repair_of_the_coordinator(cluster, extra_args):
    """Run an on-demand repair of the coordinator with extra_args, wait until it has completed and Cassandra has
    recorded every range of the table as repaired by it. Returns the repairs Cassandra recorded for it and the rows of
    their sessions.

    The repairs of this request are the ones that were not in the history before it was made. A window of time is not
    enough: the repair of the test before can have started within the margin left for clocks, and it repairs every
    range too, so it would be taken for this one."""
    address = _STATE["coordinator"]["address"]
    before, _ = _cassandra_repairs(cluster)
    earlier = {repair["parent_id"] for repair in before}

    job_ids = _start_on_demand_repair(_STATE["coordinator"]["host_id"], extra_args)
    _wait_for_completion(job_ids)

    def every_range_repaired():
        repairs, sessions = _cassandra_repairs(cluster)
        new = [r for r in repairs if r["parent_id"] not in earlier and r["coordinator"] == address]
        repaired = lib.repaired_ranges_by_coordinator(new).get(address, set())
        missing = lib.missing_ranges(_STATE["ranges"], repaired)
        if missing:
            logger.info("%s has not repaired %s of %s ranges yet", address, len(missing), len(_STATE["ranges"]))
            return None
        return new, sessions

    new, sessions = _wait_until(every_range_repaired, HISTORY_TIMEOUT_SECONDS, "the node to have repaired every range")
    wrong = lib.repairs_not_started_as(new, primaryRange="false", incremental="false")
    assert not wrong, f"Repairs started with other options: {[(k, v) for _, k, v in wrong]}"
    ids = {repair["parent_id"] for repair in new}
    return new, [row for row in sessions if row["parent_id"] in ids]


def _assert_repaired_datacenters(repairs, sessions, expected):
    """Cassandra was asked to repair exactly the datacenters expected, and only nodes of those took part."""
    for repair in repairs:
        assert (
            lib.data_centers_of(repair) == expected
        ), f"Repair {repair['parent_id']} had dataCenters {repair['options'].get('dataCenters')!r}, expected {expected}"
    taking_part = lib.participants_of(sessions)
    outside = {
        address
        for datacenter in set(DATACENTERS) - expected
        for address in lib.addresses_in(_STATE["nodes"], datacenter)
        if address in taking_part
    }
    assert not outside, f"Nodes of datacenters outside {expected} took part: {sorted(outside)}"
    return taking_part


# ==================================================================================
# Bring-up
# ==================================================================================


@pytest.mark.dependency(name="arr_install_cluster")
def test_install_cassandra_cluster(install_cassandra_cluster):
    assert install_cassandra_cluster.verify_node_count(EXPECTED_NODES)
    nodes = _cluster_nodes(install_cassandra_cluster)
    assert len(nodes) == EXPECTED_NODES, f"Expected {EXPECTED_NODES} nodes, got {nodes}"
    for datacenter in DATACENTERS:
        addresses = lib.addresses_in(nodes, datacenter)
        assert len(addresses) == EXPECTED_NODES_PER_DATACENTER, (
            f"Expected {EXPECTED_NODES_PER_DATACENTER} nodes in {datacenter}, got {addresses}. The test of one node "
            f"relies on every node of {DC1} replicating every range."
        )
    _STATE["nodes"] = nodes
    # The node the on-demand repairs of one node run on. Any node of datacenter1 replicates every range.
    coordinator = next(node for node in nodes if node["datacenter"] == DC1)
    _STATE["coordinator"] = coordinator
    logger.info("The on-demand repairs of one node run on %s", coordinator)

    irl.create_schema(install_cassandra_cluster, KEYSPACE, TABLE)
    # Data for the repairs to look at. The test does not make the replicas differ, it shows that the repairs ran.
    irl.write_data(install_cassandra_cluster, KEYSPACE, TABLE, rows=1000)
    _STATE["table_id"] = _create_table_id(install_cassandra_cluster)


@pytest.mark.dependency(name="arr_install_ecchronos", depends=["arr_install_cluster"])
def test_install_ecchronos_all_replicated_ranges(install_cassandra_cluster, test_environment):
    _STATE["started_at_ms"] = int(time.time() * 1000)
    _start_agent(install_cassandra_cluster, test_environment)
    schedules = _wait_for_schedules()
    assert len(schedules) == EXPECTED_SCHEDULES, f"Expected {EXPECTED_SCHEDULES} schedules, got {len(schedules)}"


# ==================================================================================
# Scheduled repair
# ==================================================================================


@pytest.mark.dependency(name="arr_all_all_replicated_ranges", depends=["arr_install_ecchronos"])
def test_all_schedules_are_all_replicated_ranges():
    schedules = _schedules()
    assert len(schedules) == EXPECTED_SCHEDULES, f"Expected {EXPECTED_SCHEDULES} schedules, got {len(schedules)}"
    irl.assert_all_repair_type(schedules, REPAIR_TYPE, "schedule", KEYSPACE, TABLE)
    node_ids = [schedule["node_id"] for schedule in schedules]
    assert len(set(node_ids)) == EXPECTED_SCHEDULES, f"Expected one schedule per node, got nodes {node_ids}"
    _STATE["node_ids"] = [lib.require_uuid(node_id) for node_id in node_ids]
    known = {node["host_id"] for node in _STATE["nodes"]}
    assert set(_STATE["node_ids"]) == known, f"The schedules are on nodes {node_ids}, the cluster has {known}"


@pytest.mark.dependency(name="arr_cycle", depends=["arr_all_all_replicated_ranges"])
def test_scheduled_cycle_completes():
    """Every node repairs everything it replicates once. Before that a schedule's last repair is an interval in the
    past, which is how a table that was never repaired looks, so a later time means a repair ran."""
    started_at = _STATE["started_at_ms"]

    def produce():
        schedules = _schedules()
        irl.assert_all_repair_type(schedules, REPAIR_TYPE, "schedule", KEYSPACE, TABLE)
        logger.info(
            "All replicated ranges %s.%s: %s",
            KEYSPACE,
            TABLE,
            [(s["status"], s["last_repaired_at_in_ms"] >= started_at, s["repaired_ratio"]) for s in schedules],
        )
        if len(schedules) < EXPECTED_SCHEDULES:
            return None
        done = all(s["last_repaired_at_in_ms"] >= started_at and s["repaired_ratio"] >= 1.0 for s in schedules)
        return schedules if done else None

    schedules = _wait_until(produce, CYCLE_TIMEOUT_SECONDS, "every node to complete an all replicated ranges repair")
    for schedule in schedules:
        assert schedule["status"] in irl.HEALTHY_STATUSES, f"{schedule['node_id']} is {schedule['status']}"


@pytest.mark.dependency(name="arr_history", depends=["arr_cycle"])
def test_repairs_are_recorded_as_all_replicated_ranges_history(install_cassandra_cluster):
    """ecChronos kept the history apart from the repair state of vnodes and from PRIMARY_RANGE, and Cassandra repaired
    everything each node replicates: every range was repaired by every replica of it, where a primary range repair
    repairs it once."""
    node_ids = _STATE["node_ids"]
    table_id = _STATE["table_id"]
    cluster = install_cassandra_cluster

    def ecchronos_history_ok():
        problems = lib.history_problems(_history_rows_by_node(cluster, table_id, node_ids), REPAIR_TYPE)
        if problems:
            logger.info("ecchronos.repair_history is not complete yet: %s", problems)
        return not problems

    _wait_until(ecchronos_history_ok, HISTORY_TIMEOUT_SECONDS, f"{REPAIR_TYPE} rows in ecchronos.repair_history")

    repairs = _scheduled_repairs(cluster)
    # The options ecChronos sent are the ones Cassandra started the repairs with: not primary range, not incremental.
    wrong = lib.repairs_not_started_as(repairs, primaryRange="false", incremental="false")
    assert not wrong, f"Repairs started with other options: {[(r['coordinator'], k, v) for r, k, v in wrong]}"

    by_coordinator = lib.repaired_ranges_by_coordinator(repairs)
    assert (
        len(by_coordinator) == EXPECTED_NODES
    ), f"Expected {EXPECTED_NODES} coordinators, got {sorted(by_coordinator)}"
    ring = set().union(*by_coordinator.values())
    assert ring, "No token ranges were repaired"
    logger.info(
        "The table has %s token ranges, repaired by %s", len(ring), {a: len(r) for a, r in by_coordinator.items()}
    )

    # Every node of datacenter1 replicates every range, so it repaired all of them.
    datacenter1 = set(lib.addresses_in(_STATE["nodes"], DC1))
    datacenter2 = set(lib.addresses_in(_STATE["nodes"], DC2))
    for address in sorted(datacenter1):
        assert by_coordinator[address] == ring, (
            f"{address} of {DC1} repaired {len(by_coordinator[address])} of the {len(ring)} ranges of the table, "
            f"and all of them are replicated by it"
        )

    # Every range has two replicas in datacenter1 and one in datacenter2, and each of them repaired it. A primary range
    # repair would give it one coordinator.
    odd = {
        token_range: sorted(who)
        for token_range, who in lib.coordinators_of_ranges(by_coordinator).items()
        if not (datacenter1 <= who and len(who & datacenter2) == 1)
    }
    assert (
        not odd
    ), f"{len(odd)} of {len(ring)} ranges were not repaired by both nodes of {DC1} and one of {DC2}: {list(odd.items())[:3]}"

    # The reference for the repairs of one node below: every range of the table.
    _STATE["ranges"] = ring


@pytest.mark.dependency(name="arr_restart", depends=["arr_history"])
def test_restart_reads_the_last_repair_from_history(install_cassandra_cluster, test_environment):
    """Without the history, a restarted agent would take the table for never repaired and repair it again. The history
    is read for the repair type of the job, so a primary range row would not do."""
    before = {s["node_id"]: s["last_repaired_at_in_ms"] for s in _schedules()}
    assert len(before) == EXPECTED_SCHEDULES

    _start_agent(install_cassandra_cluster, test_environment)
    schedules = _wait_for_schedules()

    for schedule in schedules:
        node_id = schedule["node_id"]
        assert schedule["repaired_ratio"] >= 1.0, f"{node_id} was not read as repaired after the restart: {schedule}"
        assert schedule["last_repaired_at_in_ms"] >= before[node_id] - RESTART_TOLERANCE_MS, (
            f"{node_id} was last repaired at {before[node_id]} before the restart but at "
            f"{schedule['last_repaired_at_in_ms']} after it"
        )


# ==================================================================================
# On-demand repair
# ==================================================================================


@pytest.mark.dependency(name="arr_one_node", depends=["arr_restart"])
def test_one_node_repairs_every_range_and_involves_the_other_datacenter(install_cassandra_cluster):
    """A repair of one node of datacenter1 repairs the whole table, with the nodes of datacenter2 as participants. So
    the nodes of one datacenter, or of one ecChronos instance, are enough to repair a table."""
    cluster = install_cassandra_cluster
    coordinator = _STATE["coordinator"]
    address = coordinator["address"]
    other_datacenter = lib.addresses_in(_STATE["nodes"], DC2)
    # The repairs of this request are the ones that were not in the history before it, see _repair_of_the_coordinator.
    before, _ = _cassandra_repairs(cluster)
    earlier = {repair["parent_id"] for repair in before}

    job_ids = _start_on_demand_repair(coordinator["host_id"])
    _STATE["unblocked_seconds"] = _wait_for_completion(job_ids)

    def every_range_repaired():
        repairs, sessions = _cassandra_repairs(cluster)
        new = [repair for repair in repairs if repair["parent_id"] not in earlier]
        repaired = lib.repaired_ranges_by_coordinator([r for r in new if r["coordinator"] == address]).get(
            address, set()
        )
        missing = lib.missing_ranges(_STATE["ranges"], repaired)
        if missing:
            logger.info("%s has not repaired %s of %s ranges yet", address, len(missing), len(_STATE["ranges"]))
            return None
        return new, sessions

    new, sessions = _wait_until(
        every_range_repaired, HISTORY_TIMEOUT_SECONDS, "the one node to have repaired every range"
    )

    # Nobody but the node that was asked repaired anything, so it is that node alone that covered the table.
    assert {repair["coordinator"] for repair in new} == {address}, f"Coordinators: {[r['coordinator'] for r in new]}"
    wrong = lib.repairs_not_started_as(new, primaryRange="false", incremental="false")
    assert not wrong, f"Repairs started with other options: {[(k, v) for _, k, v in wrong]}"

    # Every range has a replica in datacenter2, and it took part in the session that repaired the range.
    ids = {repair["parent_id"] for repair in new}
    own_sessions = [row for row in sessions if row["parent_id"] in ids]
    left_out = lib.rows_without_participant_in(own_sessions, other_datacenter)
    assert not left_out, f"Sessions without a node of {DC2} as participant, {other_datacenter}: {left_out}"
    taking_part = lib.participants_of(own_sessions)
    assert set(other_datacenter) <= taking_part, f"Of the nodes of {DC2} only {taking_part} took part"
    logger.info("%s repaired %s ranges with %s taking part", address, len(_STATE["ranges"]), sorted(taking_part))


@pytest.mark.dependency(name="arr_all_nodes", depends=["arr_one_node"])
def test_on_demand_repair_of_all_nodes_is_not_coordinated_with_vnode_repair(install_cassandra_cluster):
    """One job for every node and no more, and with every lock a vnode repair can take held, they all complete."""
    resources = lib.vnode_lock_resources(_STATE["node_ids"], DATACENTERS)
    holder = str(uuid.uuid4())
    taken = _hold_locks(
        install_cassandra_cluster,
        resources,
        holder,
        ttl_seconds=ON_DEMAND_TIMEOUT_SECONDS + LOCK_TTL_MARGIN_SECONDS,
        require_all=False,
    )
    assert taken > 0, "The test took none of the vnode locks, so it proves nothing"
    try:
        job_ids = _start_on_demand_repair()
        elapsed = _wait_for_completion(job_ids)
    finally:
        _release_locks(install_cassandra_cluster, resources, holder)
    logger.info("The repairs of all nodes completed in %.0fs with the vnode locks held", elapsed)


# ==================================================================================
# Locks
# ==================================================================================


@pytest.mark.dependency(name="arr_table_lock", depends=["arr_all_nodes"])
def test_on_demand_repair_needs_the_table_lock(install_cassandra_cluster):
    """The table lock is the one incremental repair and primary range repair take, so they exclude each other."""
    table_lock = lib.primary_range_lock_resources(KEYSPACE, TABLE, DATACENTERS)[0]
    _repair_is_blocked_by(install_cassandra_cluster, table_lock)


@pytest.mark.dependency(name="arr_first_dc_lock", depends=["arr_all_nodes"])
def test_on_demand_repair_needs_the_lock_of_the_datacenter_of_the_coordinator(install_cassandra_cluster):
    resource = lib.primary_range_lock_resources(KEYSPACE, TABLE, DATACENTERS)[1]
    _repair_is_blocked_by(install_cassandra_cluster, resource)


@pytest.mark.dependency(name="arr_second_dc_lock", depends=["arr_all_nodes"])
def test_on_demand_repair_needs_the_lock_of_the_other_datacenter(install_cassandra_cluster):
    """The coordinator is in datacenter1, but the replicas in datacenter2 take part, so that datacenter is locked too."""
    resource = lib.primary_range_lock_resources(KEYSPACE, TABLE, DATACENTERS)[2]
    _repair_is_blocked_by(install_cassandra_cluster, resource)


# ==================================================================================
# Datacenters of an on-demand repair
# ==================================================================================
# The datacenters of the request replace the configuration. The test agent has none configured, so without them a repair
# involves both datacenters, as test_one_node_repairs_every_range_and_involves_the_other_datacenter shows.


@pytest.mark.dependency(name="arr_local_dc", depends=["arr_all_nodes"])
def test_on_demand_repair_of_the_local_datacenter_only(install_cassandra_cluster):
    """--random_datacenters 0 repairs the datacenter of the coordinator and nothing else: Cassandra got that one as the
    dataCenters option, no node of the other datacenter took part, and every range was still repaired, since every node
    of datacenter1 replicates all of them."""
    repairs, sessions = _repair_of_the_coordinator(install_cassandra_cluster, ["--random_datacenters", "0"])

    taking_part = _assert_repaired_datacenters(repairs, sessions, {DC1})

    own = _STATE["coordinator"]["address"]
    others = set(lib.addresses_in(_STATE["nodes"], DC1)) - {own}
    assert (
        others <= taking_part
    ), f"The other nodes of {DC1}, {sorted(others)}, did not take part: {sorted(taking_part)}"


@pytest.mark.dependency(name="arr_local_dc_lock", depends=["arr_local_dc"])
def test_on_demand_repair_of_the_local_datacenter_does_not_need_the_lock_of_the_other_datacenter(
    install_cassandra_cluster,
):
    """A repair only locks the datacenters it involves. With the lock of datacenter2 held, which blocks a repair of both
    datacenters, see test_on_demand_repair_needs_the_lock_of_the_other_datacenter, a repair of datacenter1 completes."""
    cluster = install_cassandra_cluster
    resource = lib.primary_range_lock_resources(KEYSPACE, TABLE, DATACENTERS)[2]
    holder = str(uuid.uuid4())
    _hold_locks(cluster, [resource], holder, ttl_seconds=ON_DEMAND_TIMEOUT_SECONDS + LOCK_TTL_MARGIN_SECONDS)
    try:
        job_ids = _start_on_demand_repair(_STATE["coordinator"]["host_id"], ["--random_datacenters", "0"])
        elapsed = _wait_for_completion(job_ids)
    finally:
        _release_locks(cluster, [resource], holder)
    logger.info("The repair of %s completed in %.0fs while the lock of %s was held", DC1, elapsed, DC2)


@pytest.mark.dependency(name="arr_listed_dc", depends=["arr_all_nodes"])
def test_on_demand_repair_of_a_listed_datacenter(install_cassandra_cluster):
    """--datacenters datacenter2 repairs datacenter2 besides the datacenter of the coordinator, which is always there:
    Cassandra got both, and every range had a node of datacenter2 as participant."""
    repairs, sessions = _repair_of_the_coordinator(install_cassandra_cluster, ["--datacenters", DC2])

    taking_part = _assert_repaired_datacenters(repairs, sessions, {DC1, DC2})

    other_datacenter = lib.addresses_in(_STATE["nodes"], DC2)
    left_out = lib.rows_without_participant_in(sessions, other_datacenter)
    assert not left_out, f"Sessions without a node of {DC2} as participant, {other_datacenter}: {left_out}"
    assert set(other_datacenter) <= taking_part, f"Of the nodes of {DC2} only {taking_part} took part"


@pytest.mark.dependency(name="arr_unknown_dc", depends=["arr_all_nodes"])
def test_on_demand_repair_of_a_datacenter_that_does_not_exist_repairs_the_local_one(install_cassandra_cluster):
    """A misspelled datacenter is left out and the repair is as for the local datacenter alone, instead of failing or
    repairing something else."""
    repairs, sessions = _repair_of_the_coordinator(install_cassandra_cluster, ["--datacenters", "no_such_datacenter"])

    _assert_repaired_datacenters(repairs, sessions, {DC1})


@pytest.mark.dependency(name="arr_dc_needs_type", depends=["arr_install_ecchronos"])
def test_datacenters_need_the_all_replicated_ranges_repair_type():
    """The agent refuses datacenters for another repair type, and for both kinds at once, with no job started."""
    jobs_before = {
        row["job_id"]
        for row in get_repairs_json(
            ["--keyspace", KEYSPACE, "--table", TABLE, "-c", "50"], container_name=CONTAINER_NAME
        )
    }
    node = _STATE["coordinator"]["host_id"]
    for repair_type in ("vnode", "primary_range", "incremental"):
        for option in (["--datacenters", DC2], ["--random_datacenters", "1"]):
            out, exit_code = run_ecctool(
                ["run-repair", "--node", node, "--keyspace", KEYSPACE, "--table", TABLE, "--repair_type", repair_type]
                + option,
                container_name=CONTAINER_NAME,
            )
            assert exit_code != 0, f"{repair_type} {option} was accepted: {out!r}"
    out, exit_code = run_ecctool(
        ["run-repair", "--node", node, "--repair_type", "all_replicated_ranges"]
        + ["--datacenters", DC2, "--random_datacenters", "1"],
        container_name=CONTAINER_NAME,
    )
    assert exit_code != 0, f"Both kinds of datacenters were accepted: {out!r}"
    jobs_after = {
        row["job_id"]
        for row in get_repairs_json(
            ["--keyspace", KEYSPACE, "--table", TABLE, "-c", "50"], container_name=CONTAINER_NAME
        )
    }
    assert jobs_after == jobs_before, f"Jobs were started: {jobs_after - jobs_before}"


# ==================================================================================
# Two slots for the datacenter locks
# ==================================================================================
# The agent is started again with single_session_locks_per_datacenter: 2, which is the second configuration of this
# suite. Every test above ran with the default of one slot, where holding slot 1 of a lock blocks a repair.
# Whether two repairs of different tables run at the same time is not tested with real repairs: it depends on when each
# node looks for work, so a cluster would show it only by chance. TestSingleSessionLockSlots shows it for the locks.

TWO_SLOTS = 2
SLOTS = list(range(1, TWO_SLOTS + 1))


@pytest.mark.dependency(name="arr_two_slots", depends=["arr_all_nodes"])
def test_agent_started_with_two_slots_has_them(install_cassandra_cluster, test_environment):
    """The option of ecc.yml reaches the agent, which says so when it is asked for its configuration."""
    _start_agent(install_cassandra_cluster, test_environment, single_session_locks_per_datacenter=TWO_SLOTS)
    _wait_for_schedules()

    out, exit_code = run_ecctool(["config"], container_name=CONTAINER_NAME)

    assert exit_code == 0, f"ecctool config failed: {out!r}"
    config = json.loads(out.decode("utf-8"))
    assert config["single_session_locks_per_datacenter"] == TWO_SLOTS, config


@pytest.mark.dependency(name="arr_two_slots_one_held", depends=["arr_two_slots"])
def test_repair_completes_with_the_first_slot_of_every_datacenter_held(install_cassandra_cluster):
    """With one slot, holding it blocks the repair, as test_on_demand_repair_needs_the_lock_of_the_datacenter_of_the_
    coordinator shows. With two, the repair takes the second slot of each datacenter and completes."""
    cluster = install_cassandra_cluster
    resources = lib.data_center_lock_resources(DATACENTERS, [1])
    holder = str(uuid.uuid4())
    _hold_locks(cluster, resources, holder, ttl_seconds=ON_DEMAND_TIMEOUT_SECONDS + LOCK_TTL_MARGIN_SECONDS)
    try:
        job_ids = _start_on_demand_repair(_STATE["coordinator"]["host_id"])
        elapsed = _wait_for_completion(job_ids)
    finally:
        _release_locks(cluster, resources, holder)
    logger.info("The repair completed in %.0fs with slot 1 of %s held", elapsed, DATACENTERS)


@pytest.mark.dependency(name="arr_two_slots_all_held", depends=["arr_two_slots"])
def test_repair_needs_a_free_slot_in_every_datacenter_it_involves(install_cassandra_cluster):
    """Both slots of datacenter2 are held and datacenter1 is free: the repair involves both datacenters, so it waits,
    and completes when a slot is released. There are two slots and no more."""
    cluster = install_cassandra_cluster
    resources = lib.data_center_lock_resources([DC2], SLOTS)
    window = _block_window_seconds()
    holder = str(uuid.uuid4())
    _hold_locks(cluster, resources, holder, ttl_seconds=window + LOCK_TTL_MARGIN_SECONDS)
    try:
        job_ids = _start_on_demand_repair(_STATE["coordinator"]["host_id"])
        _assert_none_complete_for(job_ids, window, f"every slot of {DC2} is held")
    finally:
        _release_locks(cluster, resources, holder)
    elapsed = _wait_for_completion(job_ids)
    logger.info("The repair completed %.0fs after the slots of %s were released", elapsed, DC2)
