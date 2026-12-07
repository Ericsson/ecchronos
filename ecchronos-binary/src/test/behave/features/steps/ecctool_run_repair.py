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

from behave import when  # pylint: disable=no-name-in-module
from ecc_step_library.common import handle_repair_output, run_ecctool


def run_ecc_run_repair(context, params):
    run_ecctool(context, ["run-repair"] + params)


@when("we run repair for keyspace {keyspace} and table {table}")
def step_run_repair(context, keyspace, table):
    run_ecc_run_repair(context, ["--keyspace", keyspace, "--table", table, "--all"])
    handle_repair_output(context)


@when("we run invalid repair for keyspace {keyspace} and table {table}")
def step_run_invalid_repair(context, keyspace, table):
    run_ecc_run_repair(context, ["--keyspace", keyspace, "--table", table])
    handle_repair_output(context)


@when("we run repair for keyspace {keyspace}")
def step_run_repair_keyspace(context, keyspace):
    run_ecc_run_repair(context, ["--keyspace", keyspace, "--all"])
    handle_repair_output(context)


@when("we run repair")
def step_run_repair_cluster(context):
    run_ecc_run_repair(context, ["--all"])
    handle_repair_output(context)


@when("we run local repair for keyspace {keyspace} and table {table} with type {repair_type}")
def step_run_local_repair(context, keyspace, table, repair_type):
    run_ecc_run_repair(
        context, ["-n", context.nodeid, "--keyspace", keyspace, "--table", table, "--repair_type", repair_type]
    )
    handle_repair_output(context)


def run_local_datacenter_repair(context, keyspace, table, repair_type, datacenter_params):
    run_ecc_run_repair(
        context,
        ["-n", context.nodeid, "--keyspace", keyspace, "--table", table, "--repair_type", repair_type]
        + datacenter_params,
    )
    handle_repair_output(context)


@when(
    "we run local datacenter repair for keyspace {keyspace} and table {table} with type {repair_type} "
    "and datacenters {datacenters}"
)
def step_run_local_repair_with_datacenters(context, keyspace, table, repair_type, datacenters):
    run_local_datacenter_repair(context, keyspace, table, repair_type, ["--datacenters", datacenters])


@when(
    "we run local datacenter repair for keyspace {keyspace} and table {table} with type {repair_type} "
    "and random datacenters {number}"
)
def step_run_local_repair_with_random_datacenters(context, keyspace, table, repair_type, number):
    run_local_datacenter_repair(context, keyspace, table, repair_type, ["--random_datacenters", number])


@when(
    "we run local datacenter repair for keyspace {keyspace} and table {table} with type {repair_type} "
    "and both datacenter options"
)
def step_run_local_repair_with_both_datacenter_options(context, keyspace, table, repair_type):
    run_local_datacenter_repair(
        context, keyspace, table, repair_type, ["--datacenters", "datacenter2", "--random_datacenters", "1"]
    )


@when("we run twcs repair for keyspace {keyspace} and table {table} with type {repair_type}")
def step_run_twcs_repair(context, keyspace, table, repair_type):
    run_ecc_run_repair(
        context,
        [
            "-n",
            context.nodeid,
            "--keyspace",
            keyspace,
            "--table",
            table,
            "--repair_type",
            repair_type,
            "--forceRepairTWCS",
        ],
    )
    handle_repair_output(context)


@when("we run enabled repair for keyspace {keyspace} and table {table} with type {repair_type}")
def step_run_enabled_repair(context, keyspace, table, repair_type):
    run_ecc_run_repair(
        context,
        [
            "-n",
            context.nodeid,
            "--keyspace",
            keyspace,
            "--table",
            table,
            "--repair_type",
            repair_type,
            "--forceRepairDisabled",
        ],
    )
    handle_repair_output(context)


@when("we run local repair for keyspace {keyspace}")
def step_run_local_repair_for_keyspace(context, keyspace):
    run_ecc_run_repair(context, ["-n", context.nodeid, "--keyspace", keyspace])
    handle_repair_output(context)


@when("we run local repair")
def step_run_local_repair_cluster(context):
    #    run_ecc_run_repair(context, ["--local"])
    run_ecc_run_repair(context, ["-n", context.nodeid])
    handle_repair_output(context)
