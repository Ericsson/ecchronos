#!/usr/bin/env python3
#
# Copyright 2024 Telefonaktiebolaget LM Ericsson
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

import re
import tempfile

import yaml

import global_variables as global_vars


class EcchronosConfig:
    def __init__(
        self,
        datacenter_aware=None,
        local_dc=global_vars.DC1,
        agent_type=global_vars.DEFAULT_AGENT_TYPE,
        initial_contact_point=global_vars.DEFAULT_INITIAL_CONTACT_POINT,
        instance_name=global_vars.DEFAULT_INSTANCE_NAME,
        schedule_interval_time=None,
        schedule_interval_unit=None,
        schedule_initial_delay_time=None,
        schedule_initial_delay_unit=None,
        soak_keyspaces=None,
        debug_logging=False,
        debug_loggers=None,
        repair_type=None,
        schedule_keyspaces=None,
        single_session_locks_per_datacenter=None,
    ):
        self.container_mounts = {}
        self.datacenter_aware = (
            [{"name": global_vars.DC1}, {"name": global_vars.DC2}] if datacenter_aware is None else datacenter_aware
        )
        self.local_dc = local_dc
        self.agent_type = agent_type
        self.initial_contact_point = initial_contact_point
        self.instance_name = instance_name

        self.schedule_interval_time = schedule_interval_time
        self.schedule_interval_unit = schedule_interval_unit
        self.schedule_initial_delay_time = schedule_initial_delay_time
        self.schedule_initial_delay_unit = schedule_initial_delay_unit

        # Soak-test support: a list of keyspace schedule definitions (same shape as the
        # entries returned by _default_test_schedule_keyspaces) that are appended to the
        # schedule configuration. Used to give a dedicated soak keyspace a short repair
        # interval so many repair cycles run within a multi-hour soak window.
        self.soak_keyspaces = soak_keyspaces

        # When True, run the agent at DEBUG log level and ensure the debug log file is
        # written into the mounted log directory so it is captured as a host artifact.
        self.debug_logging = debug_logging

        # Extra logger names (e.g. Cassandra driver packages) to run at DEBUG, written only to the
        # ecc.debug.log file in the mounted log directory. Independent of debug_logging, so the
        # agent's own packages stay at their normal level unless debug_logging is also set.
        self.debug_loggers = list(debug_loggers) if debug_loggers else []

        # Global default repair type written into ecc.yml (repair.repair_type). When set,
        # every table without an explicit per-table repair_type inherits this type. Used
        # by the incremental-repair tests to make incremental the instance-wide default.
        self.repair_type = repair_type

        # When provided, fully replaces the schedule.yml 'keyspaces' list instead of using
        # the mixed default from _default_test_schedule_keyspaces. Lets a test declare its
        # own set of keyspaces/tables (e.g. all tables with repair_type incremental).
        self.schedule_keyspaces = schedule_keyspaces

        # Number of slots of the datacenter locks of the primary_range and all_replicated_ranges repair types, written
        # as lock_factory.cas.single_session_locks_per_datacenter. The agent's own default (1) is used when None.
        self.single_session_locks_per_datacenter = single_session_locks_per_datacenter

    def modify_configuration(self):
        self._modify_ecc_yaml_file()
        self._modify_security_yaml_file()
        self._modify_application_yaml_file()
        self._modify_schedule_configuration()
        self._uncomment_head_options()
        self._modify_logback_configuration()

        self.container_mounts["certificates"] = {
            "host": global_vars.CERTIFICATE_DIRECTORY,
            "container": global_vars.CONTAINER_CERTIFICATE_PATH,
        }

        self.container_mounts["logs"] = {
            "host": f"{global_vars.HOST_LOGS_PATH}/{self.instance_name}",
            "container": global_vars.CONTAINER_LOGS_PATH,
        }

    def _modify_ecc_yaml_file(self):
        data = self._read_yaml_data(global_vars.ECC_YAML_FILE_PATH)
        data = self._modify_connection_configuration(data)
        data = self._modify_scheduler_configuration(data)
        data = self._modify_twcs_configuration(data)
        data = self._modify_lock_factory_configuration(data)

        if global_vars.JOLOKIA_ENABLED == "true":
            data = self._modify_jolokia_configuration(data)

        self.container_mounts["ecc"] = {
            "host": self.write_tmp(data),
            "container": global_vars.CONTAINER_ECC_YAML_PATH,
        }

    def _modify_connection_configuration(self, data):
        data["connection"]["cql"]["contactPoints"] = [{"host": self.initial_contact_point, "port": 9042}]
        data["connection"]["cql"]["datacenterAware"]["datacenters"] = self.datacenter_aware
        data["connection"]["cql"]["instanceName"] = self.instance_name
        data["connection"]["cql"]["localDatacenter"] = self.local_dc
        return data

    def _modify_scheduler_configuration(self, data):
        return data

    def _modify_lock_factory_configuration(self, data):
        if self.single_session_locks_per_datacenter is not None:
            cas = data.setdefault("lock_factory", {}).setdefault("cas", {})
            cas["single_session_locks_per_datacenter"] = self.single_session_locks_per_datacenter
        return data

    def _modify_twcs_configuration(self, data):
        data["repair"]["ignore_twcs_tables"] = True
        if self.repair_type is not None:
            # Global default repair type (ecc.yml repair.repair_type); tables inherit it
            # unless they override repair_type in schedule.yml.
            data["repair"]["repair_type"] = self.repair_type
        return data

    def _modify_jolokia_configuration(self, data):
        data["connection"]["jmx"]["jolokia"]["enabled"] = True
        if global_vars.PEM_ENABLED == "true":
            data["connection"]["jmx"]["jolokia"]["port"] = 8443
            data["connection"]["jmx"]["jolokia"]["usePem"] = True
        return data

    def _modify_security_yaml_file(self):
        data = self._read_yaml_data(global_vars.SECURITY_YAML_FILE_PATH)
        if global_vars.LOCAL != "true":
            data = self._modify_security_configuration(data)
        else:
            data = self._modify_cql_configuration(data)

        self.container_mounts["security"] = {
            "host": self.write_tmp(data),
            "container": global_vars.CONTAINER_SECURITY_YAML_PATH,
        }

    def _modify_security_configuration(self, data):
        data["cql"]["credentials"]["enabled"] = True
        data["cql"]["credentials"]["username"] = "eccuser"
        data["cql"]["credentials"]["password"] = "eccpassword"

        data["cql"]["tls"]["enabled"] = True
        data["cql"]["tls"]["keystore"] = f"{global_vars.CONTAINER_CERTIFICATE_PATH}/.keystore"
        data["cql"]["tls"]["keystore_password"] = "ecctest"
        data["cql"]["tls"]["truststore"] = f"{global_vars.CONTAINER_CERTIFICATE_PATH}/.truststore"
        data["cql"]["tls"]["truststore_password"] = "ecctest"

        data["jmx"]["credentials"]["enabled"] = True
        data["jmx"]["credentials"]["username"] = "cassandra"
        data["jmx"]["credentials"]["password"] = "cassandra"
        data["jmx"]["tls"]["enabled"] = True

        if global_vars.PEM_ENABLED != "true":
            data["jmx"]["tls"]["keystore"] = f"{global_vars.CONTAINER_CERTIFICATE_PATH}/.keystore"
            data["jmx"]["tls"]["keystore_password"] = "ecctest"
            data["jmx"]["tls"]["truststore"] = f"{global_vars.CONTAINER_CERTIFICATE_PATH}/.truststore"
            data["jmx"]["tls"]["truststore_password"] = "ecctest"
        else:
            data["jmx"]["tls"]["certificate"] = f"{global_vars.CONTAINER_CERTIFICATE_PATH}/pem/clientcert.crt"
            data["jmx"]["tls"][
                "certificate_private_key"
            ] = f"{global_vars.CONTAINER_CERTIFICATE_PATH}/pem/clientkey.pem"
            data["jmx"]["tls"]["trust_certificate"] = f"{global_vars.CONTAINER_CERTIFICATE_PATH}/pem/serverca.crt"
            data["jmx"]["tls"]["algorithm"] = "RSA"
        return data

    def _modify_cql_configuration(self, data):
        data["cql"]["credentials"]["enabled"] = True
        data["cql"]["credentials"]["username"] = "cassandra"
        data["cql"]["credentials"]["password"] = "cassandra"
        return data

    def _modify_application_yaml_file(self):
        data = self._read_yaml_data(global_vars.APPLICATION_YAML_FILE_PATH)
        if global_vars.LOCAL != "true":
            data = self._modify_application_configuration(data)

        data = self._modify_spring_doc_configuration(data)

        self.container_mounts["application"] = {
            "host": self.write_tmp(data),
            "container": global_vars.CONTAINER_APPLICATION_YAML_PATH,
        }

    def _modify_application_configuration(self, data):
        data.setdefault("server", {}).setdefault("ssl", {})

        data["server"]["ssl"]["enabled"] = True
        data["server"]["ssl"]["key-store"] = f"{global_vars.CONTAINER_CERTIFICATE_PATH}/serverkeystore"
        data["server"]["ssl"]["key-store-password"] = "ecctest"
        data["server"]["ssl"]["key-store-type"] = "PKCS12"
        data["server"]["ssl"]["key-alias"] = "1"
        data["server"]["ssl"]["trust-store"] = f"{global_vars.CONTAINER_CERTIFICATE_PATH}/servertruststore"
        data["server"]["ssl"]["trust-store-password"] = "ecctest"
        data["server"]["ssl"]["client-auth"] = "need"
        return data

    def _modify_spring_doc_configuration(self, data):
        data["springdoc"]["api-docs"]["enabled"] = True
        data["springdoc"]["api-docs"]["show-actuator"] = True
        return data

    def _uncomment_head_options(self):
        pattern = re.compile(r"^#\s*(-X.*)")
        with open(global_vars.JVM_OPTIONS_FILE_PATH, "r", encoding="utf-8") as file:
            lines = file.readlines()

        result = [pattern.match(line).group(1) + "\n" if pattern.match(line) else line for line in lines]

        self.container_mounts["jvm"] = {
            "host": self.write_tmp(result, ".options"),
            "container": global_vars.CONTAINER_JVM_OPTION_PATH,
        }

    def _modify_logback_configuration(self):
        with open(global_vars.LOGBACK_FILE_PATH, "r", encoding="utf-8") as file:
            lines = file.readlines()

        pattern = re.compile(r'^(\s*)(<appender-ref ref="STDOUT" />)\s*$')
        result = []

        for line in lines:
            match = pattern.match(line)
            if match:
                result.append(f"{match.group(1)}<!-- {match.group(2)} -->\n")
            else:
                result.append(line)

        if self.debug_logging or self.debug_loggers:
            result = self._apply_debug_logging(result, self.debug_logging, self.debug_loggers)

        self.container_mounts["logback"] = {
            "host": self.write_tmp(result, ".xml"),
            "container": global_vars.CONTAINER_LOGBACK_FILE_PATH,
        }

    # Base package for ecChronos's own code. DEBUG is enabled only for this logger so
    # dependency libraries (Cassandra driver, Netty, Spring, Caffeine, ...) stay at the
    # root INFO level.
    ECCHRONOS_LOGGER = "com.ericsson.bss.cassandra.ecchronos"

    @staticmethod
    def _apply_debug_logging(lines, ecchronos_debug=True, extra_loggers=()):
        """Enable DEBUG logging for ecChronos only, captured as a host artifact.

        - Redirect the FILE_DEBUG appender's file (and rolling pattern) into the mounted
          container log directory, so ecc.debug.log lands on the host alongside ecc.log.
        - Add a dedicated logger for the ecChronos package at DEBUG that writes to the
          FILE_DEBUG appender. The root logger stays at INFO, so dependency libraries are
          NOT switched to DEBUG. (The default config defines FILE_DEBUG but never
          references it; this is the only reference, scoped to ecChronos.)
        """
        debug_file = f"{global_vars.CONTAINER_LOGS_PATH}/ecc.debug.log"
        text = "".join(lines)

        # Point the debug appender at the mounted log dir (file + rolling pattern).
        text = text.replace("<file>ecc.debug.log</file>", f"<file>{debug_file}</file>")
        text = text.replace(
            "<fileNamePattern>ecc.debug.log.%d{yyyy-MM-dd}.%i.gz</fileNamePattern>",
            f"<fileNamePattern>{debug_file}.%d{{yyyy-MM-dd}}.%i.gz</fileNamePattern>",
        )

        # Add a package-scoped DEBUG logger wired to FILE_DEBUG, just before <root>.
        # additivity="false" keeps ecChronos DEBUG lines out of the INFO appenders.
        loggers = ""
        if ecchronos_debug:
            loggers += (
                f'    <logger name="{EcchronosConfig.ECCHRONOS_LOGGER}" level="DEBUG" additivity="false">\n'
                f'        <appender-ref ref="FILE_DEBUG" />\n'
                f'        <appender-ref ref="FILE_INFO" />\n'
                f"    </logger>\n\n"
            )
        # Extra loggers (e.g. driver topology handling) go to the debug file only.
        for name in extra_loggers:
            loggers += (
                f'    <logger name="{name}" level="DEBUG" additivity="false">\n'
                f'        <appender-ref ref="FILE_DEBUG" />\n'
                f"    </logger>\n\n"
            )
        text = text.replace("    <root ", loggers + "    <root ", 1)

        # Return as a single-element list; write_tmp writelines() this verbatim, preserving
        # the full document (including the closing </configuration> tag).
        return [text]

    def _has_schedule_overrides(self):
        return any(
            value is not None
            for value in (
                self.schedule_interval_time,
                self.schedule_interval_unit,
                self.schedule_initial_delay_time,
                self.schedule_initial_delay_unit,
            )
        )

    def _default_test_schedule_keyspaces(self):
        return [
            {
                "name": "test",
                "tables": [
                    {
                        "name": "table1",
                        "interval": {"time": 1, "unit": "days"},
                        "initial_delay": {"time": 1, "unit": "hours"},
                        "unwind_ratio": 0.1,
                    },
                    {"name": "table3", "enabled": False},
                ],
            },
            {
                "name": "test2",
                "tables": [
                    {"name": "table1", "repair_type": "incremental"},
                    {"name": "table2", "repair_type": "parallel_vnode"},
                ],
            },
            {
                "name": "system_auth",
                "tables": [
                    {"name": "network_permissions", "enabled": False},
                    {"name": "resource_role_permissons_index", "enabled": False},
                    {"name": "role_members", "enabled": False},
                    {"name": "role_permissions", "enabled": False},
                    {"name": "roles", "enabled": False},
                ],
            },
            {
                "name": "ecchronos",
                "tables": [
                    {"name": "lock", "enabled": False},
                    {"name": "lock_priority", "enabled": False},
                    {"name": "on_demand_repair_status", "enabled": False},
                    {"name": "reject_configuration", "enabled": False},
                    {"name": "repair_history", "enabled": True},
                ],
            },
        ]

    def _modify_schedule_configuration(self):
        data = self._read_yaml_data(global_vars.SCHEDULE_YAML_FILE_PATH)

        if data is None:
            data = {}

        # Use an explicit schedule override when provided, otherwise the mixed default.
        data["keyspaces"] = (
            self.schedule_keyspaces if self.schedule_keyspaces is not None else self._default_test_schedule_keyspaces()
        )

        if self._has_schedule_overrides():
            for keyspace in data["keyspaces"]:
                if keyspace.get("name") != "test":
                    continue

                for table in keyspace.get("tables") or []:
                    if table.get("name") != "table1":
                        continue

                    if self.schedule_interval_time is not None:
                        table.setdefault("interval", {})["time"] = self.schedule_interval_time
                    if self.schedule_interval_unit is not None:
                        table.setdefault("interval", {})["unit"] = self.schedule_interval_unit

                    if self.schedule_initial_delay_time is not None:
                        table.setdefault("initial_delay", {})["time"] = self.schedule_initial_delay_time
                    if self.schedule_initial_delay_unit is not None:
                        table.setdefault("initial_delay", {})["unit"] = self.schedule_initial_delay_unit

                    break

        if self.soak_keyspaces:
            data["keyspaces"].extend(self.soak_keyspaces)

        self.container_mounts["schedule"] = {
            "host": self.write_tmp(data),
            "container": global_vars.CONTAINER_SCHEDULE_YAML_PATH,
        }

    def _read_yaml_data(self, filename):
        with open(filename, "r", encoding="utf-8") as file:
            return yaml.safe_load(file)

    def write_tmp(self, data, suffix=".yaml") -> str:
        tmp = tempfile.NamedTemporaryFile(mode="w", suffix=suffix, delete=False, encoding="utf-8")
        if suffix == ".yaml":
            yaml.safe_dump(data, tmp)
        else:
            tmp.writelines(data)
        tmp.close()
        return tmp.name


# --- Soak-test schedule support -------------------------------------------------

# ecChronos is designed to repair on the order of days. For a soak test we want the
# scheduler to fire many times within a multi-hour window, but the interval must stay
# long enough that each schedule can actually run (acquire locks, repair every vnode on
# every node) and complete before the next cycle is due. Going too low produces false
# "falling behind" signals rather than exercising the steady-state loop.
#
# The DEFAULT interval is 10 minutes, which is comfortably safe on slower/larger
# environments. The hard FLOOR is 2 minutes: empirically a cycle completes in well under
# a minute on the standard 4-node / 16-vnode test cluster, so 2 minutes still allows a
# cycle to finish and is useful for fast local smoke tests. Anything below the floor is
# clamped up. Keep the default at 10m; only lower towards the floor deliberately (e.g.
# -Dsoak.repair.interval.minutes=2) when iterating locally.
SOAK_DEFAULT_INTERVAL_MINUTES = 10
SOAK_MIN_INTERVAL_MINUTES = 2

# Dedicated soak keyspace and its tables. 'table_empty' is intentionally left without
# any rows to verify that an empty table is still scheduled and progresses (its
# lastRepaired must advance just like the populated tables).
SOAK_KEYSPACE = "soak"
SOAK_POPULATED_TABLES = ["table_a", "table_b"]
SOAK_EMPTY_TABLE = "table_empty"
SOAK_TABLES = SOAK_POPULATED_TABLES + [SOAK_EMPTY_TABLE]


def build_soak_schedule_keyspaces(interval_minutes=SOAK_DEFAULT_INTERVAL_MINUTES):
    """Build the schedule.yml 'keyspaces' entry for the soak keyspace.

    All soak tables (populated and the intentionally empty one) get the same short
    interval and a zero initial delay so repairs begin promptly once the agent starts.
    The interval is clamped up to SOAK_MIN_INTERVAL_MINUTES (the hard floor) to keep each
    cycle completable.
    """
    interval_minutes = max(int(interval_minutes), SOAK_MIN_INTERVAL_MINUTES)
    tables = [
        {
            "name": table,
            "interval": {"time": interval_minutes, "unit": "minutes"},
            "initial_delay": {"time": 0, "unit": "minutes"},
            "unwind_ratio": 0.0,
        }
        for table in SOAK_TABLES
    ]
    return [{"name": SOAK_KEYSPACE, "tables": tables}]
