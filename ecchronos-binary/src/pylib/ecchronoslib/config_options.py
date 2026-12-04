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

"""The options of ``ecctool config`` that change the configuration, as opposed to showing it."""

UPDATE_OPTIONS = (
    "session_window",
    "cooldown",
    "locks_per_resource",
    "single_session_locks_per_datacenter",
    "max_concurrency",
    "max_wait_time",
    "hung_repair_recovery",
    "hung_repair_threshold",
    "hung_repair_bypass_coordinator",
    "hung_repair_force",
)


def has_updates(arguments):
    """True if any option that changes the configuration was given."""
    return any(getattr(arguments, option) is not None for option in UPDATE_OPTIONS)
