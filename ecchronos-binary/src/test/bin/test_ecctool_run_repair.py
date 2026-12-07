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

"""Tests for the datacenter options of the ecctool run-repair subcommand."""
import io
import os
import sys
from contextlib import redirect_stdout
from types import SimpleNamespace

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "bin"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "pylib"))

from ecchronoslib import rest  # pylint: disable=wrong-import-position


def _parse(*argv):
    import ecctool  # pylint: disable=import-outside-toplevel
    from argparse import ArgumentParser  # pylint: disable=import-outside-toplevel

    parser = ArgumentParser()
    ecctool.add_run_repair_subcommand(parser.add_subparsers())
    return parser.parse_args(["run-repair", *argv])


def _arguments(**overrides):
    values = {
        "url": None,
        "timeout": None,
        "node": "node1",
        "all": False,
        "keyspace": None,
        "table": None,
        "repair_type": "all_replicated_ranges",
        "forceRepairTWCS": False,
        "forceRepairDisabled": False,
        "datacenters": None,
        "random_datacenters": None,
        "columns": None,
        "output": "table",
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def _captured_request_url(monkeypatch, **post_arguments):
    captured = {}

    def fake_request(self, url, method="GET"):
        captured["url"] = url
        captured["method"] = method
        return rest.RequestResult(status_code=200, data=[])

    monkeypatch.setattr(rest.RestRequest, "request", fake_request)
    rest.RepairSchedulerRequest().post(**post_arguments)
    assert captured["method"] == "POST"
    return captured["url"]


def test_datacenters_are_parsed_as_a_list():
    arguments = _parse("--all", "--datacenters", "dc1, dc2,dc3")

    assert arguments.datacenters == ["dc1", "dc2", "dc3"]
    assert arguments.random_datacenters is None


def test_random_datacenters_are_parsed_as_an_integer():
    assert _parse("--all", "--random_datacenters", "0").random_datacenters == 0


def test_datacenters_are_not_given_by_default():
    arguments = _parse("--all")

    assert arguments.datacenters is None
    assert arguments.random_datacenters is None


def test_negative_random_datacenters_are_rejected_by_the_parser():
    with pytest.raises(SystemExit):
        _parse("--all", "--random_datacenters", "-1")


def test_blank_datacenter_name_is_rejected_by_the_parser():
    with pytest.raises(SystemExit):
        _parse("--all", "--datacenters", "dc1,,dc2")


def test_post_without_datacenters_leaves_them_out_of_the_url(monkeypatch):
    url = _captured_request_url(monkeypatch, allnodes=True, repair_type="all_replicated_ranges")

    assert "dataCenters" not in url
    assert "randomDataCenters" not in url


def test_post_sends_datacenters_comma_separated_and_quoted(monkeypatch):
    url = _captured_request_url(
        monkeypatch, allnodes=True, repair_type="all_replicated_ranges", datacenters=["dc 1", "dc&2"]
    )

    assert url.endswith("&dataCenters=dc%201,dc%262")


def test_post_sends_random_datacenters_also_when_zero(monkeypatch):
    url = _captured_request_url(monkeypatch, allnodes=True, repair_type="all_replicated_ranges", random_datacenters=0)

    assert url.endswith("&randomDataCenters=0")


def test_run_repair_accepts_the_repair_type_in_any_case(monkeypatch):
    import ecctool  # pylint: disable=import-outside-toplevel

    class FakeSchedulerRequest:
        def __init__(self, base_url=None, timeout=None):
            pass

        def post(self, **kwargs):
            return rest.RequestResult(status_code=200, data=[])

    monkeypatch.setattr(ecctool.rest, "RepairSchedulerRequest", FakeSchedulerRequest)
    monkeypatch.setattr(ecctool.table_printer, "print_repairs", lambda *args, **kwargs: None)

    ecctool.run_repair(_arguments(repair_type="ALL_REPLICATED_RANGES", random_datacenters=1))


def test_run_repair_passes_datacenters_to_the_request(monkeypatch):
    import ecctool  # pylint: disable=import-outside-toplevel

    captured = {}

    class FakeSchedulerRequest:
        def __init__(self, base_url=None, timeout=None):
            pass

        def post(self, **kwargs):
            captured.update(kwargs)
            return rest.RequestResult(status_code=200, data=[])

    monkeypatch.setattr(ecctool.rest, "RepairSchedulerRequest", FakeSchedulerRequest)
    monkeypatch.setattr(ecctool.table_printer, "print_repairs", lambda *args, **kwargs: None)

    ecctool.run_repair(_arguments(datacenters=["dc2"]))
    assert captured["datacenters"] == ["dc2"]
    assert captured["random_datacenters"] is None

    ecctool.run_repair(_arguments(random_datacenters=0))
    assert captured["datacenters"] is None
    assert captured["random_datacenters"] == 0


@pytest.mark.parametrize(
    "overrides, message",
    [
        ({"datacenters": ["dc1"], "random_datacenters": 1}, "cannot both be specified"),
        ({"datacenters": ["dc1"], "random_datacenters": 0}, "cannot both be specified"),
        ({"datacenters": ["dc1"], "repair_type": None}, "require --repair_type all_replicated_ranges"),
        ({"datacenters": ["dc1"], "repair_type": "vnode"}, "require --repair_type all_replicated_ranges"),
        ({"random_datacenters": 0, "repair_type": "primary_range"}, "require --repair_type all_replicated_ranges"),
    ],
)
def test_run_repair_rejects_invalid_datacenter_options(monkeypatch, overrides, message):
    import ecctool  # pylint: disable=import-outside-toplevel

    class FakeSchedulerRequest:
        def __init__(self, base_url=None, timeout=None):
            pass

        def post(self, **kwargs):
            raise AssertionError("no request must be made")

    monkeypatch.setattr(ecctool.rest, "RepairSchedulerRequest", FakeSchedulerRequest)
    output = io.StringIO()
    with redirect_stdout(output), pytest.raises(SystemExit) as excinfo:
        ecctool.run_repair(_arguments(**overrides))

    assert excinfo.value.code == 1
    assert message in output.getvalue()
