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

"""Tests for ecctool config subcommand — duration parsing and CLI arg handling."""
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "bin"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "pylib"))


def test_parse_duration_ms_seconds():
    from ecctool import parse_duration_ms

    assert parse_duration_ms("30s") == 30000


def test_parse_duration_ms_minutes():
    from ecctool import parse_duration_ms

    assert parse_duration_ms("5m") == 300000


def test_parse_duration_ms_hours():
    from ecctool import parse_duration_ms

    assert parse_duration_ms("2h") == 7200000


def test_parse_duration_ms_milliseconds():
    from ecctool import parse_duration_ms

    assert parse_duration_ms("500ms") == 500


def test_parse_duration_ms_raw_int():
    from ecctool import parse_duration_ms

    assert parse_duration_ms("300000") == 300000


def test_parse_duration_ms_one_second():
    from ecctool import parse_duration_ms

    assert parse_duration_ms("1s") == 1000


def test_parse_duration_ms_zero():
    from ecctool import parse_duration_ms

    assert parse_duration_ms("0") == 0


def test_parse_duration_ms_invalid_format():
    from ecctool import parse_duration_ms

    try:
        parse_duration_ms("abc")
        assert False, "Should have raised SystemExit"
    except SystemExit as e:
        assert e.code == 1


def test_parse_duration_ms_negative():
    from ecctool import parse_duration_ms

    try:
        parse_duration_ms("-5m")
        assert False, "Should have raised SystemExit"
    except SystemExit as e:
        assert e.code == 1


def _config_arguments(**overrides):
    from types import SimpleNamespace
    from ecchronoslib.config_options import UPDATE_OPTIONS

    values = {option: None for option in UPDATE_OPTIONS}
    values.update(overrides)
    return SimpleNamespace(url=None, timeout=None, **values)


def test_config_without_options_is_not_an_update():
    from ecchronoslib.config_options import has_updates

    assert not has_updates(_config_arguments())


def test_every_update_option_alone_is_an_update():
    from ecchronoslib.config_options import UPDATE_OPTIONS, has_updates

    for option in UPDATE_OPTIONS:
        assert has_updates(_config_arguments(**{option: 0})), option


def test_every_update_option_is_an_option_of_the_config_subcommand():
    import ecctool
    from argparse import ArgumentParser
    from ecchronoslib.config_options import UPDATE_OPTIONS

    parser = ArgumentParser()
    ecctool.add_config_subcommand(parser.add_subparsers())
    arguments = parser.parse_args(["config"])

    for option in UPDATE_OPTIONS:
        assert hasattr(arguments, option), option
        assert getattr(arguments, option) is None, option


def test_single_session_locks_per_datacenter_option_is_an_integer():
    import ecctool
    from argparse import ArgumentParser

    parser = ArgumentParser()
    ecctool.add_config_subcommand(parser.add_subparsers())

    arguments = parser.parse_args(["config", "--single-session-locks-per-datacenter", "3"])

    assert arguments.single_session_locks_per_datacenter == 3


def test_config_sends_single_session_locks_per_datacenter_only_when_given(monkeypatch, capsys):
    import ecctool
    from ecchronoslib import rest

    sent = []

    class FakeConfigRequest:
        def __init__(self, base_url=None, timeout=None):
            pass

        def get(self):
            sent.append("GET")
            return rest.RequestResult(status_code=200, data={})

        def patch(self, **kwargs):
            sent.append(kwargs)
            return rest.RequestResult(status_code=200, data={})

    monkeypatch.setattr(ecctool.rest, "ConfigRequest", FakeConfigRequest)

    ecctool.config(_config_arguments())
    ecctool.config(_config_arguments(single_session_locks_per_datacenter=2))
    capsys.readouterr()

    assert sent[0] == "GET"
    assert sent[1]["single_session_locks_per_datacenter"] == 2
    assert sent[1]["locks_per_resource"] is None


def test_config_request_body_has_single_session_locks_per_datacenter(monkeypatch):
    from ecchronoslib import rest

    captured = {}

    def fake_request(self, url, method="GET", body=None, headers=None):
        captured.update(url=url, method=method, body=body)
        return rest.RequestResult(status_code=200, data={})

    monkeypatch.setattr(rest.RestRequest, "request", fake_request)

    rest.ConfigRequest().patch(single_session_locks_per_datacenter=2, locks_per_resource=None, unknown_key=1)

    assert captured["method"] == "PATCH"
    assert captured["body"] == {"single_session_locks_per_datacenter": 2}
