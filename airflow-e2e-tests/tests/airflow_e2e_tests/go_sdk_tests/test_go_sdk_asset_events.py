# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""
End-to-end test of the assets a Go task uses while it runs: the events it records, the events it reads, and the
asset state store.

Run with::

    E2E_TEST_MODE=go_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/go_sdk_tests/test_go_sdk_asset_events.py -xvs

The native bundle (``go-sdk/example/native``) declares the Dags of ``asset_events.go``.
``go_native_events_producer_e2e`` records an event for an asset and an alias event;
``go_native_events_consumer_e2e`` is scheduled on that asset, so Airflow runs it for each event, and its task
reports what it reads. ``go-sdk/dags/go_examples.py`` declares ``go_assets_stub``, a Python Dag whose
``@task.stub`` has assets and whose Go handler (``example/bundle/assetevents``) uses them. The tests compare each
report with what the REST API says about the same events.
"""

from __future__ import annotations

import pytest

from airflow_e2e_tests.e2e_test_utils.asset_events import (
    PARSE_TIMEOUT,
    RUN_TIMEOUT,
    asset_events,
    inlet_event,
    report,
    run_to_success,
    trigger,
    triggering_event,
    wait_for_dag_runs,
    wait_for_log_text,
    with_parsed_timestamps,
)
from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

_PRODUCER = "go_native_events_producer_e2e"
_CONSUMER = "go_native_events_consumer_e2e"
_PARTITIONS = "go_native_events_partitions_e2e"
_FAILING = "go_native_events_failing_e2e"
_STUB = "go_assets_stub"

_ORDERS = "go_e2e_events_orders"
_EXPORT_FILE = "go_e2e_events_export_file"
_PARTITIONED = "go_e2e_events_partitioned"
_FAILED = "go_e2e_events_failed"
_STRAY = "go_e2e_events_stray"
_STUB_OUT = "go_e2e_stub_out"
_STUB_EXPORT_FILE = "go_e2e_stub_export_file"


@pytest.fixture(scope="module")
def runs() -> dict:
    """Record two events for the producer's asset, one run at a time, and let the consumer run for each."""
    client = AirflowClient()
    client.wait_for_dag(_CONSUMER, timeout=PARSE_TIMEOUT)
    client.un_pause_dag(_CONSUMER)
    producers = [run_to_success(client, _PRODUCER, rows=3)]
    wait_for_dag_runs(client, _CONSUMER, 1)
    producers.append(run_to_success(client, _PRODUCER, rows=5))
    consumer_runs = wait_for_dag_runs(client, _CONSUMER, 2)
    return {"producers": producers, "consumers": consumer_runs}


def test_the_producer_records_an_event_for_its_outlet_and_for_the_alias(runs):
    client = AirflowClient()

    orders = asset_events(client, _ORDERS)
    exported = asset_events(client, _EXPORT_FILE)

    def project(events):
        return [
            {
                key: event[key]
                for key in (
                    "extra",
                    "source_dag_id",
                    "source_task_id",
                    "source_run_id",
                    "source_map_index",
                    "partition_key",
                )
            }
            for event in events
        ]

    def expected(rows_by_run, extra):
        return [
            {
                "extra": extra(run_id, rows),
                "source_dag_id": _PRODUCER,
                "source_task_id": "produce",
                "source_run_id": run_id,
                "source_map_index": -1,
                "partition_key": None,
            }
            for run_id, rows in rows_by_run
        ]

    rows_by_run = list(zip(runs["producers"], [3, 5], strict=True))
    assert project(orders) == expected(
        rows_by_run, lambda run_id, rows: {"rows": rows, "source": "producer", "run_id": run_id}
    )
    assert project(exported) == expected(rows_by_run, lambda run_id, rows: {"rows": rows})
    assert {event["uri"] for event in exported} == {"file:///tmp/go_e2e/events/Export.csv"}


def test_an_asset_that_is_not_an_outlet_records_no_event_and_the_task_log_says_so(runs):
    client = AirflowClient()

    # Airflow drops the event of an asset that is not an outlet whatever the task sends, so this line pins core. What
    # the SDK does is the log line below, and the unit tests that read the final message.
    assert asset_events(client, _STRAY) == []
    assert wait_for_log_text(
        client,
        _PRODUCER,
        runs["producers"][0],
        "produce",
        'airflow.OutletEvents: airflow.Asset{Name: "go_e2e_events_stray", URI: "file:///tmp/go_e2e/events/stray"} '
        "is not an outlet of this task; its events are dropped",
    )


def test_the_consumer_runs_for_each_event_and_reads_what_the_producer_recorded(runs):
    client = AirflowClient()
    first, second = asset_events(client, _ORDERS)
    alias_first, alias_second = asset_events(client, _EXPORT_FILE)
    consumers = runs["consumers"]

    assert [(run["run_type"], run["state"]) for run in consumers] == [("asset_triggered", "success")] * 2
    first_report, second_report = (
        report(client, _CONSUMER, run["dag_run_id"], "consume") for run in consumers
    )

    def expected(triggering, events, alias_events, before, run):
        newest = events[-1]
        return {
            "triggering": [triggering_event(triggering)],
            "inlet_events": [inlet_event(event) for event in events],
            "newest_first_limit_one": [inlet_event(newest)],
            "first": inlet_event(events[0]),
            "last": inlet_event(newest),
            "by_extra": [inlet_event(event) for event in events],
            "by_other_extra": [],
            "alias_events": [inlet_event(event) for event in alias_events],
            "watermark_before": before,
            "scratch": [1, "two", {"three": 3.5}],
            "scratch_after_delete": None,
            "watermark_after": {"last_event_id": newest["id"], "run_id": run["dag_run_id"]},
        }

    expected_first = expected(first, [first], [alias_first], None, consumers[0])
    expected_second = expected(
        second, [first, second], [alias_first, alias_second], expected_first["watermark_after"], consumers[1]
    )
    assert with_parsed_timestamps(first_report) == expected_first
    assert with_parsed_timestamps(second_report) == expected_second


def test_the_events_of_a_run_that_recorded_partition_keys_carry_them():
    client = AirflowClient()

    run_to_success(client, _PARTITIONS)
    events = asset_events(client, _PARTITIONED)

    assert sorted((event["partition_key"], event["extra"]) for event in events) == [
        ("2026-11-22", {"source": "partitions"}),
        ("2026-11-23", {"source": "partitions"}),
    ]


def test_a_task_that_fails_after_recording_an_event_records_none():
    client = AirflowClient()
    run_id = trigger(client, _FAILING)

    state = client.wait_for_dag_run(dag_id=_FAILING, run_id=run_id, timeout=RUN_TIMEOUT)

    assert state == "failed"
    # A failed task's final message carries no events, and Airflow would record none from it either way, so these two
    # pin core. The unit tests check that the SDK sends nothing for a task that fails.
    assert asset_events(client, _FAILED) == []
    assert asset_events(client, _STRAY) == []


def test_a_handler_of_a_python_dag_uses_the_assets_of_its_stub_task(runs):
    client = AirflowClient()
    orders = asset_events(client, _ORDERS)
    consumer_state = report(client, _CONSUMER, runs["consumers"][-1]["dag_run_id"], "consume")[
        "watermark_after"
    ]

    run_id = run_to_success(client, _STUB)

    assert report(client, _STUB, run_id, "assets_report") == {
        "triggering": 0,
        "inlet_event_ids": [event["id"] for event in orders],
        "seen": len(orders),
        "seen_after_clear": None,
        "consumer_watermark": consumer_state,
    }
    [out] = asset_events(client, _STUB_OUT)
    assert (out["extra"], out["source_dag_id"], out["source_task_id"], out["source_run_id"]) == (
        {"source": "stub", "run_id": run_id, "seen": len(orders)},
        _STUB,
        "assets_report",
        run_id,
    )
    [exported] = asset_events(client, _STUB_EXPORT_FILE)
    assert (exported["extra"], exported["source_run_id"]) == ({"from": "stub"}, run_id)
