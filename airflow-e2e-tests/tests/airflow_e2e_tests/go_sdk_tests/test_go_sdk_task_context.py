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
End-to-end test of the task context of a Go task: ``ti``, the Dag run, the previous successful Dag run and the note.

Run with::

    E2E_TEST_MODE=go_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/go_sdk_tests/test_go_sdk_task_context.py -xvs

``go-sdk/example/native/task_context.go`` declares ``go_native_task_context`` (a task that reports its whole
context), ``go_native_task_context_retry`` (a task that sets the note on a try that fails), ``go_native_previous_run``
(a task that reads the previous successful Dag run) and ``go_native_dag_run_note`` (a task that sets, removes or
over-fills the note). ``go-sdk/dags/go_examples.py`` declares ``go_task_context_stub``, a Python Dag whose stub task
runs a Go handler that reports the same context.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

_PARSE_TIMEOUT = 600
_GO_TASK_TIMEOUT = 600
_TIME_FIELDS = (
    "run_after",
    "logical_date",
    "data_interval_start",
    "data_interval_end",
    "start_date",
    "partition_date",
)


def _ts(value: str | None) -> datetime | None:
    return None if value is None else datetime.fromisoformat(value)


def _with_times(dag_run: dict) -> dict:
    """Parse the time fields, so that two spellings of one instant compare equal."""
    return {key: _ts(value) if key in _TIME_FIELDS else value for key, value in dag_run.items()}


def _start(client: AirflowClient, dag_id: str, **body) -> str:
    client.wait_for_dag(dag_id, timeout=_PARSE_TIMEOUT)
    return client.trigger_dag(dag_id, json=body)["dag_run_id"]


def _run(client: AirflowClient, dag_id: str, **body) -> tuple[str, str, list[dict]]:
    run_id = _start(client, dag_id, **body)
    state = client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_GO_TASK_TIMEOUT)
    tis = client.get_task_instances(dag_id=dag_id, run_id=run_id).get("task_instances", [])
    return run_id, state, tis


def _value(client: AirflowClient, dag_id: str, run_id: str, task_id: str, key: str = "return_value"):
    return client.get_xcom_value(dag_id=dag_id, task_id=task_id, run_id=run_id, key=key)["value"]


def _expected_context(client: AirflowClient, dag_id: str, run_id: str, task_id: str, note: str) -> dict:
    """What the REST API says about a run and its only task instance, in the shape of the report."""
    rest = client.get_dag_run(dag_id=dag_id, run_id=run_id)
    ti = client.get_task_instances(dag_id=dag_id, run_id=run_id)["task_instances"][0]
    return {
        "ti": {
            "task_id": task_id,
            "map_index": None,
            "try_number": ti["try_number"],
            "max_tries": ti["max_tries"],
            "dag_run_is_actx_dag_run": True,
        },
        "dag_run": {
            "dag_id": dag_id,
            "run_id": run_id,
            "run_type": "manual",
            "run_after": _ts(rest["run_after"]),
            "logical_date": _ts(rest["logical_date"]),
            "data_interval_start": _ts(rest["data_interval_start"]),
            "data_interval_end": _ts(rest["data_interval_end"]),
            "conf": rest["conf"],
            "start_date": _ts(rest["start_date"]),
            "clear_number": 0,
            "partition_key": None,
            "partition_date": None,
            "triggering_user_name": rest["triggering_user_name"],
            "note": note,
        },
    }


def _assert_context(client: AirflowClient, dag_id: str, run_id: str, task_id: str, note: str) -> None:
    report = _value(client, dag_id, run_id, task_id)
    ti = client.get_task_instances(dag_id=dag_id, run_id=run_id)["task_instances"][0]
    start_date = datetime.fromisoformat(report["ti"].pop("start_date"))
    # The runtime takes the start date after the server stored its own, and before the task ended.
    assert datetime.fromisoformat(ti["start_date"]) <= start_date <= datetime.fromisoformat(ti["end_date"])
    report["dag_run"] = _with_times(report["dag_run"])
    assert report == _expected_context(client, dag_id, run_id, task_id, note)


@pytest.fixture(scope="module")
def context_run() -> tuple[AirflowClient, str, str]:
    client = AirflowClient()
    run_id, state, tis = _run(
        client,
        "go_native_task_context",
        logical_date=datetime(2026, 12, 1, 8, 0, tzinfo=UTC).isoformat(),
        conf={"table": "sales", "limit": 100, "nested": {"items": [1, 2.5, None]}},
        note="first note",
    )
    assert state == "success", {ti["task_id"]: ti["state"] for ti in tis}
    return client, run_id, "reportContext"


def test_a_native_task_sees_its_whole_context(context_run):
    client, run_id, task_id = context_run

    _assert_context(client, "go_native_task_context", run_id, task_id, note="first note")


def test_the_conf_and_the_run_type_arrive_as_triggered(context_run):
    client, run_id, task_id = context_run
    dag_run = _value(client, "go_native_task_context", run_id, task_id)["dag_run"]

    assert dag_run["conf"] == {"table": "sales", "limit": 100, "nested": {"items": [1, 2.5, None]}}
    assert dag_run["run_type"] == "manual"


def test_a_stub_task_under_a_python_dag_sees_the_same_context():
    client = AirflowClient()
    run_id, state, tis = _run(
        client,
        "go_task_context_stub",
        logical_date=datetime(2026, 12, 2, 8, 0, tzinfo=UTC).isoformat(),
        conf={"table": "sales"},
        note="stub note",
    )
    assert state == "success", {ti["task_id"]: ti["state"] for ti in tis}

    _assert_context(client, "go_task_context_stub", run_id, "report", note="stub note")


def test_a_retry_sees_the_note_as_it_was_when_the_try_started():
    client = AirflowClient()
    dag_id = "go_native_task_context_retry"
    run_id, state, tis = _run(
        client, dag_id, logical_date=datetime(2026, 12, 3, 8, 0, tzinfo=UTC).isoformat(), note="initial note"
    )
    assert state == "success", {ti["task_id"]: ti["state"] for ti in tis}

    # Try 1 says what it started with in the note, which is how try 2 learns it. A try's own read after
    # its update still shows the note it started with.
    first_note = 'try 1 started with "initial note"'
    assert _value(client, dag_id, run_id, "retried") == {
        "try_number": 2,
        "max_tries": 1,
        "note_at_start": first_note,
        "note_after_update": first_note,
    }
    expected_note = 'try 2 started with "try 1 started with \\"initial note\\""'
    assert client.get_dag_run(dag_id=dag_id, run_id=run_id)["note"] == expected_note


def test_the_previous_successful_run_skips_a_failed_run():
    client = AirflowClient()
    dag_id = "go_native_previous_run"
    days = [datetime(2026, 11, day, 8, 0, tzinfo=UTC) for day in (1, 2, 3)]
    runs = []
    for logical_date, conf in zip(days, ({}, {"fail": True}, {}), strict=True):
        run_id, state, _ = _run(client, dag_id, logical_date=logical_date.isoformat(), conf=conf)
        runs.append(run_id)
        assert state == ("failed" if conf else "success"), run_id
    first, failed, third = runs

    assert _value(client, dag_id, first, "previous") == {"found": False}
    assert client.get_dag_run(dag_id=dag_id, run_id=failed)["state"] == "failed"
    got = _value(client, dag_id, third, "previous")
    first_run = client.get_dag_run(dag_id=dag_id, run_id=first)
    # Run 1 is the previous successful run, and failed run 2 is skipped although it is later.
    assert {key: _ts(value) if key != "found" else value for key, value in got.items()} == {
        "found": True,
        "data_interval_start": _ts(first_run["data_interval_start"]),
        "data_interval_end": _ts(first_run["data_interval_end"]),
        "start_date": _ts(first_run["start_date"]),
        "end_date": _ts(first_run["end_date"]),
    }


def _note_run(client: AirflowClient, run_note: str | None, **conf) -> tuple[str, str]:
    body = {"logical_date": datetime.now(UTC).isoformat(), "conf": conf}
    if run_note is not None:
        body["note"] = run_note
    run_id, state, _ = _run(client, "go_native_dag_run_note", **body)
    return run_id, state


def test_a_task_sets_replaces_and_removes_the_dag_run_note():
    client = AirflowClient()
    dag_id = "go_native_dag_run_note"

    run_id, state = _note_run(client, None, note="loaded 3 rows")
    assert state == "success"
    assert client.get_dag_run(dag_id=dag_id, run_id=run_id)["note"] == "loaded 3 rows"

    run_id, state = _note_run(client, "old note", note="")
    assert state == "success"
    assert client.get_dag_run(dag_id=dag_id, run_id=run_id)["note"] is None


def test_a_note_of_1001_characters_fails_the_task_and_leaves_the_note():
    client = AirflowClient()
    dag_id = "go_native_dag_run_note"

    run_id, state = _note_run(client, "unchanged", long=1001)

    assert state == "failed"
    assert client.get_dag_run(dag_id=dag_id, run_id=run_id)["note"] == "unchanged"
    log = client.get_task_logs(dag_id=dag_id, run_id=run_id, task_id="updateNote")
    assert "UpdateDagRunNote: the note has 1001 characters; Airflow takes a note of at most 1000" in str(log)
