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
End-to-end test of the task context of a Java task: ``ti``, the Dag run, the previous successful Dag run and the note.

Run with::

    E2E_TEST_MODE=java_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/java_sdk_tests/test_java_sdk_task_context.py -xvs

The ``airflow-e2e-tests/java-native-bundle`` JAR declares ``java_native_task_context_e2e`` (a task that reports its
whole context), ``java_native_task_context_retry_e2e`` (a task that sets the note on a try that fails),
``java_native_previous_run_e2e`` (a task that reads the previous successful Dag run) and
``java_native_dag_run_note_e2e`` (a task that sets, removes or over-fills the note). The ``java-test-bundle`` JAR
implements the stub of ``java_task_context_stub``, a Python Dag whose stub task runs a Java handler that reports the same
context.
"""

from __future__ import annotations

import time
from datetime import UTC, datetime

import pytest

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

# The Dag processor starts a JVM to parse the JAR, and each task starts another.
_PARSE_TIMEOUT = 600
_JAVA_TASK_TIMEOUT = 600
_LOG_TIMEOUT = 60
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
    state = client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_JAVA_TASK_TIMEOUT)
    tis = client.get_task_instances(dag_id=dag_id, run_id=run_id).get("task_instances", [])
    return run_id, state, tis


def _value(client: AirflowClient, dag_id: str, run_id: str, task_id: str, key: str = "return_value"):
    return client.get_xcom_value(dag_id=dag_id, task_id=task_id, run_id=run_id, key=key)["value"]


def _wait_for_log_text(client: AirflowClient, dag_id: str, run_id: str, task_id: str, text: str) -> bool:
    """Poll the task log of try 1 until it holds *text*, because the log can arrive after the run ends."""
    deadline = time.monotonic() + _LOG_TIMEOUT
    while True:
        log = client.get_task_logs(dag_id=dag_id, run_id=run_id, task_id=task_id, try_number=1)
        if text in str(log):
            return True
        if time.monotonic() > deadline:
            return False
        time.sleep(3)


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
    start_date = _ts(report["ti"].pop("start_date"))
    # The context takes the start date from the supervisor, which stores it before the runtime starts.
    first, last = _ts(ti["start_date"]), _ts(ti["end_date"])
    assert first is not None
    assert last is not None
    assert start_date is not None
    assert first <= start_date <= last
    report["dag_run"] = _with_times(report["dag_run"])
    assert report == _expected_context(client, dag_id, run_id, task_id, note)


@pytest.fixture(scope="module")
def context_run() -> tuple[AirflowClient, str, str]:
    client = AirflowClient()
    run_id, state, tis = _run(
        client,
        "java_native_task_context_e2e",
        logical_date=datetime(2026, 12, 1, 8, 0, tzinfo=UTC).isoformat(),
        conf={"table": "sales", "limit": 100, "nested": {"items": [1, 2.5, None]}},
        note="first note",
    )
    assert state == "success", {ti["task_id"]: ti["state"] for ti in tis}
    return client, run_id, "report_context"


def test_a_native_task_sees_its_whole_context(context_run):
    client, run_id, task_id = context_run

    _assert_context(client, "java_native_task_context_e2e", run_id, task_id, note="first note")


def test_a_stub_task_under_a_python_dag_sees_the_same_context():
    client = AirflowClient()
    run_id, state, tis = _run(
        client,
        "java_task_context_stub",
        logical_date=datetime(2026, 12, 2, 8, 0, tzinfo=UTC).isoformat(),
        conf={"table": "sales"},
        note="stub note",
    )
    assert state == "success", {ti["task_id"]: ti["state"] for ti in tis}

    _assert_context(client, "java_task_context_stub", run_id, "report", note="stub note")


def test_a_retry_sees_the_note_as_it_was_when_the_try_started():
    client = AirflowClient()
    dag_id = "java_native_task_context_retry_e2e"
    run_id, state, tis = _run(
        client, dag_id, logical_date=datetime(2026, 12, 3, 8, 0, tzinfo=UTC).isoformat(), note="initial note"
    )
    assert state == "success", {ti["task_id"]: ti["state"] for ti in tis}

    # Each try sets the note to what it started with, and its own read after the update still shows the note it started
    # with. The note carries try 1's evidence to try 2, because Airflow clears a task instance's XComs for each try.
    try_one_note = "try 1 started with: initial note"
    assert _value(client, dag_id, run_id, "retried") == {
        "try_number": 2,
        "max_tries": 1,
        "note_at_start": try_one_note,
        "note_after_update": try_one_note,
    }
    assert client.get_dag_run(dag_id=dag_id, run_id=run_id)["note"] == f"try 2 started with: {try_one_note}"


def test_the_previous_successful_run_skips_a_failed_run():
    client = AirflowClient()
    dag_id = "java_native_previous_run_e2e"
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
    run_id, state, _ = _run(client, "java_native_dag_run_note_e2e", **body)
    return run_id, state


def test_a_task_sets_replaces_and_removes_the_dag_run_note():
    client = AirflowClient()
    dag_id = "java_native_dag_run_note_e2e"

    run_id, state = _note_run(client, None, note="loaded 3 rows")
    assert state == "success"
    assert client.get_dag_run(dag_id=dag_id, run_id=run_id)["note"] == "loaded 3 rows"

    run_id, state = _note_run(client, "old note", note="")
    assert state == "success"
    assert client.get_dag_run(dag_id=dag_id, run_id=run_id)["note"] is None


def test_a_note_of_1001_characters_fails_the_task_and_leaves_the_note():
    client = AirflowClient()
    dag_id = "java_native_dag_run_note_e2e"

    run_id, state = _note_run(client, "unchanged", long=1001)

    assert state == "failed"
    assert client.get_dag_run(dag_id=dag_id, run_id=run_id)["note"] == "unchanged"
    expected = "Dag run note has 1001 characters; Airflow takes a note of at most 1000"
    assert _wait_for_log_text(client, dag_id, run_id, "update_note", expected), (
        "the task log never showed the error"
    )
