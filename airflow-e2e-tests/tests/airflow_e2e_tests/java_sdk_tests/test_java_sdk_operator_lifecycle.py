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
End-to-end test of the operator interface and the task lifecycle in the Java SDK.

Run with::

    E2E_TEST_MODE=java_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/java_sdk_tests/test_java_sdk_operator_lifecycle.py -xvs

``java-native-bundle`` declares ``java_native_operators_e2e`` (an operator with every kind of argument and both hooks, and
the tasks around it), ``java_native_operators_errors_e2e`` (a template that does not render, a ``preExecute`` that fails
its first try, and a ``postExecute`` that fails), ``java_native_operators_timeout_e2e`` (an operator that runs past its
``execution_timeout``) and ``java_native_operators_stop_e2e`` (an operator whose task instance is marked failed while it
runs). ``java-test-bundle`` implements the stub of ``java_operator_stub``, a Python Dag whose stub task runs through the
same runner.

A Java task has no timer for ``execution_timeout``: the supervisor stops the JVM with SIGTERM at the timeout plus
``killed_task_cleanup_time``, which ``docker/java.yml`` lowers to 10 seconds. ``onKill`` runs then.
"""

from __future__ import annotations

import time
from datetime import UTC, datetime

import pytest
import requests

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

_PARSE_TIMEOUT = 600
_JAVA_TASK_TIMEOUT = 600
_LOG_TIMEOUT = 120
_LOGICAL_DATE = datetime(2026, 12, 1, 8, 0, tzinfo=UTC)


def _run(client: AirflowClient, dag_id: str) -> tuple[str, str, dict[str, dict]]:
    client.wait_for_dag(dag_id, timeout=_PARSE_TIMEOUT)
    client.un_pause_dag(dag_id)
    run_id = client.trigger_dag(dag_id, json={"logical_date": _LOGICAL_DATE.isoformat()})["dag_run_id"]
    state = client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_JAVA_TASK_TIMEOUT)
    tis = client.get_task_instances(dag_id=dag_id, run_id=run_id).get("task_instances", [])
    return run_id, state, {ti["task_id"]: ti for ti in tis}


def _steps(
    client: AirflowClient,
    dag_id: str,
    run_id: str,
    task_id: str,
    try_number: int = 1,
    missing_ok: bool = False,
) -> list[str]:
    """The lifecycle steps that a try logged, in order, from the structured records of the log."""
    records = client.get_task_log_records(
        dag_id, run_id, task_id, try_number=try_number, missing_ok=missing_ok
    )
    return [record["step"] for record in records if record.get("event") == "Operator step"]


def _on_kill_records(
    client: AirflowClient, dag_id: str, run_id: str, task_id: str, missing_ok: bool = False
) -> list[dict]:
    """The records that ``onKill`` wrote, which say what it saw; the runner never logs this text."""
    records = client.get_task_log_records(dag_id, run_id, task_id, missing_ok=missing_ok)
    return [record for record in records if str(record.get("event", "")).startswith("OnKill saw ")]


def _wait_for_on_kill(client: AirflowClient, dag_id: str, run_id: str) -> list[dict]:
    deadline = time.monotonic() + _LOG_TIMEOUT
    while not (records := _on_kill_records(client, dag_id, run_id, "waiter", missing_ok=True)):
        assert time.monotonic() < deadline, "onKill did not run"
        time.sleep(3)
    return records


def _wait_for_step(client: AirflowClient, dag_id: str, run_id: str, task_id: str, step: str) -> None:
    """Wait until the try has logged *step*, so that a stop is sent after the JVM took its steps up to it."""
    deadline = time.monotonic() + _LOG_TIMEOUT
    while step not in _steps(client, dag_id, run_id, task_id, missing_ok=True):
        assert time.monotonic() < deadline, f"the task never logged the {step} step"
        time.sleep(2)


def _xcom(client: AirflowClient, dag_id: str, run_id: str, task_id: str):
    return client.get_xcom_value(dag_id=dag_id, task_id=task_id, run_id=run_id, key="return_value")["value"]


def _has_no_xcom(client: AirflowClient, dag_id: str, run_id: str, task_id: str) -> bool:
    try:
        client.get_xcom_value(dag_id=dag_id, task_id=task_id, run_id=run_id, key="return_value")
    except requests.HTTPError as err:
        return err.response.status_code == 404
    return False


@pytest.fixture(scope="module")
def operators_run() -> tuple[AirflowClient, str, dict[str, dict]]:
    client = AirflowClient()
    run_id, state, tis = _run(client, "java_native_operators_e2e")
    assert state == "success", {task_id: ti["state"] for task_id, ti in tis.items()}
    return client, run_id, tis


def test_an_operator_runs_its_steps_in_order(operators_run):
    client, run_id, _ = operators_run

    assert _steps(client, "java_native_operators_e2e", run_id, "echo") == [
        "resolve",
        "construct",
        "render",
        "preExecute",
        "execute",
        "postExecute",
        "push",
    ]


def test_post_execute_ran_after_execute_with_the_result(operators_run):
    client, run_id, _ = operators_run

    records = client.get_task_log_records("java_native_operators_e2e", run_id, "echo")
    events = [str(record.get("event", "")) for record in records]

    # The steps list in the result is what postExecute saw: it ran after execute, and got the result.
    assert "Echo postExecute saw steps=[preExecute, execute]" in events


def test_the_operator_saw_rendered_arguments_and_the_upstream_result_unrendered(operators_run):
    client, run_id, _ = operators_run

    assert _xcom(client, "java_native_operators_e2e", run_id, "echo") == {
        "message": "run on 2026-12-01",
        "items": ["2026-12-01", "plain"],
        "count": 3,
        "upstream": "from produce: {{ ds }}",
        "wait_seconds": 1.5,
        "note": "a note",
        "steps": ["preExecute", "execute"],
    }


def test_the_rendered_template_tab_shows_the_literal_template_fields(operators_run):
    client, run_id, _ = operators_run

    fields = client.get_task_instance("java_native_operators_e2e", run_id, "echo")["rendered_fields"]

    # A field with no template in it is stored too, and the field bound to an upstream result is not sent.
    assert fields == {"message": "run on 2026-12-01", "items": ["2026-12-01", "plain"], "count": 3}


def test_a_task_after_the_operator_reads_its_result(operators_run):
    client, run_id, _ = operators_run

    assert _xcom(client, "java_native_operators_e2e", run_id, "describeEcho") == 'echoed "run on 2026-12-01"'


def test_an_operator_with_no_result_pushes_nothing(operators_run):
    client, run_id, _ = operators_run

    assert _has_no_xcom(client, "java_native_operators_e2e", run_id, "silent")
    assert _steps(client, "java_native_operators_e2e", run_id, "silent") == [
        "resolve",
        "construct",
        "render",
        "execute",
    ]


def test_do_xcom_push_false_pushes_nothing(operators_run):
    client, run_id, _ = operators_run

    assert _has_no_xcom(client, "java_native_operators_e2e", run_id, "echo_no_push")


def test_a_stub_task_of_a_python_dag_runs_through_the_same_runner_with_no_hooks():
    client = AirflowClient()
    run_id, state, _ = _run(client, "java_operator_stub")

    assert state == "success"
    assert _steps(client, "java_operator_stub", run_id, "plain_stub") == [
        "resolve",
        "construct",
        "execute",
        "push",
    ]
    assert _xcom(client, "java_operator_stub", run_id, "plain_stub") == "handled"


@pytest.fixture(scope="module")
def errors_run() -> tuple[AirflowClient, str, dict[str, dict]]:
    client = AirflowClient()
    run_id, state, tis = _run(client, "java_native_operators_errors_e2e")
    assert state == "failed"
    return client, run_id, tis


def test_a_template_that_does_not_render_fails_the_task_before_any_hook(errors_run):
    client, run_id, tis = errors_run

    assert tis["bad_template"]["state"] == "failed"
    assert _steps(client, "java_native_operators_errors_e2e", run_id, "bad_template") == [
        "resolve",
        "construct",
        "render",
    ]
    log = client.get_task_logs(
        dag_id="java_native_operators_errors_e2e", run_id=run_id, task_id="bad_template"
    )
    assert "UndefinedError" in str(log)
    assert "'nope' is undefined" in str(log)


def test_a_pre_execute_that_fails_is_retried_and_the_second_try_renders_again(errors_run):
    client, run_id, tis = errors_run

    assert tis["flaky_pre"]["state"] == "success"
    assert tis["flaky_pre"]["max_tries"] == 1
    dag_id = "java_native_operators_errors_e2e"
    assert _steps(client, dag_id, run_id, "flaky_pre", try_number=1) == [
        "resolve",
        "construct",
        "render",
        "preExecute",
    ]
    assert _steps(client, dag_id, run_id, "flaky_pre", try_number=2) == [
        "resolve",
        "construct",
        "render",
        "preExecute",
        "execute",
        "push",
    ]
    assert _xcom(client, dag_id, run_id, "flaky_pre") == {"message": "2026-12-01", "try_number": 2}


def test_a_post_execute_that_fails_pushes_no_xcom(errors_run):
    client, run_id, tis = errors_run

    assert tis["bad_post"]["state"] == "failed"
    assert _steps(client, "java_native_operators_errors_e2e", run_id, "bad_post")[-1] == "postExecute"
    assert _has_no_xcom(client, "java_native_operators_errors_e2e", run_id, "bad_post")


def test_on_kill_runs_when_the_supervisor_stops_a_task_that_ran_past_its_execution_timeout():
    client = AirflowClient()
    dag_id = "java_native_operators_timeout_e2e"

    run_id, state, tis = _run(client, dag_id)

    assert state == "failed"
    assert tis["waiter"]["state"] == "failed"
    (record,) = _wait_for_on_kill(client, dag_id, run_id)
    # onKill saw the stop request already set, which is what lets execute notice it.
    assert record["event"] == "OnKill saw isCancelled=true"
    # It was the timeout, not a stop through the API: the supervisor says so when the task outlives it, and the try lasted
    # the timeout (5 s) plus killed_task_cleanup_time (10 s).
    log = str(client.get_task_logs(dag_id=dag_id, run_id=run_id, task_id="waiter"))
    assert "Task did not stop before execution_timeout elapsed; terminating process" in log
    waiter = tis["waiter"]
    started, ended = datetime.fromisoformat(waiter["start_date"]), datetime.fromisoformat(waiter["end_date"])
    assert (ended - started).total_seconds() >= 14


def test_on_kill_runs_when_the_task_instance_is_marked_failed_while_it_runs():
    client = AirflowClient()
    dag_id = "java_native_operators_stop_e2e"
    client.wait_for_dag(dag_id, timeout=_PARSE_TIMEOUT)
    client.un_pause_dag(dag_id)
    run_id = client.trigger_dag(dag_id, json={"logical_date": _LOGICAL_DATE.isoformat()})["dag_run_id"]
    deadline = time.monotonic() + _JAVA_TASK_TIMEOUT
    while client.get_task_instance(dag_id, run_id, "waiter")["state"] != "running":
        assert time.monotonic() < deadline, "the task did not start"
        time.sleep(2)

    # The task instance is running before the JVM has installed its stop handler, so wait for the execute step.
    _wait_for_step(client, dag_id, run_id, "waiter", "execute")

    client.set_task_instance_state(dag_id, run_id, "waiter", "failed")

    assert client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_JAVA_TASK_TIMEOUT) == "failed"
    (record,) = _wait_for_on_kill(client, dag_id, run_id)
    assert record["event"] == "OnKill saw isCancelled=true"
