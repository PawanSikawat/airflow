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
End-to-end test of the operator interface and the task lifecycle in the Go SDK.

Run with::

    E2E_TEST_MODE=go_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/go_sdk_tests/test_go_sdk_operator_lifecycle.py -xvs

``go-sdk/example/native/operators.go`` declares ``go_native_operators`` (an operator with every kind of argument and
both hooks, and the tasks around it), ``go_native_operators_errors`` (a template that does not render, a PreExecute
that fails its first try, and a PostExecute that fails), ``go_native_operators_timeout`` (an operator that runs past
its execution_timeout) and ``go_native_operators_stop`` (an operator whose task instance is marked failed while it
runs). ``go_task_context_stub`` in ``go-sdk/dags/go_examples.py`` is a Python Dag whose stub task runs through the
same runner.
"""

from __future__ import annotations

import re
import time
from datetime import UTC, datetime

import pytest
import requests

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

_PARSE_TIMEOUT = 600
_GO_TASK_TIMEOUT = 600
_LOGICAL_DATE = datetime(2026, 12, 1, 8, 0, tzinfo=UTC)
_STEP = re.compile(r"\bstep\W+(resolve|construct|render|preExecute|execute|decide|postExecute|push|onKill)\b")


def _run(client: AirflowClient, dag_id: str) -> tuple[str, str, dict[str, dict]]:
    client.wait_for_dag(dag_id, timeout=_PARSE_TIMEOUT)
    client.un_pause_dag(dag_id)
    run_id = client.trigger_dag(dag_id, json={"logical_date": _LOGICAL_DATE.isoformat()})["dag_run_id"]
    state = client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_GO_TASK_TIMEOUT)
    tis = client.get_task_instances(dag_id=dag_id, run_id=run_id).get("task_instances", [])
    return run_id, state, {ti["task_id"]: ti for ti in tis}


def _steps(client: AirflowClient, dag_id: str, run_id: str, task_id: str, try_number: int = 1) -> list[str]:
    """The lifecycle steps that a try logged, in order."""
    log = client.get_task_logs(dag_id=dag_id, run_id=run_id, task_id=task_id, try_number=try_number)
    return _STEP.findall(str(log))


def _wait_for_step(client: AirflowClient, dag_id: str, run_id: str, task_id: str, step: str) -> None:
    """Wait until the try has logged the structured "Operator step" record of *step*."""
    deadline = time.monotonic() + 120
    while not any(
        r.get("event") == "Operator step" and r.get("step") == step
        for r in client.get_task_log_records(dag_id, run_id, task_id, missing_ok=True)
    ):
        assert time.monotonic() < deadline, f"the task never logged the {step} step"
        time.sleep(2)


def _on_kill_records(
    client: AirflowClient, dag_id: str, run_id: str, task_id: str, missing_ok: bool = False
) -> list[dict]:
    """The structured log records that OnKill wrote, which say what it saw."""
    records = client.get_task_log_records(dag_id, run_id, task_id, missing_ok=missing_ok)
    return [record for record in records if record.get("event") == "OnKill ran"]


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
    run_id, state, tis = _run(client, "go_native_operators")
    assert state == "success", {task_id: ti["state"] for task_id, ti in tis.items()}
    return client, run_id, tis


def test_an_operator_runs_its_steps_in_order(operators_run):
    client, run_id, _ = operators_run

    assert _steps(client, "go_native_operators", run_id, "echo") == [
        "resolve",
        "construct",
        "render",
        "preExecute",
        "execute",
        "postExecute",
        "push",
    ]


def test_the_operator_saw_rendered_arguments_and_the_upstream_result_unrendered(operators_run):
    client, run_id, _ = operators_run

    assert _xcom(client, "go_native_operators", run_id, "echo") == {
        "message": "run on 2026-12-01",
        "items": ["2026-12-01", "plain"],
        "count": 3,
        "upstream": "from produceText: {{ ds }}",
        "wait_seconds": 1.5,
        "note": "a note",
        "steps": ["PreExecute", "Execute"],
    }


def test_the_rendered_template_tab_shows_the_literal_template_fields(operators_run):
    client, run_id, _ = operators_run

    fields = client.get_task_instance("go_native_operators", run_id, "echo")["rendered_fields"]

    # A field with no template in it is stored too, and the field bound to an upstream result is not sent.
    assert fields == {"message": "run on 2026-12-01", "items": ["2026-12-01", "plain"], "count": 3}


def test_a_task_after_the_operator_reads_its_result(operators_run):
    client, run_id, _ = operators_run

    assert _xcom(client, "go_native_operators", run_id, "describeEcho") == 'echoed "run on 2026-12-01"'


def test_an_operator_with_no_result_pushes_nothing(operators_run):
    client, run_id, _ = operators_run

    assert _has_no_xcom(client, "go_native_operators", run_id, "silent")
    assert _steps(client, "go_native_operators", run_id, "silent") == [
        "resolve",
        "construct",
        "render",
        "execute",
    ]


def test_do_xcom_push_false_pushes_nothing(operators_run):
    client, run_id, _ = operators_run

    assert _has_no_xcom(client, "go_native_operators", run_id, "echo_no_push")


def test_a_stub_task_of_a_python_dag_runs_through_the_same_runner_with_no_hooks():
    client = AirflowClient()
    run_id, state, _ = _run(client, "go_task_context_stub")

    assert state == "success"
    assert _steps(client, "go_task_context_stub", run_id, "report") == [
        "resolve",
        "construct",
        "execute",
        "push",
    ]


@pytest.fixture(scope="module")
def errors_run() -> tuple[AirflowClient, str, dict[str, dict]]:
    client = AirflowClient()
    run_id, state, tis = _run(client, "go_native_operators_errors")
    assert state == "failed"
    return client, run_id, tis


def test_a_template_that_does_not_render_fails_the_task_before_any_hook(errors_run):
    client, run_id, tis = errors_run

    assert tis["bad_template"]["state"] == "failed"
    assert _steps(client, "go_native_operators_errors", run_id, "bad_template") == [
        "resolve",
        "construct",
        "render",
    ]
    log = client.get_task_logs(dag_id="go_native_operators_errors", run_id=run_id, task_id="bad_template")
    assert "UndefinedError" in str(log)
    assert "'nope' is undefined" in str(log)


def test_a_pre_execute_that_fails_is_retried_and_the_second_try_renders_again(errors_run):
    client, run_id, tis = errors_run

    assert tis["flaky_pre"]["state"] == "success"
    assert tis["flaky_pre"]["max_tries"] == 1
    assert _steps(client, "go_native_operators_errors", run_id, "flaky_pre", try_number=1) == [
        "resolve",
        "construct",
        "render",
        "preExecute",
    ]
    assert _steps(client, "go_native_operators_errors", run_id, "flaky_pre", try_number=2) == [
        "resolve",
        "construct",
        "render",
        "preExecute",
        "execute",
        "postExecute",
        "push",
    ]
    assert _xcom(client, "go_native_operators_errors", run_id, "flaky_pre") == {
        "message": "2026-12-01",
        "try_number": 2,
    }


def test_a_post_execute_that_fails_pushes_no_xcom(errors_run):
    client, run_id, tis = errors_run

    assert tis["bad_post"]["state"] == "failed"
    assert _steps(client, "go_native_operators_errors", run_id, "bad_post")[-1] == "postExecute"
    assert _has_no_xcom(client, "go_native_operators_errors", run_id, "bad_post")


def test_on_kill_runs_when_execution_timeout_passes():
    client = AirflowClient()

    run_id, state, tis = _run(client, "go_native_operators_timeout")

    assert state == "failed"
    assert tis["waiter"]["state"] == "failed"
    (record,) = _on_kill_records(client, "go_native_operators_timeout", run_id, "waiter")
    # The cause is the message of sdk.TaskTimeout, as OnKill logs it.
    assert "task timed out" in record["cause"]
    assert record["execute_context_cancelled"] is True
    assert record["has_deadline"] is True


def test_on_kill_runs_when_the_task_instance_is_marked_failed_while_it_runs():
    client = AirflowClient()
    dag_id = "go_native_operators_stop"
    client.wait_for_dag(dag_id, timeout=_PARSE_TIMEOUT)
    client.un_pause_dag(dag_id)
    run_id = client.trigger_dag(dag_id, json={"logical_date": _LOGICAL_DATE.isoformat()})["dag_run_id"]
    deadline = time.monotonic() + _GO_TASK_TIMEOUT
    while client.get_task_instance(dag_id, run_id, "waiter")["state"] != "running":
        assert time.monotonic() < deadline, "the task did not start"
        time.sleep(2)

    # The task instance is running before the runtime has started the operator, so wait for the Execute step.
    _wait_for_step(client, dag_id, run_id, "waiter", "execute")

    client.set_task_instance_state(dag_id, run_id, "waiter", "failed")

    assert client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_GO_TASK_TIMEOUT) == "failed"
    deadline = time.monotonic() + 120
    while not _on_kill_records(client, dag_id, run_id, "waiter", missing_ok=True):
        assert time.monotonic() < deadline, "OnKill did not run"
        time.sleep(3)
    (record,) = _on_kill_records(client, dag_id, run_id, "waiter")
    assert record["cause"] == "context canceled"
    assert record["execute_context_cancelled"] is True
    assert record["has_deadline"] is True
