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
End-to-end test of the operators of Airflow providers in a Go Dag.

Run with::

    E2E_TEST_MODE=go_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/go_sdk_tests/test_go_sdk_providers.py -xvs

``go-sdk/example/native/providers.go`` declares ``go_native_providers`` (a ``BashOperator`` added with
``UseOperator``, taking the result of a Go task and a ``time.Duration``, one bound with ``provider.Define`` and a
nil constructor, and a Go task that reads the result of the first) and ``go_native_providers_errors`` (a failing
operator that Airflow retries, one that runs past its ``execution_timeout``, and three tasks that the Python worker
cannot build). A Python worker runs each of these tasks, so the Go runtime never starts for them.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

_PARSE_TIMEOUT = 600
_RUN_TIMEOUT = 600
_LOGICAL_DATE = datetime(2026, 12, 1, 8, 0, tzinfo=UTC)


def _run(client: AirflowClient, dag_id: str) -> tuple[str, str, dict[str, dict]]:
    client.wait_for_dag(dag_id, timeout=_PARSE_TIMEOUT)
    client.un_pause_dag(dag_id)
    run_id = client.trigger_dag(dag_id, json={"logical_date": _LOGICAL_DATE.isoformat()})["dag_run_id"]
    state = client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_RUN_TIMEOUT)
    tis = client.get_task_instances(dag_id=dag_id, run_id=run_id).get("task_instances", [])
    return run_id, state, {ti["task_id"]: ti for ti in tis}


def _xcom(client: AirflowClient, dag_id: str, run_id: str, task_id: str):
    return client.get_xcom_value(dag_id=dag_id, task_id=task_id, run_id=run_id, key="return_value")["value"]


def _log(client: AirflowClient, dag_id: str, run_id: str, task_id: str, try_number: int = 1) -> str:
    return str(client.get_task_logs(dag_id=dag_id, run_id=run_id, task_id=task_id, try_number=try_number))


@pytest.fixture(scope="module")
def providers_run() -> tuple[AirflowClient, str, dict[str, dict]]:
    client = AirflowClient()
    run_id, state, tis = _run(client, "go_native_providers")
    assert state == "success", {task_id: ti["state"] for task_id, ti in tis.items()}
    return client, run_id, tis


@pytest.fixture(scope="module")
def errors_run() -> tuple[AirflowClient, str, dict[str, dict]]:
    client = AirflowClient()
    run_id, state, tis = _run(client, "go_native_providers_errors")
    assert state == "failed", {task_id: ti["state"] for task_id, ti in tis.items()}
    return client, run_id, tis


def test_use_operator_runs_a_python_operator_on_the_result_of_a_go_task(providers_run):
    client, run_id, tis = providers_run

    assert {task_id: ti["state"] for task_id, ti in tis.items()} == {
        "makeCommand": "success",
        "shell": "success",
        "describeOutput": "success",
        "bound": "success",
    }
    assert _xcom(client, "go_native_providers", run_id, "shell") == "made-by-go"


def test_a_bound_operator_renders_its_templates_on_the_python_worker(providers_run):
    client, run_id, _ = providers_run

    assert _xcom(client, "go_native_providers", run_id, "bound") == "2026-12-01 prod"


def test_a_go_task_reads_the_result_of_a_python_operator(providers_run):
    client, run_id, _ = providers_run

    assert _xcom(client, "go_native_providers", run_id, "describeOutput") == 'Go read "made-by-go"'


def test_a_python_worker_builds_the_operator_and_the_go_runtime_does_not_start(providers_run):
    client, run_id, tis = providers_run

    for task_id in ("shell", "bound"):
        log = _log(client, "go_native_providers", run_id, task_id)
        assert "Built provider operator from the run context" in log, task_id
        assert "airflow.providers.standard.operators.bash.BashOperator" in log, task_id
        assert "Operator step" not in log, task_id
        assert tis[task_id]["queue"] == "default", "keeps [operators] default_queue"
    assert tis["makeCommand"]["queue"] == "golang"


def test_a_failing_python_operator_is_retried_by_airflow(errors_run):
    _, _, tis = errors_run

    assert tis["fails"]["state"] == "failed"
    assert tis["fails"]["try_number"] == 2


def test_a_python_operator_stops_at_its_execution_timeout(errors_run):
    client, run_id, tis = errors_run

    assert tis["times_out"]["state"] == "failed"
    assert tis["times_out"]["try_number"] == 1
    assert "Timeout" in _log(client, "go_native_providers_errors", run_id, "times_out")


@pytest.mark.parametrize(
    ("task_id", "message"),
    [
        pytest.param(
            "result_for_a_plain_argument",
            "Argument 'output_encoding' takes the result of task 'makeCommand', "
            "but only a template field can take a task result",
            id="a task result for an argument that is not a template field",
        ),
        pytest.param(
            "unknown_class",
            "Cannot import operator go_native.providers.NoSuchOperator; "
            "is the provider that has it installed on this worker?",
            id="a class that is not installed",
        ),
        pytest.param(
            "unknown_argument",
            "Cannot build operator airflow.providers.standard.operators.bash.BashOperator from its arguments: "
            "TypeError",
            id="an argument that the operator does not take",
        ),
    ],
)
def test_a_task_the_worker_cannot_build_fails_without_a_retry(errors_run, task_id, message):
    client, run_id, tis = errors_run

    assert tis[task_id]["state"] == "failed"
    assert tis[task_id]["try_number"] == 1, "the task has a retry, which a build failure does not use"
    assert message in _log(client, "go_native_providers_errors", run_id, task_id)
