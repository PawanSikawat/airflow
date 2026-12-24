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
End-to-end tests of the operators of Airflow providers in a Java Dag, and of hooks.

Run with::

    E2E_TEST_MODE=java_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/java_sdk_tests/test_java_sdk_providers.py -xvs

The ``airflow-e2e-tests/java-native-bundle`` JAR declares ``java_native_providers_e2e`` (a ``BashOperator`` added with
``OperatorTask.useOperator`` that takes the result of a Java task, one bound with a binding, and a Java task that reads
the result of the first), ``java_native_providers_errors_e2e`` (a failing operator that Airflow retries, two that run
past an ``execution_timeout``, three tasks that the Python worker cannot build, and one routed to the Java coordinator
by mistake) and ``java_native_hooks_e2e`` (two Java tasks that read a connection with a ``Hook``). A Python worker runs
each operator that Python implements, so the Java runtime never starts for them.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

_PARSE_TIMEOUT = 600
_RUN_TIMEOUT = 600
_LOGICAL_DATE = datetime(2026, 12, 1, 8, 0, tzinfo=UTC)
_QUEUE = "java-native"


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
    run_id, state, tis = _run(client, "java_native_providers_e2e")
    assert state == "success", {task_id: ti["state"] for task_id, ti in tis.items()}
    return client, run_id, tis


@pytest.fixture(scope="module")
def errors_run() -> tuple[AirflowClient, str, dict[str, dict]]:
    client = AirflowClient()
    run_id, state, tis = _run(client, "java_native_providers_errors_e2e")
    assert state == "failed", {task_id: ti["state"] for task_id, ti in tis.items()}
    return client, run_id, tis


@pytest.fixture(scope="module")
def hooks_run() -> tuple[AirflowClient, str, dict[str, dict]]:
    client = AirflowClient()
    client.set_connection(
        "java_e2e_warehouse",
        conn_type="http",
        host="warehouse.example.com",
        login="loader",
        password="secret-value",
        port=5432,
    )
    run_id, state, tis = _run(client, "java_native_hooks_e2e")
    assert state == "success", {task_id: ti["state"] for task_id, ti in tis.items()}
    return client, run_id, tis


def test_use_operator_runs_a_python_operator_on_the_result_of_a_java_task(providers_run):
    client, run_id, tis = providers_run

    assert {task_id: ti["state"] for task_id, ti in tis.items()} == {
        "makeCommand": "success",
        "shell": "success",
        "describeOutput": "success",
        "bound": "success",
    }
    assert _xcom(client, "java_native_providers_e2e", run_id, "shell") == "made-by-java"


def test_a_bound_operator_renders_its_templates_on_the_python_worker(providers_run):
    client, run_id, _ = providers_run

    assert _xcom(client, "java_native_providers_e2e", run_id, "bound") == "2026-12-01 prod"


def test_a_java_task_reads_the_result_of_a_python_operator(providers_run):
    client, run_id, _ = providers_run

    assert _xcom(client, "java_native_providers_e2e", run_id, "describeOutput") == 'Java read "made-by-java"'


def test_a_python_worker_builds_the_operator_and_the_java_runtime_does_not_start(providers_run):
    client, run_id, tis = providers_run

    for task_id in ("shell", "bound"):
        log = _log(client, "java_native_providers_e2e", run_id, task_id)
        assert "Built provider operator from the run context" in log, task_id
        assert "airflow.providers.standard.operators.bash.BashOperator" in log, task_id
        assert "Operator step" not in log, task_id
        assert tis[task_id]["queue"] == "default", "keeps [operators] default_queue"
    assert tis["makeCommand"]["queue"] == _QUEUE


def test_a_failing_python_operator_is_retried_by_airflow(errors_run):
    _, _, tis = errors_run

    assert tis["fails"]["state"] == "failed"
    assert tis["fails"]["try_number"] == 2


@pytest.mark.parametrize("task_id", ["times_out", "kwarg_times_out"])
def test_a_python_operator_stops_at_its_execution_timeout(errors_run, task_id):
    # kwarg_times_out sets the timeout as a Duration argument, so the operator stopping shows that it arrived as a timedelta.
    client, run_id, tis = errors_run

    assert tis[task_id]["state"] == "failed"
    assert tis[task_id]["try_number"] == 1
    assert "Timeout" in _log(client, "java_native_providers_errors_e2e", run_id, task_id)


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
            "Cannot import operator java_native.providers.NoSuchOperator; "
            "is the provider that has it installed on this worker?",
            id="a class that is not installed",
        ),
        pytest.param(
            "unknown_argument",
            "Cannot build operator airflow.providers.standard.operators.bash.BashOperator from its arguments: "
            "TypeError",
            id="an argument that the operator does not take",
        ),
        pytest.param(
            "misrouted",
            "Operator airflow.providers.standard.operators.bash.BashOperator is implemented in Python, "
            "so a Python worker has to run it; do not route its queue to a Java coordinator",
            id="a task routed to the Java coordinator",
        ),
    ],
)
def test_a_task_that_cannot_run_fails_without_a_retry(errors_run, task_id, message):
    client, run_id, tis = errors_run

    assert tis[task_id]["state"] == "failed"
    assert tis[task_id]["try_number"] == 1, "the task has a retry, which this failure does not use"
    assert message in _log(client, "java_native_providers_errors_e2e", run_id, task_id)


def test_a_hook_reads_a_connection_and_two_hooks_agree(hooks_run):
    client, run_id, _ = hooks_run

    assert _xcom(client, "java_native_hooks_e2e", run_id, "read") == {
        "conn": "http://loader@warehouse.example.com:5432",
        "types": ["e2e"],
        "other_hook_agrees": True,
    }


def test_a_hook_that_reads_a_missing_connection_gets_the_clients_error(hooks_run):
    client, run_id, _ = hooks_run

    assert _xcom(client, "java_native_hooks_e2e", run_id, "read_missing") == "ApiError"
