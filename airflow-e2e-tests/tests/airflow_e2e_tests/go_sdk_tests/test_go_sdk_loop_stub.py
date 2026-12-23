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
End-to-end test of stub tasks in a task loop body, with Go handlers.

Run with::

    E2E_TEST_MODE=go_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/go_sdk_tests/test_go_sdk_loop_stub.py -xvs

``go-sdk/dags/go_examples.py`` declares ``go_loop_stub``: a loop of three iterations over two ``@task.stub``
tasks, whose handlers are in ``go-sdk/example/bundle/loopstub``. ``refine.improve`` adds the iteration to the
previous iteration's ``refine.evaluate`` result, and ``refine.evaluate`` multiplies by ten, so the last result is
1230 in the third iteration: 1, 12 and 123 are the three estimates.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

_PARSE_TIMEOUT = 600
_GO_TASK_TIMEOUT = 600
_DAG_ID = "go_loop_stub"


@pytest.fixture(scope="module")
def completed_run() -> tuple[AirflowClient, str, str, list[dict]]:
    client = AirflowClient()
    client.wait_for_dag(_DAG_ID, timeout=_PARSE_TIMEOUT)
    client.un_pause_dag(_DAG_ID)
    run_id = client.trigger_dag(_DAG_ID, json={"logical_date": datetime.now(UTC).isoformat()})["dag_run_id"]
    state = client.wait_for_dag_run(dag_id=_DAG_ID, run_id=run_id, timeout=_GO_TASK_TIMEOUT)
    tis = client.get_task_instances(dag_id=_DAG_ID, run_id=run_id).get("task_instances", [])
    return client, run_id, state, tis


def test_every_iteration_of_the_stub_tasks_ran_a_go_handler(completed_run):
    _, _, state, tis = completed_run
    assert state == "success", {ti["task_id"]: ti["state"] for ti in tis}
    for task_id in ("refine.improve", "refine.evaluate", "refine.__loop_gate"):
        iterations = sorted(ti["loop_iteration"]["iteration"] for ti in tis if ti["task_id"] == task_id)
        assert iterations == [1, 2, 3], task_id


def test_a_handler_reads_the_previous_iteration_through_actx_loop(completed_run):
    client, run_id, _, tis = completed_run
    # A task of a loop body is addressed by the region and the pass of the instance that ran it.
    last = max(
        (ti for ti in tis if ti["task_id"] == "refine.evaluate"),
        key=lambda ti: ti["loop_iteration"]["iteration"],
    )
    region = "&".join(f"{name}={last[name]}" for name in ("region_id", "region_index") if name in last)
    value = client._make_request(
        method="GET",
        endpoint=f"dags/{_DAG_ID}/dagRuns/{run_id}/taskInstances/refine.evaluate/xcomEntries/return_value?{region}",
    )["value"]
    assert value == 1230
