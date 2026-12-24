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
End-to-end tests of assets and timetables declared in the Java SDK.

Run with::

    E2E_TEST_MODE=java_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/java_sdk_tests/test_java_sdk_assets.py -xvs

``java-native-bundle`` declares the Dags of ``AssetsDags``, each with a schedule built with ``Schedules`` or
a schedule string, and a task that lists an inlet and two outlets. ``java-test-bundle`` declares a Python
twin of each, ``java_assets_<name>_twin``, with the same schedule built with the Python classes. Airflow has
to report the same timetable and asset condition for a Java Dag and for its twin, which shows that the Dag
processor built the same timetable from what the SDK sent, and the same dependencies, which shows that it
read the same task outlets.
"""

from __future__ import annotations

import time

import pytest

from airflow_e2e_tests.constants import DOCKER_COMPOSE_HOST_PORT
from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

_PARSE_TIMEOUT = 600
_DEPENDENCIES_TIMEOUT = 120
_PAIRS = {
    "cron": "java_native_assets_cron_e2e",
    "delta": "java_native_assets_delta_e2e",
    "any": "java_native_assets_any_e2e",
    "all": "java_native_assets_all_e2e",
    "or_time": "java_native_assets_or_time_e2e",
    "partitioned": "java_native_assets_partitioned_e2e",
    "string": "java_native_assets_string_e2e",
}
# What Airflow reports of a Dag's schedule.
_SCHEDULE_FIELDS = ("timetable_summary", "timetable_description", "timetable_partitioned", "asset_expression")


_UI_API = f"http://{DOCKER_COMPOSE_HOST_PORT}/ui"


def _twin(name: str) -> str:
    return f"java_assets_{name}_twin"


def _schedule(client: AirflowClient, dag_id: str) -> dict:
    client.wait_for_dag(dag_id, timeout=_PARSE_TIMEOUT)
    details = client.get_dag_details(dag_id)
    return {field: details.get(field) for field in _SCHEDULE_FIELDS}


@pytest.mark.parametrize("name", sorted(_PAIRS))
def test_a_java_dag_has_the_schedule_of_its_python_twin(name):
    client = AirflowClient()

    java = _schedule(client, _PAIRS[name])
    python = _schedule(client, _twin(name))

    assert java == python


def test_the_schedules_differ_from_each_other():
    """A schedule lost on the way would make every Dag equal to its twin, as a Dag with no schedule is."""
    client = AirflowClient()

    summaries = {name: _schedule(client, dag_id)["timetable_summary"] for name, dag_id in _PAIRS.items()}

    assert summaries["cron"] != summaries["delta"]
    assert summaries["any"] != summaries["or_time"]
    assert len({str(summary) for summary in summaries.values()}) >= 5


@pytest.mark.parametrize("name", ["any", "all", "or_time", "partitioned"])
def test_an_asset_schedule_names_its_assets(name):
    client = AirflowClient()

    expression = _schedule(client, _PAIRS[name])["asset_expression"]

    assert "java_e2e_orders" in str(expression)


def _outlet_dependencies(client: AirflowClient, dag_id: str) -> list[tuple[str, str]]:
    """The type and label of each node the Dag points to in the dependency graph, drawn by its outlets.

    A Dag is readable before Airflow has written its dependencies, so the graph is read again until it has an edge.
    An answer that never has one is returned as it is, for the test to refuse.
    """
    client.wait_for_dag(dag_id, timeout=_PARSE_TIMEOUT)
    deadline = time.monotonic() + _DEPENDENCIES_TIMEOUT
    while True:
        graph = client._make_request(
            method="GET", endpoint="dependencies", base_url=_UI_API, params={"node_id": f"dag:{dag_id}"}
        )
        nodes = {node["id"]: node for node in graph["nodes"]}
        edges = sorted(
            (nodes[edge["target_id"]]["type"], nodes[edge["target_id"]]["label"])
            for edge in graph["edges"]
            if edge["source_id"] == f"dag:{dag_id}"
        )
        if edges or time.monotonic() > deadline:
            return edges
        time.sleep(3)


def test_the_tasks_outlets_reach_the_dags_dependencies():
    """Airflow derives a Dag's dependencies from its tasks' outlets, so no-op ``outlets`` leave none.

    Inlets make no dependency in Python either, and no API reports them, so only outlets are compared.
    """
    client = AirflowClient()

    java = _outlet_dependencies(client, _PAIRS["cron"])
    python = _outlet_dependencies(client, _twin("cron"))

    assert java == python
    assert java == [("asset", "java_e2e_orders"), ("asset-alias", "java_e2e_exports")]
