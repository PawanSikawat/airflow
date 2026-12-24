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
Helpers for the e2e tests of the assets a language SDK task uses while it runs.

A test records events with one Dag, lets another read them, and compares what the task reported with what the REST
API says about the same events. Nothing here depends on the SDK.

What an SDK's e2e Dags have to report
-------------------------------------

A task reports what it saw by returning it, so that it is the ``return_value`` XCom of the task, and :func:`report`
reads it. The value is a JSON object, and these are the shapes the helpers compare it with:

* An event of an inlet, which ``inlet_events`` returns, is an object with ``id``, ``timestamp`` (an ISO 8601 string),
  ``extra``, ``asset_name``, ``asset_uri``, ``asset_group``, ``source_dag_id``, ``source_task_id``, ``source_run_id``,
  ``source_map_index`` and ``partition_key``, as :func:`inlet_event` builds it from the REST API's event.
* An event that caused the run, which ``triggering_asset_events`` returns, is the same object with no ``id``, an
  ``asset_group`` of ``null`` and a ``source_aliases`` list of alias names, as :func:`triggering_event` builds it.
  Airflow reports such an event without its id and the group of its asset.
* The Dag that reads the events reports one object whose values are such events, lists of them, or what the task read
  from the asset state store: ``triggering``, ``inlet_events``, ``newest_first_limit_one``, ``first``, ``last``,
  ``by_extra``, ``by_other_extra``, ``alias_events``, ``watermark_before``, ``scratch``, ``scratch_after_delete`` and
  ``watermark_after``. A test reads it with :func:`report` and compares it with :func:`with_parsed_timestamps`, since
  two spellings of one instant are the same ``timestamp``.
* The handler of a Python Dag's ``@task.stub`` reports ``triggering`` (the number of events that caused the run),
  ``inlet_event_ids``, ``seen`` (a value it stored for an outlet and read back), ``seen_after_clear`` (the same key
  after ``clear``) and ``consumer_watermark`` (the ``watermark`` the consumer Dag stored for the inlet).
"""

from __future__ import annotations

import time
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

# The Dag processor starts a JVM or a bundle to parse, and each task starts another.
PARSE_TIMEOUT = 600
RUN_TIMEOUT = 600
LOG_TIMEOUT = 60


def parse_timestamp(value: str | None) -> datetime | None:
    return None if value is None else datetime.fromisoformat(value)


def asset_events(client: AirflowClient, name: str) -> list[dict[str, Any]]:
    """Every event of the asset *name*, oldest first, as the REST API reports them."""
    events = client._make_request(
        method="GET",
        endpoint="assets/events",
        params={"name_pattern": name, "limit": 100},
    )["asset_events"]
    return sorted((event for event in events if event["name"] == name), key=lambda event: event["id"])


def wait_for_dag_runs(client: AirflowClient, dag_id: str, count: int) -> list[dict[str, Any]]:
    """Wait until the Dag has *count* runs and every one has ended, and return them, oldest first."""
    deadline = time.monotonic() + RUN_TIMEOUT
    while True:
        runs = client.list_dag_runs(dag_id)["dag_runs"]
        if len(runs) >= count and all(run["state"] in {"success", "failed"} for run in runs):
            return sorted(runs, key=lambda run: run["run_after"])
        if time.monotonic() > deadline:
            raise TimeoutError(
                f"{dag_id} has {len(runs)} runs, {[run['state'] for run in runs]}; wanted {count}"
            )
        time.sleep(3)


def trigger(client: AirflowClient, dag_id: str, **conf: Any) -> str:
    """Trigger a run of the Dag with *conf*, once the Dag is parsed, and return its run ID."""
    client.wait_for_dag(dag_id, timeout=PARSE_TIMEOUT)
    body = {"logical_date": datetime.now(UTC).isoformat(), "conf": conf}
    return client.trigger_dag(dag_id, json=body)["dag_run_id"]


def run_to_success(client: AirflowClient, dag_id: str, **conf: Any) -> str:
    run_id = trigger(client, dag_id, **conf)
    assert client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=RUN_TIMEOUT) == "success"
    return run_id


def report(client: AirflowClient, dag_id: str, run_id: str, task_id: str) -> dict[str, Any]:
    """What the task returned, which a test Dag uses to report what the task saw."""
    return client.get_xcom_value(dag_id=dag_id, task_id=task_id, run_id=run_id, key="return_value")["value"]


def wait_for_log_text(client: AirflowClient, dag_id: str, run_id: str, task_id: str, text: str) -> bool:
    """Poll the task log of try 1 until it holds *text*, because the log can arrive after the run ends."""
    deadline = time.monotonic() + LOG_TIMEOUT
    while True:
        log = client.get_task_logs(dag_id=dag_id, run_id=run_id, task_id=task_id, try_number=1)
        if text in str(log):
            return True
        if time.monotonic() > deadline:
            return False
        time.sleep(3)


def inlet_event(event: dict[str, Any]) -> dict[str, Any]:
    """An event of an inlet as a task reports it, from the same event as the REST API reports it."""
    return {
        "id": event["id"],
        "timestamp": parse_timestamp(event["timestamp"]),
        "extra": event["extra"],
        "asset_name": event["name"],
        "asset_uri": event["uri"],
        "asset_group": event["group"],
        "source_dag_id": event["source_dag_id"],
        "source_task_id": event["source_task_id"],
        "source_run_id": event["source_run_id"],
        "source_map_index": event["source_map_index"],
        "partition_key": event["partition_key"],
    }


def triggering_event(event: dict[str, Any]) -> dict[str, Any]:
    """An event that caused a run as a task reports it: no id, no group, and the aliases it came through."""
    expected = inlet_event(event)
    del expected["id"]
    expected["asset_group"] = None
    expected["source_aliases"] = []
    return expected


def with_parsed_timestamps(value: Any) -> Any:
    """*value* with each ``timestamp`` parsed, so that two spellings of one instant are equal."""
    if isinstance(value, dict):
        return {
            key: parse_timestamp(item) if key == "timestamp" else with_parsed_timestamps(item)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [with_parsed_timestamps(item) for item in value]
    return value
