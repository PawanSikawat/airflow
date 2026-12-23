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
End-to-end test of sensors and reschedule mode in the Go SDK.

Run with::

    E2E_TEST_MODE=go_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/go_sdk_tests/test_go_sdk_sensors.py -xvs

``go-sdk/example/native/sensors.go`` declares ``go_sensors``, a Dag with a sensor for each setting and outcome, and
``go_sensors_class``, whose sensors are ``airflow.BaseSensor`` operators, ``go_sensors_default_timeout``, whose sensor
sets no timeout and so ends at ``[sensors] default_timeout``, which the
stack sets to 300 seconds. ``go_sensors_stub`` in ``go-sdk/dags/go_examples.py`` is a Python Dag whose stub task runs a
Go sensor.

The tests read the structured records of each task log, so an assertion is about what the task logged and not about
a substring that the runner writes as well.
"""

from __future__ import annotations

import time
from datetime import UTC, datetime

import pytest
import requests

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

_PARSE_TIMEOUT = 600
_RUN_TIMEOUT = 900
_RESCHEDULED = "Rescheduling task, marking task as UP_FOR_RESCHEDULE"
_STUB_READY_KEY_PREFIX = "go_sensors_stub_ready_"


def _trigger(client: AirflowClient, dag_id: str) -> str:
    client.wait_for_dag(dag_id, timeout=_PARSE_TIMEOUT)
    client.un_pause_dag(dag_id)
    # The API refuses a run that has no logical date.
    return client.trigger_dag(dag_id, json={"logical_date": datetime.now(UTC).isoformat()})["dag_run_id"]


def _states(client: AirflowClient, dag_id: str, run_id: str) -> dict[str, dict]:
    tis = client.get_task_instances(dag_id=dag_id, run_id=run_id).get("task_instances", [])
    return {ti["task_id"]: ti for ti in tis}


def _tries(client: AirflowClient, dag_id: str, run_id: str, task_id: str) -> list[tuple[int, str]]:
    """Each try of a task instance with the state it ended in, from the history that Airflow records.

    A task instance spends only its retry delay in ``up_for_retry`` and a poll can miss that, so a retry is read
    from the history: a try that ended in a retry is recorded as ``failed`` and the next try follows it.
    """
    body = client.get_task_instance_tries(dag_id, run_id, task_id)
    return [(try_["try_number"], str(try_["state"])) for try_ in body["task_instances"]]


def _records(client: AirflowClient, run_id: str, task_id: str, try_number: int = 1) -> list[dict]:
    return client.get_task_log_records("go_sensors", run_id, task_id, try_number=try_number)


def _reschedules(records: list[dict]) -> list[dict]:
    return [record for record in records if record.get("event") == _RESCHEDULED]


def _failure(records: list[dict]) -> str:
    """The error of the record that the runner writes when a task fails."""
    (record,) = (r for r in records if r.get("event") == "Task failed")
    return str(record["error"])


def _skip_reason(records: list[dict]) -> str:
    (record,) = (r for r in records if r.get("event") == "Task skipped")
    return str(record["reason"])


def _parse(moment: object) -> datetime:
    return datetime.fromisoformat(str(moment).replace("Z", "+00:00"))


@pytest.fixture(scope="module")
def sensors_run() -> tuple[AirflowClient, str, str, dict[str, dict]]:
    client = AirflowClient()
    run_id = _trigger(client, "go_sensors")
    state = client.wait_for_dag_run("go_sensors", run_id, timeout=_RUN_TIMEOUT)
    return client, run_id, state, _states(client, "go_sensors", run_id)


def test_every_sensor_ends_as_its_settings_say(sensors_run):
    _, _, run_state, tis = sensors_run

    assert {task_id: ti["state"] for task_id, ti in tis.items()} == {
        "arm_flag": "success",
        "wait_poke": "success",
        "use_value": "success",
        "wait_reschedule": "success",
        "wait_backoff": "success",
        "wait_silent": "success",
        "times_out": "failed",
        "times_out_soft": "skipped",
        "broken_never_fail": "skipped",
        "broken_retries": "failed",
        "restarts_clock": "failed",
        "finish": "success",
    }
    assert run_state == "success", "finish runs whatever the sensors did"


def test_a_reschedule_is_not_a_try_and_a_poke_mode_sensor_never_leaves_running(sensors_run):
    client, run_id, _, tis = sensors_run

    assert _reschedules(_records(client, run_id, "wait_reschedule"))
    assert _tries(client, "go_sensors", run_id, "wait_reschedule") == [(1, "success")]
    assert tis["wait_reschedule"]["try_number"] == 1
    assert not _reschedules(_records(client, run_id, "wait_poke"))
    assert _tries(client, "go_sensors", run_id, "wait_poke") == [(1, "success")]
    assert tis["wait_poke"]["try_number"] == 1


def test_a_rescheduled_run_is_due_one_poke_interval_after_it_asked(sensors_run):
    client, run_id, _, _ = sensors_run

    reschedules = _reschedules(_records(client, run_id, "wait_reschedule"))

    assert reschedules, "the sensor rescheduled at least once"
    for record in reschedules:
        gap = (_parse(record["reschedule_date"]) - _parse(record["timestamp"])).total_seconds()
        assert 3.5 <= gap <= 5.5, gap


def test_a_poke_mode_sensor_keeps_its_slot_and_says_how_long_it_waits(sensors_run):
    client, run_id, _, _ = sensors_run

    records = _records(client, run_id, "wait_poke")

    waits = [
        str(r["event"]) for r in records if str(r.get("event", "")).startswith("Sensor not done, poking")
    ]
    assert waits
    assert set(waits) == {"Sensor not done, poking again in 2.0 seconds"}
    assert not _reschedules(records)
    assert [r["event"] for r in records if r.get("event") == "Success criteria met. Exiting."]


def test_the_exponential_backoff_starts_at_a_second_and_stays_under_max_wait(sensors_run):
    client, run_id, _, _ = sensors_run

    records = _records(client, run_id, "wait_backoff")

    intervals = [
        float(str(r["event"]).removeprefix("new poke interval is "))
        for r in records
        if str(r.get("event", "")).startswith("new poke interval is ")
    ]
    assert len(intervals) >= 3
    assert intervals[0] == 1.0
    assert all(1.0 <= interval <= 3.0 for interval in intervals)
    assert intervals == sorted(intervals)


def test_silent_fail_keeps_poking_and_logs_each_error(sensors_run):
    client, run_id, _, _ = sensors_run

    records = _records(client, run_id, "wait_silent")

    failures = [r for r in records if r.get("event") == "Sensor poke failed"]
    assert failures
    assert {str(r["level"]).lower() for r in failures} == {"error"}
    assert all("the flag is not set" in str(r["error"]) for r in failures)


def test_a_sensor_that_times_out_fails_without_a_retry_and_says_so(sensors_run):
    client, run_id, _, tis = sensors_run

    assert _tries(client, "go_sensors", run_id, "times_out") == [(1, "failed")]
    assert tis["times_out"]["try_number"] == 1
    error = _failure(_records(client, run_id, "times_out"))
    assert error.startswith("Sensor has timed out; run duration of ")
    assert error.endswith(" seconds exceeds the specified timeout of 8.0.")


def test_soft_fail_skips_a_timeout_and_never_fail_skips_a_poke_error(sensors_run):
    client, run_id, _, _ = sensors_run

    soft = _skip_reason(_records(client, run_id, "times_out_soft"))
    never = _skip_reason(_records(client, run_id, "broken_never_fail"))

    assert "Sensor has timed out; run duration of " in soft
    assert soft.endswith(" seconds exceeds the specified timeout of 6.0.")
    assert never.endswith("Skipping due to NeverFail is set to true.")


def test_a_poke_error_with_no_flag_is_an_ordinary_failure_that_retries(sensors_run):
    client, run_id, _, tis = sensors_run

    assert _tries(client, "go_sensors", run_id, "broken_retries") == [(1, "failed"), (2, "failed")]
    assert tis["broken_retries"]["try_number"] == 2
    assert _failure(_records(client, run_id, "broken_retries", try_number=2)) == "the lookup failed"


def test_a_retry_in_reschedule_mode_starts_the_timeout_again(sensors_run):
    client, run_id, _, tis = sensors_run

    assert _tries(client, "go_sensors", run_id, "restarts_clock") == [(1, "failed"), (2, "failed")]
    assert tis["restarts_clock"]["try_number"] == 2
    first = _records(client, run_id, "restarts_clock", try_number=1)
    second = _records(client, run_id, "restarts_clock", try_number=2)
    assert _failure(first) == "the first try fails on its third poke"
    error = _failure(second)
    assert error.startswith("Sensor has timed out; run duration of ")
    assert error.endswith(" seconds exceeds the specified timeout of 20.0.")
    # Pokes are 5 seconds apart, so a timeout of 20 seconds takes 3 or 4 reschedules in a try whose clock started
    # with it, and fewer when the scheduler is slow to start a run again. A clock carried over from the first try
    # would end the second one after at most one, so at least 2 tells a restart from a carry-over.
    assert len(_reschedules(second)) >= 2


def test_a_task_after_a_sensor_reads_its_value(sensors_run):
    client, run_id, _, _ = sensors_run

    value = client.get_xcom_value(dag_id="go_sensors", task_id="use_value", run_id=run_id, key="return_value")

    assert value["value"] == "flag was set"


def test_a_sensor_with_no_timeout_ends_at_the_default_of_the_stack():
    client = AirflowClient()
    run_id = _trigger(client, "go_sensors_default_timeout")

    state = client.wait_for_dag_run("go_sensors_default_timeout", run_id, timeout=_RUN_TIMEOUT)

    assert state == "failed"
    records = client.get_task_log_records("go_sensors_default_timeout", run_id, "no_timeout")
    assert _failure(records).endswith(" seconds exceeds the specified timeout of 300.0.")


def test_a_stub_task_can_run_a_go_sensor_that_the_test_releases():
    client = AirflowClient()
    dag_id = "go_sensors_stub"
    run_id = _trigger(client, dag_id)

    deadline = time.monotonic() + 300
    seen: set[str] = set()
    while "up_for_reschedule" not in seen and time.monotonic() < deadline:
        seen.add(str(_states(client, dag_id, run_id).get("wait_for_report", {}).get("state")))
        time.sleep(1)
    assert "up_for_reschedule" in seen, seen
    client.set_variable(_STUB_READY_KEY_PREFIX + run_id, "report ready")
    state = client.wait_for_dag_run(dag_id, run_id, timeout=_RUN_TIMEOUT)

    assert state == "success"
    assert _states(client, dag_id, run_id)["wait_for_report"]["try_number"] == 1
    value = client.get_xcom_value(dag_id=dag_id, task_id="wait_for_report", run_id=run_id, key="return_value")
    assert value["value"] == "report ready"
    assert _tries(client, dag_id, run_id, "wait_for_report") == [(1, "success")]


def test_a_class_sensor_pushes_its_value_and_a_nil_value_pushes_nothing():
    client = AirflowClient()
    dag_id = "go_sensors_class"
    run_id = _trigger(client, dag_id)

    state = client.wait_for_dag_run(dag_id, run_id, timeout=_RUN_TIMEOUT)

    tis = _states(client, dag_id, run_id)
    assert state == "success", {task_id: ti["state"] for task_id, ti in tis.items()}
    value = client.get_xcom_value(dag_id=dag_id, task_id="class_sensor", run_id=run_id, key="return_value")
    assert value["value"].startswith("found orders-20"), "the argument was rendered before the sensor poked"
    with pytest.raises(requests.HTTPError) as missing:
        client.get_xcom_value(dag_id=dag_id, task_id="class_sensor_nil", run_id=run_id, key="return_value")
    assert missing.value.response is not None
    assert missing.value.response.status_code == 404
    steps = [
        str(r["step"])
        for r in client.get_task_log_records(dag_id, run_id, "class_sensor")
        if r.get("event") == "Operator step"
    ]
    assert steps == ["resolve", "construct", "render", "execute", "push"], "a sensor has no other steps"
    nil_steps = [
        str(r["step"])
        for r in client.get_task_log_records(dag_id, run_id, "class_sensor_nil")
        if r.get("event") == "Operator step"
    ]
    assert nil_steps == ["resolve", "construct", "render", "execute"], "nothing is pushed for a nil value"
