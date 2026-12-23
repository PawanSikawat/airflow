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
End-to-end test of sensors and reschedule mode in the Java SDK.

Run with::

    E2E_TEST_MODE=java_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/java_sdk_tests/test_java_sdk_sensors.py -xvs

``java-native-bundle`` declares ``java_native_sensors_e2e``, a Dag with a ``BaseSensor`` class for each setting and
outcome, ``java_native_sensors_default_timeout_e2e``, whose sensor sets no timeout and so ends at ``[sensors]
default_timeout``, which the stack sets to 300 seconds, ``java_native_sensors_class_e2e``, ``java_native_sensors_annotation_e2e``,
whose sensors are methods annotated with ``@Airflow.Task.Sensor``, ``java_native_sensors_stop_e2e`` and
``java_native_sensors_execution_timeout_e2e``. ``java-test-bundle`` implements the stub of ``java_sensors_stub``, a Python
Dag whose stub task runs a Java sensor declared with ``@Airflow.TaskHandler.Sensor``.

Each reschedule starts a JVM, so the assertions allow for the latency of the scheduler and of the JVM: they ask for a
reschedule, or for several, and never for an exact number.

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
_LOG_TIMEOUT = 120
_RESCHEDULED = "Rescheduling task, marking task as UP_FOR_RESCHEDULE"
_STUB_READY_KEY_PREFIX = "java_sensors_stub_ready_"
_FINAL = {"success", "failed"}
_FLAG_DAG = "java_native_sensors_e2e"


def _trigger(client: AirflowClient, dag_id: str) -> str:
    client.wait_for_dag(dag_id, timeout=_PARSE_TIMEOUT)
    client.un_pause_dag(dag_id)
    # The API refuses a run that has no logical date.
    return client.trigger_dag(dag_id, json={"logical_date": datetime.now(UTC).isoformat()})["dag_run_id"]


def _states(client: AirflowClient, dag_id: str, run_id: str) -> dict[str, dict]:
    tis = client.get_task_instances(dag_id=dag_id, run_id=run_id).get("task_instances", [])
    return {ti["task_id"]: ti for ti in tis}


def _watch_until_done(client: AirflowClient, dag_id: str, run_id: str) -> tuple[str, dict[str, set[str]]]:
    """Poll a Dag run until it ends, and return its state and every state each task instance was seen in."""
    seen: dict[str, set[str]] = {}
    deadline = time.monotonic() + _RUN_TIMEOUT
    while time.monotonic() < deadline:
        for task_id, ti in _states(client, dag_id, run_id).items():
            seen.setdefault(task_id, set()).add(str(ti["state"]))
        state = client.get_dag_run(dag_id, run_id)["state"]
        if state in _FINAL:
            for task_id, ti in _states(client, dag_id, run_id).items():
                seen.setdefault(task_id, set()).add(str(ti["state"]))
            return state, seen
        time.sleep(1)
    raise TimeoutError(f"Dag run {dag_id}/{run_id} did not end in {_RUN_TIMEOUT} seconds")


def _records(client: AirflowClient, run_id: str, task_id: str, try_number: int = 1) -> list[dict]:
    return client.get_task_log_records(_FLAG_DAG, run_id, task_id, try_number=try_number)


def _reschedules(records: list[dict]) -> list[dict]:
    return [record for record in records if record.get("event") == _RESCHEDULED]


def _failure(records: list[dict]) -> str:
    """The error of the record that the runner writes when a task fails."""
    (record,) = (r for r in records if r.get("event") == "Error executing task")
    return str(record["error"])


def _skip_reason(records: list[dict]) -> str:
    (record,) = (r for r in records if str(r.get("event", "")).startswith("Skipping task: "))
    return str(record["event"]).removeprefix("Skipping task: ")


def _records_so_far(client: AirflowClient, dag_id: str, run_id: str, task_id: str) -> list[dict]:
    """The records a task has logged, none before it has a log, for a loop that polls until it logs something."""
    return client.get_task_log_records(dag_id, run_id, task_id, missing_ok=True)


def _steps(records: list[dict]) -> list[str]:
    return [str(r["step"]) for r in records if r.get("event") == "Operator step"]


def _parse(moment: object) -> datetime:
    return datetime.fromisoformat(str(moment).replace("Z", "+00:00"))


def _has_no_xcom(client: AirflowClient, dag_id: str, run_id: str, task_id: str) -> bool:
    try:
        client.get_xcom_value(dag_id=dag_id, task_id=task_id, run_id=run_id, key="return_value")
    except requests.HTTPError as err:
        return err.response is not None and err.response.status_code == 404
    return False


@pytest.fixture(scope="module")
def sensors_run() -> tuple[AirflowClient, str, str, dict[str, set[str]], dict[str, dict]]:
    client = AirflowClient()
    run_id = _trigger(client, _FLAG_DAG)
    state, seen = _watch_until_done(client, _FLAG_DAG, run_id)
    return client, run_id, state, seen, _states(client, _FLAG_DAG, run_id)


def test_every_sensor_ends_as_its_settings_say(sensors_run):
    _, _, run_state, _, tis = sensors_run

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
    _, _, _, seen, tis = sensors_run

    assert "up_for_reschedule" in seen["wait_reschedule"]
    assert "up_for_retry" not in seen["wait_reschedule"]
    assert tis["wait_reschedule"]["try_number"] == 1
    assert "up_for_reschedule" not in seen["wait_poke"]
    assert tis["wait_poke"]["try_number"] == 1


def test_a_rescheduled_run_is_due_one_poke_interval_after_it_asked(sensors_run):
    client, run_id, _, _, _ = sensors_run

    reschedules = _reschedules(_records(client, run_id, "wait_reschedule"))

    assert reschedules, "the sensor rescheduled at least once"
    for record in reschedules:
        gap = (_parse(record["reschedule_date"]) - _parse(record["timestamp"])).total_seconds()
        assert 3.5 <= gap <= 5.5, gap


def test_the_config_of_a_task_overrides_the_settings_of_its_sensor_class(sensors_run):
    client, run_id, _, _, _ = sensors_run

    records = _records(client, run_id, "wait_poke")

    waits = [
        str(r["event"]) for r in records if str(r.get("event", "")).startswith("Sensor not done, poking")
    ]
    assert waits, "the sensor was not done at its first poke"
    # The class asks for a minute, and the config of the task for two seconds.
    assert set(waits) == {"Sensor not done, poking again in 2.0 seconds"}
    assert not _reschedules(records)
    assert [r["event"] for r in records if r.get("event") == "Success criteria met. Exiting."]


def test_the_exponential_backoff_starts_at_a_second_and_stays_under_max_wait(sensors_run):
    client, run_id, _, _, _ = sensors_run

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
    client, run_id, _, _, _ = sensors_run

    records = _records(client, run_id, "wait_silent")

    failures = [r for r in records if r.get("event") == "Sensor poke failed"]
    assert failures
    assert {str(r["level"]).lower() for r in failures} == {"error"}
    assert all("the flag is not set" in str(r["error"]) for r in failures)


def test_a_sensor_that_times_out_fails_without_a_retry_and_says_so(sensors_run):
    client, run_id, _, seen, tis = sensors_run

    assert "up_for_retry" not in seen["times_out"]
    assert tis["times_out"]["try_number"] == 1
    error = _failure(_records(client, run_id, "times_out"))
    assert "Sensor has timed out; run duration of " in error
    assert error.endswith(" seconds exceeds the specified timeout of 8.0.")


def test_soft_fail_skips_a_timeout_and_never_fail_skips_a_poke_error(sensors_run):
    client, run_id, _, _, _ = sensors_run

    soft = _skip_reason(_records(client, run_id, "times_out_soft"))
    never = _skip_reason(_records(client, run_id, "broken_never_fail"))

    assert soft.startswith("Sensor has timed out; run duration of ")
    assert soft.endswith(" seconds exceeds the specified timeout of 6.0.")
    assert never == "Skipping due to neverFail is set to true."


def test_a_poke_error_with_no_flag_is_an_ordinary_failure_that_retries(sensors_run):
    client, run_id, _, _, tis = sensors_run

    # The task instance spends only its retry delay in up_for_retry, which a poll can miss on a slow stack, so the
    # evidence of the retry is the second try and the failure that each try logged.
    assert tis["broken_retries"]["try_number"] == 2
    assert tis["broken_retries"]["max_tries"] == 1
    for try_number in (1, 2):
        error = _failure(_records(client, run_id, "broken_retries", try_number=try_number))
        assert "the lookup failed" in error, (try_number, error)


def test_a_retry_in_reschedule_mode_starts_the_timeout_again(sensors_run):
    client, run_id, _, _, tis = sensors_run

    assert tis["restarts_clock"]["try_number"] == 2
    first = _records(client, run_id, "restarts_clock", try_number=1)
    second = _records(client, run_id, "restarts_clock", try_number=2)
    assert "the first try fails on its third poke" in _failure(first)
    error = _failure(second)
    assert "Sensor has timed out; run duration of " in error
    assert error.endswith(" seconds exceeds the specified timeout of 30.0.")
    # Pokes are 5 seconds apart, so a timeout of 30 seconds takes up to 6 reschedules in a try whose clock started
    # with it, and fewer when the scheduler or the JVM is slow to start a run again. A clock carried over from the
    # first try would end the second one after at most one, so at least 2 tells a restart from a carry-over.
    assert len(_reschedules(second)) >= 2


def test_a_task_after_a_sensor_reads_its_value(sensors_run):
    client, run_id, _, _, _ = sensors_run

    value = client.get_xcom_value(dag_id=_FLAG_DAG, task_id="use_value", run_id=run_id, key="return_value")

    assert value["value"] == "flag was set"


def test_a_sensor_with_no_timeout_ends_at_the_default_of_the_stack():
    client = AirflowClient()
    dag_id = "java_native_sensors_default_timeout_e2e"
    run_id = _trigger(client, dag_id)

    state, _ = _watch_until_done(client, dag_id, run_id)

    assert state == "failed"
    error = _failure(client.get_task_log_records(dag_id, run_id, "no_timeout"))
    assert error.endswith(" seconds exceeds the specified timeout of 300.0.")


def test_a_stub_task_can_run_a_java_sensor_that_the_test_releases():
    client = AirflowClient()
    dag_id = "java_sensors_stub"
    run_id = _trigger(client, dag_id)

    deadline = time.monotonic() + 300
    seen: set[str] = set()
    while "up_for_reschedule" not in seen and time.monotonic() < deadline:
        seen.add(str(_states(client, dag_id, run_id).get("wait_for_report", {}).get("state")))
        time.sleep(1)
    assert "up_for_reschedule" in seen, seen
    client.set_variable(_STUB_READY_KEY_PREFIX + run_id, "report ready")
    state, seen_all = _watch_until_done(client, dag_id, run_id)

    assert state == "success"
    assert _states(client, dag_id, run_id)["wait_for_report"]["try_number"] == 1
    value = client.get_xcom_value(dag_id=dag_id, task_id="wait_for_report", run_id=run_id, key="return_value")
    assert value["value"] == "report ready"
    assert "up_for_retry" not in seen_all["wait_for_report"]


def test_a_class_sensor_pushes_its_value_and_no_value_pushes_nothing():
    client = AirflowClient()
    dag_id = "java_native_sensors_class_e2e"
    run_id = _trigger(client, dag_id)

    state, _ = _watch_until_done(client, dag_id, run_id)

    tis = _states(client, dag_id, run_id)
    assert state == "success", {task_id: ti["state"] for task_id, ti in tis.items()}
    value = client.get_xcom_value(dag_id=dag_id, task_id="class_sensor", run_id=run_id, key="return_value")
    assert value["value"] == "found orders"
    assert _has_no_xcom(client, dag_id, run_id, "class_sensor_nil")
    zero = client.get_xcom_value(
        dag_id=dag_id, task_id="class_sensor_zero", run_id=run_id, key="return_value"
    )
    assert zero["value"] == 0, "done(0) is a value, and is pushed"
    for task_id, steps in {
        "class_sensor": ["resolve", "construct", "execute", "push"],
        "class_sensor_nil": ["resolve", "construct", "execute"],
        "class_sensor_zero": ["resolve", "construct", "execute", "push"],
    }.items():
        assert _steps(client.get_task_log_records(dag_id, run_id, task_id)) == steps, task_id


def test_a_sensor_declared_with_an_annotation_takes_its_arguments_and_its_settings():
    client = AirflowClient()
    dag_id = "java_native_sensors_annotation_e2e"
    run_id = _trigger(client, dag_id)

    state, seen = _watch_until_done(client, dag_id, run_id)

    tis = _states(client, dag_id, run_id)
    assert state == "success", {task_id: ti["state"] for task_id, ti in tis.items()}
    assert "up_for_reschedule" in seen["annotated_sensor"], "reschedule mode came from the annotation"
    assert "up_for_reschedule" not in seen["annotated_boolean"]
    value = client.get_xcom_value(
        dag_id=dag_id, task_id="annotated_sensor", run_id=run_id, key="return_value"
    )
    assert value["value"] == "from the note task: flag was set"
    assert _has_no_xcom(client, dag_id, run_id, "annotated_boolean"), "a boolean method is done with no value"


def test_a_sensor_that_overrides_on_kill_ends_its_wait_when_the_task_is_stopped():
    client = AirflowClient()
    dag_id = "java_native_sensors_stop_e2e"
    run_id = _trigger(client, dag_id)
    deadline = time.monotonic() + _RUN_TIMEOUT
    while client.get_task_instance(dag_id, run_id, "waiter")["state"] != "running":
        assert time.monotonic() < deadline, "the task did not start"
        time.sleep(2)
    # The task instance is running before the JVM has installed its stop handler, so wait for the execute step.
    while "execute" not in _steps(_records_so_far(client, dag_id, run_id, "waiter")):
        assert time.monotonic() < deadline, "the task never logged the execute step"
        time.sleep(2)

    client.set_task_instance_state(dag_id, run_id, "waiter", "failed")

    assert client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_RUN_TIMEOUT) == "failed"
    stopped_at = time.monotonic() + _LOG_TIMEOUT
    while True:
        records = _records_so_far(client, dag_id, run_id, "waiter")
        if any(r.get("event") == "OnKill saw isCancelled=true" for r in records) and any(
            "Airflow asked the sensor to stop" in str(r.get("error", "")) for r in records
        ):
            break
        assert time.monotonic() < stopped_at, "onKill ran and the wait of 10 minutes did not end at the stop"
        time.sleep(3)


def test_a_poke_mode_sensor_is_stopped_by_the_supervisor_at_its_execution_timeout_and_not_by_the_loop():
    client = AirflowClient()
    dag_id = "java_native_sensors_execution_timeout_e2e"
    run_id = _trigger(client, dag_id)

    state, _ = _watch_until_done(client, dag_id, run_id)

    assert state == "failed"
    assert _states(client, dag_id, run_id)["slow"]["state"] == "failed"
    log = str(client.get_task_logs(dag_id=dag_id, run_id=run_id, task_id="slow"))
    # Java has no timer for execution_timeout: the supervisor ends the JVM, and the loop's own timeout of 10 minutes never fires.
    assert "Task did not stop before execution_timeout elapsed; terminating process" in log
    assert "Sensor has timed out" not in log
