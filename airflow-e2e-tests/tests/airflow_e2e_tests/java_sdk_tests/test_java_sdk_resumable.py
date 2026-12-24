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
End-to-end tests of resumable jobs in the Java SDK.

Run with::

    E2E_TEST_MODE=java_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/java_sdk_tests/test_java_sdk_resumable.py -xvs

``java-native-bundle`` declares ``java_native_resumable_e2e``, whose tasks are annotated methods, and
``java_native_resumable_interface_e2e``, whose tasks are classes that implement ``Task``. Each Dag has a task for each way
that a retry finds, resumes or replaces the job of an earlier try, and one that is not durable. The jobs run on the stack's
mock job server, which fails the first job of a prompt that starts with ``fail-once`` and can resume a job under a new ID.
A task whose first try kills its own process with SIGKILL records the kill in a Variable first, because a killed process
leaves no other evidence that the task would see on the retry. ``java_resumable_stub`` in ``java-test-bundle`` is a Python
Dag whose stub task runs the same kind of job from a handler.

The tests read the task state store, the durable execution record that the logs banner shows, the structured records of the
task logs, and the jobs that the mock job server holds.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from http import HTTPStatus
from typing import Any

import pytest
import requests

from airflow_e2e_tests.constants import MOCK_JOB_SERVER_URL
from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

_PARSE_TIMEOUT = 600
_RUN_TIMEOUT = 600

_ANNOTATION_DAG_ID = "java_native_resumable_e2e"
_INTERFACE_DAG_ID = "java_native_resumable_interface_e2e"
_NATIVE_DAG_IDS = [_ANNOTATION_DAG_ID, _INTERFACE_DAG_ID]
_STUB_DAG_ID = "java_resumable_stub"
_STUB_TASK_ID = "job_reconnect_stub"

_TRIES = {
    "job_reconnect": 2,
    "job_already_succeeded": 2,
    "job_resume": 2,
    "job_resubmit": 2,
    "job_not_durable": 1,
    "job_lost_id": 2,
    # The process dies in the second try, after the server resumed the job under a new ID.
    "job_resume_lost_id": 3,
}
# The tasks whose process is killed, and what they recorded in a Variable just before it.
_KILLS = {
    "job_reconnect": "try 1 killed in poll",
    "job_already_succeeded": "try 1 killed in result",
    "job_lost_id": "try 1 killed in submit",
    "job_resume_lost_id": "try 2 killed in resume",
}
_ID_KEY = "job_id"
_DURABLE_KEY = "__airflow_durable__"


@dataclass
class _Run:
    client: AirflowClient
    dag_id: str
    run_id: str
    state: str
    tis: dict[str, dict]

    def try_number(self, task_id: str) -> int:
        return self.tis[task_id]["try_number"]

    def xcom(self, task_id: str) -> Any:
        return self.client.get_xcom_value(
            dag_id=self.dag_id, task_id=task_id, run_id=self.run_id, key="return_value"
        )["value"]

    def stored(self, task_id: str, key: str) -> Any:
        return self.client.get_task_state_store(
            dag_id=self.dag_id, run_id=self.run_id, task_id=task_id, key=key
        )["value"]

    def stored_keys(self, task_id: str) -> list[str]:
        body = self.client.get_task_state_store(dag_id=self.dag_id, run_id=self.run_id, task_id=task_id)
        return [entry["key"] for entry in body["task_state_store"]]

    def tries(self, task_id: str) -> list[dict]:
        """What each try did with the job, oldest first, as the logs banner reads it."""
        body = self.client.get_durable_execution(self.dag_id, self.run_id, task_id)
        return sorted(body["tries"], key=lambda entry: entry["try_number"])

    def records(self, task_id: str, try_number: int) -> list[dict]:
        return self.client.get_task_log_records(self.dag_id, self.run_id, task_id, try_number=try_number)

    def events(self, task_id: str, try_number: int, event: str) -> list[dict]:
        """The structured records of one try whose event is exactly ``event``."""
        return [record for record in self.records(task_id, try_number) if record.get("event") == event]

    def death(self, task_id: str) -> str:
        """What the task recorded just before it killed its process."""
        key = f"java_resumable_death_{self.run_id}_{task_id}"
        return self.client.get_variable(key)["value"]

    def jobs(self, prompt: str) -> list[dict]:
        """The jobs this Dag run sent to the mock job server for the prompt ``prompt``, oldest first."""
        response = requests.get(f"{MOCK_JOB_SERVER_URL}/_jobs", timeout=30)
        response.raise_for_status()
        return [job for job in response.json() if job["input"] == f"{prompt} {self.run_id}"]


def _trigger(client: AirflowClient, dag_id: str) -> str:
    client.un_pause_dag(dag_id)
    # The API refuses a run that has no logical date.
    return client.trigger_dag(dag_id, json={"logical_date": datetime.now(UTC).isoformat()})["dag_run_id"]


def _finish(client: AirflowClient, dag_id: str, run_id: str) -> _Run:
    state = client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_RUN_TIMEOUT)
    listing = client.get_task_instances(dag_id=dag_id, run_id=run_id)
    assert len(listing["task_instances"]) == listing["total_entries"], "the listing is paged"
    tis = {ti["task_id"]: ti for ti in listing["task_instances"]}
    return _Run(client=client, dag_id=dag_id, run_id=run_id, state=state, tis=tis)


@pytest.fixture(scope="module")
def runs() -> dict[str, _Run]:
    """One finished run of each Dag; the runs go in parallel."""
    client = AirflowClient()
    dag_ids = [*_NATIVE_DAG_IDS, _STUB_DAG_ID]
    for dag_id in dag_ids:
        client.wait_for_dag(dag_id, timeout=_PARSE_TIMEOUT)
    run_ids = {dag_id: _trigger(client, dag_id) for dag_id in dag_ids}
    return {dag_id: _finish(client, dag_id, run_id) for dag_id, run_id in run_ids.items()}


@pytest.fixture(scope="module", params=_NATIVE_DAG_IDS, ids=["annotations", "task classes"])
def run(request, runs: dict[str, _Run]) -> _Run:
    return runs[request.param]


@pytest.fixture(scope="module")
def stub_run(runs: dict[str, _Run]) -> _Run:
    return runs[_STUB_DAG_ID]


def _as_served(entry: dict) -> dict:
    """An entry as the endpoint's model gives it: a missing previous ID is null and the submit time is an instant."""
    served = {"previous_external_id": None, **entry}
    if served["submitted_at"] is not None:
        served["submitted_at"] = datetime.fromisoformat(served["submitted_at"])
    return served


def _summary(tries: list[dict]) -> list[tuple]:
    return [(entry["try_number"], entry["decision"], entry["external_id"]) for entry in tries]


@pytest.mark.parametrize(
    ("dag_id", "tasks"),
    [
        pytest.param(_ANNOTATION_DAG_ID, list(_TRIES), id="annotations"),
        pytest.param(_INTERFACE_DAG_ID, list(_TRIES), id="task classes"),
        pytest.param(_STUB_DAG_ID, [_STUB_TASK_ID], id="a Python Dag with a stub task"),
    ],
)
def test_every_task_succeeds(runs, dag_id, tasks):
    run = runs[dag_id]

    assert {task_id: ti["state"] for task_id, ti in run.tis.items()} == dict.fromkeys(tasks, "success")
    assert run.state == "success"


def test_a_killed_process_runs_a_retry_and_a_task_that_was_not_killed_does_not(run, stub_run):
    assert {task_id: run.try_number(task_id) for task_id in _TRIES} == _TRIES
    assert stub_run.try_number(_STUB_TASK_ID) == 2
    assert {task_id: run.death(task_id) for task_id in _KILLS} == _KILLS
    assert stub_run.death(_STUB_TASK_ID) == "try 1 killed in poll"


def _killed_tries(run, stub_run):
    for a_run, kills in [(run, _KILLS), (stub_run, {_STUB_TASK_ID: "try 1 killed in poll"})]:
        for task_id in kills:
            yield a_run, task_id, int(a_run.death(task_id).split()[1])


def test_a_killed_try_died_and_did_not_fail_or_return(run, stub_run):
    # The Variable shows that the kill was reached. These show that the process died there: a try that returned
    # an error would have logged the failure, and a kill that did not arrive would have said so. A log that is
    # empty or cut short would pass both absences, so the try must also have logged what it did before the kill.
    for a_run, task_id, killed_try in _killed_tries(run, stub_run):
        records = a_run.records(task_id, killed_try)
        steps = [record.get("step") for record in records if record.get("event") == "Operator step"]
        assert "execute" in steps, (task_id, "the try logged nothing before the kill")
        assert any(
            str(record.get("event", "")).startswith("Killing this process in ") for record in records
        ), (task_id, "the line that the task logs just before the kill")
        assert not [record for record in records if record.get("event") == "Error executing task"], task_id
        assert "the process was not killed" not in str(records), task_id
        assert a_run.try_number(task_id) > killed_try, task_id


def test_a_retry_reconnects_to_the_job_the_killed_try_started(run):
    (job,) = run.jobs("reconnect")

    assert job["status"] == "completed"
    assert run.stored("job_reconnect", _ID_KEY) == job["id"]
    assert run.xcom("job_reconnect") == {"id": job["id"], "text": f"echo: {job['input']}"}
    (reconnecting,) = run.events("job_reconnect", 2, "Reconnecting to existing job")
    assert str(reconnecting["level"]).lower() == "info"
    assert reconnecting["external_id"] == job["id"]
    assert reconnecting["external_id_key"] == _ID_KEY
    assert reconnecting["status"] in {"queued", "in_progress"}


def test_the_record_of_a_reconnect_has_both_tries(run):
    (job,) = run.jobs("reconnect")

    submitted, reconnected = run.tries("job_reconnect")

    assert submitted["try_number"] == 1
    assert submitted["decision"] == "submitted"
    assert submitted["external_id"] == job["id"]
    assert submitted["status"] is None
    assert submitted["saved_seconds"] is None
    assert submitted["submitted_at"] is not None
    assert reconnected["try_number"] == 2
    assert reconnected["decision"] == "reconnected"
    assert reconnected["external_id"] == job["id"]
    assert reconnected["status"] == "success"
    assert reconnected["saved_seconds"] >= 0
    assert reconnected["submitted_at"] == submitted["submitted_at"]


def test_a_retry_takes_the_result_of_a_job_that_already_succeeded(run):
    (job,) = run.jobs("already-succeeded")

    assert job["status"] == "completed"
    assert run.stored("job_already_succeeded", _ID_KEY) == job["id"]
    assert run.xcom("job_already_succeeded") == {"id": job["id"], "text": f"echo: {job['input']}"}
    (skipped,) = run.events(
        "job_already_succeeded", 2, "Job already completed successfully, skipping resubmission"
    )
    assert skipped["external_id"] == job["id"]
    assert skipped["status"] == "completed"
    assert not run.events("job_already_succeeded", 2, "Reconnecting to existing job")


def test_the_record_of_a_succeeded_job_skips_the_wait(run):
    (job,) = run.jobs("already-succeeded")

    submitted, skipped = run.tries("job_already_succeeded")

    assert (submitted["try_number"], submitted["decision"]) == (1, "submitted")
    assert (skipped["try_number"], skipped["decision"]) == (2, "already_succeeded")
    assert skipped["external_id"] == submitted["external_id"] == job["id"]
    assert skipped["status"] == "success"
    assert skipped["saved_seconds"] is None


def test_the_endpoint_serves_the_record_the_helper_keeps_in_the_task_state_store(run):
    stored = run.stored("job_reconnect", _DURABLE_KEY)

    assert sorted(stored) == ["tries"]
    assert len(stored["tries"]) == 2
    kept = sorted(stored["tries"], key=lambda entry: entry["try_number"])
    assert [_as_served(entry) for entry in kept] == [
        _as_served(entry) for entry in run.tries("job_reconnect")
    ]


def test_a_failed_job_resumes_under_the_same_id(run):
    (job,) = run.jobs("fail-once resume")

    assert (job["attempts"], job["status"]) == (2, "completed")
    assert run.stored("job_resume", _ID_KEY) == job["id"]
    assert run.xcom("job_resume") == {"id": job["id"], "text": f"echo: {job['input']}"}
    (failed,) = run.events("job_resume", 1, "Error executing task")
    assert f"LLM job {job['id']} failed" in str(failed["error"])
    (resuming,) = run.events("job_resume", 2, "Resuming failed job from where it stopped")
    assert resuming["external_id"] == resuming["resumed_id"] == job["id"]
    assert resuming["status"] == "failed"
    assert not run.events("job_resume", 2, "Prior job in terminal state, resubmitting fresh")


def test_the_record_of_a_resumed_job_keeps_the_id(run):
    (job,) = run.jobs("fail-once resume")

    submitted, resumed = run.tries("job_resume")

    assert (submitted["try_number"], submitted["decision"]) == (1, "submitted")
    assert (resumed["try_number"], resumed["decision"]) == (2, "resumed")
    assert submitted["external_id"] == resumed["external_id"] == job["id"]
    assert resumed["status"] == "success"
    assert resumed.get("previous_external_id") is None


def test_a_failed_job_that_cannot_resume_is_submitted_again(run):
    first, second = run.jobs("fail-once resubmit")

    assert (first["attempts"], first["status"]) == (1, "failed")
    assert (second["attempts"], second["status"]) == (1, "completed")
    assert run.stored("job_resubmit", _ID_KEY) == second["id"]
    assert run.xcom("job_resubmit") == {"id": second["id"], "text": f"echo: {second['input']}"}
    (replacing,) = run.events("job_resubmit", 2, "Prior job in terminal state, resubmitting fresh")
    assert str(replacing["level"]).lower() in {"warn", "warning"}
    assert replacing["external_id"] == first["id"]


def test_the_record_of_a_resubmitted_job_names_the_job_it_replaced(run):
    first, second = run.jobs("fail-once resubmit")

    submitted, resubmitted = run.tries("job_resubmit")

    assert (submitted["try_number"], submitted["decision"]) == (1, "submitted")
    assert submitted["external_id"] == first["id"]
    assert (resubmitted["try_number"], resubmitted["decision"]) == (2, "resubmitted")
    assert resubmitted["external_id"] == second["id"]
    assert resubmitted["previous_external_id"] == first["id"]
    assert resubmitted["status"] is None


def test_a_task_that_is_not_durable_keeps_no_job_id_and_no_record(run):
    (job,) = run.jobs("not-durable")

    assert job["status"] == "completed"
    assert run.xcom("job_not_durable") == {"id": job["id"], "text": f"echo: {job['input']}"}
    assert run.stored_keys("job_not_durable") == []
    assert run.tries("job_not_durable") == []
    with pytest.raises(requests.HTTPError) as raised:
        run.stored("job_not_durable", _DURABLE_KEY)
    assert raised.value.response is not None
    assert raised.value.response.status_code == HTTPStatus.NOT_FOUND


def test_a_job_whose_id_was_never_stored_is_started_again_and_the_first_is_left_behind(run):
    # The gap that the helper documents, as Python's mixin does: the process died after the server accepted
    # the job and before the ID was stored, so no later try can find it.
    first, second = run.jobs("lost-id")

    assert first["status"] == "queued", "nothing ever read the first job, so it was never moved on"
    assert second["status"] == "completed"
    assert run.stored("job_lost_id", _ID_KEY) == second["id"]
    assert run.xcom("job_lost_id") == {"id": second["id"], "text": f"echo: {second['input']}"}
    assert not run.events("job_lost_id", 2, "Reconnecting to existing job")
    # The first try died before it wrote anything, so the record starts with the second.
    assert _summary(run.tries("job_lost_id")) == [(2, "submitted", second["id"])]


def test_a_job_resumed_under_a_new_id_that_was_never_stored_is_resumed_again(run):
    # The second gap: the server accepted the resume and started a job under a new ID, and the process died
    # before the helper stored it, so the retry finds the failed job again and resumes it once more.
    failed, orphan, resumed = run.jobs("fail-once resume-as-new")

    assert (failed["status"], failed["attempts"]) == ("failed", 1)
    assert orphan["resumed_from"] == resumed["resumed_from"] == failed["id"]
    assert orphan["status"] == "queued", "nothing ever read the orphan"
    assert resumed["status"] == "completed"
    assert run.stored("job_resume_lost_id", _ID_KEY) == resumed["id"]
    assert run.xcom("job_resume_lost_id") == {"id": resumed["id"], "text": f"echo: {resumed['input']}"}
    (resuming,) = run.events("job_resume_lost_id", 3, "Resuming failed job from where it stopped")
    assert resuming["external_id"] == failed["id"]
    assert resuming["resumed_id"] == resumed["id"]
    submitted, resumed_entry = run.tries("job_resume_lost_id")
    assert (submitted["try_number"], submitted["decision"], submitted["external_id"]) == (
        1,
        "submitted",
        failed["id"],
    )
    assert (resumed_entry["try_number"], resumed_entry["decision"]) == (3, "resumed")
    assert resumed_entry["external_id"] == resumed["id"]
    assert resumed_entry["previous_external_id"] == failed["id"]


def test_a_stub_task_reconnects_like_a_task_of_a_dag_definition(stub_run):
    (job,) = stub_run.jobs("stub reconnect")

    assert job["status"] == "completed"
    assert stub_run.stored(_STUB_TASK_ID, _ID_KEY) == job["id"]
    assert stub_run.xcom(_STUB_TASK_ID) == {"id": job["id"], "text": f"echo: {job['input']}"}
    assert _summary(stub_run.tries(_STUB_TASK_ID)) == [
        (1, "submitted", job["id"]),
        (2, "reconnected", job["id"]),
    ]
    (reconnecting,) = stub_run.events(_STUB_TASK_ID, 2, "Reconnecting to existing job")
    assert reconnecting["external_id"] == job["id"]
