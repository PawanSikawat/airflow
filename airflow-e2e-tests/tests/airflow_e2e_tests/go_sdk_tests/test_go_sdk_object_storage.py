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
End-to-end tests of object storage paths in the Go SDK.

Run with::

    E2E_TEST_MODE=go_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/go_sdk_tests/test_go_sdk_object_storage.py -xvs

``go_object_storage`` in ``go-sdk/example/native/objectstorage.go`` passes paths between tasks, writes and reads
files, copies and moves them, and fails on a scheme that no backend serves. ``go_object_storage_stop`` in
``go-sdk/example/native/objectstorage_e2e.go`` writes a file until its task instance is marked failed, and a later
task shows that nothing was committed. ``go_object_storage_stub`` in ``go-sdk/dags/go_examples.py`` is a Python Dag
whose Go stub tasks exchange ``ObjectStoragePath`` values with Python tasks, and receive one that the Dag wrote as a
literal in the call of the stub.

The worker of the stack is one container, so the Python tasks and the Go tasks read and write the same files under
``/tmp``. Only the ``file`` scheme is served.

A path travels as the XCom that Python's ``serialize`` writes, which the tests read from the REST API, and the tests
assert the whole value, not the last element.
"""

from __future__ import annotations

import re
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from http import HTTPStatus

import pytest
import requests

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

_PARSE_TIMEOUT = 600
_RUN_TIMEOUT = 600

_DAG_ID = "go_object_storage"
_STOP_DAG_ID = "go_object_storage_stop"
_STUB_DAG_ID = "go_object_storage_stub"

_CLASSNAME = "airflow.sdk.io.path.ObjectStoragePath"


def _envelope(path: str, conn_id: str | None = None, kwargs: dict | None = None) -> dict:
    """The XCom form of a path, as Python's ``serialize`` writes an ``ObjectStoragePath``."""
    return {
        "__classname__": _CLASSNAME,
        "__version__": 1,
        "__data__": {"path": path, "conn_id": conn_id, "kwargs": kwargs or {}},
    }


def _safe(run_id: str) -> str:
    """The run id as the Dags name the directory of a run."""
    return re.sub(r"[^A-Za-z0-9._-]", "_", run_id)


@dataclass
class _Run:
    client: AirflowClient
    dag_id: str
    run_id: str
    state: str
    states: dict[str, str]

    def xcom(self, task_id: str):
        return self.client.get_xcom_value(
            dag_id=self.dag_id, task_id=task_id, run_id=self.run_id, key="return_value"
        )["value"]

    @property
    def directory(self) -> str:
        return _safe(self.run_id)


def _trigger(client: AirflowClient, dag_id: str) -> str:
    client.un_pause_dag(dag_id)
    return client.trigger_dag(dag_id, json={"logical_date": datetime.now(UTC).isoformat()})["dag_run_id"]


def _finish(client: AirflowClient, dag_id: str, run_id: str) -> _Run:
    state = client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_RUN_TIMEOUT)
    listing = client.get_task_instances(dag_id=dag_id, run_id=run_id)
    assert len(listing["task_instances"]) == listing["total_entries"], "the listing is paged"
    states = {ti["task_id"]: ti["state"] for ti in listing["task_instances"]}
    return _Run(client=client, dag_id=dag_id, run_id=run_id, state=state, states=states)


@pytest.fixture(scope="module")
def client() -> AirflowClient:
    client = AirflowClient()
    for dag_id in (_DAG_ID, _STOP_DAG_ID, _STUB_DAG_ID):
        client.wait_for_dag(dag_id, timeout=_PARSE_TIMEOUT)
    return client


@pytest.fixture(scope="module")
def runs(client: AirflowClient) -> dict[str, _Run]:
    """One finished run of the Dags that finish by themselves; the runs go in parallel."""
    run_ids = {dag_id: _trigger(client, dag_id) for dag_id in (_DAG_ID, _STUB_DAG_ID)}
    return {dag_id: _finish(client, dag_id, run_id) for dag_id, run_id in run_ids.items()}


@pytest.fixture(scope="module")
def run(runs: dict[str, _Run]) -> _Run:
    return runs[_DAG_ID]


@pytest.fixture(scope="module")
def stub_run(runs: dict[str, _Run]) -> _Run:
    return runs[_STUB_DAG_ID]


@pytest.mark.parametrize(
    ("dag_id", "tasks"),
    [
        pytest.param(
            _DAG_ID,
            [
                "makePath",
                "readPath",
                "describePath",
                "nestedPaths",
                "fileOperations",
                "missingFile",
                "missingBackend",
                "largeCopy",
            ],
            id="a Dag definition",
        ),
        pytest.param(
            _STUB_DAG_ID,
            [
                "python_make_path",
                "go_read_path",
                "go_describe_path",
                "go_make_path",
                "go_write_back",
                "python_check_paths",
            ],
            id="a Python Dag with stub tasks",
        ),
    ],
)
def test_every_task_succeeds(runs, dag_id, tasks):
    run = runs[dag_id]

    assert run.states == dict.fromkeys(tasks, "success")
    assert run.state == "success"


def test_a_returned_path_is_the_envelope_that_python_writes(run):
    assert run.xcom("makePath") == _envelope(f"file:///tmp/go_object_storage/{run.directory}/data.txt")


def test_a_task_reads_the_path_of_another_task(run):
    assert run.xcom("readPath") == {
        "path": f"file:///tmp/go_object_storage/{run.directory}/data.txt",
        "name": "data.txt",
        "parent": f"file:///tmp/go_object_storage/{run.directory}",
        "content": "hello from go",
        "size": 13,
    }


def test_a_path_of_the_dag_reaches_the_task_as_a_literal(run):
    assert run.xcom("describePath") == {
        "path": "s3://aws_default@bucket/some/key",
        "protocol": "s3",
        "conn_id": "aws_default",
        "container": "bucket",
        "key": "some/key",
        "options": {"anon": True},
    }


def test_paths_inside_a_struct_a_list_and_a_map_are_envelopes(run):
    assert run.xcom("nestedPaths") == {
        "primary": _envelope("s3://c@b/a", "c", {"n": 1}),
        "many": [_envelope("gs://b/x/"), _envelope("/tmp/y"), _envelope("gs://c@b/x", "c")],
        "by_name": {"k": _envelope("file:///tmp/z")},
        "missing": None,
    }


def test_every_method_works_on_files(run):
    assert run.xcom("fileOperations") == {
        "before": ["a.txt", "b.txt"],
        "after": ["c.txt", "d.txt"],
        "contents": {"c.txt": "alpha", "d.txt": "beta"},
        "copy_exists": True,
        "moved_source_exists": False,
    }


def test_a_missing_file_is_told_from_a_failure(run):
    assert run.xcom("missingFile") == {
        "read_is_not_exist": True,
        "stat_is_not_exist": True,
        "exists": False,
        "exists_error": False,
    }


def test_a_scheme_without_a_backend_fails_with_the_documented_error(run):
    assert run.xcom("missingBackend") == {
        "is_no_backend": True,
        "message": 'airflow: no storage backend for scheme "s3": this SDK build serves only the file and local schemes',
    }


def test_a_large_file_is_copied_by_the_backend_and_streamed_without_holding_it(run):
    result = run.xcom("largeCopy")

    checksums = result["checksums"]
    assert result["bytes"] == 64 * 1024 * 1024
    assert checksums["source"] == checksums["expected"]
    assert checksums["native"] == checksums["expected"]
    assert checksums["streamed"] == checksums["expected"]
    # Both copies move the file through the process in chunks. A copy that read the whole file would grow the
    # heap by 64 MiB. Which branch of CopyTo each took is not visible to a task: the unit tests prove that the
    # copy with another connection streams, in 1 MiB chunks.
    assert result["heap_growth_mb"] < 32


def test_a_python_path_reaches_a_go_stub_task(stub_run):
    directory = f"/tmp/go_object_storage_stub/{stub_run.directory}"
    assert stub_run.xcom("go_read_path") == {
        "path": f"{directory}/from_python.txt",
        "protocol": "",
        "name": "from_python.txt",
        "content": "written by a Python task",
        "parent_of": directory,
    }
    assert stub_run.xcom("python_make_path") == _envelope(f"{directory}/from_python.txt")


def test_a_path_literal_of_the_python_dag_reaches_a_go_stub_task(stub_run):
    # The Dag wrote ObjectStoragePath(...) in the call of the stub. Python serializes it into the arg binding
    # without any task returning it, and the Go task reads it as a *ObjectStoragePathRef.
    assert stub_run.xcom("go_describe_path") == {
        "path": "/tmp/go_object_storage_stub/literal/never_written.txt",
        "protocol": "",
        "container": "",
        "key": "tmp/go_object_storage_stub/literal/never_written.txt",
        "name": "never_written.txt",
        "parent": "/tmp/go_object_storage_stub/literal",
        "exists": False,
    }


def test_a_go_path_reaches_a_python_task_that_reads_it(stub_run):
    directory = f"/tmp/go_object_storage_stub/{stub_run.directory}"
    assert stub_run.xcom("go_make_path") == _envelope(f"{directory}/from_go.txt")
    assert stub_run.xcom("go_write_back") == _envelope(f"{directory}/written_back.txt")
    assert stub_run.xcom("python_check_paths") == {
        "from_go_type": "ObjectStoragePath",
        "from_go": "written by a Go stub task",
        "written_back_type": "ObjectStoragePath",
        "written_back": "written back by a Go stub task",
    }


def test_a_write_that_the_task_stop_interrupts_commits_nothing(client):
    run_id = _trigger(client, _STOP_DAG_ID)
    started = f"go_object_storage_slow_started_{_safe(run_id)}"
    deadline = time.monotonic() + _RUN_TIMEOUT
    while _variable(client, started) != "started":
        assert time.monotonic() < deadline, "the task did not start writing"
        time.sleep(2)

    client.set_task_instance_state(_STOP_DAG_ID, run_id, "slowWrite", "failed")

    finished = _finish(client, _STOP_DAG_ID, run_id)
    assert finished.states["slowWrite"] == "failed"
    assert finished.states["checkNothingCommitted"] == "success"
    # The worker log of this run can show a minute between "Task failed" and "Task killed!". That is core's:
    # the supervisor logs "Task killed!" when kill() returns (supervisor.py, the handling at 2098-2117), and
    # kill() waits the whole [core] killed_task_cleanup_time when the last pipe of the process closes before
    # the process exits. The Go task has ended its write long before, so nothing here depends on that wait,
    # and the test asserts nothing about it.
    # Marking the task instance failed does not stop the worker at once: the supervisor learns it from
    # the 409 that its next heartbeat gets (task-sdk/src/airflow/sdk/execution_time/supervisor.py,
    # _send_heartbeat_if_needed, the heartbeat call at line 2095 and the handling at 2098-2117), and only
    # then signals the Go process. The check task is queued at once, so it waits for the Variable that
    # slowWrite sets after its Close has discarded the write. "write_ended" proves that the check read
    # the directory after that cleanup; a killed slowWrite never sets it and fails the check.
    assert finished.xcom("checkNothingCommitted") == {
        "write_ended": True,
        "target_exists": False,
        "left": [],
        "temporary": False,
    }
    # The check deleted the markers, so the Variables do not outlive the run.
    assert _variable(client, started) is None
    assert _variable(client, f"go_object_storage_slow_ended_{_safe(run_id)}") is None


def _variable(client: AirflowClient, key: str) -> str | None:
    try:
        return client.get_variable(key)["value"]
    except requests.HTTPError as exc:
        if exc.response is not None and exc.response.status_code == HTTPStatus.NOT_FOUND:
            return None
        raise
