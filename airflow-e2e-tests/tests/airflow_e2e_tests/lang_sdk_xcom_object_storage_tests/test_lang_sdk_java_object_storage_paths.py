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
End-to-end test of ``ObjectStoragePath`` values that a Java task returns, with the XCom object storage backend.

Run with::

    E2E_TEST_MODE=lang_sdk_xcom_object_storage uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/lang_sdk_xcom_object_storage_tests/test_lang_sdk_java_object_storage_paths.py -xvs

This is the only mode that sets ``AIRFLOW__CORE__XCOM_BACKEND``, so the only one where the supervisor runs the
backend's ``serialize`` and ``deserialize`` over a Java task's XCom. The ``java_object_storage`` Dag of
``airflow-e2e-tests/java-native-bundle`` returns paths, and the tests read what the backend stored in S3: the envelope
that Java wrote survives the round trip through Python's serde, and ``readPath`` gets the path that ``makePath``
returned, which it can only do if the backend stored it and read it back as a path.
"""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime
from uuid import uuid4

import pytest

from airflow_e2e_tests.constants import XCOM_BUCKET
from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient, get_s3_client

_TIMEOUT = 900
_DAG_ID = "java_object_storage"
_CLASSNAME = "airflow.sdk.io.path.ObjectStoragePath"
_TASKS = [
    "makePath",
    "readPath",
    "typedRead",
    "describePath",
    "nestedPaths",
    "fileOperations",
    "missingFile",
    "missingBackend",
    "largeCopy",
]


def _envelope(path: str, conn_id: str | None = None, kwargs: dict | None = None) -> dict:
    """The XCom form of a path, as Python's ``serialize`` writes an ``ObjectStoragePath``."""
    return {
        "__classname__": _CLASSNAME,
        "__version__": 1,
        "__data__": {"path": path, "conn_id": conn_id, "kwargs": kwargs or {}},
    }


class _Run:
    def __init__(self, client: AirflowClient, run_id: str):
        self.client = client
        self.run_id = run_id
        self.state = client.wait_for_dag_run(dag_id=_DAG_ID, run_id=run_id, timeout=_TIMEOUT)
        listing = client.get_task_instances(_DAG_ID, run_id)
        assert len(listing["task_instances"]) == listing["total_entries"], "the listing is paged"
        self.ti_ids = {ti["task_id"]: ti["id"] for ti in listing["task_instances"]}
        self.states = {ti["task_id"]: ti["state"] for ti in listing["task_instances"]}
        self.directory = re.sub(r"[^A-Za-z0-9._-]", "_", run_id)

    def stored(self, task_id: str):
        """The value that the backend stored in S3 for the ``return_value`` XCom of a task."""
        key = f"xcom/{_DAG_ID}/{self.run_id}/{task_id}/ti-{self.ti_ids[task_id]}/return_value.json"
        body = get_s3_client().get_object(Bucket=XCOM_BUCKET, Key=key)["Body"].read()
        return json.loads(body)


@pytest.fixture(scope="module")
def client() -> AirflowClient:
    return AirflowClient()


@pytest.fixture(scope="module")
def run(client: AirflowClient) -> _Run:
    client.wait_for_dag(_DAG_ID, timeout=_TIMEOUT)
    client.un_pause_dag(_DAG_ID)
    run_id = client.trigger_dag(
        _DAG_ID,
        json={
            "dag_run_id": f"test_java_object_storage_{uuid4()}",
            "logical_date": datetime.now(UTC).isoformat(),
        },
    )["dag_run_id"]
    return _Run(client, run_id)


def test_every_task_succeeds_with_the_backend_between_them(run: _Run):
    # readPath reads the path of makePath through the backend: the supervisor has to read the stored envelope
    # back and hand it to the Java task as a path.
    assert run.state == "success"
    assert run.states == dict.fromkeys(_TASKS, "success")


def test_the_envelope_that_java_wrote_is_what_the_backend_stored(run: _Run):
    assert run.stored("makePath") == _envelope(f"file:///tmp/java_object_storage/{run.directory}/data.txt")


def test_paths_inside_a_list_and_a_map_are_stored_as_envelopes(run: _Run):
    assert run.stored("nestedPaths") == {
        "primary": _envelope("s3://c@b/a", "c", {"n": 1}),
        "many": [_envelope("gs://b/x/"), _envelope("/tmp/y"), _envelope("gs://c@b/x", "c")],
        "by_name": {"k": _envelope("file:///tmp/z")},
        "missing": None,
    }


def test_a_path_of_the_dag_reaches_the_java_task_as_a_literal(run: _Run):
    assert run.stored("describePath") == {
        "path": "s3://aws_default@bucket/some/key",
        "protocol": "s3",
        "conn_id": "aws_default",
        "container": "bucket",
        "key": "some/key",
        "options": {"anon": True},
    }


def test_the_database_holds_a_reference_to_the_object(run: _Run):
    stored = run.client.get_xcom_value(
        dag_id=_DAG_ID, task_id="makePath", run_id=run.run_id, key="return_value"
    ).get("value")

    assert isinstance(stored, str)
    assert stored.startswith("s3://")
    assert stored.endswith(
        f"/xcom/{_DAG_ID}/{run.run_id}/makePath/ti-{run.ti_ids['makePath']}/return_value.json"
    )
