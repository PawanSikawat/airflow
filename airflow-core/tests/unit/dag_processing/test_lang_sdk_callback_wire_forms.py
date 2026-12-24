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
The callbacks and deadline alerts as every language SDK writes them: each key an SDK leaves out is left out here.

The reader tests of ``test_lang_sdk_callback_readers`` build their input by hand. These documents have the shape
the SDKs' unit tests pin, so a change to the reader that stops reading what an SDK writes fails here.
"""

from __future__ import annotations

import datetime

import pytest

from airflow.dag_processing.post_parse.callbacks import (
    PythonCallback,
    PythonReference,
    iter_declared_callbacks,
    read_deadline_alerts,
)
from airflow.sdk.definitions.callback import DeadlineAlertCallback
from airflow.serialization.definitions.deadline import SerializedReferenceModels as Models

# A Python reference with every key it has, and one with the keys that an SDK writes only when they are set.
FULL = {
    "kind": "python_sync",
    "path": "my_plugin.notify",
    "kwargs": {"a": 1},
    "executor": "Celery",
    "queue": "q",
}
BARE = {"kind": "python_sync", "path": "my_plugin.notify", "kwargs": {}}

KWARGS_TAGGED = {"when": {"__type": "datetime", "__var": 1798675200.0}, "tags": ["a", "b"]}


def read_callbacks(owner_fields: dict, task_fields: dict | None = None):
    tasks = [] if task_fields is None else [{"__var": {"task_id": "t", **task_fields}}]
    return list(iter_declared_callbacks({"dag_id": "d", "tasks": tasks, **owner_fields}))


@pytest.mark.parametrize("callback_type", ["on_success_callback", "on_failure_callback"])
def test_a_dag_callback_reference_without_its_optional_keys_is_read(callback_type):
    [declared] = read_callbacks({f"has_{callback_type}": True, "callback_defs": {callback_type: [BARE]}})

    [callback] = declared.callbacks[callback_type]
    assert (callback.path, callback.kwargs, callback.executor, callback.queue) == (
        "my_plugin.notify",
        {},
        None,
        None,
    )


@pytest.mark.parametrize(
    "callback_type",
    [
        "on_execute_callback",
        "on_success_callback",
        "on_failure_callback",
        "on_retry_callback",
        "on_skipped_callback",
    ],
)
def test_each_task_callback_type_is_read(callback_type):
    bare = {f"has_{callback_type}": True, "callback_defs": {callback_type: [BARE, {**BARE, "path": "b.c"}]}}

    [declared] = read_callbacks({}, bare)

    assert [callback.path for callback in declared.callbacks[callback_type]] == ["my_plugin.notify", "b.c"]


def test_a_reference_with_an_executor_and_a_queue_is_read_for_a_type_that_runs_outside_the_task():
    [declared] = read_callbacks(
        {}, {"has_on_failure_callback": True, "callback_defs": {"on_failure_callback": [FULL]}}
    )

    assert declared.callbacks["on_failure_callback"] == [
        PythonCallback(
            location="/tasks/0/__var/callback_defs/on_failure_callback/0",
            is_async=False,
            path="my_plugin.notify",
            kwargs={"a": 1},
            executor="Celery",
            queue="q",
        )
    ]


def test_a_mapped_task_is_read_from_its_partial_arguments():
    mapped = {
        "_is_mapped": True,
        "partial_kwargs": {"has_on_retry_callback": True, "callback_defs": {"on_retry_callback": [BARE]}},
    }

    [declared] = read_callbacks({}, mapped)

    assert [callback.path for callback in declared.callbacks["on_retry_callback"]] == ["my_plugin.notify"]


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ({"kind": "dag_run_logical_date"}, Models.DagRunLogicalDateDeadline()),
        ({"kind": "dag_run_queued_at"}, Models.DagRunQueuedAtDeadline()),
        (
            {"kind": "fixed_datetime", "at": "2026-12-31T00:00:00.000000+00:00"},
            Models.FixedDatetimeDeadline(_datetime=datetime.datetime(2026, 12, 31, tzinfo=datetime.UTC)),
        ),
        ({"kind": "average_runtime"}, Models.AverageRuntimeDeadline(max_runs=10, min_runs=10)),
        ({"kind": "average_runtime", "max_runs": 5}, Models.AverageRuntimeDeadline(max_runs=5, min_runs=5)),
        ({"kind": "average_runtime", "min_runs": 2}, Models.AverageRuntimeDeadline(max_runs=10, min_runs=2)),
        (
            {"kind": "average_runtime", "max_runs": 5, "min_runs": 2},
            Models.AverageRuntimeDeadline(max_runs=5, min_runs=2),
        ),
        # Python accepts min_runs above max_runs, so the SDKs write it.
        (
            {"kind": "average_runtime", "max_runs": 2, "min_runs": 5},
            Models.AverageRuntimeDeadline(max_runs=2, min_runs=5),
        ),
    ],
)
def test_a_built_in_reference_is_read_as_the_sdks_write_it(raw, expected):
    [alert] = read_deadline_alerts(
        {
            "deadline": [
                {"reference": raw, "interval": 60.0, "callback": {"kind": "python_sync", "path": "a.b"}}
            ]
        }
    )

    assert alert.reference == expected


def test_a_python_reference_keeps_its_tagged_arguments():
    raw = {"kind": "python", "path": "my_plugin.EveryRun", "kwargs": KWARGS_TAGGED}

    [alert] = read_deadline_alerts(
        {"deadline": [{"reference": raw, "interval": 0, "callback": {"kind": "python_sync", "path": "a.b"}}]}
    )

    assert alert.reference == PythonReference(
        location="/deadline/0/reference", path="my_plugin.EveryRun", kwargs=KWARGS_TAGGED
    )


@pytest.mark.parametrize(
    ("callback", "expected_type"),
    [
        ({"kind": "python_sync", "path": "a.b", "kwargs": {}}, PythonCallback),
        ({"kind": "python_sync", "path": "a.b", "kwargs": {}, "executor": "Celery"}, PythonCallback),
        ({"kind": "python_async", "path": "a.b", "kwargs": {}}, PythonCallback),
        ({"kind": "python_async", "path": "a.b", "kwargs": {}, "queue": "q"}, PythonCallback),
        ({"kind": "sdk_function", "path": "reports.escalate"}, DeadlineAlertCallback),
        ({"kind": "sdk_function", "path": "reports.escalate", "queue": "q"}, DeadlineAlertCallback),
        (
            {"kind": "sdk_function", "path": "reports.escalate", "queue": "q", "executor": "E"},
            DeadlineAlertCallback,
        ),
    ],
)
def test_the_callback_of_an_alert_is_read_in_each_form_an_sdk_writes(callback, expected_type):
    [alert] = read_deadline_alerts(
        {"deadline": [{"reference": {"kind": "dag_run_queued_at"}, "interval": 1.5, "callback": callback}]}
    )

    assert isinstance(alert.callback, expected_type)
    assert alert.name is None
    assert alert.interval == datetime.timedelta(seconds=1.5)


def test_an_alert_with_a_negative_interval_is_refused_which_is_why_the_sdks_refuse_it_first():
    raw = {
        "reference": {"kind": "dag_run_queued_at"},
        "interval": -1800.0,
        "callback": {"kind": "python_sync", "path": "a.b"},
    }

    with pytest.raises(ValueError, match="must be a number of seconds that is not negative"):
        read_deadline_alerts({"deadline": [raw]})


def test_a_fixed_datetime_without_an_offset_is_refused_which_is_why_the_sdks_write_one():
    raw = {
        "reference": {"kind": "fixed_datetime", "at": "2026-12-31T00:00:00"},
        "interval": 0,
        "callback": {"kind": "python_sync", "path": "a.b"},
    }

    with pytest.raises(ValueError, match="at must be an ISO 8601 string with an offset"):
        read_deadline_alerts({"deadline": [raw]})
