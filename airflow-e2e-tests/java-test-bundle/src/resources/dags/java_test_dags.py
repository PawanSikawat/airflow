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
"""Stub Dags for the Java runner-behaviour E2E fixtures in the java-test-bundle."""

from __future__ import annotations

import re
from datetime import timedelta

from airflow.sdk import (
    Asset,
    AssetAlias,
    AssetOrTimeSchedule,
    CronTriggerTimetable,
    DeltaTriggerTimetable,
    ObjectStoragePath,
    PartitionedAssetTimetable,
    StartOfDayMapper,
    dag,
    get_current_context,
    task,
    task_group,
)


@task.stub(queue="java-test")
def missing_no_arg_constructor(): ...


@task.stub(queue="java-test")
def non_static_inner(): ...


@dag(dag_id="java_uninstantiable")
def java_uninstantiable():
    missing_no_arg_constructor()
    non_static_inner()


java_uninstantiable()


@task.stub(queue="java-test")
def write_and_delete(): ...


@dag(dag_id="java_variable_write")
def java_variable_write():
    write_and_delete()


java_variable_write()


@task.stub(queue="java-test")
def roundtrip_task_state(): ...


@dag(dag_id="java_task_state")
def java_task_state():
    roundtrip_task_state()


java_task_state()


@task.stub(queue="java-test")
def wait_for_stop_request(): ...


@dag(dag_id="java_stop_request")
def java_stop_request():
    wait_for_stop_request()


java_stop_request()


@task.stub(queue="java-test")
def block_until_killed(): ...


@dag(dag_id="java_stop_request_on_kill")
def java_stop_request_on_kill():
    block_until_killed()


java_stop_request_on_kill()


@task
def numbers():
    return [1, 2, 3]


@task
def owners():
    return {"a": 1, "b": 2}


@task.stub(queue="java-test")
def measure(value): ...


@task.stub(queue="java-test")
def describe(owner): ...


@task.stub(queue="java-test")
def total(sizes): ...


@task.stub(queue="java-test")
def in_loop(): ...


@dag(dag_id="java_mapped_stub")
def java_mapped_stub():
    sizes = measure.expand(value=numbers())
    describe.expand(owner=owners())
    total(sizes)

    @task_group
    def refine():
        return in_loop()

    refine.override(group_id="refine").loop(max_iterations=3)


java_mapped_stub()


@task.stub(queue="java-test")
def report(): ...


@dag(dag_id="java_task_context_stub")
def java_task_context_stub():
    """Run a Java handler that reports its task context, to compare with the native Dag's."""
    report()


java_task_context_stub()


def _notify_stub(context):
    """Record that the Dag processor ran the Dag's own callback for a failed run."""
    from callbacks_plugin import notify

    notify("#stub", context)


@task.stub(queue="java-test")
def stub_ok(): ...


@task.stub(queue="java-test")
def stub_fail(): ...


@dag(dag_id="java_callbacks_stub", on_failure_callback=_notify_stub)
def java_callbacks_stub():
    """Run Java handlers that succeed and fail: a stub task takes no callback, the Dag's own still runs."""
    stub_ok()
    stub_fail()


java_callbacks_stub()


@task.stub(queue="java-test")
def plain_stub(): ...


@dag(dag_id="java_operator_stub")
def java_operator_stub():
    """Run a Java handler through the same runner as an operator, with no hooks and no template."""
    plain_stub()


java_operator_stub()


@task.stub(queue="java-test")
def wait_for_report(): ...


@dag(dag_id="java_sensors_stub")
def java_sensors_stub():
    """Run a Java sensor as the body of a stub task, which Airflow holds in up_for_reschedule between pokes."""
    wait_for_report()


java_sensors_stub()


@task.stub(queue="java-test", retries=1, retry_delay=timedelta(seconds=1))
def job_reconnect_stub(): ...


@dag(dag_id="java_resumable_stub")
def java_resumable_stub():
    job_reconnect_stub()


java_resumable_stub()


_ORDERS = Asset(name="java_e2e_orders", uri="file:///tmp/java_e2e/orders")
_CUSTOMERS = Asset(name="java_e2e_customers", uri="file:///tmp/java_e2e/Customers/")
_EXPORTS = AssetAlias(name="java_e2e_exports", group="sales")


@task.stub(queue="java-test", inlets=[_CUSTOMERS], outlets=[_ORDERS, _EXPORTS])
def work(): ...


# The Python twin of each Dag of AssetsDags.java: the same schedule, built with the Python classes. The tests compare what
# Airflow reports for a Java Dag and for its twin.
def _twin(dag_id: str, schedule) -> None:
    @dag(dag_id=dag_id, schedule=schedule, catchup=False, tags=["java-sdk-assets-twin"])
    def twin():
        work()

    twin()


_twin(
    "java_assets_cron_twin",
    CronTriggerTimetable("0 3 * * *", timezone="Europe/Amsterdam", interval=timedelta(hours=1)),
)
_twin("java_assets_delta_twin", DeltaTriggerTimetable(timedelta(hours=6), interval=timedelta(minutes=5)))
_twin("java_assets_any_twin", _ORDERS | _CUSTOMERS)
_twin("java_assets_all_twin", _ORDERS & _CUSTOMERS)
_twin(
    "java_assets_or_time_twin",
    AssetOrTimeSchedule(assets=_ORDERS, timetable=CronTriggerTimetable("0 0 * * *", timezone="UTC")),
)
_twin(
    "java_assets_partitioned_twin",
    PartitionedAssetTimetable(assets=_ORDERS, default_partition_mapper=StartOfDayMapper(timezone="UTC")),
)
_twin("java_assets_string_twin", "@daily")


# A stub task that uses assets of its own and the ones that java_native_asset_producer_e2e records events for. The
# handler in TestBundleBuilder.AssetHandlers names them by the same name and URI.
_EVENTS_ORDERS = Asset(name="java_e2e_events_orders", uri="file:///tmp/java_e2e/events/orders")
_STUB_OUT = Asset(name="java_e2e_stub_out", uri="file:///tmp/java_e2e/stub/out")
_STUB_EXPORTS = AssetAlias(name="java_e2e_stub_exports")


@task.stub(queue="java-test", inlets=[_EVENTS_ORDERS], outlets=[_STUB_OUT, _STUB_EXPORTS])
def assets_report(): ...


@dag(dag_id="java_assets_stub", schedule=None, catchup=False)
def java_assets_stub():
    assets_report()


java_assets_stub()


# The Java handlers read and write the files of ObjectStoragePath values that Python tasks return and take, so the run
# exercises the envelope in both directions. The worker is one container, so the files under /tmp are shared by the
# Python and the Java tasks. The handlers are in TestBundleBuilder.ObjectStorageHandlers.
@task()
def python_make_path() -> ObjectStoragePath:
    run_id = re.sub(r"[^A-Za-z0-9._-]", "_", get_current_context()["run_id"])
    path = ObjectStoragePath(f"/tmp/java_object_storage_stub/{run_id}/from_python.txt")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("written by a Python task")
    return path


@task.stub(queue="java-test")
def java_read_path(source): ...


@task.stub(queue="java-test")
def java_describe_path(literal_path): ...


@task.stub(queue="java-test")
def java_make_path(): ...


@task.stub(queue="java-test")
def java_write_back(source): ...


# The path of a literal that no task returned. Python serializes it into the argument of the stub, and the Java task
# reads it as an ObjectStoragePath. Nothing writes the file.
_LITERAL_PATH = "/tmp/java_object_storage_stub/literal/never_written.txt"


@task()
def python_check_paths(from_java, written_back):
    """Read the files at the paths that the Java tasks returned, as ObjectStoragePath values."""
    return {
        "from_java_type": type(from_java).__name__,
        "from_java": from_java.read_text(),
        "written_back_type": type(written_back).__name__,
        "written_back": written_back.read_text(),
    }


@dag(dag_id="java_object_storage_stub", schedule=None, catchup=False)
def java_object_storage_stub():
    from_python = python_make_path()
    java_read_path(from_python)
    java_describe_path(ObjectStoragePath(_LITERAL_PATH))
    python_check_paths(java_make_path(), java_write_back(from_python))


java_object_storage_stub()
