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
Python stub Dags mirroring the Go SDK example bundle (``go-sdk/example/bundle``).

Several Dags, all backed by the same Go bundle: ``simple_dag`` (extract/transform/
load, below), ``concurrent_xcom_dag`` (one ``pull_xcoms_concurrently`` task
timing sequential vs goroutine XCom pulls), ``taskflow_binding_dag`` (one
task per shape of the TaskFlow argument-binding surface; see its Dag function
below), ``variable_write_dag`` (one ``write_and_delete_variable`` task that
writes and deletes Airflow Variables), ``task_state_dag`` (one
``roundtrip_task_state`` task that round-trips the task state store), and, at the
end of the file, ``go_object_storage_stub`` (stub tasks that read, return and
receive ``ObjectStoragePath`` values). The Dags in between are described where they
are declared.

``simple_dag`` sandwiches the Go tasks between two native Python tasks so the
run exercises XCom across the language boundary, the same way
``java-sdk/dags/java_examples.py`` does for the Java SDK::

    python_task_1 >> extract >> transform >> [load, python_task_2]

* ``python_task_1`` (Python) pushes an XCom.
* ``extract`` / ``transform`` / ``load`` are ``@task.stub(queue="golang")`` tasks
  whose implementations live in the compiled Go bundle. The ``golang`` queue is
  routed to the ``ExecutableCoordinator``, which locates the bundle by dag_id and
  runs the binary in coordinator mode. ``extract`` returns a map (pushed as its
  ``return_value`` XCom); ``transform`` reads the ``my_variable`` variable.
* ``transform`` is called TaskFlow-style -- ``transform("uk", extract())`` -- so
  the stub captures a positional-argument spec (a literal plus an XCom
  reference) that the Go runtime binds onto the Go function's ``country`` and
  ``extracted`` parameters, pulling ``extract``'s XCom on demand.
* ``load`` (``retries=1``) returns an error on its first attempt and succeeds
  on the retry, exercising the UP_FOR_RETRY path through the Go coordinator. It
  is a leaf (not upstream of ``python_task_2``) so its retry is observable
  while leaving the Go -> Python XCom hop intact.
* ``python_task_2`` (Python) pulls the Go ``extract`` task's XCom and re-emits
  it, demonstrating the Go -> Python direction end-to-end.

The dag_id and the Go task ids MUST match the identities the Go bundle exposes
via ``--airflow-metadata`` so the coordinator's bundle scanner can locate the
binary by dag_id and look up each task by id. The Python task ids run on the
default Python executor and are independent of the bundle.
"""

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


@task()
def python_task_1():
    print("python_task_1")
    print("Push Python Task 'python_task_1' XCom:")
    return "value_from_python_task_1"


@task.stub(queue="golang")
def extract(): ...


@task.stub(queue="golang")
def transform(country: str, extracted: dict): ...


# ``load`` fails on its first attempt and succeeds on the retry, exercising the
# UP_FOR_RETRY path through the Go coordinator. The short ``retry_delay`` keeps
# the end-to-end run fast.
@task.stub(queue="golang", retries=1, retry_delay=timedelta(seconds=5))
def load(): ...


@task()
def python_task_2(extracted):
    print("python_task_2")
    print("Pull Go Task 'extract' XCom:")
    print(extracted)
    return extracted


@dag(dag_id="simple_dag")
def simple_dag():
    extracted = extract()
    transformed = transform("uk", extracted)
    python_task_1() >> extracted >> transformed
    # ``load`` fails once then succeeds on retry; keep it a leaf (not upstream
    # of python_task_2) so its retry is observable without affecting the Python
    # task that pulls the Go XCom.
    transformed >> [load(), python_task_2(extracted)]


simple_dag()


@task.stub(queue="golang")
def pull_xcoms_concurrently(): ...


@dag(dag_id="concurrent_xcom_dag")
def concurrent_xcom_dag():
    pull_xcoms_concurrently()


concurrent_xcom_dag()


@task.stub(queue="golang")
def improve(): ...


@task.stub(queue="golang")
def evaluate(estimate): ...


@task_group
def refine():
    return evaluate(improve())


@dag(dag_id="go_loop_stub")
def go_loop_stub():
    """Repeat stub tasks that run Go handlers, which read their iteration from ``actx.Loop()``."""
    refine.loop(max_iterations=3)


go_loop_stub()


@task.stub(queue="golang")
def make_config(): ...


@task.stub(queue="golang")
def make_numbers(): ...


@task.stub(queue="golang")
def make_region(): ...


@task.stub(queue="golang")
def via_flat_args(
    name: str,
    count: int,
    ratio: float,
    enabled: bool,
    tags: list,
    config: dict,
    numbers: list,
    note: str | None = None,
): ...


# Go fields match these snake_case names without ``arg:`` tags.
@task.stub(queue="golang")
def via_struct_no_tags(region_code: str, threshold: float): ...


@task.stub(queue="golang")
def via_struct_arg_tag(region_code: str, threshold: float): ...


@task.stub(queue="golang")
def via_struct_default_arg(region_code: str, sample_rate: float = 0.1): ...


# The Go struct declares only region_code, so `unused_label` is passed but not
# declared: a warning, not a failure.
@task.stub(queue="golang")
def via_struct_more_args(region_code: str, unused_label: str): ...


# The Go struct also declares `not_in_dag`, which this signature has no
# parameter for: declared but not passed, and it keeps its Go zero value.
@task.stub(queue="golang")
def via_struct_fewer_args(region_code: str): ...


@task.stub(queue="golang")
def via_flat_map(config: dict): ...


@task.stub(queue="golang")
def via_struct_map(payload: dict): ...


@task.stub(queue="golang")
def via_plain_map(labels: dict): ...


@dag(dag_id="taskflow_binding_dag")
def taskflow_binding_dag():
    """
    Exercise the Go SDK's TaskFlow argument-binding surface, one shape per task.

    A Go task declares either flat data parameters, which bind *positionally*
    (order matters, every one must be filled), or a single struct, whose fields
    bind by *name* like keyword arguments. Name binding tolerates a signature
    mismatch in either direction: taking more or fewer arguments than the call
    passes is warned about rather than failing the task.

    * ``via_flat_args``: every scalar literal, an array literal, keyword args,
      an unpassed ``None`` default, and XComs fanned in from two upstream tasks.
    * ``via_struct_no_tags``: fields fall back to their own Go names, matched
      case- and underscore-insensitively.
    * ``via_struct_arg_tag``: fields bind via explicit ``arg:`` tags.
    * ``via_struct_default_arg``: a stub default no Go field claims.
    * ``via_struct_more_args`` / ``via_struct_fewer_args``: the two ways a name-bound
      struct and the call can disagree. Each warns and runs rather than failing.
    * ``via_flat_map`` / ``via_struct_map`` / ``via_plain_map``: one dict bound
      whole into a struct, onto a struct's map field, and into a plain Go map.

    Each ``via_struct_*`` call mixes a ``threshold`` literal with ``make_region``'s
    XCom, so struct fields are proven against both argument sources. The Go
    tasks verify every bound value and fail on any mismatch.
    """
    via_flat_args(
        "summary",
        3,
        2.5,
        True,
        ["metrics", "hourly"],
        config=make_config(),
        numbers=make_numbers(),
    )
    region = make_region()
    via_struct_no_tags(region_code=region, threshold=0.75)
    via_struct_arg_tag(region_code=region, threshold=0.75)
    via_struct_default_arg(region_code=region)
    via_struct_more_args(region_code=region, unused_label="ignored")
    via_struct_fewer_args(region_code=region)
    via_flat_map(config={"region": "eu-west-1", "count": 3})
    via_struct_map(payload={"region": "eu-west-1", "count": 3})
    via_plain_map(labels={"team": "data", "tier": "gold"})


taskflow_binding_dag()


@task.stub(queue="golang")
def write_and_delete_variable(): ...


@dag(dag_id="variable_write_dag")
def variable_write_dag():
    write_and_delete_variable()


variable_write_dag()


@task.stub(queue="golang")
def roundtrip_task_state(): ...


@dag(dag_id="task_state_dag")
def task_state_dag():
    roundtrip_task_state()


task_state_dag()


@task.stub(queue="golang")
def report(): ...


@dag(dag_id="go_task_context_stub")
def go_task_context_stub():
    """Run a Go handler that reports its task context, to compare with the native Dag's."""
    report()


go_task_context_stub()


def _notify_stub(context):
    """Record that the Dag processor ran the Dag's own callback for a failed run."""
    from callbacks_plugin import notify

    notify("#stub", context)


@task.stub(queue="golang")
def stub_ok(): ...


@task.stub(queue="golang")
def stub_fail(): ...


@dag(dag_id="go_callbacks_stub", on_failure_callback=_notify_stub)
def go_callbacks_stub():
    """Run Go handlers that succeed and fail: a stub task takes no callback, the Dag's own still runs."""
    stub_ok()
    stub_fail()


go_callbacks_stub()


@task()
def words():
    return ["a", "bb", "", "ccc"]


@task()
def owners():
    return {"north": 1, "south": 2}


@task.stub(queue="golang")
def shout(word: str): ...


@task.stub(queue="golang")
def tag(item): ...


@task.stub(queue="golang")
def pair(both): ...


@task.stub(queue="golang")
def length(word: str): ...


# An instance of ``length`` is skipped, and the default trigger rule would skip ``total`` with it.
@task.stub(queue="golang", trigger_rule="none_failed")
def total(lengths): ...


def _upper(word):
    return word.upper()


@dag(dag_id="go_mapped_stub")
def go_mapped_stub():
    """Map ``@task.stub`` tasks whose handlers are Go: a Python ``map``, a dict, a zip and a reduce."""
    shout.expand(word=words().map(_upper))
    tag.expand(item=owners())
    pair.expand(both=words().zip(words()))
    # An empty word is skipped by the Go handler, so only three instances have a result.
    total(length.expand(word=words()))


go_mapped_stub()


@task.stub(queue="golang")
def wait_for_report(): ...


@dag(dag_id="go_sensors_stub")
def go_sensors_stub():
    """Run a Go sensor as the body of a stub task, which Airflow holds in up_for_reschedule between pokes."""
    wait_for_report()


go_sensors_stub()


# The Go handler runs a job on the mock job server of the e2e stack and kills its own process on the first
# try, so the retry has to find the job again through the stored ID.
@task.stub(queue="golang", retries=1, retry_delay=timedelta(seconds=1))
def job_reconnect_stub(): ...


@dag(dag_id="go_resumable_stub")
def go_resumable_stub():
    """Run a resumable job as the body of a stub task, which a retry reconnects to after its process is killed."""
    job_reconnect_stub()


go_resumable_stub()


# The Go handlers read and write the files of ObjectStoragePath values that Python tasks return and
# take, so the run exercises the envelope in both directions. The worker is one container, so the
# files under /tmp are shared by the Python and the Go tasks.
@task()
def python_make_path() -> ObjectStoragePath:
    run_id = re.sub(r"[^A-Za-z0-9._-]", "_", get_current_context()["run_id"])
    path = ObjectStoragePath(f"/tmp/go_object_storage_stub/{run_id}/from_python.txt")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("written by a Python task")
    return path


@task.stub(queue="golang")
def go_read_path(source): ...


@task.stub(queue="golang")
def go_describe_path(literal_path): ...


@task.stub(queue="golang")
def go_make_path(): ...


@task.stub(queue="golang")
def go_write_back(source): ...


# The path of a literal that no task returned. Python serializes it into the argument of the stub, and
# the Go task reads it as a *airflow.ObjectStoragePathRef. Nothing writes the file.
_LITERAL_PATH = "/tmp/go_object_storage_stub/literal/never_written.txt"


@task()
def python_check_paths(from_go, written_back):
    """Read the files at the paths that the Go tasks returned, as ObjectStoragePath values."""
    return {
        "from_go_type": type(from_go).__name__,
        "from_go": from_go.read_text(),
        "written_back_type": type(written_back).__name__,
        "written_back": written_back.read_text(),
    }


@dag(dag_id="go_object_storage_stub")
def go_object_storage_stub():
    from_python = python_make_path()
    go_read_path(from_python)
    go_describe_path(ObjectStoragePath(_LITERAL_PATH))
    python_check_paths(go_make_path(), go_write_back(from_python))


go_object_storage_stub()


_ORDERS = Asset(name="go_e2e_orders", uri="file:///tmp/go_e2e/orders")
_CUSTOMERS = Asset(name="go_e2e_customers", uri="file:///tmp/go_e2e/Customers/")
_EXPORTS = AssetAlias(name="go_e2e_exports", group="sales")


@task.stub(queue="golang", inlets=[_CUSTOMERS], outlets=[_ORDERS, _EXPORTS])
def work(): ...


# The Python twin of each Dag of ``example/native/assets.go``: the same schedule, built with the Python classes. The
# tests compare what Airflow reports for a Go Dag and for its twin.
def _assets_twin(dag_id: str, schedule) -> None:
    @dag(dag_id=dag_id, schedule=schedule, catchup=False, tags=["go-sdk-assets-twin"])
    def twin():
        work()

    twin()


_assets_twin(
    "go_assets_cron_twin",
    CronTriggerTimetable("0 3 * * *", timezone="Europe/Amsterdam", interval=timedelta(hours=1)),
)
_assets_twin("go_assets_delta_twin", DeltaTriggerTimetable(timedelta(hours=6), interval=timedelta(minutes=5)))
_assets_twin("go_assets_any_twin", _ORDERS | _CUSTOMERS)
_assets_twin("go_assets_all_twin", _ORDERS & _CUSTOMERS)
_assets_twin(
    "go_assets_or_time_twin",
    AssetOrTimeSchedule(assets=_ORDERS, timetable=CronTriggerTimetable("0 0 * * *", timezone="UTC")),
)
_assets_twin(
    "go_assets_partitioned_twin",
    PartitionedAssetTimetable(assets=_ORDERS, default_partition_mapper=StartOfDayMapper(timezone="UTC")),
)
_assets_twin("go_assets_string_twin", "@daily")


# A stub task that uses assets of its own and the ones that ``go_native_events_producer_e2e`` records events for. The
# handler in ``example/bundle/assetevents`` names them by the same name and URI.
_EVENTS_ORDERS = Asset(name="go_e2e_events_orders", uri="file:///tmp/go_e2e/events/orders")
_STUB_OUT = Asset(name="go_e2e_stub_out", uri="file:///tmp/go_e2e/stub/out")
_STUB_EXPORTS = AssetAlias(name="go_e2e_stub_exports")


@task.stub(queue="golang", inlets=[_EVENTS_ORDERS], outlets=[_STUB_OUT, _STUB_EXPORTS])
def assets_report(): ...


@dag(dag_id="go_assets_stub", schedule=None, catchup=False)
def go_assets_stub():
    assets_report()


go_assets_stub()
