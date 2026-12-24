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
from __future__ import annotations

import copy
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from ci.lang_sdk_serialization.compare import TEST_DAGS, compare, get_task_defaults
from ci.lang_sdk_serialization.serialize_python import build_dag, build_deadline_alert, load_cases, receive

from airflow.exceptions import SerializationError
from airflow.serialization.serialized_objects import DagSerialization


def find_case(dag_id: str) -> dict[str, Any]:
    return next(case for case in load_cases(TEST_DAGS) if case["dag_id"] == dag_id)


def serialize(dag_id: str) -> dict[str, Any]:
    return DagSerialization.to_dict(build_dag(find_case(dag_id)))["dag"]


def get_tasks(dag: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {task["__var"]["task_id"]: task["__var"] for task in dag["tasks"]}


def test_assets_and_an_alias_serialize_in_a_condition_and_on_the_task():
    dag = serialize("conformance_assets")
    task = get_tasks(dag)["load"]

    condition = dag["timetable"]["__var"]["asset_condition"]
    assert condition["__type"] == "asset_any"
    assert [item["__type"] for item in condition["objects"]] == ["asset_alias", "asset_all"]
    assert [asset["name"] for asset in condition["objects"][1]["objects"]] == [
        "orders",
        "FILE:///tmp/Customers/",
    ]
    assert [item["__var"]["uri"] for item in task["inlets"]] == ["file:///tmp/Customers", "regions"]
    assert [item["__type"] for item in task["outlets"]] == ["asset", "asset_alias"]
    assert {(dep["source"], dep["target"]) for dep in dag["dag_dependencies"]} == {
        ("asset", "conformance_assets"),
        ("asset-alias", "conformance_assets"),
        ("conformance_assets", "asset"),
        ("conformance_assets", "asset-alias"),
    }


def test_a_watcher_serializes_the_trigger_built_from_its_class_and_arguments():
    dag = serialize("conformance_asset_watcher")

    asset = dag["timetable"]["__var"]["asset_condition"]
    assert asset["watchers"] == [
        {
            "name": "incoming_file",
            "trigger": {
                "classpath": "airflow.providers.standard.triggers.file.FileDeleteTrigger",
                "kwargs": {"filepath": "/tmp/incoming.csv", "poke_interval": 2.0},
            },
        }
    ]
    assert get_tasks(dag)["consume"]["inlets"][0]["__var"]["watchers"] == asset["watchers"]


def serialize_python_and_receive(
    tmp_path: Path, dag_id: str, change: Callable[[dict[str, Any]], None]
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Return what Python serializes for a Dag, and what Airflow receives of it once *change* writes it as an SDK."""
    python = json.loads(json.dumps({dag_id: DagSerialization.to_dict(build_dag(find_case(dag_id)))}))
    sdk = copy.deepcopy(python)
    change(sdk[dag_id]["dag"])
    sdk_output, received_output = tmp_path / "sdk.json", tmp_path / "received.json"
    sdk_output.write_text(json.dumps(sdk))
    receive(sdk_output, received_output)
    return python, json.loads(received_output.read_text())


def write_assets_like_an_sdk(dag: dict[str, Any]) -> None:
    """What an SDK sends for conformance_assets: raw assets, the schedule as its class with arguments."""
    customers = {"uri": "FILE:///tmp/Customers/", "group": "asset", "extra": {}}
    orders = {
        "name": "orders",
        "uri": "file:///tmp/orders",
        "group": "sales",
        "extra": {"owner": "team", "tags": ["a", 1, None]},
    }
    dag["timetable"] = {
        "__type": "airflow.timetables.simple.AssetTriggeredTimetable",
        "__kwargs": {
            "assets": {
                "__type": "asset_any",
                "objects": [
                    {"__type": "asset_alias", "name": "daily_exports", "group": "sales"},
                    {
                        "__type": "asset_all",
                        "objects": [{"__type": "asset", **orders}, {"__type": "asset", **customers}],
                    },
                ],
            }
        },
    }
    task = get_tasks(dag)["load"]
    task["inlets"] = [
        {"__type": "asset", "__var": customers},
        {"__type": "asset", "__var": {"name": "regions", "group": "asset", "extra": {}}},
    ]
    task["outlets"] = [
        {"__type": "asset", "__var": orders},
        {"__type": "asset_alias", "__var": {"name": "daily_exports", "group": "sales"}},
    ]
    del dag["dag_dependencies"]


def test_receive_stores_the_assets_an_sdk_sends_as_python_does(tmp_path):
    python, received = serialize_python_and_receive(tmp_path, "conformance_assets", write_assets_like_an_sdk)

    assert compare(python, received, get_task_defaults()) == []
    assert received["conformance_assets"]["dag"]["dag_dependencies"]


def test_receive_builds_the_watcher_trigger_an_sdk_sends_as_a_reference(tmp_path):
    def write_like_an_sdk(dag: dict[str, Any]) -> None:
        watcher = {
            "name": "incoming_file",
            "trigger": {
                "classpath": "airflow.providers.standard.triggers.file.FileDeleteTrigger",
                "kwargs": {"filepath": "/tmp/incoming.csv", "poke_interval": 2},
            },
        }
        asset = {"uri": "file:///tmp/incoming.csv", "group": "asset", "extra": {}, "watchers": [watcher]}
        dag["timetable"] = {
            "__type": "airflow.timetables.simple.AssetTriggeredTimetable",
            "__kwargs": {"assets": {"__type": "asset", **asset}},
        }
        get_tasks(dag)["consume"]["inlets"] = [{"__type": "asset", "__var": asset}]
        del dag["dag_dependencies"]

    python, received = serialize_python_and_receive(tmp_path, "conformance_asset_watcher", write_like_an_sdk)

    assert compare(python, received, get_task_defaults()) == []


def test_receive_expands_the_preset_an_sdk_sends_as_a_string(tmp_path):
    def write_like_an_sdk(dag: dict[str, Any]) -> None:
        dag["timetable"] = "@daily"

    python, received = serialize_python_and_receive(tmp_path, "conformance_diamond", write_like_an_sdk)

    assert python["conformance_diamond"]["dag"]["timetable"]["__var"]["expression"] == "0 0 * * *"
    assert compare(python, received, get_task_defaults()) == []


def test_receive_names_the_dag_that_airflow_cannot_load(tmp_path, capsys):
    def write_like_an_sdk(dag: dict[str, Any]) -> None:
        dag["timetable"]["__var"]["asset_condition"]["objects"][1]["objects"][0]["uri"] = "s3:///no-bucket"

    with pytest.raises(Exception, match="must contain a bucket name"):
        serialize_python_and_receive(tmp_path, "conformance_assets", write_like_an_sdk)

    assert "Airflow cannot load Dag 'conformance_assets' as the SDK wrote it" in capsys.readouterr().err


def test_the_callbacks_dag_serializes_its_flags_and_each_kind_of_alert():
    dag = serialize("conformance_callbacks")
    tasks = get_tasks(dag)

    assert dag["has_on_success_callback"] is True
    assert dag["has_on_failure_callback"] is True
    assert [task for task, body in tasks.items() if body.get("has_on_skipped_callback")] == ["all_types"]
    assert tasks["none"].get("has_on_failure_callback") in (None, False)
    alerts = dag["deadline"]
    assert [alert.get("name") for alert in alerts] == ["sla", None, None, "slow", None]
    assert [alert["reference"]["reference_type"] for alert in alerts] == [
        "DagRunQueuedAtDeadline",
        "DagRunLogicalDateDeadline",
        "FixedDatetimeDeadline",
        "AverageRuntimeDeadline",
        "AverageRuntimeDeadline",
    ]
    assert [alert["interval"]["__data__"] for alert in alerts] == [3600.0, 7200.0, 0.0, 600.0, 60.0]


def test_the_deadline_shapes_dag_serializes_a_fractional_and_a_zero_interval():
    alerts = serialize("conformance_callbacks_deadline_shapes")["deadline"]

    assert [alert["interval"]["__data__"] for alert in alerts] == [1.5, 0.0]


def test_a_deadline_reference_of_a_kind_the_builder_does_not_know_fails():
    with pytest.raises(ValueError, match="nope"):
        build_deadline_alert(
            {"reference": {"kind": "nope"}, "interval": 1, "callback": {"path": "os.path.join"}}
        )


def test_timetables_serialize_as_the_class_their_schedule_names():
    types = {
        dag_id: serialize(dag_id)["timetable"]["__type"]
        for dag_id in (
            "conformance_timetable_cron_trigger",
            "conformance_timetable_cron_data_interval",
            "conformance_timetable_multiple_cron",
            "conformance_timetable_cron_partition",
            "conformance_timetable_delta_trigger",
            "conformance_timetable_delta_data_interval",
            "conformance_timetable_events",
            "conformance_timetable_none",
            "conformance_timetable_partitioned_at_runtime",
            "conformance_timetable_asset_triggered",
            "conformance_timetable_asset_or_time",
            "conformance_timetable_asset_and_time",
            "conformance_timetable_partitioned_asset",
        )
    }

    assert types == {
        "conformance_timetable_cron_trigger": "airflow.timetables.trigger.CronTriggerTimetable",
        "conformance_timetable_cron_data_interval": "airflow.timetables.interval.CronDataIntervalTimetable",
        "conformance_timetable_multiple_cron": "airflow.timetables.trigger.MultipleCronTriggerTimetable",
        "conformance_timetable_cron_partition": "airflow.timetables.trigger.CronPartitionTimetable",
        "conformance_timetable_delta_trigger": "airflow.timetables.trigger.DeltaTriggerTimetable",
        "conformance_timetable_delta_data_interval": "airflow.timetables.interval.DeltaDataIntervalTimetable",
        "conformance_timetable_events": "airflow.timetables.events.EventsTimetable",
        "conformance_timetable_none": "airflow.timetables.simple.NullTimetable",
        "conformance_timetable_partitioned_at_runtime": "airflow.timetables.simple.PartitionedAtRuntime",
        "conformance_timetable_asset_triggered": "airflow.timetables.simple.AssetTriggeredTimetable",
        "conformance_timetable_asset_or_time": "airflow.timetables.assets.AssetOrTimeSchedule",
        "conformance_timetable_asset_and_time": "airflow.timetables.assets.AssetAndTimeSchedule",
        "conformance_timetable_partitioned_asset": "airflow.timetables.simple.PartitionedAssetTimetable",
    }


def test_the_mapper_dags_hold_every_kind_of_partition_mapper_and_window():
    kinds = set()

    def collect(node: Any) -> None:
        if isinstance(node, dict):
            if isinstance(kind := node.get("__type"), str) and kind.startswith("airflow.partition_mappers."):
                kinds.add(kind.rsplit(".", 1)[1])
            for value in node.values():
                collect(value)
        elif isinstance(node, (list, tuple)):
            for value in node:
                collect(value)

    for dag_id in ("conformance_partition_mappers", "conformance_partition_mappers_windows"):
        collect(serialize(dag_id)["timetable"])

    assert kinds == {
        "AllowedKeyMapper",
        "ChainMapper",
        "FanOutMapper",
        "FixedKeyMapper",
        "IdentityMapper",
        "ProductMapper",
        "RollupMapper",
        "StartOfDayMapper",
        "StartOfHourMapper",
        "StartOfMonthMapper",
        "StartOfQuarterMapper",
        "StartOfWeekMapper",
        "StartOfYearMapper",
        "DayWindow",
        "HourWindow",
        "MonthWindow",
        "QuarterWindow",
        "SegmentWindow",
        "WeekWindow",
        "YearWindow",
        "MinimumCount",
        "WaitForAll",
    }


def test_receive_builds_the_timetable_an_sdk_sends_as_its_class_with_arguments(tmp_path):
    def write_like_an_sdk(dag: dict[str, Any]) -> None:
        dag["timetable"] = {
            "__type": "airflow.timetables.trigger.CronTriggerTimetable",
            "__kwargs": {
                "expression": "0 3 * * MON-FRI",
                "timezone": "Europe/Amsterdam",
                "interval": 3600,
                "run_immediately": True,
            },
        }

    python, received = serialize_python_and_receive(
        tmp_path, "conformance_timetable_cron_trigger", write_like_an_sdk
    )

    assert compare(python, received, get_task_defaults()) == []


def write_bad_timezone_like_an_sdk(timezone: str) -> dict[str, Any]:
    dag = DagSerialization.to_dict(build_dag(find_case("conformance_timetable_cron_trigger")))
    dag["dag"]["dag_id"] = "conformance_timetable_bad_timezone"
    dag["dag"]["timetable"] = {
        "__type": "airflow.timetables.trigger.CronTriggerTimetable",
        "__kwargs": {"expression": "0 0 * * *", "timezone": timezone},
    }
    return {"conformance_timetable_bad_timezone": json.loads(json.dumps(dag))}


def test_a_dag_that_airflow_must_refuse_is_checked_and_left_out_of_the_received_output(tmp_path):
    sdk_output, received_output = tmp_path / "sdk.json", tmp_path / "received.json"
    sdk_output.write_text(json.dumps(write_bad_timezone_like_an_sdk("Mars/Olympus")))

    receive(
        sdk_output,
        received_output,
        rejected={"conformance_timetable_bad_timezone": "must be a timezone name"},
    )

    assert json.loads(received_output.read_text()) == {}


def test_a_dag_that_airflow_accepts_but_should_refuse_fails_the_check(tmp_path):
    sdk_output, received_output = tmp_path / "sdk.json", tmp_path / "received.json"
    sdk_output.write_text(json.dumps(write_bad_timezone_like_an_sdk("Europe/Paris")))

    with pytest.raises(SystemExit, match="Airflow accepted Dag 'conformance_timetable_bad_timezone'"):
        receive(
            sdk_output,
            received_output,
            rejected={"conformance_timetable_bad_timezone": "must be a timezone name"},
        )


def test_a_dag_that_airflow_refuses_with_another_error_fails_the_check(tmp_path):
    sdk_output, received_output = tmp_path / "sdk.json", tmp_path / "received.json"
    sdk_output.write_text(json.dumps(write_bad_timezone_like_an_sdk("Mars/Olympus")))

    with pytest.raises(SystemExit, match="which does not say 'must be about something else'"):
        receive(
            sdk_output,
            received_output,
            rejected={"conformance_timetable_bad_timezone": "must be about something else"},
        )


def provider_case(**task: Any) -> dict[str, Any]:
    return {"dag_id": "provider_case", "tasks": [{"task_id": "up"}, {"task_id": "put", **task}]}


def test_a_provider_operator_serializes_its_arguments_as_python_does_for_a_wrapper():
    dag = serialize("conformance_provider_operators")
    tasks = get_tasks(dag)
    put = tasks["put_full"]

    assert (put["task_type"], put["_task_module"], put["is_stub"]) == (
        "PutObject",
        "example.provider.operators",
        True,
    )
    assert put["template_fields"] == ["key", "body"]
    assert "_arg_bindings" not in put
    assert put["_operator_kwargs"] == [
        {"name": "bucket", "kind": "literal", "value": "reports"},
        {"name": "key", "kind": "literal", "value": "out/{{ ds }}.csv"},
        {"name": "body", "kind": "xcom", "task_id": "extract"},
        {"name": "size", "kind": "literal", "value": 12345678901},
        {"name": "ratio", "kind": "literal", "value": 0.5},
        {"name": "replace", "kind": "literal", "value": False},
        {
            "name": "timeout",
            "kind": "literal",
            "value": 90.5,
            "value_schema": {"type": "number", "format": "duration-seconds"},
        },
        {"name": "tags", "kind": "literal", "value": {"team": "data", "env": "prod"}},
        {"name": "parts", "kind": "literal", "value": [1, 2, 3]},
    ]
    assert [binding["name"] for binding in tasks["put_required"]["_operator_kwargs"]] == [
        "bucket",
        "key",
        "body",
    ]
    assert tasks["extract"]["downstream_task_ids"] == ["put_full"]
    assert tasks["stage.put_grouped"]["_operator_kwargs"][2] == {
        "name": "body",
        "kind": "xcom",
        "task_id": "put_required",
    }


def test_use_operator_serializes_the_arguments_it_names_and_no_template_fields():
    shell = get_tasks(serialize("conformance_provider_operators"))["shell"]

    assert shell["template_fields"] == []
    assert [binding["name"] for binding in shell["_operator_kwargs"]] == [
        "append_env",
        "bash_command",
        "cwd",
        "env",
    ]
    assert shell["_operator_kwargs"][2] == {"name": "cwd", "kind": "literal", "value": None}


@pytest.mark.parametrize(
    ("task", "message"),
    [
        pytest.param(
            {"use_operator": {"class": "a.B", "arguments": {"z": 1, "a": 2}}},
            "the arguments of use_operator are in name order",
            id="unsorted-use-operator",
        ),
        pytest.param(
            {
                "provider_operator": {"class": "a.B", "arguments": {}},
                "use_operator": {"class": "a.B", "arguments": {}},
            },
            "provider_operator and use_operator cannot both be set",
            id="both",
        ),
        pytest.param(
            {"provider_operator": {"class": "a.B", "params": [], "arguments": {}}, "upstream": ["up"]},
            "takes its edges from result_of and order_edges",
            id="upstream",
        ),
        pytest.param(
            {"provider_operator": {"class": "a.B", "params": [], "arguments": {}}, "sensor": {}},
            "cannot be combined with branch, sensor or trigger_dag_run",
            id="sensor",
        ),
        pytest.param(
            {
                "provider_operator": {
                    "class": "a.B",
                    "params": ["x"],
                    "template_fields": [],
                    "arguments": {"x": {"result_of": "up"}},
                }
            },
            "only a template field can take a task result",
            id="result-of-a-field-that-is-not-a-template-field",
        ),
    ],
)
def test_a_provider_task_that_python_refuses_fails_the_build_or_the_serialization(task, message):
    with pytest.raises((ValueError, SerializationError), match=message):
        DagSerialization.to_dict(build_dag(provider_case(**task)))
