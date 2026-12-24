<!--
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.
 -->

# Go SDK examples

Example Dags for the Apache Airflow Go SDK. See the [Go SDK guide][guide] for the full documentation.

[guide]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/go.html

## Build

Run these from `go-sdk/`. Each command writes one bundle into `bin/`:

```bash
# Dag definition
go tool airflow-go-pack --output bin/go_native ./example/native

go build -o bin/dynamic/go_dynamic_dags.raw ./example/dynamic
cp example/dynamic/dags.yaml bin/dynamic/dags.yaml
go tool airflow-go-pack --executable bin/dynamic/go_dynamic_dags.raw \
  --source example/dynamic/main.go --output bin/go_dynamic_dags

# Python Dag with stub TaskHandler
go tool airflow-go-pack --output bin/example_dags ./example/bundle
```

The dynamic example reads `dags.yaml` next to its binary, including when `airflow-go-pack` reads its Dags, so it
is built first and packed in place.

## Configure Airflow

Lay out the bundles like this:

```text
<dags_folder>/
  go/go_native
  go-dynamic/go_dynamic_dags
  go-dynamic/dags.yaml
  go_examples.py              # copied from go-sdk/dags/
/opt/airflow/go-task-handlers/
  example_dags
  .airflowignore              # containing "*"
```

Register `go-task-handlers` as a Dag bundle, and route the `golang` queue to the Go coordinator:

```bash
export AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST='[
  {"name": "dags-folder", "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle", "kwargs": {}},
  {
    "name": "go-task-handlers",
    "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
    "kwargs": {"path": "/opt/airflow/go-task-handlers"}
  }
]'
export AIRFLOW__SDK__COORDINATORS='{
  "go": {
    "classpath": "airflow.sdk.coordinators.executable.ExecutableCoordinator",
    "kwargs": {"task_handler_bundle_name": "go-task-handlers"}
  }
}'
export AIRFLOW__SDK__QUEUE_TO_COORDINATOR='{"golang": "go"}'
```

The bundles must be built for the platform of the workers and the Dag processor.

The examples read this Connection:

```bash
airflow connections add test_http --conn-type http --conn-host example.com
```

## Dag definition

These Dags are declared entirely in Go:

| Dag                                            | Source                        | Shows                                                                                  |
| ---------------------------------------------- | ----------------------------- | -------------------------------------------------------------------------------------- |
| `go_native_pipeline`                           | `native/main.go`              | Task inputs, literals, a task group, an edge label, `If`, `Switch`, and a trigger rule |
| `go_native_trigger`                            | `native/main.go`              | `TriggerDagRun`, which starts `go_native_report`                                       |
| `go_native_report`                             | `native/report.go`            | A Dag declared in its own file, which the Code view shows                              |
| `go_native_loop`                               | `native/loop.go`              | A task loop that an until function stops, a fixed-count loop, and an `XComSequence`    |
| `go_native_loop_capped`                        | `native/loop.go`              | A loop that reaches its bound without its gate saying stop, which fails the run        |
| `go_native_mapped`                             | `native/mapped.go`            | Mapped tasks: `Expand`, `Map`, `Zip`, `Concat`, `Entry`, a struct, a skip, a reduce    |
| `go_native_mapped_failures`                    | `native/mapped.go`            | A `Map` callable that fails and is retried, and one that skips every instance          |
| `go_native_mapped_loop`                        | `native/mapped.go`            | A mapped terminal task of a loop body that feeds the gate                              |
| `go_native_task_context`                       | `native/task_context.go`      | A task that reports its whole context: `TaskInstance` with its nested `DagRun`         |
| `go_native_task_context_retry`                 | `native/task_context.go`      | `MaxTries`, the try number, and `DagRun.Note` as each try started                      |
| `go_native_previous_run`                       | `native/task_context.go`      | `GetPreviousSuccessfulDagRun`, which skips a failed run                                |
| `go_native_dag_run_note`                       | `native/task_context.go`      | `UpdateDagRunNote`: set, remove, and the 1000 character limit                          |
| `go_native_operators`                          | `native/operators.go`         | An operator with rendered templates, both hooks, and the tasks around it               |
| `go_native_operators_errors`                   | `native/operators.go`         | A template that does not render, a retried `PreExecute`, a failing `PostExecute`       |
| `go_native_operators_timeout`                  | `native/operators.go`         | `OnKill` when `execution_timeout` passes                                               |
| `go_native_operators_stop`                     | `native/operators.go`         | `OnKill` when the task instance is marked failed while it runs                         |
| `go_native_providers`                          | `native/providers.go`         | Operators of Airflow providers, run by a Python worker: `UseOperator` and a binding    |
| `go_native_providers_errors`                   | `native/providers.go`         | A retried failure, a timeout, and tasks the worker cannot build                        |
| `go_sensors`                                   | `native/sensors.go`           | Sensors: both modes, backoff, timeouts, the three failure flags, and a retry           |
| `go_sensors_default_timeout`                   | `native/sensors.go`           | A sensor with no timeout, which ends at `[sensors] default_timeout`                    |
| `go_sensors_class`                             | `native/sensors.go`           | `airflow.BaseSensor` operators: one done with a value, one with a nil value            |
| `go_native_setup_teardown`                     | `native/setup_teardown.go`    | Setup and teardown tasks, and a task group with its own pair                           |
| `go_native_teardown_after_failure`             | `native/setup_teardown.go`    | A failed work task, whose teardown still runs                                          |
| `go_callbacks*` (six Dags)                     | `native/callbacks.go`         | Task and Dag run callbacks, a deadline alert, an interrupted task, one that throws     |
| `go_resumable`                                 | `native/resumable.go`         | `ExecuteResumable`: a retry reconnects to, resumes or replaces a job after a kill      |
| `go_object_storage`                            | `native/objectstorage.go`     | `ObjectStoragePath`: paths as XComs and literals, file I/O, copy, move, no backend     |
| `go_object_storage_stop`                       | `native/objectstorage_e2e.go` | A write that a stopped task interrupts commits nothing                                 |
| `go_native_assets_*_e2e` (seven Dags)          | `native/assets.go`            | Schedules built with `schedule` and `mapper`, and a task with inlets and outlets       |
| `go_native_events_*_e2e` (four Dags)           | `native/asset_events.go`      | Outlet events, inlet events, triggering events and the asset state store               |
| `go_dynamic_a`, `go_dynamic_b`, `go_dynamic_c` | `dynamic/` and `dags.yaml`    | One Dag per entry of `dags.yaml`, which changes the Dags with no rebuild               |

`go_native_pipeline` reads two Variables. Set `go_native_cadence` to `weekly` to take the other branch of
`Switch`:

```bash
airflow variables set go_native_greeting "hello from Airflow"
airflow variables set go_native_cadence daily

airflow dags trigger go_native_pipeline
airflow dags trigger go_native_trigger
```

## Python Dag with stub TaskHandler

The Python Dags in `go-sdk/dags/go_examples.py` declare stub tasks, and `bundle/` implements them:

| Dag                      | Shows                                                                          |
| ------------------------ | ------------------------------------------------------------------------------ |
| `simple_dag`             | Python and Go tasks in one Dag, TaskFlow arguments, Connections, and a retry   |
| `taskflow_binding_dag`   | Each way a stub task's arguments bind to a Go handler: by position and by name |
| `concurrent_xcom_dag`    | Reading XComs from goroutines                                                  |
| `go_loop_stub`           | Stub tasks in a task loop body, reading their iteration with `actx.Loop()`     |
| `variable_write_dag`     | Writing and deleting Variables                                                 |
| `task_state_dag`         | The task state store                                                           |
| `go_mapped_stub`         | Mapped stub tasks: a Python `map`, a dict, a zip, a skip, and a reduce         |
| `go_task_context_stub`   | A stub task that reports its task context                                      |
| `go_sensors_stub`        | A stub task whose body is a Go sensor in reschedule mode                       |
| `go_resumable_stub`      | A stub task whose body is a resumable job that a retry reconnects to           |
| `go_object_storage_stub` | Stub tasks that read and return `ObjectStoragePath` values, and take a literal |
| `go_assets_*_twin`       | The Python twin of each `go_native_assets_*_e2e` Dag, with the same schedule   |
| `go_assets_stub`         | A stub task with inlets and outlets, which `bundle/assetevents` runs           |

`go_resumable` and `go_resumable_stub` run their jobs on a mock job server,
`airflow-e2e-tests/docker/mock-job-server.mjs`, whose address the Dags read from `MOCK_JOB_SERVER_URL`. Each task kills
its own process on a try that its job names, so the retry has to find the job again through the stored ID. Run them
with the e2e stack.

`simple_dag` reads one Variable:

```bash
airflow variables set my_variable "hello from Airflow"

airflow dags trigger simple_dag
```
