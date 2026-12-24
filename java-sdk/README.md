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

# Airflow Java SDK

Write Apache Airflow Dags and tasks in Java, Kotlin, Scala or any other JVM language.

**Status:** Experimental · API may change · Java 11+

## Installation

Apply the Gradle plugin, and add the SDK and its annotation processor:

```groovy
plugins {
    id("org.apache.airflow.sdk") version "<version>"
}

dependencies {
    annotationProcessor("org.apache.airflow:airflow-sdk-processor:<version>")
    implementation("org.apache.airflow:airflow-sdk:<version>")
}

airflowBundle {
    mainClass = "com.mycompany.airflow.hello.Main"
}
```

Replace `<version>` with a release from [Maven Central](https://central.sonatype.com/artifact/org.apache.airflow/airflow-sdk). See the [guide][building-a-bundle] for Maven.

## Quick start

Declare a Dag:

<!-- BEGIN SHARED SNIPPET hello-dag -->

```java
package com.mycompany.airflow.hello;

import org.apache.airflow.sdk.*;

@Airflow.Dag(id = "java_hello", schedule = "@daily", queue = "java")
public class HelloDag {

  @Airflow.Task
  public long extract() {
    return 42L;
  }

  @Airflow.Task
  public void report(long rows) {
    System.out.println("extracted " + rows + " rows");
  }

  @Airflow.Deps
  static class Wiring implements HelloDagDeps {
    void depends() {
      report(extract());
    }
  }
}
```

<!-- END SHARED SNIPPET hello-dag -->

Serve it from the main class:

<!-- BEGIN SHARED SNIPPET hello-main -->

```java
package com.mycompany.airflow.hello;

import org.apache.airflow.sdk.Bundle;
import org.apache.airflow.sdk.Server;

public class Main {
  public static void main(String[] args) {
    Server.create(args).serve(new Bundle().register(HelloDag.class));
  }
}
```

<!-- END SHARED SNIPPET hello-main -->

Build the bundle into `build/bundle/`:

```bash
./gradlew bundle
```

Copy `build/bundle/` into a Dag bundle, such as the default `dags-folder` bundle, and send the `java` queue to
the Java coordinator in `airflow.cfg`:

```ini
[sdk]
coordinators = {"java": {"classpath": "airflow.sdk.coordinators.java.JavaCoordinator"}}
queue_to_coordinator = {"java": "java"}
```

Airflow reads the bundle like any other Dag file: `java_hello` shows up in the UI, runs on its schedule, and
`report` receives the value `extract` returned.

## Learn more

The [Java SDK guide][guide] covers:

| Topic                                                                                         | Guide section                                                                      |
| --------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------- |
| Task inputs, options, order-only dependencies, task groups, branching, triggering another Dag | [Declaring a Dag in Java][declaring-a-dag-in-java]                                 |
| `@Airflow.TaskHandler` for the `@task.stub` tasks of a Python Dag, and how arguments bind     | [Implementing stub tasks of a Python Dag][implementing-stub-tasks-of-a-python-dag] |
| `Client`, `Context`, and what a task returns                                                  | [Writing tasks][writing-tasks]                                                     |
| Mapping a task over a list or over the results of another task                                | [Mapping a task][mapping-a-task]                                                   |
| Assets, timetables, and the events of an asset                                                | [Assets and schedules][assets-and-schedules]                                       |
| Sensors, which wait for a condition                                                           | [Waiting for a condition][waiting-for-a-condition]                                 |
| Callbacks of a Dag and of a task, and deadline alerts                                         | [Callbacks and deadline alerts][callbacks-and-deadline-alerts]                     |
| `Operator`, Python provider operators with `useOperator`, and `Hook`                          | [Writing operators][writing-operators]                                             |
| `ObjectStoragePath`, which reads and writes files                                             | [Object storage][object-storage]                                                   |
| `ResumableJobs.execute`, which makes a retry find its external job again                      | [Resumable jobs][resumable-jobs]                                                   |
| Building a bundle with Gradle or Maven                                                        | [Building a bundle][building-a-bundle]                                             |
| Where to deploy a bundle, and the `JavaCoordinator` options                                   | [Deploying][deploying]                                                             |
| What a Dag declared in Java cannot do                                                         | [Limitations][limitations]                                                         |

See [`example/`](example/) for a working project.

[guide]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/java.html
[declaring-a-dag-in-java]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/java.html#declaring-a-dag-in-java
[implementing-stub-tasks-of-a-python-dag]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/java.html#implementing-stub-tasks-of-a-python-dag
[writing-tasks]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/java.html#writing-tasks
[resumable-jobs]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/java.html#resumable-jobs
[mapping-a-task]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/java.html#mapping-a-task
[assets-and-schedules]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/java.html#assets-and-schedules
[waiting-for-a-condition]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/java.html#waiting-for-a-condition
[callbacks-and-deadline-alerts]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/java.html#callbacks-and-deadline-alerts
[writing-operators]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/java.html#writing-operators
[object-storage]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/java.html#object-storage
[building-a-bundle]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/java.html#building-a-bundle
[deploying]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/java.html#deploying
[limitations]: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/java.html#limitations

## Compatibility matrix

Which features the Java SDK supports, and the Airflow and SDK versions that first shipped each one.
The minimum Airflow version applies to the current SDK release, so a feature's "Since (Airflow)"
can be earlier.
Each row and its tier (MUST, SHOULD, MAY) is defined in the
[Language SDK conformance spec](https://github.com/apache/airflow/blob/main/contributing-docs/30_new_language_sdk.rst#conformance).

<!--
Generated from capabilities.yaml by the update-java-sdk-readme-matrix prek hook: edit the manifest, not the table.
-->

<!-- BEGIN AUTO-GENERATED LANG-SDK COMPAT MATRIX -->

*Min. Airflow version: 3.5.0 · supervisor schema: 2027-02-28*

*Marks: ✓ supported · ✗ not supported · n/a not applicable. Tiers: MUST is required, SHOULD is expected, MAY is optional. A tier marked † applies only when `dag-definition-authoring` is supported.*

| Dimension | Tier | Supported | Since (Airflow) | Since (SDK) | Notes |
|---|---|---|---|---|---|
| **Dag definition** |  |  |  |  |  |
| capability: `dag-definition-authoring` | SHOULD | ✓ | 3.4.0 | 1.0.0 |  |
| capability: `dag-args` | MUST † | ✓ | 3.4.0 | 1.0.0 |  |
| capability: `timetable` | MAY † | ✓ | 3.5.0 | 1.1.0 | Schedules, Mappers and Python.timetableRef |
| capability: `task-args` | MUST † | ✓ | 3.4.0 | 1.0.0 |  |
| capability: `dag-params` | MUST † | ✗ | – | – |  |
| capability: `dag-callbacks` | MAY † | ✓ | 3.5.0 | 1.1.0 | onSuccessCallback and onFailureCallback, or the annotations, as functions or Python.callbackRef |
| capability: `deadline-alerts` | MAY † | ✗ | – | – | Python callbacks only; a Java Callback function in an alert is refused, as it needs queue options |
| capability: `explicit-dependencies` | MUST † | ✓ | 3.4.0 | 1.0.0 | before / after, or @Airflow.Deps |
| capability: `edge-labels` | MAY † | ✓ | 3.4.0 | 1.0.0 | Label.of(text).on(task) |
| capability: `taskflow-dependencies` | MUST † | ✓ | 3.4.0 | 1.0.0 |  |
| capability: `task-group` | MAY † | ✓ | 3.4.0 | 1.0.0 |  |
| capability: `setup-teardown` | MAY † | ✓ | 3.5.0 | 1.1.0 | DagDef.setup / DagDef.teardown or @Airflow.Setup / @Airflow.Teardown |
| capability: `if-else-branching` | SHOULD † | ✓ | 3.4.0 | 1.0.0 | DagDef.If or @Airflow.If |
| capability: `switch-case-branching` | SHOULD † | ✓ | 3.4.0 | 1.0.0 | DagDef.Switch or @Airflow.Switch |
| capability: `trigger-dag-run` | MAY † | ✓ | 3.4.0 | 1.0.0 | TriggerDagRun |
| capability: `operator-interface` | MAY † | ✓ | 3.5.0 | 1.1.0 | Operator, @ProviderOperator, onKill and template rendering |
| capability: `dynamic-dag-generation` | MAY † | ✓ | 3.4.0 | 1.0.0 |  |
| capability: `human-in-the-loop` | MAY † | ✗ | – | – |  |
| capability: `task-test` | SHOULD † | ✗ | – | – | no local task runner yet; the "airflow tasks test" command does not take a Java Dag |
| capability: `dag-test` | SHOULD † | ✗ | – | – | no local Dag runner yet; the "airflow dags test" command does not take a Java Dag |
| capability: `asset-definition` | MAY † | ✓ | 3.5.0 | 1.1.0 | Asset, AssetAlias, AssetRef and AssetWatcher; Mappers for the partition mappers |
| capability: `asset-scheduling` | MAY † | ✓ | 3.5.0 | 1.1.0 | Schedules.asset, assetOrTime, assetAndTime and partitionedAsset; AssetWatcher |
| capability: `mapped-task-groups` | MAY † | ✗ | – | – |  |
| capability: `mapped-operator-tasks` | MAY † | ✗ | – | – |  |
| capability: `mapped-deciders` | MAY † | ✗ | – | – |  |
| capability: `mapped-tasks` | MAY † | ✓ | 3.5.0 | 1.1.0 | @Airflow.Mapped; no mapped task on the interface surface (DagDef.task) |
| capability: `task-loops` | MAY † | ✓ | 3.5.0 | 1.1.0 | @Airflow.Loop / DagDef.loop |
| capability: `asset-inlets-outlets` | MAY † | ✓ | 3.5.0 | 1.1.0 | inlets and outlets of the task |
| capability: `task-callbacks` | MAY † | ✓ | 3.5.0 | 1.1.0 | the five callbacks on every task handle, or the annotations, as functions or Python.callbackRef |
| capability: `dag-result` | MAY † | ✗ | – | – | no @Airflow.Result annotation or result() method yet |
| capability: `sensors` | MAY † | ✓ | 3.5.0 | 1.1.0 | a BaseSensor class with DagDef.task, or @Airflow.Task.Sensor |
| capability: `provider-operators` | MAY † | ✓ | 3.5.0 | 1.1.0 | OperatorTask.useOperator adds a Python provider's operator by class path |
| **Python Dag with stub TaskHandler** |  |  |  |  |  |
| capability: `mixed-lang-stub-target` | MUST | ✓ | 3.4.0 | 1.0.0 | @task.stub |
| capability: `taskflow-binding` | MUST | ✓ | 3.4.0 | 1.0.0 |  |
| capability: `mapped-tasks` | MAY | ✓ | 3.5.0 | 1.1.0 | XComSequence and Map.Entry parameters |
| capability: `task-loops` | MAY | ✓ | 3.5.0 | 1.1.0 | Loop<T> or Context.loop() in a task handler; XComSequence for a loop task read from outside |
| capability: `asset-inlets-outlets` | MAY | ✓ | 3.5.0 | 1.1.0 | the inlets and outlets of the @task.stub |
| capability: `task-callbacks` | MAY | ✗ | – | – | a Python-declared task callback does not run for a stub task |
| capability: `dag-result` | MAY | ✗ | – | – | runtime does not set dag_result on XCom pushes yet |
| capability: `sensors` | MAY | ✓ | 3.5.0 | 1.1.0 | @Airflow.TaskHandler.Sensor, or a BaseSensor class with Bundle.register |
| capability: `provider-operators` | MAY | ✗ | – | – | no provider runner |
| **Task runtime** |  |  |  |  |  |
| capability: `task-logging` | MUST | ✓ | 3.4.0 | 1.0.0 | SLF4J + JPL bridged to the task log |
| capability: `xcom-read-write` | MUST | ✓ | 3.4.0 | 1.0.0 |  |
| capability: `custom-xcom-backend` | MAY | ✓ | 3.5.0 | 1.0.0 | the supervisor runs the configured [core] xcom_backend |
| capability: `connection-read` | MUST | ✓ | 3.4.0 | 1.0.0 |  |
| capability: `variable-read-write` | MUST | ✓ | 3.4.0 | 1.0.0 |  |
| capability: `self-contained-bundle` | MUST | ✓ | 3.4.0 | 1.0.0 | Airflow metadata embedded in the jar artifact |
| capability: `retry-policy` | MAY | ✗ | – | – | no task-facing retry-policy API yet |
| capability: `task-state-store` | MAY | ✓ | 3.4.0 | 1.0.0 | Client.getTaskStateStore() get/set/delete/clear |
| capability: `asset-state-store` | MAY | ✓ | 3.5.0 | 1.1.0 | Client.assetStateStore(asset) |
| capability: `asset-event-emit` | MAY | ✓ | 3.5.0 | 1.1.0 | Context.outletEvents(asset) |
| capability: `asset-event-read` | MAY | ✓ | 3.5.0 | 1.1.0 | Client.inletEvents(asset) and Context.triggeringAssetEvents(asset) |
| capability: `object-store` | MAY | ✗ | – | – | ObjectStoragePath serves the file and local schemes only; no other storage backend |
| capability: `listeners` | MAY | ✓ | 3.5.0 | 1.1.0 | through Python listeners: a task of a Dag definition fires the hooks of the registered listeners |
| **TaskInstance states** |  |  |  |  |  |
| state: `success` | MUST | ✓ | 3.4.0 | 1.0.0 |  |
| state: `failed` | MUST | ✓ | 3.4.0 | 1.0.0 |  |
| state: `up_for_retry` | MUST | ✓ | 3.4.0 | 1.0.0 | RetryTask |
| state: `skipped` | SHOULD | ✓ | 3.4.0 | 1.0.0 | AirflowSkipException, and a TriggerDagRun task that skips an existing run |
| state: `deferred` | MAY | ✓ | 3.4.0 | 1.0.0 | a TriggerDagRun task that waits with deferrable |
| state: `up_for_reschedule` | MAY | ✓ | 3.5.0 | 1.1.0 | a sensor in reschedule mode |
| state: `awaiting_input` | MAY | ✗ | – | – | runtime does not emit AwaitInputTask yet |
| state: `removed` | MAY | ✓ | 3.4.0 | 1.0.0 |  |

<!-- END AUTO-GENERATED LANG-SDK COMPAT MATRIX -->

## Links

- [Java SDK guide](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/language-sdks/java.html)
- [API reference](https://airflow.apache.org/docs/java-sdk/stable/) (generated from the sources)
- [Maven Central](https://central.sonatype.com/artifact/org.apache.airflow/airflow-sdk)
- [Source](https://github.com/apache/airflow/tree/main/java-sdk): the `java-sdk/` directory of the Apache Airflow monorepo
- [Issues](https://github.com/apache/airflow/issues): bug reports and feature requests
- [Developing this SDK](DEVELOPMENT.md) (building, testing, and the release process)
