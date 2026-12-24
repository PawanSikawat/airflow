 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

.. _java-sdk:

Java SDK
========

|experimental|

The Java SDK lets you write Airflow Dags and tasks in Java, Kotlin, Scala or any other JVM language. There are
two ways to use it:

* **Dag definition.** The schedule, the tasks, their options and the dependencies between them are all written
  in Java, with no Python file involved. See :ref:`java-sdk/dag-definition`.
* **Python Dag with stub TaskHandler.** A Python Dag declares the tasks with ``@task.stub`` and wires them
  together, and a Java ``TaskHandler`` implements each one. See :ref:`java-sdk/stub-tasks`.

Both use the same task API and the same build plugin, and one bundle can serve both.

The SDK is published to Maven Central as ``org.apache.airflow:airflow-sdk``.

.. seealso::

  For the full API reference, see the `Java SDK API reference
  <https://airflow.apache.org/docs/java-sdk/stable/>`__, and for the released versions,
  `Maven Central <https://central.sonatype.com/artifact/org.apache.airflow/airflow-sdk>`__.

.. contents:: Contents
   :local:
   :depth: 2

Prerequisites
-------------

* JDK 11 or later to build the project. A local Gradle installation is only needed to generate the
  `Gradle Wrapper <https://docs.gradle.org/current/userguide/gradle_wrapper.html>`__ of a new project.
* JRE 11 or later on the Airflow workers and the Dag processor. If ``java`` is not on the ``PATH``, set the
  coordinator's ``java_executable`` (see :ref:`java-sdk/coordinator-config`).
* The ``apache-airflow-task-sdk`` package, installed with Airflow, provides
  :class:`~airflow.sdk.coordinators.java.JavaCoordinator`, which runs the Java code. No other Python package is
  needed.

.. _java-sdk/quick-start:

Quick start
-----------

This example declares a whole Dag in Java, builds it into a bundle, and deploys it, with no Python file
involved.

Create a Gradle project:

.. code-block:: text

    hello-java/
    ├── build.gradle
    ├── gradle.properties
    ├── settings.gradle
    └── src/main/java/com/mycompany/airflow/hello/
        ├── HelloDag.java
        └── Main.java

Set the SDK version in ``gradle.properties``, using the release you want from
`Maven Central <https://central.sonatype.com/artifact/org.apache.airflow/airflow-sdk>`__, and name the project
in ``settings.gradle``:

.. code-block:: properties

    airflowJavaSdkVersion=<version>

.. code-block:: groovy

    rootProject.name = "hello-java"

Configure the build in ``build.gradle``:

.. code-block:: groovy

    plugins {
        id("org.apache.airflow.sdk") version "${airflowJavaSdkVersion}"
    }

    repositories {
        mavenCentral()
    }

    dependencies {
        annotationProcessor("org.apache.airflow:airflow-sdk-processor:${airflowJavaSdkVersion}")
        implementation("org.apache.airflow:airflow-sdk:${airflowJavaSdkVersion}")
    }

    java {
        toolchain {
            languageVersion.set(JavaLanguageVersion.of(11))
        }
    }

    airflowBundle {
        mainClass = "com.mycompany.airflow.hello.Main"
    }

Declare the Dag in ``HelloDag.java``:

.. BEGIN SHARED SNIPPET hello-dag

.. code-block:: java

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

.. END SHARED SNIPPET hello-dag

Serve it from ``Main.java``:

.. BEGIN SHARED SNIPPET hello-main

.. code-block:: java

    package com.mycompany.airflow.hello;

    import org.apache.airflow.sdk.Bundle;
    import org.apache.airflow.sdk.Server;

    public class Main {
      public static void main(String[] args) {
        Server.create(args).serve(new Bundle().register(HelloDag.class));
      }
    }

.. END SHARED SNIPPET hello-main

Build the bundle from the project root:

.. code-block:: bash

    ./gradlew bundle

Copy ``build/bundle/`` into a Dag bundle, for example a ``java-hello/`` directory in the default ``dags-folder``
bundle, which reads the ``[core] dags_folder`` directory (see
:doc:`Dag bundles </administration-and-deployment/dag-bundles>`). Then send the ``java`` queue to the Java
coordinator in ``airflow.cfg``:

.. code-block:: ini

    [sdk]
    coordinators = {"java": {"classpath": "airflow.sdk.coordinators.java.JavaCoordinator"}}
    queue_to_coordinator = {"java": "java"}

Airflow reads the bundle like any other Dag file: ``java_hello`` shows up in the UI, runs on its schedule,
and ``report`` receives the value ``extract`` returned.

.. _java-sdk/dag-definition:

Declaring a Dag in Java
-----------------------

A Dag can be declared in two styles, and each section below shows both:

* **Annotations.** ``@Airflow.Dag`` marks a class as a Dag, ``@Airflow.Task`` marks its task methods, and a
  nested ``@Airflow.Deps`` class wires them together. The annotation processor generates the code that
  connects them, so ``javac`` type-checks the graph.
* **Interface.** Each task is a class implementing ``Task``, and a ``DagDef`` object registers the tasks and
  their dependencies. It needs no annotation processor.

Tasks and their inputs
~~~~~~~~~~~~~~~~~~~~~~

With annotations, ``@Airflow.Task`` marks a method as a task, and the nested ``@Airflow.Deps`` class declares
the graph by calling the task methods:

.. code-block:: java

    @Airflow.Dag(id = "java_etl", schedule = "@daily", queue = "java")
    public class EtlPipeline {

      @Airflow.Task(retries = 2)
      public long extract() {
        return 42L;
      }

      @Airflow.Task
      public long transform(long extracted, double factor) {
        return (long) (extracted * factor);
      }

      @Airflow.Task
      public void load(long transformed) {}

      @Airflow.Deps
      static class Wiring implements EtlPipelineDeps {
        void depends() {
          load(transform(extract(), lit(0.9)));
        }
      }
    }

The annotation processor generates the ``EtlPipelineDeps`` interface, with one method per task. Passing the
value one call returned into another call makes the second task wait for the first and receive its value.
``lit(...)`` passes a constant instead, which must be a string, number, boolean, list or map. A map's keys are
written sorted, whatever order the map keeps, so the Dag does not change between JVMs.

* Every task method is called in the wiring class. A task the wiring leaves out fails when the Dag is read.
* A task method that takes arguments is called once; keep its result in a local variable to use it twice.
* Values move between tasks as XComs, so a task returns data JSON can hold (see :ref:`java-sdk/types`).

With the interface, each task is a class, and ``dag.task(taskId, TaskClass)`` registers it. A task reads the
value of an upstream task itself, through ``client.getXCom``:

.. code-block:: java

    public class Extract implements Task {
      @Override
      public void execute(Context context, Client client) {
        client.setXCom(42L);
      }
    }

    public class Load implements Task {
      @Override
      public void execute(Context context, Client client) {
        var extracted = ((Number) client.getXCom("extract")).longValue();
      }
    }

    var dag = new DagDef("java_etl").config("schedule", "@daily").config("queue", "java");
    var extract = dag.task("extract", Extract.class).config("retries", 2);
    var load = dag.task("load", Load.class);
    extract.before(load);

A task class must be ``public`` and concrete, have a public no-argument constructor, and be ``static`` if it is
nested in another class. The runtime creates a new instance for every task run.

Register either kind of Dag on the ``Bundle`` that ``main`` serves:

.. code-block:: java

    Server.create(args).serve(new Bundle().register(EtlPipeline.class).register(dag));

Task ids
~~~~~~~~

``@Airflow.Task`` takes the task id from the method name unless ``id`` is set, and ``@Airflow.Dag`` takes the
Dag id from the class name unless ``id`` is set. ``dag.If`` and ``dag.Switch`` take it from the class name unless
you pass one.

Dag and task options
~~~~~~~~~~~~~~~~~~~~

The attributes of ``@Airflow.Dag`` and ``@Airflow.Task``, and the keys of ``DagDef.config`` and
``TaskDef.config``, are Airflow's own Dag and task settings. Annotation attributes are ``camelCase``
(``retryDelay``), and ``config`` keys are spelled as in Python (``"retry_delay"``). Only the settings you write
are applied, so Airflow's defaults hold for the rest.

.. code-block:: java

    @Airflow.Dag(id = "java_etl", schedule = "@daily", startDate = "2026-01-01T00:00:00Z", catchup = false,
        queue = "java")

    @Airflow.Task(retries = 2, retryDelay = "PT5M")

.. code-block:: java

    var dag = new DagDef("java_etl").config("schedule", "@daily").config("catchup", false).config("queue", "java");
    dag.task("load", Load.class).config("retry_delay", Duration.ofMinutes(5));

Durations and date-times are ISO-8601 strings in annotations, and ``java.time.Duration`` and
``java.time.OffsetDateTime`` values in ``config``. An unknown setting or a value of the wrong type fails the
build for an annotation, and the ``config`` call for an object.

A cron ``schedule`` runs in the time zone of ``startDate``, or in UTC without one.

Every task of the Dag runs on the Java coordinator, except one that runs an operator that Python implements (see
:ref:`java-sdk/python-operators`), so it needs a queue that
:ref:`queue_to_coordinator <java-sdk/coordinator-config>` sends there. Set ``queue`` once on the Dag and each
task inherits it, including a ``TriggerDagRun`` task. A task's own ``queue`` wins over the Dag's, and the Dag's
cannot be blank.

.. _java-sdk/assets-and-schedules:

Assets and schedules
~~~~~~~~~~~~~~~~~~~~

A Dag runs on a schedule string, or on a timetable that you build and pass to ``schedule``. A task lists the assets it
reads and writes with ``inlets`` and ``outlets``, and a Dag can run when assets have events, as in Python (see
:ref:`language-sdks/assets`). An ``Asset``, an ``AssetAlias`` and an ``AssetRef`` are values, and the builders of
``Schedules``, ``Mappers`` and ``Python`` make the rest:

.. code-block:: java

    Asset orders = new Asset("orders", "s3://lake/orders", o -> o.group("sales").extra(Map.of("owner", "sales")));
    AssetAlias exports = new AssetAlias("daily_exports", "sales");

    var dag = new DagDef("reports").schedule(Schedules.assetOrTime(orders, Schedules.cron("0 3 * * *", "UTC")));
    dag.task("load", Load.class).inlets(orders).outlets(exports);

An annotated Dag class names a timetable in a static method, because an annotation attribute takes only a constant.
The ``schedule`` attribute still takes a cron expression or a preset, and a class sets one of the two:

.. code-block:: java

    @Airflow.Dag(id = "reports", queue = "java")
    public class Reports {
      @Airflow.Schedule
      static Timetable schedule() {
        return Schedules.cron("0 3 * * *", "Europe/Amsterdam");
      }
    }

A schedule string is sent as typed and Airflow builds the timetable from it, so a Java Dag follows
:ref:`[scheduler] create_cron_data_intervals <config:scheduler__create_cron_data_intervals>` as a Python Dag does. A
timetable is built with the arguments of the Python timetable of the same name. Pass one optional argument as an
overload and several as a ``Consumer`` of an options object, and leave out what Airflow's default should decide. A
timetable or a partition mapper that a plugin provides, and the trigger of an ``AssetWatcher``, are Python classes:
name them with ``Python.timetableRef``, ``Python.partitionMapperRef`` and ``Python.triggerRef``, and pass their
constructor arguments as a ``Map``.

.. note::

   * The SDK sends asset names and URIs as typed. Airflow normalizes a URI with the handler of its scheme when it
     parses the Dag, so ``FILE:///tmp/Customers/`` and ``file:///tmp/Customers`` are one asset.
   * A timezone name is checked by Airflow, not by the SDK, because the zones a Java runtime knows differ from the ones
     Python knows. A name that is no zone makes the Dag an import error.
   * A Dag runs a cron schedule string in the timezone of its ``start_date``, and in UTC when it has none. Python uses
     ``[core] default_timezone`` for a Dag with no ``start_date``, which a Java bundle cannot read, so give the Dag a
     ``start_date`` or build the schedule with ``Schedules.cron`` and a timezone.
   * ``Asset.all()`` and ``Asset.any()`` accept no item, as Python's ``AssetAll()`` does, and ``and`` and ``or``
     follow Python's ``&`` and ``|``: only the left operand of the same kind is flattened.
   * A Dag on ``Schedules.continuous()`` or ``"@continuous"`` has to set ``max_active_runs`` to at most 1, and a Dag
     with ``catchup`` needs a ``start_date`` unless its timetable never runs by itself, as ``Schedules.none()`` and
     ``Schedules.partitionedAtRuntime()`` never do.
   * The SDK checks only the shape of a cron expression, as ``Schedules.cron`` or a schedule string takes it: a preset,
     or five to seven fields. Airflow checks the values when it parses the Dag, so ``"99 99 99 99 99"`` makes the Dag
     an import error. A blank schedule string does the same, for that Dag alone.
   * An asset's ``extra`` and the arguments of a Python reference take a string, a boolean, ``null``, a list, a map
     with string keys and a number, which is a ``Byte``, ``Short``, ``Int``, ``Long``, ``Float``, ``Double`` or a
     ``BigInteger`` that fits a ``Long``. Any other number, such as a ``BigDecimal``, is refused, where rounding it
     to a ``Double`` would change it silently; pass a string to keep its digits.
   * A name, URI, group, alias, team or watcher name of an asset, and a string in an ``extra`` or in the arguments of a
     Python reference, with an unpaired surrogate throws ``IllegalArgumentException``. A lone surrogate has no UTF-8
     encoding, and MessagePack would write a ``?`` in its place.
   * ``assetOrTime`` and ``assetAndTime`` take no ``Schedules.none()`` and no timetable that takes assets, as Airflow
     refuses both when it parses a Dag declared in a Lang SDK. A Python Dag may hold them.
   * An asset has no ``description`` and no subclass such as Python's ``Dataset``. A trigger has to be a Python
     class, since a trigger written in Java is not supported.
   * Airflow shows an asset or an alias among a task's outlets as the Dag's dependencies, and a reference not at all.

.. _java-sdk/asset-events:

Asset events in a task
~~~~~~~~~~~~~~~~~~~~~~

When a task succeeds, the runtime reports its ``outlets`` and Airflow records an event for each asset among them, as
for a Python task. ``Context.outletEvents(asset)`` sets what the event carries: its ``extra``, its partition keys,
and, on the accessor of an ``AssetAlias``, the assets that the task made events for:

.. code-block:: java

    context.outletEvents(orders).setExtra(Map.of("rows", 3));
    context.outletEvents(orders).addPartitions("2026-11-22", "2026-11-23");
    var export = new Asset("export_2026_11_22", "s3://lake/exports/2026-11-22");
    context.outletEvents(exports).add(export, Map.of("rows", 10));

Getting the accessor of an outlet is enough to record its event, with empty ``extra``, as in Python. A task that fails,
retries or is skipped reports no event. The accessor takes an ``Asset``, an ``AssetAlias`` or an ``AssetRef``, which
Airflow looks up the first time and the SDK remembers for the task instance. An ``Asset`` matches an outlet by its
name and its URI as Airflow stores it, so the object need not be the one that declared it, and one with the same name
and another URI is another asset. The SDK asks the supervisor to normalize a URI it does not already have, once for
each URI.

A handler of a Python Dag uses the assets of its ``@task.stub``, which Airflow puts in the run context: its
``inlets`` and ``outlets`` are the ones the stub declares, and the handler names them with an ``Asset``, an
``AssetRef`` or an ``AssetAlias`` of its own, matched by name and URI. Every accessor below works the same:

.. code-block:: python

    @task.stub(queue="java", inlets=[orders], outlets=[orders, exports])
    def load(): ...

``Client.inletEvents(asset)`` reads the events that Airflow has recorded for an inlet, as Python's ``inlet_events``
does. Each call asks Airflow, and the ``Consumer`` of query filters is applied once. ``first`` and ``last`` return the
oldest and the newest event that the filters select, or ``null``, and take no ``ascending`` or ``limit`` of their own:

.. code-block:: java

    List<AssetEvent> recent = client.inletEvents(orders).query(p -> p
        .after(Instant.parse("2026-11-01T00:00:00Z"))
        .ascending(false)
        .limit(10)
        .extra("region", "eu"));
    AssetEvent latest = client.inletEvents(orders).last();

An inlet that is a reference is the asset it points at, so ``inletEvents`` takes that asset too. An ``Asset`` is an
inlet when its name and its URI as Airflow stores it are those of an inlet, so one with the name of an inlet and
another URI is not. ``inletEvents`` throws ``IllegalStateException`` for an asset that is not an inlet of the task, as
Python raises ``KeyError``.

``Client.assetStateStore(asset)`` is key-value state that Airflow keeps for an asset across Dag runs, as Python's
``asset_state_store`` is. The asset has to be an inlet or an outlet of the task. It is addressed by its name, whatever
its URI, as Python does, or, for an ``AssetRef.byUri`` that the task declares, by that URI. A value is JSON, and
``set`` refuses ``null``, which Airflow reads as no value:

.. code-block:: java

    AssetStateStore store = client.assetStateStore(orders);
    Object watermark = store.get("watermark");  // null when there is none
    store.set("watermark", "2026-11-22");

Airflow applies ``[workers] state_store_backend`` to these calls as it does for a Python task. An alias is not
accepted, and an alias inlet is not expanded into its assets, which Python does. The SDK does not warn about a value
over ``[state_store] max_value_storage_bytes``, as Python does. A call waits at most 150 seconds for Airflow, which is
longer than Airflow's own limits for the state store backend, so it only fires when Airflow never answers, and the call
then throws an ``ApiError``. No other call of the client has a bound of its own.

``Context.triggeringAssetEvents(asset)`` lists the events that caused the Dag run, as a Python task reads
``triggering_asset_events``. Airflow puts them in the run's start-up details, so an ``AssetAlias`` asks for nothing,
and an ``Asset`` asks only to normalize a URI the task does not already have. The list is empty for an asset the run
has no event for, as in Python, and a reference that points at no asset throws ``IllegalStateException``:

.. code-block:: java

    for (TriggeringAssetEvent event : context.triggeringAssetEvents(orders)) {
      Object rows = event.getExtra().get("rows");
    }

.. note::

   * Python sends the event of an asset that is not an outlet of the task, and Airflow drops it. The SDK logs an
     error when the task gets such an accessor, and drops what it records. ``add`` on the accessor of an asset does
     the same, where Python returns without a word.
   * ``addPartitions`` takes keys that are not empty, not only white space, and at most 250 characters. A key given
     twice is one event, and the events are sent in code point order of the keys. An alias has no partition, so
     ``addPartitions`` on its accessor throws ``IllegalStateException``.
   * A negative ``limit`` and an ``=`` in the key of an ``extra`` filter of ``inletEvents`` throw
     ``IllegalArgumentException``: Airflow's database refuses the first, and Airflow reads the second as the end of
     the key, so the filter would select other events than the ones written. Python sends the same filter as it is.
   * A partition key, a string in an ``extra``, a string of an ``inletEvents`` filter and a key or a string in a value
     of an asset state store that holds an unpaired surrogate throw ``IllegalArgumentException``: it has no UTF-8
     encoding, and Python fails to encode it.
   * ``setExtra`` on the accessor of an alias has no effect, as in Python: the alias has no event of its own.
   * The gate of a task loop reports its outlets and events each time it succeeds, as Python does, and not when it
     fails at the last iteration.
   * A task of a Dag that Airflow runs with no ``task_assets`` in the run context, which is an API server older than
     the worker, asks the supervisor to normalize the URIs of the assets its Dag declares.
   * An event of ``triggeringAssetEvents`` has no ``id``, and its asset has no group, because Airflow reports a run's
     events without them. It has the names of the aliases it arrived through.
   * An ``Asset`` matches an event by its name and its URI as Airflow stores it, so one with the name of an event's
     asset and another URI does not match. A URI that is not one of the task's own, or of the Dag's schedule, is
     normalized by the supervisor once, so that it matches the events as Python's ``Asset`` does.

Order-only dependencies
~~~~~~~~~~~~~~~~~~~~~~~

When a task only has to run after another, without receiving its value, draw the dependency with ``before``
and ``after``, the Java spelling of Python's ``>>`` and ``<<``. Both work the same in the two styles:

.. code-block:: java

    rows.before(audit());                // rows >> audit
    load.after(transform, validate);     // [transform, validate] >> load

Both take any number of tasks and return the task they were called on, so calls chain. ``Flow.of(a, b).before(c,
d)`` draws every edge between two sets in one call. ``Flow`` is ``org.apache.airflow.sdk.Deps.Flow``, and needs
no import inside the wiring class. An edge to a task of another Dag, or one that closes a
cycle, fails when the Dag is registered.

Task groups
~~~~~~~~~~~

A task group gathers tasks that the Airflow UI shows as one node, as Python's ``TaskGroup`` does. Every id
declared in a group is prefixed with the group's id.

With annotations, a ``static`` nested ``@Airflow.TaskGroup`` class holds the tasks of one group, and nesting
one group class in another nests the groups:

.. code-block:: java

    @Airflow.TaskGroup                          // group "Staging", from the class name
    static class Staging {
      @Airflow.Task
      public long stage(long rows) { ... }      // task "Staging.stage"

      @Airflow.TaskGroup(id = "checks")
      static class Checks {
        @Airflow.Task
        public void nulls(long staged) { ... }  // task "Staging.checks.nulls"
      }
    }

    @Airflow.Deps
    static class Wiring implements EtlPipelineDeps {
      void depends() {
        var staged = staging().stage(extract());
        staging().checks().nulls(staged);
      }
    }

With the interface, ``taskGroup`` declares a group on the Dag or on another group:

.. code-block:: java

    var staging = dag.taskGroup("staging");
    var stage = staging.task("stage", Stage.class);                        // "staging.stage"
    staging.taskGroup("checks").task("nulls", Nulls.class).after(stage);   // "staging.checks.nulls"
    extract.before(staging);

A group takes ``before`` and ``after`` too, which orders the whole group. A group id is made of ASCII letters,
digits, underscores and dashes, and no task or other group in the Dag can share it.

Setup and teardown
~~~~~~~~~~~~~~~~~~

A setup prepares what the tasks after it use, and a teardown cleans up. They are Python's ``@setup`` and
``@teardown``, and the tasks run like any other. A teardown runs once the tasks between it and its setups are
done, even when they fail, as long as its setup succeeded.

With annotations, ``@Airflow.Setup`` and ``@Airflow.Teardown`` stand where ``@Airflow.Task`` does, inside an
``@Airflow.TaskGroup`` class too:

.. code-block:: java

    @Airflow.Setup(id = "create_cluster")
    public String createCluster() { return Clusters.start(); }

    @Airflow.Task(id = "run_query")
    public void runQuery(String clusterId) { Clusters.query(clusterId); }

    @Airflow.Teardown(id = "delete_cluster", onFailureFailDagrun = true)
    public void deleteCluster(String clusterId) { Clusters.stop(clusterId); }

    @Airflow.Deps
    static class Wiring implements ClusterJobDeps {
      void depends() {
        var clusterId = createCluster();
        var queried = runQuery(clusterId);
        deleteCluster(clusterId).after(queried);
      }
    }

With the interface, ``setup`` and ``teardown`` sit beside ``task`` on a Dag and on a task group, and take the same
arguments:

.. code-block:: java

    var createCluster = dag.setup("create_cluster", CreateCluster.class);
    var runQuery = dag.task("run_query", RunQuery.class).after(createCluster);
    dag.teardown("delete_cluster", DeleteCluster.class)
        .config("on_failure_fail_dagrun", true)
        .after(createCluster, runQuery);

A teardown is paired with the setups upstream of it. An edge that already exists draws the pairing, whether it
carries the setup's result or only orders the two, so there is no call for it.

``@Airflow.Setup`` has the attributes of ``@Airflow.Task``. A teardown always gets the ``all_done_setup_success``
trigger rule, so ``@Airflow.Teardown`` has no ``triggerRule``, and ``config("trigger_rule", ...)`` on a teardown
throws ``IllegalArgumentException``. ``onFailureFailDagrun`` fails the Dag run when the teardown fails, and only
``@Airflow.Teardown`` has it. A task that is not a teardown has no such attribute, so setting it does not compile.
With the interface, ``config("on_failure_fail_dagrun", true)`` on a task that is not a teardown throws
``IllegalArgumentException``, and ``false`` is accepted and ignored, as in Python.

As in Python, every task right after a setup, a teardown aside, must keep the ``all_success`` trigger rule. A Dag
that breaks this fails when it is registered, and when it is serialized it becomes an import error. A group holds
setups and teardowns, and is never one. An edge out of a group leaves from its last tasks that are not teardowns, so
the group's teardown runs beside the tasks that follow the group. A group has none when each of its last tasks is a
teardown that follows only setups, as when each setup leads only to its teardown. The edge then leaves from the tasks
before the group; for a group inside another, it tries the last tasks of the group that holds it next, then the tasks
before that group, and so on up. If it still finds none, registration throws, whatever the edge leads to. Python
leaves from the last tasks of the whole Dag instead, which fails with a cycle error when the edge leads to one of
them and otherwise draws edges from unrelated tasks, so the tasks after the group do not wait for the group either
way. A loop body cannot hold a setup or a teardown, and registration throws on one. A setup or teardown can trigger a
Dag run, as in Python: give ``setup`` or ``teardown`` a ``TriggerDagRun``, or return one from an ``@Airflow.Setup``
or ``@Airflow.Teardown`` method. A condition or a switch cannot be a setup or a teardown. Mapped setup and teardown
tasks are not supported. The SDK checks these rules; the Dag processor does not.

Conditional branching
~~~~~~~~~~~~~~~~~~~~~

A condition is a task that returns a boolean, and names the task each outcome runs. The side not taken is
skipped.

With annotations, mark the method with ``@Airflow.If``, and name the sides in the wiring class:

.. code-block:: java

    @Airflow.If
    public boolean hasRows(long transformed) {
      return transformed > 0;
    }

    @Airflow.Deps
    static class Wiring implements EtlPipelineDeps {
      void depends() {
        var transformed = transform(extract(), lit(0.9));
        hasRows(transformed).Then(load(transformed)).Else(reportEmpty());
      }
    }

With the interface, implement ``ConditionTask`` and register it with ``dag.If``:

.. code-block:: java

    public class HasRows implements ConditionTask {
      @Override
      public boolean decide(Context context, Client client) {
        return ((Number) client.getXCom("transform")).longValue() > 0;
      }
    }

    dag.If(HasRows.class).after(transform).Then(load).Else(reportEmpty);

``Else`` is optional.

Only the task on the side not taken is skipped, and it stays skipped if it is cleared later. A task that runs
after both sides needs a trigger rule that accepts a skipped upstream, such as ``none_failed_min_one_success``.

Multi-way branching
~~~~~~~~~~~~~~~~~~~

A switch is a task that chooses one of several tasks to run, and skips every other one. It returns the class
of the task to run.

With annotations, mark the method with ``@Airflow.Switch``, return a class the annotation processor generated
for a task of the Dag, and list the cases in the wiring class:

.. code-block:: java

    @Airflow.Switch
    public Class<? extends Task> pickReport(long transformed) {
      return transformed > 100 ? EtlPipelineBuilder.ReportLong.class : EtlPipelineBuilder.ReportShort.class;
    }

    @Airflow.Deps
    static class Wiring implements EtlPipelineDeps {
      void depends() {
        pickReport(transform(extract(), lit(0.9))).Case(reportLong()).Case(reportShort());
      }
    }

With the interface, implement ``SwitchTask`` and register it with ``dag.Switch``:

.. code-block:: java

    public class PickReport implements SwitchTask {
      @Override
      public Class<? extends Task> choose(Context context, Client client) {
        return ((Number) client.getXCom("transform")).longValue() > 100 ? ReportLong.class : ReportShort.class;
      }
    }

    dag.Switch(PickReport.class).after(transform).Case(reportLong).Case(reportShort);

Exactly one case runs. A switch that returns a class that is not one of its cases fails, and two cases cannot
run the same class. A switch names its case by a ``Task`` class, so a task that triggers a Dag, a sensor and a task
that runs an operator are refused as a case: put one downstream of an ordinary task and let the switch choose that
task. A task that runs after several cases needs a trigger rule that accepts a skipped upstream,
such as ``none_failed_min_one_success``.

Edge labels
~~~~~~~~~~~

``Label`` puts a label on an edge, which the Airflow UI shows on the graph, as Python's ``Label`` does.
``Label.of(text).on(...)`` goes in ``before`` or ``after`` in place of the task or group at the other end of the edge,
and works the same in the two styles:

.. code-block:: java

    loaded.before(Label.of("when empty").on(reportEmpty));               // load >> Label("when empty") >> report_empty
    cleaned.after(Label.of("always").on(loaded));                        // load >> Label("always") >> cleanup
    loaded.before(Label.of("forks").on(reportEmpty, reportSuspicious));  // one label on two edges

A label goes only on the edges between the receiver of ``before`` or ``after`` and the tasks passed to ``on``, so each
edge of a fan-out can carry its own label. Declaring an edge that already exists only adds the label, which is how the
sides of a condition get theirs. A new label replaces the old one:

.. code-block:: java

    var hasRows = dag.If(HasRows.class).after(transform).Then(load).Else(reportEmpty);
    hasRows.before(Label.of("rows found").on(load), Label.of("no rows").on(reportEmpty));

``Label`` is ``org.apache.airflow.sdk.Label``. Unlike ``Flow``, the wiring class does not inherit it, so it needs an
import. Pass the value ``on`` returns only to ``before`` and ``after``: calling ``before`` or ``after`` on it fails. On
an edge to or from a task group, the UI shows the label on the group's node.

Task loops
~~~~~~~~~~

A task loop runs a task group again and again, up to ``maxIterations`` times, until its gate says stop. In the
annotation style, ``@Airflow.Loop`` is ``@Airflow.TaskGroup`` with a bound, and ``@Airflow.Until`` marks its gate. A
task method in the loop declares a ``Loop<T>`` parameter, where ``T`` is what the loop's terminal task returns, to read
its iteration and the previous iteration's result:

.. code-block:: java

    @Airflow.Loop(id = "refine", maxIterations = 10)
    static class Refine {
      @Airflow.Task(id = "improve")
      public double improve(Loop<Metrics> loop) {
        double estimate = loop.previous == null ? 1.0 : loop.previous.estimate;
        return (estimate + 2.0 / estimate) / 2.0;
      }

      @Airflow.Task(id = "evaluate")
      public Metrics evaluate(double estimate) { ... }

      @Airflow.Until(id = "accurate_enough")
      public LoopDecision accurateEnough(Metrics result) {
        return new LoopDecision(result.error < 1e-6, String.format("error %.2g", result.error));
      }
    }

    @Airflow.Task(id = "report")
    public void report(XComSequence<Metrics> history) { ... }

    @Airflow.Deps
    static class Wiring implements RefineEstimateDeps {
      void depends() {
        var metrics = refine().evaluate(refine().improve());
        refine().accurateEnough(metrics); // the gate, and the terminal result it decides on
        report(metrics);                  // every iteration's Metrics
        refine().before(cleanup());       // after the whole loop
      }
    }

The body of a loop ends in exactly one task, its terminal task, and the gate runs after it. A gate returns a
``LoopDecision``, or a ``boolean`` for a decision with no reason. A decision to continue at the last iteration fails
the gate without a retry, and an exception from the gate fails it like any other task. A loop with no
``@Airflow.Until`` method runs ``maxIterations`` times, with a gate called ``__loop_gate``.

A body task's handle reads as one iteration's result inside the loop, and as every iteration's result, an
``XComSequence``, in a task outside it, which runs once the loop has stopped. The Dag fails to register when a task
outside the loop declares one iteration's type, or when a ``Loop<T>`` does not take what the terminal task returns.
An edge that only orders cannot leave a body task; order the whole loop instead. Loops do not nest.

In the interface style, ``dag.loop(id, maxIterations)`` returns a ``LoopRef``, a task group that also declares its gate
with ``until``, from a class that implements ``UntilTask``:

.. code-block:: java

    LoopRef refine = dag.loop("refine", 10);
    TaskRef<Void> improve = refine.task("improve", Improve.class);
    improve.before(refine.task("evaluate", Evaluate.class));
    refine.until("accurate_enough", AccurateEnough.class);
    refine.before(dag.task("report", Report.class));

    public static class AccurateEnough implements UntilTask {
      @Override
      public LoopDecision check(Context context, Client client) {
        Metrics result = context.loop().getResult(Metrics.class);
        return new LoopDecision(result.error < 1e-6, String.format("error %.2g", result.error));
      }
    }

``context.loop()`` gives a body task or the gate its iteration, ``getPrevious(Metrics.class)`` the previous
iteration's result, and a gate's ``getResult(Metrics.class)`` this iteration's. A task outside the loop reads every
iteration with ``client.getXComSequence(Metrics.class, "refine.evaluate")``. An ``XComSequence`` fetches one value
per ``get(offset)`` call, the values from ``start`` up to ``stop`` with ``slice(start, stop)``, and every value in one
call with ``toList()``. A for-each reads it in pages of 100. No offset or bound is negative, and a bound past the end
is clamped. See :ref:`loops-and-mapped-tasks` for when to use a loop.

When the loop is in a Python Dag and its body holds a ``@task.stub`` task, the loop and its gate stay in Python and a
``@Airflow.TaskHandler`` method runs the body task. It declares the same ``Loop<T>`` parameter, and an ``XComSequence``
parameter for a loop task that a task outside the loop reads.

The gate is a task like any other, except that registration refuses a gate that sets ``trigger_rule``,
``depends_on_past``, ``start_date`` or ``end_date``: each would change when the gate runs, and it has to run after
every iteration.

Mapping a task
~~~~~~~~~~~~~~

A mapped task runs once for each element of a list, as Python's ``expand()`` does. Mark the method ``@Airflow.Mapped``
beside ``@Airflow.Task``, and wrap the argument that varies in ``expand(...)``. Every other argument is the same for
every instance, as Python's ``partial()`` makes it:

.. code-block:: java

    @Airflow.Task(id = "list_files")
    public List<String> listFiles() { ... }

    @Airflow.Mapped
    @Airflow.Task(id = "measure_file")
    public long measureFile(String bucket, String path) { ... }

    @Airflow.Task(id = "summarize")
    public void summarize(XComSequence<Long> sizes) { ... }

    @Airflow.Deps
    static class Wiring implements EtlDeps {
      void depends() {
        var sizes = measureFile(lit("raw"), expand(listFiles()));
        summarize(sizes);
      }
    }

``expand`` takes a task that returns a ``List``, a mapped task, or an inline list. ``expandEntries`` does the same
for a ``Map<String, V>``, and an instance receives a ``Map.Entry``. The handle of a mapped task passed plainly to an
``XComSequence`` parameter reads the results of every instance; ``expand(handle)`` instead maps over them. A parameter
that takes one element can be a record, which an instance receives built from its object. A key the object leaves
out, ``null`` for a primitive field, a fraction read into an integer, and a string read into a number fail the
instance, as a missing argument fails in Python. Only a type that Jackson builds through its constructor can tell that
a key is missing, such as a record or a class with a ``@JsonCreator`` constructor. A ``TaskInput`` or a class of public
fields defaults a key the object leaves out. ``XComSequence`` parameters and handles are valid only in the task call
that received them.

With several ``expand`` arguments the instances are their cross product, and the argument of the last parameter that is
expanded varies fastest, as the last keyword of Python's ``expand()`` does. Java writes the expand input in the order
the method declares its parameters, and Airflow takes the element of each source in that order.

``map`` applies a function to each element in the runtime, as Python's ``XComArg.map()`` does, and chained calls are
one ``map``. ``zip`` takes sources together by index, so an instance receives a ``List<Object>``. It is as short as the
shortest source unless ``fillValue(value)`` pads it, with ``null`` allowed. ``concat`` puts sources one after the
other. The result of ``map`` is not zipped or concatenated, so ``map`` goes last, and ``zip`` takes only ``expand`` or
``concat`` results. A fill value is a scalar, ``null`` or a list of scalars, because Airflow's check of a zip cannot
read a map in it.

.. code-block:: java

    measureFile(lit("raw"), expand(listFiles()).map(String::strip));
    pairUp(expand(names()).zip(expand(sizes())).fillValue(null));
    tally(expand(todayRows()).concat(expand(lateRows())));

A mapped task can be in a loop body. Inside the loop, ``expand`` reads one iteration's result, and a reduce reads
that iteration's instances. From outside the loop, a reduce reads every instance of every iteration, ordered by
iteration and then by map index. ``expand`` over a body task from outside its loop fails when the Dag is read. When a
loop ends in a mapped task, ``Loop.previous`` is an ``XComSequence`` of its instances, so declare
``Loop<XComSequence<E>>``.

Airflow reads the sources and picks each instance's element, so the SDK sends it the Dag for every instance. A task
instance that throws ``AirflowSkipException`` is skipped, and ``client.setRenderedMapIndex(label)`` labels it.

.. note::

   A task that returns ``null`` pushes a null XCom, which is an element of the mapped task's results, unlike in Python,
   where an instance that returns ``None`` pushes nothing. A mapped task cannot be a setup, a teardown, a condition,
   a switch, a gate, a sensor, or a task that triggers a Dag or runs an operator, and ``triggerRule = "always"`` is
   refused on a task that expands over an output, as Airflow does. A task or group cannot be named ``expand`` or
   ``expandEntries``. The Dag read checks the rest of the wiring.


Triggering another Dag
~~~~~~~~~~~~~~~~~~~~~~

``TriggerDagRun`` makes a task that starts a run of another Dag, as Python's ``TriggerDagRunOperator`` does.

With annotations, a ``@Airflow.Task`` method returns one. The method runs when the Dag is built, not when the
task runs, so it takes no arguments:

.. code-block:: java

    @Airflow.Task
    public TriggerDagRun triggerDownstream() {
      return new TriggerDagRun("downstream_etl").config("conf", Map.of("source", "java_etl"));
    }

With the interface, pass one to ``dag.task`` in place of a task class:

.. code-block:: java

    dag.task("trigger_downstream", new TriggerDagRun("downstream_etl").config("wait_for_completion", true));

``config`` takes the parameters of ``TriggerDagRunOperator``, spelled as in Python, such as ``conf``,
``wait_for_completion``, ``deferrable``, ``poke_interval``, ``allowed_states`` and ``failed_states``. Values are
sent as written, so Jinja templates are not rendered.

The task runs no Java code of yours, takes no inputs and cannot be a case of a switch. With ``deferrable``, it
waits in the triggerer, which needs the standard provider installed.

.. _java-sdk/sensors:

Waiting for a condition
~~~~~~~~~~~~~~~~~~~~~~~

A sensor is a task that pokes until what it waits for is there, as Python's sensors do. With annotations, a method
marked ``@Airflow.Task.Sensor`` is the poke. It returns ``boolean``, or a ``PokeResult<T>`` to be done with a value of
type ``T`` that the tasks after it read. The settings are Python's, as attributes of the annotation:

.. code-block:: java

    @Airflow.Task.Sensor(
        id = "wait_for_report_file",
        mode = SensorMode.RESCHEDULE,
        pokeInterval = "PT5M",
        timeout = "PT6H",
        retries = 1)
    public PokeResult<String> waitForReportFile(Client client) {
      var path = (String) client.getVariable("report_path");
      return path != null && Files.exists(Path.of(path)) ? PokeResult.done(path) : PokeResult.notDone();
    }

    @Airflow.Task
    public void load(String path) { ... }

    @Airflow.Deps
    static class Wiring implements EtlDeps {
      void depends() {
        load(waitForReportFile());
      }
    }

The method takes the same parameters as a task method: ``Client`` and ``Context`` are injected, and every other
parameter is an input that the Dag wires. The SDK makes one object of the declaring class for each run, and every poke
of the run is on it. The inputs are read, and the object is made, before the first poke, and kept for the rest. A
failure to do either fails the task and follows its retries, whatever ``silentFail`` and ``neverFail`` say. A poke that
needs a fresh value reads it through the ``Client``.

An attribute that the annotation leaves out is unset and takes Python's default:

.. list-table::
   :header-rows: 1
   :widths: 20 18 22 40

   * - Attribute
     - Default
     - ``SensorSettings`` method
     - Meaning
   * - ``pokeInterval``
     - 60 seconds
     - ``pokeInterval``
     - The time between pokes, as an ISO-8601 duration.
   * - ``timeout``
     - ``[sensors] default_timeout``
     - ``timeout``
     - How long the sensor waits before it fails. Airflow's default is 7 days.
   * - ``mode``
     - ``SensorMode.POKE``
     - ``mode``
     - ``POKE`` keeps the worker slot between pokes. ``RESCHEDULE`` ends the run after a poke that is not done and
       frees the slot, and Airflow starts the task again, as a new process, when the next poke is due.
   * - ``exponentialBackoff``
     - false
     - ``exponentialBackoff``
     - Makes the interval grow with each poke, with a jitter.
   * - ``maxWait``
     - none
     - ``maxWait``
     - Caps the interval of a backoff. Zero or an empty string is no cap.
   * - ``softFail``
     - false
     - ``softFail``
     - Skips the task when the sensor times out.
   * - ``neverFail``
     - false
     - ``neverFail``
     - Skips the task when a poke throws. It is exclusive with ``softFail``.
   * - ``silentFail``
     - false
     - ``silentFail``
     - Logs the exception of a poke and counts the poke as not done.

``@Airflow.TaskHandler.Sensor(dag = ..., task = ...)`` takes the same settings for a stub task of a Python Dag, which
declares a plain ``@task.stub``.

The interface style takes a class that extends ``BaseSensor<R>``. ``poke`` is the poke, ``settings()`` says how the
sensor waits, and ``execute`` is the loop, which a subclass cannot override. ``dag.task``, ``group.task`` and
``bundle.register(dagId, taskId, SensorClass.class)`` take the class as they take a task class:

.. code-block:: java

    public class WaitForReportFile extends BaseSensor<String> {
      @Override
      public PokeResult<String> poke(Context context, Client client) { ... }

      @Override
      public SensorSettings settings() {
        return SensorSettings.defaults().mode(SensorMode.RESCHEDULE).pokeInterval(Duration.ofMinutes(5));
      }
    }

    dag.task("wait_for_report_file", WaitForReportFile.class)
        .config("timeout", Duration.ofHours(6));

``config`` takes the sensor keys on a sensor, spelled as in Python: ``mode`` (a ``SensorMode``), ``poke_interval``,
``timeout`` and ``max_wait`` (a ``Duration`` of zero to 86399999999999 seconds), and ``exponential_backoff``,
``soft_fail``, ``never_fail`` and ``silent_fail`` (a ``Boolean``). They override what ``settings()`` says. Any other
task takes them as unknown keys. A ``BaseSensor`` is an ``Operator``, so ``preExecute``, ``postExecute`` and ``onKill``
run around the whole loop as they do for any operator.

A sensor that times out fails without a retry, whatever its retries are. Any other exception from a poke fails the
task and follows its retries. The annotation processor refuses a duration that is not ISO-8601, is negative or is
longer than 86399999999999 seconds, ``softFail`` and ``neverFail`` both true, and a method that does not return
``boolean`` or a ``PokeResult`` of a concrete type. For a class, ``SensorSettings`` and ``config`` refuse a negative
duration and one longer than that, and a sensor whose settings set ``softFail`` and ``neverFail`` both true fails when
the Dag is read.

.. note::

    In ``POKE`` mode ``timeout`` counts from the start of the run. In ``RESCHEDULE`` mode it counts from the first
    reschedule of the try, which Airflow records when the try's first run ends, so it does not count that run, and a
    retry starts the count again, in both modes. That is how Airflow 3.5.0 and later keep reschedules: Airflow 3.4.x
    kept them across a retry. A poke always runs at least once, even in a run that starts after the deadline, and the
    sensor fails only if that poke is not done.

.. note::

    A sensor in ``RESCHEDULE`` mode starts a JVM for each poke, so a short interval fits ``POKE`` mode, and nothing
    stays in memory between pokes. The task context does not show how often the sensor rescheduled.

.. note::

    The SDK has no timer for ``execution_timeout``, so a sensor in ``POKE`` mode that runs past it is stopped by the
    supervisor, ``killed_task_cleanup_time`` after the timeout, and the sensor fails or retries whatever ``softFail``
    and ``neverFail`` say. The sensor's own ``timeout`` is measured by the loop and is exact.

.. note::

    ``silentFail`` and ``neverFail`` apply to the ``Exception`` that a poke throws, except for an
    ``AirflowSkipException``, which always skips the task. An ``Error`` is a bug and fails the task. A stop request, by
    ``SIGTERM`` or ``execution_timeout``, is never swallowed or skipped. A sensor class that overrides ``onKill`` is
    told about the stop, and the wait between two pokes then ends at once; a sensor that does not is ended by the JVM.
    A sensor that is done with ``null``, as ``PokeResult.done(null)`` or a ``boolean`` method, pushes nothing, as
    Python's ``PokeReturnValue`` with no value does, where an ordinary task pushes ``null`` for a ``null`` result. Any
    other value is pushed, ``0``, ``false`` and an empty list included. With ``exponentialBackoff`` the first interval
    is about half of ``pokeInterval`` plus a jitter, no shorter than a second, and the formula and the jitter are
    Python's, so Python and Java sensors space their pokes the same way.

.. note::

    A sensor written in Kotlin that can be done with ``null`` declares a nullable type argument, as
    ``BaseSensor<String?>``: ``postExecute`` then gets ``null``, where a ``BaseSensor<String>`` fails with a
    ``NullPointerException`` before it runs. A Java sensor has no such limit.

.. note::

    A sensor cannot be mapped, a setup, a teardown, a condition or a switch, and a task written in Java cannot defer,
    so a long wait uses ``RESCHEDULE`` mode.

.. _java-sdk/callbacks:

Callbacks and deadline alerts
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A Dag declared in Java takes callbacks on the Dag and on its tasks, as a Python Dag does (see
:ref:`language-sdks/callbacks` for where each kind of callback runs), and deadline alerts on the Dag that call a Python
callback. The ``deadline-alerts`` capability is not marked as supported, because an alert whose callback is a function
of this SDK is refused. A callback is a ``Callback``, a
function of your bundle, or a ``PythonCallback`` that ``Python.callbackRef`` builds from the import path of a Python
function or class, such as a notifier. Airflow runs the Python callbacks in Python, whichever language the Dag is in.

With annotations, a method of the class that declares the Dag or the task is a callback. It takes a
``CallbackContext`` and a ``Client``, and cannot be private:

.. code-block:: java

    @Airflow.Dag(id = "java_etl", queue = "java")
    public class JavaEtl {
      @Airflow.Task
      public void load(Client client) { ... }

      // No task: a callback of the Dag run, which must be in the class that declares the Dag.
      @Airflow.OnFailureCallback
      public void page(CallbackContext context, Client client) { ... }

      @Airflow.OnRetryCallback(task = "load")
      public void retried(CallbackContext context, Client client) { ... }
    }

``@Airflow.OnSuccessCallback`` and ``@Airflow.OnFailureCallback`` with no ``task`` are callbacks of the Dag run. With a
``task``, they and ``@Airflow.OnExecuteCallback``, ``@Airflow.OnRetryCallback`` and ``@Airflow.OnSkippedCallback`` are
callbacks of that task, which the same class declares. Methods with one annotation run in the order they are declared.

With the interface, each call adds to the earlier ones. ``DagDef`` has ``onSuccessCallback`` and ``onFailureCallback``,
and every handle of a task (``TaskRef``, ``TaskDef``, ``ConditionRef`` and ``SwitchRef``) has ``onExecuteCallback``,
``onSuccessCallback``, ``onFailureCallback``, ``onRetryCallback`` and ``onSkippedCallback``. Each takes functions or
Python callbacks, in any mix:

.. code-block:: java

    var dag = new DagDef("java_etl").config("queue", "java");
    dag.onFailureCallback(Reports::page, Python.callbackRef("my_plugin.alerts.notify", Map.of("channel", "#ops")));
    dag.task("load", Load.class).onRetryCallback((context, client) -> client.getVariable("on_retry"));

A function gets the ``CallbackContext`` of what happened. Its ``source`` says which kind of callback it is, and only
the fields of that kind are set:

.. list-table::
   :header-rows: 1
   :widths: 25 12 13 12 12 12 14

   * - Callback
     - ``source``
     - ``ti``
     - ``dagRun``
     - ``error``
     - ``reason``
     - ``deadline``
   * - A task's own run
     - ``TASK``
     - set
     - ``null``
     - the failure of a failed or retried task
     - ``null``
     - ``null``
   * - A task that Airflow ended
     - ``TASK``
     - set
     - ``null``
     - why Airflow ended it
     - ``null``
     - ``null``
   * - A Dag run that ended
     - ``DAG``
     - ``null``
     - set
     - ``null``
     - why the run ended
     - ``null``
   * - A missed deadline
     - ``DEADLINE``
     - ``null``
     - set
     - ``null``
     - ``null``
     - set

The Dag run of a task callback is ``ti.dagRun``. Airflow sends none for a task it ended in the triggerer, so it is
``null`` there, and so is ``ti.startDate``. A callback of the Dag run has the reason Airflow gives, such as
``success``, ``task_failure`` or ``all_tasks_deadlocked``.

A callback of a task's own run gets the task's own ``Client``. The ``Client`` of the other kinds belongs to no task
instance: it reads Variables, Connections and XComs, taking the Dag run of the request as the default, and every other
method throws an ``IllegalStateException`` that says so. ``getPreviousSuccessfulDagRun`` and ``updateDagRunNote``
need a task instance, and so do the accessors of a task's assets.

A function can read a connection with a ``Hook``, and call the methods of an ``ObjectStoragePath`` that take a
``Client`` and no ``Context`` (``exists``, ``stat``, ``list``, ``mkdir`` and ``delete``), because both go through the
``Client``.
The methods that move bytes (``openInputStream``, ``openOutputStream``, ``readBytes``, ``writeBytes``, ``copyTo`` and
``moveTo``) also take a ``Context``, which a callback does not get.

The functions of a Dag and of a task that Airflow ended run in the Dag processor, which starts the JVM with the
request. The Dag processor needs the coordinator's ``[sdk]`` configuration for it, as :ref:`for any task
<java-sdk/coordinator-config>`. A function that throws is logged, and the ones after it still run; the JVM then exits
with a failure, which the Dag processor logs. A callback of a task's own run never changes how the task ended. Its
functions run in the JVM of the task after the JVM sent the state, so a failed task stays ``running`` until they
finish, and they share ``[core] task_success_overtime``: the supervisor stops the JVM when it passes. An
``on_execute_callback`` runs after the task's ``preExecute`` and before its ``execute``, on every start of the task,
including the one after a deferral. It is logged as the ``onExecute`` step only when the task has a function for it.

A deadline alert names a reference, an interval and a callback. The references are in ``Deadlines``:
``dagRunLogicalDate()``, ``dagRunQueuedAt()``, ``fixedDatetime(at)`` and ``averageRuntime(...)``. A class that a plugin
registers in ``deadline_references`` is named with ``Python.deadlineReferenceRef``:

.. code-block:: java

    dag.deadline(
        new DeadlineAlert(
            "sla",
            Deadlines.dagRunQueuedAt(),
            Duration.ofHours(1),
            Python.callbackRef("my_plugin.alerts.escalate", Map.of("team", "ops"))));

The callback of an alert is a ``PythonCallback`` or, with ``Python.asyncCallbackRef``, one that runs in the triggerer.
Only a ``PythonCallback`` can name an ``executor``, and only there. The interval cannot be negative, which Python
allows and Airflow's Dag processor refuses for a Dag declared in another language. ``Deadlines.fixedDatetime`` takes a
time from the year 1 to 9999. An alert that holds a function of this SDK, a ``Callback``, is refused when the Dag is
declared, because a worker runs it through a coordinator and that needs a callback queue, which a Dag declared in Java
has no setting for. Java checks every one of these on the call, so a mistake shows where the Dag is declared.

.. note::

    A Dag callback list that is empty asks for no callback, so Java writes no ``has_on_*_callback`` flag for it. Python
    writes the flag as true for an empty list of a Dag, which makes Airflow start a callback run that finds nothing to
    run. Airflow runs the Python callbacks of a list apart from its functions, so the order across the two kinds is not
    kept. A callback method of a task that is declared with ``TriggerDagRun`` is allowed, unlike an ``@Airflow.OnKill``
    method. ``Deadlines.averageRuntime`` takes a ``maxRuns`` and a ``minRuns`` of 1 or more, and accepts a ``minRuns``
    above ``maxRuns``, as Python does.

.. note::

    A task of a Dag declared in Java sends ``TaskStarted`` to the supervisor before anything else, so a listener plugin
    sees it as it sees a Python task, with the task's type (``JavaOperator``, ``TriggerDagRunOperator``,
    ``LoopGateOperator`` or the operator's Python class), owner, assets, and the owners, tags and timetable of its Dag.
    The supervisor answers it for every task, whether or not a listener is registered, so each task costs one more
    round trip. A task handler of a Python Dag sends none: the supervisor fires no listener hook for it.

A complete example
~~~~~~~~~~~~~~~~~~

``java-sdk/example/src/java/org/apache/airflow/example/nativedag/`` declares the same Dag in both styles, with a
task group, a condition with labeled edges, a switch and a triggered Dag run.

.. _java-sdk/stub-tasks:

Implementing stub tasks of a Python Dag
---------------------------------------

Here a Python Dag declares the tasks and their dependencies, and Java implements some of them. Use it when the
Dag needs something a Java Dag cannot express (see :ref:`java-sdk/limitations`), or to mix Python and Java
tasks in one Dag.

The Python Dag
~~~~~~~~~~~~~~

.. code-block:: python

    from airflow.sdk import dag, task


    @dag
    def sales_pipeline():
        @task.stub(queue="java")
        def extract(): ...

        @task.stub(queue="java")
        def transform(extracted): ...

        @task
        def load(transformed):
            print(f"Loaded: {transformed}")

        load(transform(extract()))


    sales_pipeline()

``@task.stub`` declares a task that is implemented elsewhere, and ``queue`` sends it to the Java coordinator.

The Java side
~~~~~~~~~~~~~

With annotations, ``@Airflow.TaskHandler`` marks a method as the body of a stub task, naming the ``dag_id`` and
``task_id`` it implements. ``task`` defaults to the method name:

.. code-block:: java

    public class SalesPipeline {

      @Airflow.TaskHandler(dag = "sales_pipeline", task = "extract")
      public long extract() {
        return 3;
      }

      @Airflow.TaskHandler(dag = "sales_pipeline", task = "transform")
      public long transform(long extracted) {
        return extracted * 2;
      }
    }

    Server.create(args).serve(new Bundle().register(SalesPipeline.class));

With the interface, implement ``Task`` and register the class against the Dag and task ids:

.. code-block:: java

    public class Extract implements Task {
      @Override
      public void execute(Context context, Client client) {
        client.setXCom(3L);
      }
    }

    Server.create(args).serve(new Bundle().register("sales_pipeline", "extract", Extract.class));

The task id must match the stub's, including any task group prefix. ``register`` can be called any number of
times, so one bundle can implement the tasks of several Python Dags and declare Dags of its own.

Passing arguments
~~~~~~~~~~~~~~~~~

The arguments the Python Dag passes to a stub task reach the Java handler, either by position or by name.

**By position.** A ``@Airflow.TaskHandler`` method receives the arguments in order. ``Client`` and ``Context``
parameters, which the SDK injects, do not count:

.. code-block:: python

    @task.stub(queue="java")
    def score(rows, threshold): ...


    score(load_rows(), 0.75)

.. code-block:: java

    @Airflow.TaskHandler(dag = "etl", task = "score")
    public long score(Client client, long rows, double threshold) {
      // rows      <- the value load_rows returned
      // threshold <- 0.75
    }

**By name.** A class implementing ``TaskInput`` receives each argument in the public field of the same name,
ignoring case and underscores, so ``region_code`` reaches ``regionCode``. The class needs a public
no-argument constructor, and only its public non-final fields bind. ``@ArgName`` maps a field to an argument
whose name cannot match on its own, and is matched as written, with no folding:

.. code-block:: python

    score(region_code="emea", threshold=load_threshold())

.. code-block:: java

    public static class ScoreInput implements TaskInput {
      @ArgName("region_code")
      public String region;

      public double threshold;
    }

    @Airflow.TaskHandler(dag = "etl", task = "score")
    public long score(Client client, ScoreInput input) { ... }

With the interface, implement ``InputTask<I>`` instead of ``Task`` to receive a ``TaskInput``:

.. code-block:: java

    public class ScoreTask implements InputTask<ScoreInput> {
      @Override
      public void execute(Context context, Client client, ScoreInput input) { ... }
    }

The two forms handle a mismatch differently:

.. list-table::
   :header-rows: 1
   :widths: 30 35 35

   * - Case
     - By position (method parameters)
     - By name (``TaskInput`` fields)
   * - More arguments than the handler declares
     - The task fails.
     - A warning is logged, and the extra arguments are ignored.
   * - Fewer arguments than the handler declares
     - The task fails.
     - A warning is logged, and the field keeps its Java default.
   * - An argument resolves to ``null``
     - A boxed parameter (``Long``, ``Double``) receives ``null``; a primitive one fails the task with
       ``MissingXComException``.
     - Same as by position.
   * - Available in
     - ``@Airflow.TaskHandler`` methods.
     - ``@Airflow.TaskHandler`` methods and ``InputTask``.

An argument the Python call leaves at its default does not count towards the arguments by position, so the
method may leave it out. A method declares flat parameters or one ``TaskInput``, not both, and two fields whose
names match the same argument fail the build.

.. note::

  A dependency drawn with ``>>`` in the Python Dag orders the tasks and passes nothing. To read a value the call
  did not pass, use ``client.getXCom``.

A stub that Python maps, with ``expand()`` or ``partial().expand()``, runs this handler once for each instance with
that instance's arguments already resolved, whatever ``map()``, ``zip()`` or ``expand_kwargs()`` built. An argument
that reads every instance of a mapped task, or every iteration of a loop task, arrives in an ``XComSequence``
parameter. An item of a dict arrives in a ``Map.Entry`` parameter, and a zipped element in a ``List<Object>``.

.. _java-sdk/operators:

Writing operators
-----------------

An operator is a class with the shape of Python's ``BaseOperator``: one object for each task run, the arguments of
the Python operator it stands for as fields, and four methods. ``execute`` is required. ``preExecute``,
``postExecute`` and ``onKill`` do nothing unless the class overrides them.

.. code-block:: java

    @ProviderOperator(module = "airflow.providers.example", name = "RunJobOperator")
    public class RunJob implements Operator<String> {
      @Airflow.Param(required = true, templated = true)
      public String jobName;

      @Airflow.Param
      public Duration pollInterval = Duration.ofSeconds(30);

      @Override
      public String execute(Context context, Client client) throws Exception {
        return jobName;
      }
    }

``@ProviderOperator`` names the Python class the operator stands for, and the annotation processor generates a
binding named after it. Its ``builder()`` has one method for each ``@Airflow.Param`` field, and its ``build()``
returns the ``OperatorTask`` to add to a Dag:

.. code-block:: java

    var run = dag.task("run", RunJobOperator.builder().jobName("report for {{ ds }}").build());
    dag.task("announce", AnnounceOperator.builder().text(run).build());

An ``@Airflow.Task`` method that returns an ``OperatorTask`` does the same in the annotation style. It runs when
the Dag is built, takes no parameter, and throws no checked exception, so it cannot take the result of another
task: use ``dag.task`` for that. ``@Airflow.Setup`` and ``@Airflow.Teardown`` methods can return one too, and keep
their role.

A run takes these steps, and logs each as ``Operator step``:

#. ``resolve``: create the object with its public no-argument constructor.
#. ``construct``: set the ``@Airflow.Param`` fields from the arguments of the Dag. A field the Dag leaves out keeps
   its initializer, as a Python argument keeps its default, and a ``required`` field it leaves out fails the task
   without a retry, as does an unknown argument, a literal that does not decode into its field, and a run context
   with no ``provider_operator``: a retry would read the same Dag.
#. ``render``: have Airflow render the templated fields that the Dag set to a value, and set the rendered values.
#. ``assets``: for a task with an inlet or an outlet, look up the asset of each inlet reference and have Airflow check
   that none of the task's assets is inactive. A reference that points at no asset fails the task and retries as any
   task does; an inactive asset fails it without a retry, as Python does.
#. ``preExecute``: the method. The runner takes a step for a hook only when the class overrides it.
#. ``onExecute``: run the functions of the task's ``on_execute_callback``. It is logged only for a task that has one. A
   function that throws is logged and fails nothing, and the task's ``execution_timeout`` does not apply to it.
#. ``execute``, ``postExecute``: the methods. ``postExecute`` gets the result of ``execute``, which Python's
   ``post_execute`` does not.
#. ``push``: push the result as ``return_value``. A ``null`` result is pushed, as for a task method.
   ``Operator<Void>`` has no result and pushes nothing, and neither does a task with ``doXcomPush`` set to
   ``false``.

An exception from any step ends the run: no later step runs and nothing is pushed. ``onKill`` runs beside the
steps, on a stop. A failed run retries as any task does.

The ``@Airflow.Param`` field is public, not static and not final. The Python name of the argument is ``name``, or
the field's name in snake_case. Only a ``templated`` argument can take another task's result, which the builder
accepts as a ``TaskRef`` of a type the field takes. A ``Duration`` field is written as a number of seconds, and an
``Instant`` or an ``OffsetDateTime`` field as an RFC 3339 string in UTC, so that a Python operator gets a
``timedelta`` or a ``datetime``. Any other argument is JSON, and is checked and copied when the builder method is
called, so changing a list later does not change the Dag.

.. note::

    Every ``java.time`` value and ``java.util.Date`` is refused unless it is a whole argument of a field declared
    as ``Duration``, ``Instant`` or ``OffsetDateTime``, nested or as a map key: JSON has no form for one. That is
    stricter than Python, which accepts a ``datetime`` argument as a whole. An ``Instant`` or a ``Duration``
    outside what Python holds (years 1 to 9999, 999999999 days) is refused, and so are NaN and the infinities, a
    byte array or ``ByteBuffer``, a map key that is not a string, and nesting more than 1000 levels deep. A set is
    written as a list in the order Python's ``sorted(items, key=repr)`` gives, so ``[10, 2, 9]`` stays in that
    order.

.. note::

    Airflow renders the templated fields in Python, with the built-in Jinja context of the run: no
    ``user_defined_macros``, no ``template_ext`` files, and the output is a string. A value with no string in it,
    such as a number, comes back as it was. ``{{ params.name }}`` reads the run's conf only, not the defaults of
    the Dag's params. An argument bound to another task's result is passed as it is, and is not rendered. The
    rendered fields show in the Rendered Template tab.

.. note::

    The runtime reads the arguments from the run context's ``provider_operator``, so the operator needs an Airflow
    that sends it, with Execution API 2027-02-28 or later. On an older one the task fails without a retry. The Java
    SDK has no timer for ``execution_timeout``: see :ref:`Stopping when Airflow asks <java-sdk/cancellation>`.

.. note::

    The runner finds which optional methods a class overrides by reflection. A Kotlin class that delegates
    ``Operator`` with ``by`` counts as overriding all three, because the compiler writes each method into the
    class.

.. note::

    A method that has the name of an optional method and another signature, such as ``onKill(Context)`` where the
    operator takes ``onKill(Context, Client)``, overrides nothing. The runner logs a warning for it, once for each
    run, and does not call it.

.. _java-sdk/python-operators:

Using a Python operator
-----------------------

A Dag declared in Java can run any operator of a Python provider on a Python worker, without writing it in Java.
``OperatorTask.useOperator`` takes the Python class path and the arguments by their Python names, and
``dag.task`` adds the result as a task:

.. code-block:: java

    var shell = dag.task("shell", OperatorTask.useOperator(
        "airflow.providers.standard.operators.bash.BashOperator",
        Map.of("bash_command", "echo {{ ds }}")));
    dag.task("report", OperatorTask.useOperator(
        "airflow.providers.standard.operators.bash.BashOperator",
        Map.of("bash_command", shell)));

A Python worker builds the operator from the class path and the arguments, and runs it as any Python operator.
Nothing in Java checks the class path or the names, so a wrong one fails the task when it starts, without a retry.
The worker needs the provider installed.

A value is anything JSON holds. A ``Duration``, an ``Instant`` or an ``OffsetDateTime`` that is the whole argument
reaches the operator as a ``timedelta`` or a ``datetime``, and an ``Instant`` or an ``OffsetDateTime`` is written in
UTC. An ``ObjectStoragePath`` is refused at any depth, because the worker would give the operator the dict that the
path is written as, and not a path: pass its text with ``toString()``. A binding of an operator that this SDK
implements takes one, which it reads back into a path. A ``TaskRef`` that is the whole argument is
that task's result, and makes the task an upstream of this one. Only a template field of the operator takes a result,
which Java does not know, so the task fails at start for any other argument. The task lists no template fields of its
own, so the UI shows none. The entries are written in the order of the argument names, and the map is copied when
``useOperator`` is called.

The operator runs on a Python worker, so the task does not take the Dag's queue. Set the queue of such a worker on
the task with ``config("queue", ...)``; without one, Airflow uses ``[operators] default_queue``. A task whose queue
routes it to the Java coordinator ends as failed without a retry, with the text ``Operator <class path> is implemented
in Python, so a Python worker has to run it; do not route its queue to a Java coordinator``.

A Python sensor needs ``OperatorTask.useSensor``, which takes the same arguments. Airflow holds a task that
reschedules until its next poke only when the Dag says the task is a sensor, and the class path does not say it. The
Dag then writes ``_is_sensor`` for the task, as Python's own Dag does for a Python-run binding, and nothing else of a
sensor:

.. code-block:: java

    dag.task("wait", OperatorTask.useSensor(
        "airflow.providers.standard.sensors.filesystem.FileSensor",
        Map.of("filepath", "/data/ready", "mode", "reschedule", "poke_interval", Duration.ofMinutes(5))));

The sensor's settings are arguments of the operator, such as ``mode`` and ``poke_interval``, so the worker reads
them from the arguments above. Without ``useSensor`` a sensor in ``reschedule`` mode runs again at once instead of at
its next poke. A binding of a sensor passes ``true`` as the last argument of ``OperatorBuilder.python``.

The worker builds the operator from its arguments alone and applies the ``execution_timeout`` of the task. Airflow
itself applies the other settings that read from the serialized task, such as ``retries``, ``retry_delay``,
``trigger_rule``, ``pool`` and ``queue``. A setting that the worker would read from the operator it built, or from
nowhere, is refused where it is set, so it cannot be ignored without a word: the ``config`` keys ``do_xcom_push``,
``map_index_template``, ``email_on_failure`` and ``email_on_retry``, and ``inlets``, ``outlets`` and the
callbacks. A task that Python implements cannot be mapped.

.. note::

    A kwarg that is named like a setting of the operator, such as ``do_xcom_push``, reaches the operator's constructor
    and takes effect on the worker, which the checks above do not see.

.. note::

    A template of the operator renders on the worker, which builds the operator in a Dag of its own. A template that
    reads an attribute of ``task`` or ``dag`` sees the defaults the Python operator has, and not the settings that the
    Java Dag gave the task.

.. note::

    A whole-number ``double`` is written as ``1.0``, which Python reads as a float. A ``BigDecimal``, a ``BigInteger``
    outside -2\ :sup:`63` up to 2\ :sup:`64`-1, a byte array and a string with a lone surrogate are refused when
    ``useOperator`` is called.

.. _java-sdk/hooks:

Hooks
-----

A hook turns an Airflow connection into the client of an external system. ``Hook<C>`` reads the connection of its
``connId`` once through the task's ``Client``, keeps a successful read, and leaves ``getConn`` to the subclass:

.. code-block:: java

    public class JdbcHook extends Hook<java.sql.Connection> {
      public JdbcHook(Client client, String connId) {
        super(client, connId, Set.of("jdbc"));
      }

      @Override
      public java.sql.Connection getConn() throws SQLException {
        Connection connection = getConnection();
        return DriverManager.getConnection(connection.host, connection.login, connection.password);
      }
    }

A read that fails is not kept, so the next call reads again, and the failure is the ``ApiError`` of the client.
Python's ``BaseHook.get_connection`` looks the connection up on each call, so a hook that must see a changed
connection is built again.
Airflow masks the connection's password and its ``extra`` as a whole in the task log, and not a value that a hook
derives from ``extra``.

Writing tasks
-------------

A task is an ordinary Java method or class. It works the same in both ways of using the SDK.

A ``@Airflow.Task`` or ``@Airflow.TaskHandler`` method can declare a ``Client`` and a ``Context`` parameter in any
position, and the SDK passes them in. A ``Task`` class receives both in ``execute``. ``Context`` describes the
running task, such as ``context.ti.taskId``, ``context.ti.tryNumber`` and ``context.dagRun.logicalDate``. For a mapped
task, ``context.ti.mapIndex`` is the instance's index and ``context.ti.getExpandedTiCount()`` how many instances the
task has; for any other task the count is ``null``.

The Dag run is stored once, under the task instance: ``context.ti.dagRun`` and ``context.dagRun`` are the same object,
unless another context is built with the same ``ti``. ``context.ti.dagId`` and ``context.ti.runId`` are deprecated for
that reason. They stay until the next major release removes them, so read ``context.dagRun.dagId`` and
``context.dagRun.runId``. A context that a unit test builds with ``new Context(dagRun, ti)`` sets ``ti.dagRun`` to the
``dagRun`` it was given and leaves the ids of ``ti`` as passed. A ``TaskInstance`` that more than one context holds,
which includes one that ``context.copy(...)`` shares, holds the Dag run of the context built last: copying a
``TaskInstance`` is not possible because the context takes it as a constructor parameter. The runtime builds one
context for each task and never shares one. ``TaskInstance`` keeps its 1.0.0 constructor, ``copy`` and ``equals``,
which ignore ``dagRun``, so a copy has none until a context holds it.

Besides the ids, the task instance has ``tryNumber``, ``maxTries`` (as Airflow sends it, and Airflow raises it when a
task is cleared) and ``startDate`` (in UTC; the first start of a task that resumed after a deferral). The Dag run has
``startDate``, ``partitionDate`` (both in UTC and ``null`` when the run has no such value), ``clearNumber`` (how many
times the run was cleared, 0 for a run never cleared), and the strings ``partitionKey``, ``triggeringUserName`` and
``note``, ``null`` when the run has none. ``note`` is the note as the task started: it does not show a note set since,
by anyone, so a retry sees the note as it was when the retry started, and an empty note stays empty. These are read
with ``getMaxTries()``, ``getStartDate()``, ``getClearNumber()`` and so on, because they are not constructor
parameters: that keeps the 1.0.0 constructors, ``copy`` and ``equals`` of ``TaskInstance`` and ``DagRun``. A
``TaskInstance`` or ``DagRun`` that a unit test builds with a constructor has the defaults: ``0`` for ``maxTries`` and
``clearNumber``, and ``null`` for the rest. A task whose startup details lack ``start_date`` does not run: the JVM
reports an error, because Airflow always sends it. ``Context.from`` throws ``IllegalStateException`` for such startup
details, so a ``StartupDetails`` that a test builds by hand needs ``startDate``.

A value a method returns, or a ``Task`` class passes to ``client.setXCom``, becomes the task's ``return_value``
XCom, and is what a downstream task receives. A ``void`` method pushes nothing. Any other method's result is
pushed, so returning ``null`` stores a null XCom. A task whose ``doXcomPush`` is ``false`` pushes nothing, whatever
it returns; ``@Airflow.Task(doXcomPush = false)`` and ``config("do_xcom_push", false)`` set it. A
``@Airflow.TaskHandler`` method of a Python Dag always pushes, because Airflow does not send the setting to the JVM.
An uncaught exception fails the task, and retries it if the task has retries. Throwing ``AirflowSkipException``
instead skips the task, as in Python: it is not retried and pushes no XCom. Only the exception itself skips: one that
wraps it as the cause of another exception fails the task, as Python's ``except AirflowSkipException`` does not match
it either. A loop's ``@Airflow.Until`` method that throws it ends the gate skipped.

A task that Airflow resumes with a ``next_method`` fails before it runs; only a deferrable ``TriggerDagRun`` resumes.
Only a ``TriggerDagRun`` task defers, so any other task that starts with a ``next_method`` was deferred under code that
has since changed, such as a bundle that was redeployed while the task waited. The failure retries when the task has
retries left, and the retry runs the task from the start.

.. note::

    ``doXcomPush`` is honoured by the runner, so a class that the annotation processor generated before this
    version pushes for itself and ignores it, as the classes of 1.0.0 do. Rebuild the bundle with the processor
    of this SDK version for the setting to take effect.

.. note::

    Python fails a task whose ``do_xcom_push`` is ``false`` with ``XComForMappingNotPushed`` when a mapped task
    expands over its result. The Java SDK pushes nothing and raises nothing, so the mapped task fails when
    Airflow finds no value to expand over.

The ``Client``
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Method
     - Description
   * - ``getVariable(key)``
     - The Variable's value, or ``null`` when it does not exist.
   * - ``setVariable(key, value, description?)``
     - Stores a Variable, replacing any existing value. Values are strings, so serialize structured data, for
       example to JSON.
   * - ``deleteVariable(key)``
     - Removes a Variable.
   * - ``getConnection(connId)``
     - A ``Connection`` with ``id``, ``type``, ``host``, ``schema``, ``login``, ``password``, ``port`` and
       ``extra``. Throws when the connection does not exist.
   * - ``getXCom(taskId)``
     - The ``return_value`` XCom of a task in the same Dag run, or ``null`` when it does not exist. For a mapped
       task, it is the values of all its instances in a ``List`` ordered by map index. Overloads read another
       key, Dag, run, or one instance of a mapped task; a map index that selects no task instance reads
       ``null``. See the API reference. For the Java types values arrive as, see :ref:`java-sdk/types`.
   * - ``setXCom(value)`` / ``setXCom(key, value)``
     - Publishes an XCom value. The value must be JSON-serializable; ``null`` stores a null XCom.
       See :ref:`java-sdk/types`.
   * - ``getTaskStateStore()``
     - This task instance's key/value store, with ``get``, ``set``, ``delete`` and ``clear``. See
       :ref:`java-sdk/task-state-store`.
   * - ``getPreviousSuccessfulDagRun()``
     - The previous successful run of this task's Dag, or ``null`` when there is none. See
       :ref:`java-sdk/previous-dag-run`.
   * - ``updateDagRunNote(note)``
     - Sets the note of the task's Dag run, as Python's ``update_dagrun_note`` does. An empty note removes it. See
       :ref:`java-sdk/dag-run-note`.
   * - ``setRenderedMapIndex(label)``
     - Labels the running task instance in the UI, as ``map_index_template`` does for a Python task. Nothing renders a
       Jinja template for a Java task, so ``mapIndexTemplate`` and ``config("map_index_template", ...)`` are
       deprecated: the SDK drops the value and logs a warning.

.. note::

   A value from a secrets backend, such as an ``AIRFLOW_VAR_*`` environment variable, still wins over the stored
   value when the Variable is read back. ``setVariable`` without a description clears the existing description.

The Dag run conf
~~~~~~~~~~~~~~~~

``context.dagRun.conf`` is the conf the Dag run was triggered with. It is a ``Map``, and its values have the Java
types listed in :ref:`the XCom type mapping <java-sdk/types>`. ``context.dagRun.getConf(type)`` reads the conf into
an instance of a class with typed fields instead:

.. code-block:: java

    public static class EtlConf {
      public String targetTable;
      public int limit = 100;
      public LocalDate since;
    }

    public class Load implements Task {
      @Override
      public void execute(Context context, Client client) {
        EtlConf etl = context.dagRun.getConf(EtlConf.class);
      }
    }

For a run triggered with the conf ``{"target_table": "sales", "since": "2024-01-31"}``, ``etl.targetTable`` is
``"sales"``, ``etl.since`` is ``LocalDate.of(2024, 1, 31)``, and ``etl.limit`` stays ``100``. Keys match field
names when case and underscores are ignored, and keys that match no field are ignored. ``getConf`` does not add
the defaults of the Dag's params, and the conf of a scheduled run is empty. For the classes that ``getConf``
accepts and the cases where it throws, see ``DagRun.getConf`` in the `Java SDK API reference
<https://airflow.apache.org/docs/java-sdk/stable/>`__.

.. _java-sdk/previous-dag-run:

Reading the previous successful Dag run
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``client.getPreviousSuccessfulDagRun()`` returns the most recent earlier run of the same Dag that succeeded, as
Python's ``prev_start_date_success``, ``prev_end_date_success``, ``prev_data_interval_start_success`` and
``prev_data_interval_end_success`` give it:

.. code-block:: java

    PreviousSuccessfulDagRun previous = client.getPreviousSuccessfulDagRun();
    if (previous == null || previous.dataIntervalEnd == null) {
      // No earlier run, or one without a data interval: load everything.
      loadAll();
    } else {
      loadSince(previous.dataIntervalEnd);
    }

The result has the ``OffsetDateTime`` fields ``dataIntervalStart``, ``dataIntervalEnd``, ``startDate`` and ``endDate``
in UTC, each ``null`` when Airflow has no value for it. Airflow picks the run of the same Dag with the latest logical
date before this run's whose state is success, of any run type, so a manual run with a logical date counts and a run in
any other state is skipped.

The result is ``null`` for a first run, for a Dag run without a logical date, and when no earlier run succeeded. In
Python, ``prev_start_date_success`` and ``prev_end_date_success`` are ``None`` then, and the two
``prev_data_interval_*_success`` keys are absent when the run has no logical date. Each call asks Airflow again. A
failed call, or a reply with a value that is not a date-time, throws ``ApiError``, and is never a ``null`` that would
say there is no previous run.

.. _java-sdk/dag-run-note:

Setting the Dag run note
~~~~~~~~~~~~~~~~~~~~~~~~

``client.updateDagRunNote(note)`` sets the note of the task's Dag run, as Python's ``update_dagrun_note`` does. The
note shows in the Airflow UI with no author. A note replaces the one the run has, and an empty note removes it, so pass
``""`` and not ``null``:

.. code-block:: java

    client.updateDagRunNote("loaded 3 rows");

A note has at most 1000 characters, counted in Unicode code points as Python counts them, so one emoji counts once. The
call throws ``IllegalArgumentException`` and sends nothing for a longer note, with the text ``Dag run note has 1001
characters; Airflow takes a note of at most 1000``, and for a note with a lone surrogate, which has no UTF-8 encoding
and which the MessagePack writer would otherwise replace with ``?``. A NUL is sent unchanged. A refusal by Airflow, or
a transport failure such as a Dag run cleared while the task runs, throws ``ApiError``.

``context.dagRun.note`` is the note as the task started. It does not show a note set since, including one the task set,
so a retry sees the note as it was when the retry started.

.. _java-sdk/cancellation:

Stopping when Airflow asks
~~~~~~~~~~~~~~~~~~~~~~~~~~

Airflow asks a running task to stop when, for example, a user marks its task instance as failed. The
supervisor, the Airflow process that started the task's JVM, then sends the JVM ``SIGTERM``. If the JVM
is still running after a grace period, the supervisor sends ``SIGKILL``. When a user marks the task
instance failed or success, or clears it, the grace period is
:ref:`core.killed_task_cleanup_time <config:core__killed_task_cleanup_time>` seconds.

By default the JVM handles the signal as it does without the SDK: shutdown hooks run and the JVM exits.
A process the task started gets the same signals, because the supervisor signals the JVM's whole process
group. So a task does not need to stop a process that exits on ``SIGTERM`` and stays in that group.

To stop anything else, such as a job in an external system, implement ``StoppableTask``. This interface
adds ``onKill``, the Java counterpart of an operator's ``on_kill``:

.. code-block:: java

    public class ReportTask implements StoppableTask {
      private final ReportService service = new ReportService();
      private volatile String jobId;

      @Override
      public void execute(Context context, Client client) throws Exception {
        jobId = service.submit();
        if (context.isCancelled()) {
          service.cancel(jobId);
          throw new IllegalStateException("Airflow asked the task to stop");
        }
        service.waitFor(jobId); // Throws if the job fails or is cancelled.
      }

      @Override
      public void onKill(Context context) throws Exception {
        if (jobId != null) {
          service.cancel(jobId);
        }
      }
    }

With annotations, mark the method that stops the task with ``@Airflow.OnKill`` and name the task. The
method can take a ``Context``, and the annotation processor generates a ``StoppableTask`` that calls it on
the same object as the task method:

.. code-block:: java

    private final ReportService service = new ReportService();
    private volatile String jobId;

    @Airflow.Task(id = "build_report", retries = 2)
    public void buildReport(Context context) throws Exception {
      jobId = service.submit();
      if (context.isCancelled()) {
        service.cancel(jobId);
        throw new IllegalStateException("Airflow asked the task to stop");
      }
      service.waitFor(jobId); // Throws if the job fails or is cancelled.
    }

    @Airflow.OnKill(task = "build_report")
    public void stopReport() throws Exception {
      if (jobId != null) {
        service.cancel(jobId);
      }
    }

After starting such a task, the SDK catches the first ``SIGTERM`` or ``SIGINT``, and the JVM keeps running.
``Context.isCancelled()`` then returns true and the SDK calls ``onKill``. A task that checks for a stop request in a
loop can leave ``onKill``, or its ``@Airflow.OnKill`` method, empty. In that loop, it can call
``Context.awaitCancellation(timeout)`` instead of ``Thread.sleep``. In a task that is not a ``StoppableTask``,
``isCancelled`` and ``awaitCancellation`` throw. ``StoppableTask`` in the
`Java SDK API reference <https://airflow.apache.org/docs/java-sdk/stable/>`__ explains when the SDK calls ``onKill``
and what ``onKill`` must handle.

An ``Operator`` that overrides ``onKill`` is stopped in the same way. Its stop signal is caught from before the
construct step until the run ends, so a stop during ``render``, ``preExecute``, ``postExecute`` or the push calls
``onKill`` too, and it can run before ``execute`` stored what it needs. The runner waits for ``onKill`` to return
before it reports. A stop after the run has ended does not call it.

Two things differ from ``on_kill`` in Python. ``on_kill`` runs on the task's own thread. ``onKill`` runs on a
separate thread while the task keeps running. And Python calls ``on_kill`` as soon as ``execution_timeout``
passes, while the Java SDK has no timer for ``execution_timeout``. ``onKill`` runs when the supervisor sends
``SIGTERM``, which is ``killed_task_cleanup_time`` seconds after the timeout.

If the SDK can catch neither ``SIGTERM`` nor ``SIGINT``, for example because the JVM runs with ``-Xrs``, the SDK
fails a ``StoppableTask``, and an operator that overrides ``onKill``, before the arguments are set. Airflow does
not retry the task. If the SDK let the task start anyway, the task could begin work that ``onKill`` would never get
the chance to stop. To run one, remove ``-Xrs`` from the JVM options. A runtime image built with ``jlink`` also
needs the ``jdk.unsupported`` module.

.. _java-sdk/task-state-store:

Task state store
----------------

The task state store is a key/value store scoped to the task instance. A value written by one attempt is still
readable by the next, within the same Dag run, which makes it a good place for an external job id or a
checkpoint. See :doc:`/core-concepts/task-state-store` for the full concept.

.. code-block:: java

    @Airflow.Task
    public void submit(Client client) throws Exception {
      var store = client.getTaskStateStore();
      var jobId = (String) store.get("job_id");
      if (jobId == null) {
        jobId = submitJob();
        store.set("job_id", jobId, Duration.ofHours(6));
      }
      waitForJob(jobId);
      store.delete("job_id");
    }

* ``get`` returns ``null`` when the key is not set, and ``set`` stores any JSON-serializable value.
* ``set`` takes an optional retention: a positive ``Duration``, or ``TaskStateStore.NEVER_EXPIRE``. Without
  one, ``[state_store] default_retention_days`` applies, where ``0`` means never expire.
* ``delete`` removes one key, and ``clear`` removes every key of the task instance.
* ``[workers] state_store_backend`` is not used from Java tasks, so values are always stored in the metadata
  database (the asset state store does use it, see :ref:`java-sdk/asset-events`). A key a Python task's custom
  backend offloaded reads back as that backend's reference marker. A value the backend kept in the database reads
  back as-is.

.. _java-sdk/resumable-jobs:

Resumable jobs
--------------

A task that starts a job in an external system and waits for it loses the job when its worker dies, and the retry
starts a second one. ``ResumableJobs.execute`` runs the job so that a retry finds it again. It is the Java form of
Python's ``ResumableJobMixin``, and a task that runs it shows the same durable execution banner on its logs page.
See :ref:`concepts-resumable-tasks` for the concept.

The job implements ``ResumableJob<I, R>``, where ``I`` is the type of the job's ID and ``R`` the type of its result.
It has no ``Context`` or ``Client`` argument, so a job that needs them holds the ones it was built with:

.. code-block:: java

    public class SparkTask {
      static class SparkJob implements ResumableJob<String, String> {
        private final Context context;
        private final Client client;

        SparkJob(Context context, Client client) {
          this.context = context;
          this.client = client;
        }

        public String submitJob() throws Exception { return startApp(client); }
        public String getJobStatus(String id) throws Exception { return appState(id); }
        public boolean isJobActive(String status) { return status.equals("SUBMITTED") || status.equals("RUNNING"); }
        public boolean isJobSucceeded(String status) { return status.equals("FINISHED"); }
        public void pollUntilComplete(String id) throws Exception { waitForApp(context, id); }
        public String getJobResult(String id) throws Exception { return appOutput(id); }
      }

      @Airflow.Task
      public String runSpark(Context context, Client client) throws Exception {
        return ResumableJobs.execute(
            context,
            client,
            new SparkJob(context, client),
            String.class,
            ResumableOptions.builder().externalIdKey("spark_app_id").build());
      }
    }

On the first try ``execute`` submits the job, stores its ID in the task state store, waits for the job and returns its
``getJobResult``, which a task method returns as its XCom. On a retry it reads the stored ID and asks for the status of
the job, and the status decides:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - The stored job is
     - The retry
   * - Active (``isJobActive``)
     - Waits for it with ``pollUntilComplete``, then returns its ``getJobResult``.
   * - Succeeded (``isJobSucceeded``)
     - Returns its ``getJobResult`` without waiting.
   * - Neither
     - Asks ``resumeFailedJob`` to resume it, and submits a new job when that returns ``null``, which the default does.

A job overrides ``resumeFailedJob(id, status)`` to return the ID to wait for, which is the stored ID when the engine
resumed the job under it, or ``null`` to submit a new job. The options, which ``ResumableOptions.builder()`` sets, are:

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Option
     - Effect
   * - ``externalIdKey(key)``
     - The task state key of the ID. The default is ``remote_job_id``.
   * - ``durable(false)``
     - Stores no ID, so every try submits a new job.
   * - ``resumeOnRetry(false)``
     - Submits a new job for a failed one, without asking ``resumeFailedJob``.
   * - ``resumeStatusChecks(n)``
     - How many times the status is read after ``resumeFailedJob`` threw, to see whether the resume went through. The
       default is 3.
   * - ``resumeStatusCheckInterval(d)``
     - The time between those reads. The default is 10 seconds.

.. note::

    The ID is any value that is stored as an XCom value is, and not ``null``. A retry decodes it into the class that
    ``execute`` is given, so a ``String`` or a bean comes back as the same type; for an ID of a primitive type pass its
    box, such as ``Integer.class``. A job that returns ``null`` from ``submitJob``, or an ID that encodes to
    ``null``, makes the try fail with an ``IllegalStateException`` after the job started. Nothing is stored, so a retry
    submits another job. A ``resumeFailedJob`` that returns an ID that encodes to ``null`` fails the try in the same
    way, with its own message. With ``durable(false)`` the helper checks no ID.

.. note::

    A worker that dies after the external system accepted the job and before the ID was stored leaves a job that
    no retry finds, and the retry submits a second one. Python's mixin has the same gap, since no atomic submit and
    store exists across an external system. A job that resumes under a new ID has the same gap: when the worker
    dies after the engine started the new job and before the new ID is stored, the retry finds the old, failed ID
    and asks again. An engine that resumes under a new ID must handle a lost reply itself, and a resume under
    the same ID is the safe form.

.. note::

    The ID and the durable execution record are stored without a retention, so they expire after
    ``[state_store] default_retention_days``, 30 days by default. A retry delay or a job that outlasts it submits
    the job again. Clearing a task discards both, unless it is cleared with ``keep_task_state``, and
    ``[state_store] clear_on_success`` discards them when the task succeeds.

.. note::

    ``getJobResult`` may be called without ``pollUntilComplete`` in the same process, because a retry that finds the
    job succeeded calls it alone. ``execute`` never cancels the external job when the task is stopped. A task that can
    see stop requests, which is a ``StoppableTask`` or an operator with an ``onKill``, and was told to stop before
    ``execute`` began, starts no job, and ``execute`` throws a ``CancellationException``. Any other task, such as an
    ``@Airflow.Task`` method or a handler, cannot see a stop request, so ``execute`` never takes it for stopped.
    ``pollUntilComplete`` has no ``Context`` argument, so a job that wants it to stop waiting when Airflow asks the
    task to stop reads ``Context.isCancelled`` or ``Context.awaitCancellation`` from the context it holds, which only
    a task that can see a stop request can do. The wait between the status reads of ``resumeStatusChecks`` is not cut
    short by a stop, as Python's is not.

.. note::

    The record has one entry for each try of one task instance, so two jobs in one task need two keys, and the
    second job's entry replaces the first's for the same try. A task that is not durable has no record. The record
    names the previous job when a try replaces or resumes one under another ID, including an ID of ``0`` or an
    empty string, which Python's mixin leaves out. A failed write of the record is logged and does not fail
    the task, and a record that cannot be read is not rewritten.

.. _java-sdk/object-storage:

Object storage
--------------

``ObjectStoragePath`` is the Java form of Python's ``ObjectStoragePath``: the location of an object in a store, such
as ``s3://aws_default@bucket/key``. It is a value. Building one reads nothing and needs no connection, so a Dag can
build it when it is parsed:

.. code-block:: java

    ObjectStoragePath base = ObjectStoragePath.of("s3://aws_default@airflow-tutorial-data/");
    ObjectStoragePath report = base.resolve("reports", "2026-12-24.json");
    // report.toString() is s3://aws_default@airflow-tutorial-data/reports/2026-12-24.json
    ObjectStoragePath other = ObjectStoragePath.of("s3://bucket/key", "reports_default", null);

The URL is ``scheme://[conn_id@]container/key``. The text before the last ``@`` of the authority is the Airflow
connection that gives access, and a path without one names no connection. An absolute path such as ``/tmp/x``, or
``file:///tmp/x``, is a file on the machine that runs the task. The ``connId`` argument of ``of`` replaces the
connection of the URL, an empty one is a connection of its own, as in Python, which writes it as ``""``, and ``null``
keeps it. ``storageOptions`` sets the options of the
storage service, which must be JSON: a number must fit a ``long``, a ``float`` stays a ``float``, and a ``BigDecimal``
is refused. The keys ``conn_id`` and ``protocol`` are refused too, because Python's ``ObjectStoragePath`` takes them
as arguments of its own and cannot read a path that has them in its options. ``protocol``, ``connId``, ``container``,
``key``, ``storageOptions`` and ``name`` read the parts, ``connId`` as an ``Optional``, and ``parent`` and ``resolve``
return new paths. Two paths are equal when their protocol, connection and text are, as in Python, so the storage
options do not take part, and the options a path gives back cannot be changed.

``ObjectStoragePath.of`` throws ``IllegalArgumentException`` for a URL it cannot read: an empty or relative one, one
without a container, one with a ``?`` or a ``#`` in a store URL, one with a tab, a carriage return, a line feed or a
lone surrogate, a ``file`` or ``local`` URL with no path or one that names a host. ``resolve`` refuses a part with the
same characters, and ``connId`` a connection ID with them. The text of a path reads back as the same path, so a path
whose text would read back as another one is refused when it is built. The one thing the text does not carry is the
connection of a path with no scheme and an empty connection ID, which only the JSON form of the path has.

.. note::

   A path reads as Python's does. The scheme is lower-cased and the container is not, ``%`` is not decoded, and empty
   segments and ``.`` and ``..`` stay in the key as written, except in a path with no scheme (see the next note). The
   slashes at the start of a key stay in the text of the path, so ``s3://bucket//x`` is not ``s3://bucket/x``, and
   ``key`` leaves them out, as Python's ``key`` does. The slashes at the end of a key are dropped for ``s3://``,
   ``s3a://``, ``memory://``, ``file://`` and ``local://`` and kept for the other schemes, as in the Python that
   Airflow installs: ``s3://bucket/dir/`` is ``s3://bucket/dir``, and ``gs://bucket/dir/`` is not changed. A path with
   a connection is written from the path of its file system, as Python writes it, so ``gs://conn@bucket/dir/`` is
   ``gs://conn@bucket/dir`` although ``key`` still ends with the slash, and a path in memory is
   ``memory://conn@/bucket/key``. For ``http://`` Python writes ``http://conn@http://host/path``, which it cannot read
   back, and the SDK writes ``http://conn@host/path``. ``resolve`` keeps ``..`` too, because an object key is not a
   file tree. On a file path ``..`` still reaches the parent directory, and the task author owns that.

   A part that starts with a slash adds an empty segment, as in Python, except on ``abfss://`` and ``memory://``,
   where it replaces the path, as in Python: ``abfss://b/dir`` resolved with ``/x`` is ``abfss://b/x``, and
   ``memory://b/dir`` is ``memory://x``, where the first segment is the bucket. A part that would leave a path in
   memory with no bucket, such as ``/``, is refused unless a later part gives one: ``memory://b`` resolved with ``/``
   and ``x`` is ``memory://x``. On ``http://`` and ``https://`` a part is appended to the key as it is, so every slash
   is kept, as in Python: ``http://h/a//`` resolved with ``b`` is ``http://h/a//b``. ``name`` and ``parent`` follow
   Python, including the name of a key that ends in a slash on ``http://`` and ``https://``, which is empty, and the
   name of the root of a bucket in ``memory://``, which is the bucket. The one difference is that the parent of a root
   is the root: Python's parent of the root of a bucket in ``memory://`` is ``memory://``, which has no bucket and is
   no path of this SDK.

.. note::

   A file path is read more strictly than Python reads it. Python normalises a path with no scheme, so
   ``Path("/tmp/x") / "/x"`` is ``/x``. ``resolve`` on a file path only appends, so a part that starts with a slash
   does not replace the path. A path with no scheme drops its empty and ``.`` segments, keeps ``..`` and keeps two
   slashes at its start, as pathlib does, while a ``file://`` or ``local://`` URL keeps every segment as written, as
   Python does, except that the slashes after the first at its start are dropped: ``file:////x`` is ``file:///x``. A
   ``?`` or a ``#`` in a file path is part of its name, as in Python, where the URL of a store refuses both.

.. note::

   Some inputs that Python's ``ObjectStoragePath`` accepts are refused, because it reads them with the current
   directory or drops part of them: a relative path, ``file://host/path``, ``file://`` with no path, which Python
   takes for the current directory and this SDK would take for ``/``, a ``?`` or a ``#`` in a store URL, a tab, a
   carriage return or a line feed, which Python removes without a word, and a URL with no container such as ``s3://``.
   The connection that ``of`` is given beats the one in the URL, as Python's ``conn_id`` argument does not. A scheme
   that no backend serves, such as ``foo://x``, builds, and a read or a write of it fails with
   ``NoStorageBackendException``, where Python refuses the scheme when it builds the path.

A path reads and writes the object it names. A method that moves bytes takes the ``Context`` of the task, which stops
a transfer when Airflow asks the task to stop, and every method takes the ``Client``, which a backend reads
connections through:

.. code-block:: java

    @Airflow.Task(id = "archive")
    public void archive(Context context, Client client) throws IOException {
      ObjectStoragePath report = ObjectStoragePath.of("file:///tmp/reports").resolve("daily.json");
      report.parent().mkdir(client, true);
      report.writeBytes(context, client, "{\"rows\": 3}".getBytes(StandardCharsets.UTF_8));
      if (!report.exists(client)) { // a missing object is false, not an error
        throw new IllegalStateException(report + " was not written");
      }
      try (Stream<ObjectStoragePath> children = report.parent().list(client)) {
        children.forEach(child -> System.out.println("found " + child));
      }
      report.copyTo(context, client, report.parent().resolve("daily.bak"));
    }

``exists``, ``stat``, ``list``, ``openInputStream``, ``openOutputStream``, ``readBytes``, ``writeBytes``, ``mkdir``
and ``delete`` work on one path. Each throws ``IOException``. ``list`` returns the direct children as paths on the
same connection, never the directory itself, and its ``Stream`` is closed by the caller. A child whose name cannot be
part of a path, which is a tab, a carriage return, a line feed or a lone surrogate, and on a store a ``?`` or a ``#``,
fails the stream with an ``IllegalArgumentException`` that names the child, after the children before it.
``openOutputStream`` and ``writeBytes`` commit the object when the stream is closed, so a write that fails, or that a
stopped task interrupts, leaves the object as it was, except for a target that is not a regular file (see the note
below). The streams are not buffered: wrap one in a ``BufferedOutputStream`` or a ``BufferedInputStream`` for many
small writes or reads. A stream that failed keeps throwing the error of the write, and closing it discards the write
and throws an ``IOException`` that says the write failed earlier, with that error as its cause, so a body that caught
the error cannot let the task succeed with nothing committed. A ``try`` with resources reports it beside the error of
the write. A body that gives up on the stream after it caught the error of a write closes it and ignores the exception
of that close. A wrapper that swallows the exceptions of its own ``close``, such as ``PrintWriter``, can still let the
task succeed with nothing committed, so check its ``checkError``. A second ``close`` does nothing. A missing object is
a ``NoSuchFileException``, and ``mkdir`` of one that exists, without ``existOk``, a ``FileAlreadyExistsException``,
for a file too, as Python's ``FileExistsError``. ``delete`` removes a symbolic link whose target is gone, as Python's
``unlink`` does. A file path below a file, such as ``/tmp/file/x``, is answered by the disk with a "Not a directory"
error, as Python raises ``NotADirectoryError``, and the error is not a ``NoSuchFileException``; ``exists`` is false
for it, and for any other failure of the disk to look the path up, such as a path that the task may not look up, one
that loops through symbolic links, a name that is too long or an I/O error, as Python's ``exists`` is, so an I/O error
reads as false. ``stat`` and the reads say why.

``copyTo`` and ``moveTo`` take the path of the copy, not a directory to copy into. When both paths have the same
backend and the same connection, which ``file://`` and ``local://`` do, the backend copies or moves the object itself.
Otherwise the bytes are streamed through the task in chunks of at most 1 MiB, and a move deletes the source only after
the destination is committed, so a failure keeps it. A copy that fails or is stopped commits nothing, except onto a
target that is not a regular file. A directory is not copied or moved: the ``file`` backend refuses it, and a store
gives its own error.

A copy or a move of an object onto itself fails and changes nothing. In Python a copy of a path onto itself raises
``SameFileError``, while a move on the disk does nothing for the same path or a hard link and replaces a symbolic link
with the moved file. Python also raises ``SameFileError`` for a move between two ``file://`` URLs with different
connections, and between a bare path and a ``file://`` URL; between two bare paths with different connections a move
succeeds and deletes the file, and a copy succeeds. This SDK refuses every one of these, so that no move can lose the
file. The two paths are one object when they are the same path under one connection, when
they are two names of one file, such as a link, and, for a backend that gives every connection the same objects, as
the ``file`` backend does, when they are the same path under any two connections. A backend that gives each connection
its own storage has two objects there, and the bytes are streamed from one to the other. Storage options are not
compared, as in Python: two paths that differ only in their options are one object.

A task sees a stop request only if it is a ``StoppableTask``, or has an ``@Airflow.OnKill`` method (see
:ref:`java-sdk/cancellation`); the streams of a path ask for it without the exception that ``Context.isCancelled``
throws for any other task. In a task that cannot see the request the transfer is not interrupted, and the JVM's exit
on ``SIGTERM`` ends it. A killed task commits nothing, except onto a target that is not a regular file (see the note
below), but it can leave the temporary file of a write. ``onKill``, which runs because of the stop request, is not
refused: the streams and the copies it makes with the ``Context`` it gets work, so it can clean up through a path. That
holds for the thread that runs ``onKill``, and for a sensor's ``onKill`` too: a stream that ``onKill`` opens commits
only if that thread writes and closes it. A stream that the task opened and ``onKill`` closes still commits nothing.

This SDK serves the ``file`` and ``local`` schemes, from the disk of the worker. A path with another scheme, such as
``s3://``, builds and travels between tasks, but a read or a write of it throws ``NoStorageBackendException``, whose
``scheme()`` names the scheme. The ``file`` backend ignores the connection and takes no storage options, because it
cannot honour them, so a path with one fails instead of dropping it. A path is written as ``container/key`` for every
backend, so the root of a bucket is ``bucket/``.

.. note::

   The ``file`` backend writes by renaming a temporary file over the target, so that a reader never sees half a file.
   A write follows a symbolic link and writes the file it points at, and it refuses a file that the task may not
   write, as Python's does. Because the file is replaced, a write loses what belongs to the old file and not to its
   name: the owner when the task runs as another user, ACLs and extended attributes, and the setuid, setgid and sticky
   bits, while the permission bits are kept. Another hard link to the file keeps the old content, where Python writes
   in place and every name sees the new content, so a write to a hard-linked target does not reach its other names. A
   directory that the task cannot write refuses a write even when the file in it is writable. The temporary file,
   named ``.<name>.<number>.tmp`` with the name cut to 64 bytes at a character, is in the directory of the target, so
   ``list`` shows it while the write runs, and a task that is killed with ``SIGKILL`` leaves it behind. Nothing is
   fsynced before the rename, as in Python's local file system.

   A target that exists and is not a regular file, such as a named pipe or ``/dev/null``, is written in place, as
   Python opens it, because a regular file could not stand in for it. Such a write is not atomic: a task that is
   stopped leaves what was written, and the write to a pipe waits until a reader has opened it.

A path travels between tasks as an XCom, in the form that Python writes for an ``ObjectStoragePath``, so a Python
task, a Java task and a stub task all read each other's paths. Return an ``ObjectStoragePath`` from a task, put one in
a list, a map or a bean that the task returns, pass one to ``setXCom``, or give one to a task as a constant with
``lit``. A parameter of type ``ObjectStoragePath``, or a list, a map or a bean of them, takes the path from the result
of another task, from a constant and from an argument of a stub task, and ``getXCom`` with the class and an
``XComSequence`` of paths read one:

.. code-block:: java

    @Airflow.Task(id = "extract")
    public ObjectStoragePath extract() {
      return ObjectStoragePath.of("s3://aws_default@bucket/raw/data.json");
    }

    @Airflow.Task(id = "load")
    public void load(ObjectStoragePath source) {
      System.out.println("loading from " + source);
    }

A read with no type, such as ``getXCom`` without a class or a parameter of type ``Object``, returns the envelope as a
``Map``.

.. note::

   Python's serde writes ``kwargs``, the storage options, for every path, so the envelope always holds it and its
   bytes are the ones that Python writes; a task reads an envelope without it, as Python's ``deserialize`` does. A
   ``float`` in the options is written as a float, as Python writes it. A task reads what Python's ``deserialize``
   reads, except that the envelope must name its version as an integer, the ``conn_id`` must be a string or ``null``,
   and ``kwargs`` must not hold ``conn_id`` or ``protocol``, which Python's reader takes as arguments of its own and
   refuses. A version above ``1`` fails with Python's text. The connection in the URL wins over the ``conn_id`` field,
   as in Python.

.. _java-sdk/logging:

Logging
-------

Anything a task writes to stdout or stderr appears in the Airflow task log. To send log records with their
levels, add one of the SDK's logging integrations. Each is discovered automatically once it is on the classpath,
and its version is managed by ``airflow-sdk-bom``.

.. list-table::
   :header-rows: 1
   :widths: 30 35 35

   * - Logging API
     - Artifact
     - Setup
   * - ``System.Logger`` (Java Platform Logging)
     - ``org.apache.airflow:airflow-sdk-jpl``
     - None.
   * - SLF4J 2.x, including Logback users
     - ``org.apache.airflow:airflow-sdk-slf4j``
     - None. Remove any other SLF4J binding, such as ``logback-classic``.
   * - Log4j 2
     - ``org.apache.airflow:airflow-sdk-log4j2``
     - Add ``log4j-core`` at runtime, and an ``<AirflowAppender>`` in ``log4j2.xml``.
   * - ``java.util.logging``
     - ``org.apache.airflow:airflow-sdk-jul``
     - Call ``AirflowJulHandler.setup()`` in ``main`` before serving the bundle.

.. code-block:: groovy

    implementation("org.apache.airflow:airflow-sdk-slf4j:${airflowJavaSdkVersion}")

Use one integration per logging API: a second ``System.LoggerFinder`` or SLF4J binding on the classpath makes
the choice unpredictable. Apache Commons Logging can be bridged to SLF4J with ``jcl-over-slf4j``, or to Log4j 2
with ``log4j-jcl``.

For Log4j 2, declare the appender in ``log4j2.xml``:

.. code-block:: xml

    <Configuration>
      <Appenders>
        <AirflowAppender name="Airflow"/>
      </Appenders>
      <Loggers>
        <Root level="info">
          <AppenderRef ref="Airflow"/>
        </Root>
      </Loggers>
    </Configuration>

.. _java-sdk/types:

XCom type mapping
-----------------

XComs are stored as JSON, so a value read with ``getXCom`` arrives as the matching Java type:

.. list-table::
   :header-rows: 1
   :widths: 30 35 35

   * - Python type
     - JSON
     - Java type
   * - ``int``
     - number (integer)
     - ``Long``, or ``BigInteger`` when it does not fit
   * - ``float``
     - number (decimal)
     - ``Double``
   * - ``str``
     - string
     - ``String``
   * - ``bool``
     - boolean
     - ``Boolean``
   * - ``None``
     - null
     - ``null``
   * - ``list``
     - array
     - ``List<Object>``
   * - ``dict``
     - object
     - ``Map<String, Object>``

``setXCom`` and the task-state store encode other objects with Jackson and any Jackson module in the bundle. An object
with no properties to encode fails with ``IllegalArgumentException``. For details, see ``Client.setXCom`` in the
`Java SDK API reference <https://airflow.apache.org/docs/java-sdk/stable/>`__.

A typed parameter receives the type it declares, so a ``double`` parameter accepts an integer and
``List<Double>`` holds ``Double`` elements. Use ``String`` rather than ``char``: a ``char`` parameter fails on a string
longer than one character.

A value declared as ``Object``, such as the values of a ``Map<String, Object>`` parameter or ``getConf`` field, reads
as a ``java.util.Map`` for a JSON object and a ``java.util.List`` for an array.

An item of a Python ``dict``, which Airflow hands to a task as a ``[key, value]`` array, arrives in a
``Map.Entry<K, V>`` parameter, and its value can be ``null``.

A Python ``ObjectStoragePath`` is stored as a ``dict`` with the keys ``__classname__``, ``__version__`` and
``__data__``. A task that reads it with no type gets that ``Map``, and a parameter of type ``ObjectStoragePath`` gets
the path. See :ref:`java-sdk/object-storage`.

.. note::

   A Scala bundle needs ``jackson-module-scala`` to encode Scala values with ``setXCom`` or the task-state store.
   Spark bundles already include it. A value typed ``Any`` still reads as a ``java.util`` map or list. To receive a
   Scala collection, declare a Scala collection type.

.. _java-sdk/build:

Building a bundle
-----------------

.. _java-sdk/build/gradle:

Gradle
~~~~~~

The ``org.apache.airflow.sdk`` Gradle plugin adds a ``bundle`` task, configured by ``airflowBundle``, as in the
:ref:`quick start <java-sdk/quick-start>`:

.. code-block:: bash

    ./gradlew bundle

It writes the bundle to ``build/bundle/``, which is all you deploy. The plugin also packs the source of each
class that declares a Dag, so the Airflow UI's **Code** view shows it.

* By default the bundle is one fat JAR with all dependencies. Set ``fatJar = false`` in ``airflowBundle`` for a
  thin JAR, and deploy every dependency JAR in ``build/bundle/`` with it.
* ``annotationProcessor`` is only needed for the annotation style.

.. _java-sdk/build/maven:

Maven
~~~~~

Set the release you want from
`Maven Central <https://central.sonatype.com/artifact/org.apache.airflow/airflow-sdk>`__ once as a property,
import ``airflow-sdk-bom`` to manage the SDK's artifact versions, and add the SDK and, for the annotation
style, the annotation processor:

.. code-block:: xml

    <properties>
      <airflow.sdk.version><version></airflow.sdk.version>
    </properties>

    <dependencyManagement>
      <dependencies>
        <dependency>
          <groupId>org.apache.airflow</groupId>
          <artifactId>airflow-sdk-bom</artifactId>
          <version>${airflow.sdk.version}</version>
          <type>pom</type>
          <scope>import</scope>
        </dependency>
      </dependencies>
    </dependencyManagement>

    <dependencies>
      <dependency>
        <groupId>org.apache.airflow</groupId>
        <artifactId>airflow-sdk</artifactId>
      </dependency>
    </dependencies>

    <plugin>
      <groupId>org.apache.maven.plugins</groupId>
      <artifactId>maven-compiler-plugin</artifactId>
      <configuration>
        <annotationProcessorPaths>
          <path>
            <groupId>org.apache.airflow</groupId>
            <artifactId>airflow-sdk-processor</artifactId>
            <version>${airflow.sdk.version}</version>
          </path>
        </annotationProcessorPaths>
      </configuration>
    </plugin>

Build a fat JAR with ``maven-shade-plugin``, setting the main class and the supervisor schema version the BOM
provides:

.. code-block:: xml

    <plugin>
      <groupId>org.apache.maven.plugins</groupId>
      <artifactId>maven-shade-plugin</artifactId>
      <executions>
        <execution>
          <phase>package</phase>
          <goals><goal>shade</goal></goals>
          <configuration>
            <transformers>
              <transformer implementation="org.apache.maven.plugins.shade.resource.ManifestResourceTransformer">
                <mainClass>com.mycompany.airflow.hello.Main</mainClass>
                <manifestEntries>
                  <Airflow-Supervisor-Schema-Version>${airflow.supervisor.schema.version}</Airflow-Supervisor-Schema-Version>
                </manifestEntries>
              </transformer>
            </transformers>
          </configuration>
        </execution>
      </executions>
    </plugin>

``mvn package`` writes the JAR to ``target/``. For thin JARs, set ``Main-Class`` with ``maven-jar-plugin`` and
copy the runtime dependencies next to the JAR with ``maven-dependency-plugin``; the schema version is then read
from the ``airflow-sdk`` JAR. Maven does not check that the main class exists, so a wrong one fails at runtime.

To show a Dag's source in the **Code** view, pack the main class's source under ``META-INF/airflow/sources/``,
add ``src/main/resources/META-INF/airflow/sources.json`` naming it, and point the
``Airflow-Java-SDK-Sources`` manifest entry at that file:

.. code-block:: json

    {"entrypoint_path": "com/mycompany/airflow/hello/Main.java"}

.. code-block:: xml

    <build>
      <resources>
        <resource>
          <directory>src/main/resources</directory>
        </resource>
        <resource>
          <directory>src/main/java/com/mycompany/airflow/hello</directory>
          <includes><include>Main.java</include></includes>
          <targetPath>META-INF/airflow/sources/com/mycompany/airflow/hello</targetPath>
        </resource>
      </resources>
    </build>

    <Airflow-Java-SDK-Sources>META-INF/airflow/sources.json</Airflow-Java-SDK-Sources>

Deploying
---------

Where the bundle goes depends on what it contains.

.. _java-sdk/native-dag-parsing:

Dag definition
~~~~~~~~~~~~~~

Put the bundle in a Dag bundle, such as the default ``dags-folder`` bundle. The Dag processor runs each
executable JAR it finds to read its Dags, as it reads any other Dag file, so it needs a JRE and the same
``[sdk]`` configuration as the workers:

.. code-block:: ini

    [sdk]
    coordinators = {"java": {"classpath": "airflow.sdk.coordinators.java.JavaCoordinator"}}
    queue_to_coordinator = {"java": "java"}

With more than one ``JavaCoordinator``, map each Dag bundle that holds Java Dags to one of them in
``[sdk] dag_bundle_to_coordinator``, such as ``{"dags-folder": "java"}``, or its JARs fail to parse.

A task runs the JAR of its Dag from the same Dag bundle, at the version its Dag run was created with, on the
``JavaCoordinator`` its queue routes to.

* Every JAR whose manifest sets ``Main-Class`` is parsed. Many dependency JARs set one, so keep one executable
  JAR per Dag bundle, set the coordinator's ``main_class``, or list the other JARs in ``.airflowignore``.
* Two JARs that set the same ``Main-Class`` fail to parse.
* A JAR built with an ``org.apache.airflow:airflow-sdk`` release too old for this Airflow version fails to
  parse. Rebuild it with a newer release, or list it in ``.airflowignore``; tasks still find it. The SDK
  stamps its supervisor schema version on the JAR as the ``Airflow-Supervisor-Schema-Version`` manifest
  attribute, and the Dag processor rejects anything older than ``2026-10-30``.
* A bundle that fails to parse, or whose Dags have a cycle, shows up as an import error, and the other Dags keep
  working. Do not declare the same ``dag_id`` in a Python file of that Dag bundle too.

Python Dag with stub TaskHandler
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

By default, the coordinator loads the JARs that implement a stub task from the stub task's own Dag bundle, at
the version its Dag run was created with, so the JARs go next to the Python Dag that declares the stub.

To keep them in a Dag bundle of their own, name it with ``task_handler_bundle_name``. A task then uses the
version that bundle is on when the task starts:

.. code-block:: ini

    [dag_processor]
    dag_bundle_config_list = [
        {"name": "dags-folder", "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle", "kwargs": {}},
        {
          "name": "java-task-handlers",
          "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
          "kwargs": {"path": "/opt/airflow/jars/sales-pipeline"}
        }
      ]

    [sdk]
    coordinators = {
      "java": {
        "classpath": "airflow.sdk.coordinators.java.JavaCoordinator",
        "kwargs": {"task_handler_bundle_name": "java-task-handlers"}
      }
    }
    queue_to_coordinator = {"java": "java"}

Every JAR in that Dag bundle goes on one classpath, so all its handlers share one set of dependencies. To isolate
conflicting versions, give the handlers a second Dag bundle, served by a second coordinator on its own queue.

The Dag processor also parses JARs that only implement stub tasks, and finds no Dags in them. List such JARs in
``.airflowignore`` to skip that; the coordinator still finds them. With its own Dag bundle, ignore everything in
it:

.. code-block:: bash

    # [core] dag_ignore_file_syntax = glob (the default)
    echo '*' > /opt/airflow/jars/sales-pipeline/.airflowignore

    # [core] dag_ignore_file_syntax = regexp
    echo '.' > /opt/airflow/jars/sales-pipeline/.airflowignore

Where the configuration is needed
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The coordinator runs where tasks run, so the ``[sdk]`` configuration and a JRE are needed on the workers. With
``CeleryExecutor``, set them on the Celery workers. With ``LocalExecutor``, they run in subprocesses on the
scheduler's host, so set them there. The Dag processor needs them too: it parses the JARs, and checks the stub tasks of
each Python Dag against the handlers the JARs register. The API server never needs them.
Register every Dag bundle a coordinator names in ``[dag_processor] dag_bundle_config_list`` on every component.

The ``[sdk]`` configuration is read at startup, so restart these components after changing it. A rebuilt JAR is
picked up on the next task, since every task instance starts a new JVM.

.. _java-sdk/bundle-path-separator:

Dag bundle paths that contain a colon
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The ``java`` command cannot load a classpath containing paths that use the ``:`` (colon) character (on POSIX
systems). The version directory of a Dag bundle may contain one, for example when it is named after a
timestamp. The coordinator tries to handle this automatically by reading such a bundle through a symbolic link
created in a temporary directory. A file or directory *inside* the Dag bundle still cannot contain the colon
separator. Such a Dag bundle fails to parse, and its tasks fail without retrying.

This approach should generally work. On the off chance it does not, however, all such links are located in
``airflow-java-classpath-<uid>`` under the temporary directory (``/tmp`` by default on Linux, or ``$TMPDIR``
if set). Airflow logs should also report which link corresponds to which bundle.

Each link is named after the first 16 hexadecimal digits of the SHA-256 hash of the bundle version's absolute
path, so the same path always gets the same link. Links are not removed immediately when they are not needed,
so some dead ones are expected. They are harmless. Airflow does delayed cleanups, so they should not grow
unbounded. You can also safely delete them *when Airflow is not running*; Airflow will recreate them
automatically the next time they are needed.

.. _java-sdk/coordinator-config:

:class:`~airflow.sdk.coordinators.java.JavaCoordinator` configuration
---------------------------------------------------------------------

The ``kwargs`` of a ``coordinators`` entry are passed to
:class:`~airflow.sdk.coordinators.java.JavaCoordinator`, and all of them are optional:

.. list-table::
   :header-rows: 1
   :widths: 30 15 55

   * - Parameter
     - Default
     - Description
   * - ``task_handler_bundle_name``
     - *(unset)*
     - The Dag bundle to load the JARs that implement stub tasks from. When unset, a stub task loads them from
       its own Dag bundle. It must be registered in ``[dag_processor] dag_bundle_config_list``.
   * - ``java_executable``
     - ``"java"``
     - Path to the ``java`` binary.
   * - ``jvm_args``
     - ``[]``
     - Extra JVM arguments, such as ``["-Xmx1g", "-Dsome.property=value"]``.
   * - ``main_class``
     - *(auto-detect)*
     - The entry-point class. When unset, the coordinator uses the JAR whose manifest sets ``Main-Class``, the
       first by path if several do. When set, only JARs with this ``Main-Class`` are parsed for Dags.
   * - ``task_startup_timeout``
     - ``10.0``
     - Seconds to wait for the JVM to start. Increase it if your bundle starts slowly, for example with a large
       classpath.

``task_handler_bundle_name`` only concerns stub tasks: a Dag declared in Java always runs from the Dag bundle it
was read from.

``queue_to_coordinator`` maps a queue to a coordinator entry, so every task on that queue runs on the JVM. Do not route
the queue of an operator that Python implements there, because the JVM cannot run it.

Set ``java_executable`` to an absolute path in production, so tasks run on a known JDK whatever ``java`` the
``PATH`` resolves to:

.. code-block:: ini

    [sdk]
    coordinators = {
      "java": {
        "classpath": "airflow.sdk.coordinators.java.JavaCoordinator",
        "kwargs": {"java_executable": "/usr/lib/jvm/java-17-openjdk/bin/java"}
      }
    }

.. _java-sdk/limitations:

Limitations
-----------

* **A Dag declared in Java cannot express everything.** Dag params have no Java form. Declare such a Dag
  in Python, and implement its tasks in Java with :func:`@task.stub <airflow.sdk.task.stub>`.
* **A trigger cannot be written in Java.** Name a Python trigger with ``Python.triggerRef``.
* **Some asset features have no Java form.** A Dag has no Java form of Python's ``@asset`` decorator, which defines an
  asset together with the task that produces it.
* **Not every task can be mapped.** Mapped task groups, mapped ``TriggerDagRun`` tasks, mapped conditions, switches
  and loop gates, and a mapped task on the interface surface (``DagDef.task``) have no Java form, and neither does
  ``expand_kwargs``: declare a record or class parameter and expand over objects instead.
* **Cluster policies do not apply to Dags declared in Java.** ``dag_policy`` and ``task_policy`` do not run when
  the Dag processor reads them.
* **Some CLI commands do not take a Dag declared in Java.** ``airflow dags test``, ``tasks test`` and
  ``tasks render`` refuse it, and ``airflow dags reserialize`` skips it.
* **An operator's template fields are rendered in Python.** With the built-in context only, as a string, and without
  ``template_ext`` files, ``user_defined_macros`` or the defaults of the Dag's params, which differs from a Python
  operator.
* **A Python operator is added by its class path.** ``OperatorTask.useOperator`` takes arguments that nothing checks,
  and the task applies only ``execution_timeout`` among the settings that a Python worker reads from the operator.
* **A sensor is a plain task.** It cannot be mapped, a setup, a teardown, a condition or a switch.
* **One JVM per task instance.** Tasks cannot share in-process state; use XComs or an external store.
* **Object storage reads and writes only files.** ``ObjectStoragePath`` builds a path for any scheme and carries it
  between tasks, but a read or a write of an ``s3://``, ``gs://`` or ``abfs://`` path throws
  ``NoStorageBackendException``. ``sign``, ``checksum``, ``read_block``, ``glob``, ``walk`` and the lineage that
  Python's path emits have no Java form. ``copyTo`` and ``moveTo`` take one object, not a directory.
* **A task handler of a Python Dag takes no callbacks.** Airflow refuses a callback that the Python Dag sets on a
  ``@task.stub`` task, and the Python Dag keeps its own Dag callbacks.
* **A function of this SDK cannot be an alert's callback.** A deadline alert takes a Python callback. A Python callback
  can also run in the triggerer, which a function of this SDK never does.
* **A deadline alert's interval cannot be a ``VariableInterval``.** Java's ``Duration`` cannot express one.
* **Listeners are Python.** A listener written in Java is not supported; a Python listener sees a Java task.
* **A function that runs outside a task's own run has a client that reads only.** The Dag processor hosts the callbacks
  of a Dag run and of a task that Airflow ended, and it serves reads of Variables, Connections and XComs.
* **Resumable jobs have no metrics or traces, and a task written in Java cannot defer.** ``ResumableJobs.execute``
  does not emit the metrics and traces of Python's ``ResumableJobMixin``, and it waits for a job inside the task,
  never by deferring.
