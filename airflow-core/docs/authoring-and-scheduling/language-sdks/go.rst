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

.. _go-sdk:

Go SDK
======

The Go SDK lets you write Airflow Dags and tasks in Go. There are two ways to use it:

* **Dag definition.** The schedule, the tasks, their options and the dependencies between them are all written
  in Go, with no Python file involved. See :ref:`go-sdk/dag-definition`.
* **Python Dag with stub TaskHandler.** A Python Dag declares the tasks with ``@task.stub`` and wires them
  together, and a Go ``TaskHandler`` implements each one. See :ref:`go-sdk/stub-tasks`.

Both use the same task API and the same build tool, and one bundle can serve both.

Go is compiled, so your Dags and tasks are built into a single self-contained executable, the **bundle**, with
the :ref:`airflow-go-pack <go-sdk/build>` tool. The bundle is the only file you deploy.

The SDK is the ``github.com/apache/airflow/go-sdk`` Go module.

.. seealso::

  For the full API reference and the released versions, see
  `pkg.go.dev <https://pkg.go.dev/github.com/apache/airflow/go-sdk>`__.

.. contents:: Contents
   :local:
   :depth: 2

Prerequisites
-------------

* Go 1.25 or later to build bundles. Airflow needs no Go toolchain to run them.
* A bundle runs on the Airflow workers and on the Dag processor, so build it for their operating system and CPU
  architecture (see :ref:`go-sdk/cross-platform`).
* The ``apache-airflow-task-sdk`` package, installed with Airflow, provides
  :class:`~airflow.sdk.coordinators.executable.ExecutableCoordinator`, which runs the bundle. No other Python
  package is needed.
* In your Go module, add the SDK, and ``airflow-go-pack`` as a tool:

  .. code-block:: bash

      go get github.com/apache/airflow/go-sdk/airflow
      go get -tool github.com/apache/airflow/go-sdk/cmd/airflow-go-pack

.. _go-sdk/quick-start:

Quick start
-----------

This example declares a whole Dag in Go, builds it into a bundle, and deploys it, with no Python file involved.

Declare a Dag in ``main.go``:

.. code-block:: go

    package main

    import (
        "log"

        "github.com/apache/airflow/go-sdk/airflow"
    )

    func extract(airflow.Context) (int, error) {
        return 42, nil
    }

    func report(actx airflow.Context, rows int) error {
        actx.Logger().InfoContext(actx, "extracted rows", "rows", rows)
        return nil
    }

    func main() {
        dag := airflow.Dag("go_hello", airflow.DagSpec{Schedule: "@daily", Queue: "golang"})

        extracted := dag.Task(extract)
        dag.Task(report, airflow.Inputs(extracted))

        bundle := airflow.Bundle()
        bundle.Register(dag)
        if err := bundle.Serve(); err != nil {
            log.Fatal(err)
        }
    }

Build it into a bundle:

.. code-block:: bash

    go tool airflow-go-pack --output dist/go_hello .

Put ``dist/go_hello`` in a Dag bundle, for example the default ``dags-folder`` bundle, which reads the
``[core] dags_folder`` directory (see :doc:`Dag bundles </administration-and-deployment/dag-bundles>`). Then send
the ``golang`` queue to the Go coordinator in ``airflow.cfg``:

.. code-block:: ini

    [sdk]
    coordinators = {"go": {"classpath": "airflow.sdk.coordinators.executable.ExecutableCoordinator"}}
    queue_to_coordinator = {"golang": "go"}

Airflow reads the bundle like any other Dag file: ``go_hello`` shows up in the UI, runs on its schedule, and
``report`` receives the value ``extract`` returned.

.. _go-sdk/dag-definition:

Declaring a Dag in Go
---------------------

Tasks and their inputs
~~~~~~~~~~~~~~~~~~~~~~

``airflow.Dag(dagID, spec)`` creates a Dag, and ``dag.Task(fn, opts...)`` adds a task to it and returns a
reference to the task. ``airflow.Inputs`` gives each parameter after the ``airflow.Context`` one input:

* A task reference passes that task's return value, and makes this task wait for it.
* ``airflow.Literal(value)`` passes a fixed JSON value, and draws no dependency.

.. code-block:: go

    type Summary struct {
        Total   int `json:"total"`
        Regions int `json:"regions"`
    }

    func summarize(airflow.Context) (Summary, error) {
        return Summary{Total: 42, Regions: 2}, nil
    }

    func publish(actx airflow.Context, summary Summary, label string) error {
        actx.Logger().InfoContext(actx, label, "total", summary.Total)
        return nil
    }

    summarized := dag.Task(summarize)
    dag.Task(publish, airflow.Inputs(summarized, airflow.Literal("nightly")))

``publish`` receives the ``Summary`` that ``summarize`` returned, and the literal ``"nightly"`` as ``label``.

A task function takes an ``airflow.Context`` first, and returns ``error`` or ``(T, error)``. The ``T`` becomes the
task's ``return_value`` XCom and what a downstream task receives. Values move between tasks as JSON (see
:ref:`go-sdk/types`), so return types JSON can hold.

The inputs are checked when the Dag is built. Each parameter needs exactly one input, an upstream task's
result type must be assignable to the parameter type, and a literal must decode into it. A mismatch panics,
which the Dag processor reports as an import error.

Task ids
~~~~~~~~

The task id is the function's name, so ``dag.Task(summarize)`` adds the task ``summarize``. A method value such
as ``svc.Extract`` takes the method's name, ``Extract``. A function literal has no usable name, so give it one
with ``airflow.TaskSpec{TaskID: "..."}``.

A task id is made of letters, digits, dashes, underscores and dots, and is at most 250 characters with the
prefixes of its task groups. Two tasks of one Dag cannot share an id.

Dag and task options
~~~~~~~~~~~~~~~~~~~~

``airflow.DagSpec`` and ``airflow.TaskSpec`` hold Airflow's own Dag and task arguments, spelled in Go:

.. code-block:: go

    dag := airflow.Dag("go_etl", airflow.DagSpec{
        Schedule: "0 6 * * *",
        Tags:     []string{"etl"},
        Queue:    "golang",
    })

    loaded := dag.Task(loadRows, airflow.Inputs(summarized), airflow.TaskSpec{Retries: 2})

``Schedule`` accepts ``@once``, ``@continuous``, a cron preset such as ``@daily``, or a cron expression. Leave it
empty for a Dag that only runs when triggered. A cron schedule runs in UTC. A timetable that a string cannot say is
set in ``Timetable`` instead, as described in :ref:`go-sdk/assets-and-schedules`.

Every task of the Dag runs in the Go bundle, except one that runs a Python provider's operator (see
:ref:`go-sdk/python-operators`), so the Dag needs a queue that
:ref:`queue_to_coordinator <go-sdk/coordinator-config>` sends to the Go coordinator. Set ``Queue`` once on the
``DagSpec`` and each task inherits it. A task's own ``Queue`` wins over the Dag's.

.. _go-sdk/assets-and-schedules:

Assets and schedules
~~~~~~~~~~~~~~~~~~~~

A Dag runs on a ``Schedule`` string, or on a timetable that you build and pass to ``DagSpec.Timetable``. A task lists
the assets it reads and writes with ``Inlets`` and ``Outlets``, and a Dag can run when assets have events, as in
Python (see :ref:`language-sdks/assets`). ``airflow.Asset``, ``airflow.AssetAlias`` and ``airflow.AssetRef`` are
structs, ``airflow.AllOf`` and ``airflow.AnyOf`` make conditions, and the packages ``schedule``, ``mapper`` and
``python`` make the rest:

.. code-block:: go

    orders := airflow.Asset{
        Name:  "orders",
        URI:   "s3://lake/orders",
        Group: "sales",
        Extra: airflow.AssetExtra{"owner": "sales"},
    }
    exports := airflow.AssetAlias{Name: "daily_exports", Group: "sales"}

    dag := airflow.Dag("reports", airflow.DagSpec{
        Timetable: schedule.AssetOrTime(orders, schedule.Cron("0 3 * * *", "UTC")),
        Queue:     "golang",
    })
    dag.Task(load, airflow.TaskSpec{
        Inlets:  []airflow.AssetLike{orders},
        Outlets: []airflow.AssetLike{exports},
    })

A ``DagSpec`` sets one of ``Schedule`` and ``Timetable``. ``schedule.Literal`` wraps a schedule string as a timetable,
and a Dag with neither runs only when triggered. A schedule string is sent as typed and Airflow builds the timetable
from it, so a Go Dag follows
:ref:`[scheduler] create_cron_data_intervals <config:scheduler__create_cron_data_intervals>` as a Python Dag does.
A timetable is built with the arguments of the Python timetable of the same name. A required argument is a parameter,
and optional ones are a trailing options struct that you leave out when Airflow's default should decide. A timetable
or a partition mapper that a plugin provides, and the trigger of an ``AssetWatcher``, are Python classes: name them
with ``python.TimetableRef``, ``python.PartitionMapperRef`` and ``python.TriggerRef``, and pass their constructor
arguments as ``python.Kwargs``.

A task that succeeds reports its outlets, and Airflow records an event for each. ``actx.OutletEvents`` returns the
accessor of an outlet, to give its event an ``Extra``, to attach partition keys, and, for an alias, to say which assets
the task made events for:

.. code-block:: go

    func load(actx airflow.Context) error {
        if err := actx.OutletEvents(orders).SetExtra(airflow.AssetExtra{"rows": 42}); err != nil {
            return err
        }
        if err := actx.OutletEvents(orders).AddPartitions("2026-12-24"); err != nil {
            return err
        }
        export := airflow.Asset{Name: "export_2026_12_24", URI: "s3://lake/exports/2026-12-24"}
        return actx.OutletEvents(exports).Add(export, airflow.AssetExtra{"rows": 42})
    }

``actx.TriggeringAssetEvents`` returns the events that caused the Dag run of a task that an asset schedule started, for
an asset, an alias or a reference, as Python's ``triggering_asset_events`` does:

.. code-block:: go

    for _, event := range actx.TriggeringAssetEvents(orders) {
        actx.Logger().Info("triggered by", "run", event.SourceRunID, "extra", event.Extra)
    }

``airflow.InletEvents`` reads the events of an inlet, with the filters of Python's ``inlet_events``:

.. code-block:: go

    recent, err := airflow.InletEvents(actx, orders).Query(actx, airflow.InletEventQueryParams{
        After:                     time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
        Order:                     airflow.Descending,
        Limit:                     10,
        PartitionKeyRegexpPattern: "^2026-12-",
        Extra:                     map[string]string{"region": "eu"},
    })
    oldest, err := airflow.InletEvents(actx, orders).First(actx)

``airflow.AssetStateStore`` keeps state for an asset, shared by every task that uses the asset and kept across Dag
runs, as Python's ``asset_state_store`` does:

.. code-block:: go

    store := airflow.AssetStateStore(actx, orders)
    if err := store.Set(actx, "watermark", "2026-12-24"); err != nil {
        return err
    }
    var watermark string
    if err := store.UnmarshalJSONValue(actx, "watermark", &watermark); errors.Is(err, sdk.AssetStateNotFound) {
        watermark = "" // first run
    }

.. note::

   * The SDK sends asset names and URIs as typed. Airflow normalizes a URI with the handler of its scheme when it
     parses the Dag, so ``FILE:///tmp/Customers/`` and ``file:///tmp/Customers`` are one asset.
   * A timezone name is checked by Airflow, not by the SDK, because the zones a Go program knows depend on the system
     it runs on. A name that is no zone makes the Dag an import error.
   * A Dag runs a cron schedule string in UTC, whatever ``[core] default_timezone`` is and whatever the location of
     its ``StartDate``. Python uses the timezone of the ``start_date`` or ``[core] default_timezone``, which a Go
     bundle cannot read, so build the schedule with ``schedule.Cron`` and a timezone when the zone matters.
   * ``airflow.AllOf()`` and ``airflow.AnyOf()`` accept no item, as Python's ``AssetAll()`` does, and nest as written:
     Go has no operator that flattens a condition as Python's ``&`` does.
   * A Dag on ``schedule.Continuous()`` or ``"@continuous"`` has to set ``MaxActiveRuns`` to 1: ``airflow.Dag`` panics
     for more, and Airflow refuses a Dag that leaves it unset, as it does a Python Dag, because the default of
     ``[core] max_active_runs_per_dag`` is 16. A Dag with ``Catchup`` needs a ``StartDate`` unless its timetable never
     runs by itself, as ``schedule.None()`` and ``schedule.PartitionedAtRuntime()`` never do.
   * The SDK checks only the shape of a cron expression, as ``schedule.Cron`` or a schedule string takes it: a preset,
     or five to seven fields. Airflow checks the values when it parses the Dag, so ``"99 99 99 99 99"`` makes the Dag
     an import error for that Dag alone.
   * An asset's ``Extra`` and the arguments of a Python reference take a string, a bool, ``nil``, a slice, an array, a
     map with string keys and a number of an integer or float type. Anything else is refused, where converting it would
     change it silently: a struct, ``time.Time`` in an ``Extra``, a ``json.Number``, a ``*big.Int`` or a
     ``*big.Float``. Pass a string to keep digits. A reference also takes a ``time.Time``, a ``time.Duration`` and an
     ``airflow.AssetExpression``.
   * An empty ``Group`` is the group ``asset``. Go cannot tell it from an unset one, so it cannot send the empty
     group that Python's ``Asset(group="")`` would.
   * ``schedule.AssetOrTime`` and ``schedule.AssetAndTime`` take no ``schedule.Literal``, no ``schedule.None()`` and no
     timetable that takes assets. Airflow reads the timetable inside them as an object, not as a schedule string, so
     build the schedule with a builder such as ``schedule.CronDataInterval``. Airflow refuses ``None`` and a timetable
     that takes assets there when it parses a Lang SDK Dag, though a Python Dag may hold them.
   * An asset has no ``description`` and no subclass such as Python's ``Dataset``. A trigger has to be a Python class,
     since a trigger written in Go is not supported.
   * Task outlets are declared and sent to Airflow, which shows an ``Asset`` or an ``AssetAlias`` among them as a
     dependency of the Dag, and an ``AssetRef`` as none.
   * Getting the accessor of an outlet records its event with an empty ``Extra``, as in Python. An outlet the task
     never touches still gets an event, which Airflow makes from the task's outlets. An asset is matched by its name
     and its URI as Airflow stores it, so a value need not be the one that declares the outlet, and a URI of the same
     name that differs is another asset. The runtime has Airflow normalize a URI the task does not declare, once.
   * ``actx.OutletEvents`` of an asset or an alias that is not an outlet of the task logs one error and drops the
     events, where Python sends them and Airflow drops them. ``Add`` on the accessor of an asset logs an error and
     records nothing, where Python returns silently. ``Add`` refuses an ``AssetAlias``.
   * A partition key is not empty, not only white space, valid UTF-8 and at most 250 characters. A key given twice is
     one event, and the events are sent in code point order of the keys. An alias takes no partition key, and
     ``SetExtra`` on an alias has no effect. ``Extra`` takes the values that an asset's ``Extra`` takes.
   * ``actx.TriggeringAssetEvents`` returns nil for an asset or an alias with no events, as Python returns an empty
     list, and the events are copies the task may change. An asset is matched by its name and its URI as Airflow
     stores it, an alias by the aliases an event came through, and a reference by the asset it points at, which the
     runtime looks up once. The method has no error to return, so a reference that points at no asset, an invalid
     asset and a failed request panic, which ends the task as failed. On a context that no runtime made, such as the
     one ``airflow.NewContext`` builds, it returns nil, where ``actx.OutletEvents`` returns an accessor that fails.
     ``SourceMapIndex`` is -1 for an event made by a task that is not mapped, and nil for an event that no task made.
   * ``airflow.InletEvents`` matches an asset to an inlet by its name and its URI as Airflow stores it, a reference
     to an inlet asset by its name or its URI, and an alias to an inlet alias by its name. An inlet that is a
     reference is the asset it points at. An asset, alias or reference that is not an inlet makes every method of the
     accessor return an error, before the request for the events, though the runtime may first look up a reference
     or have a URI normalized to tell. ``First`` and ``Last`` return nil when there is no event, and an error when
     the params set ``Limit`` or ``Order``, even ``Ascending``, which they set themselves. An unset ``Order`` is
     ``Ascending``, oldest first. A filter that is unset is the zero value: the zero time, ``""``, 0 and a nil map.
     A negative ``Limit`` is an error, where Airflow's database would fail the query, and so is an ``Extra`` key that
     contains ``=``, which Airflow reads as the end of the key. The names are core's, so the regular expression
     filter is ``PartitionKeyRegexpPattern``. A string of a filter has to be valid UTF-8.
   * An inlet event has ``SourceMapIndex`` -1 when a task that is not mapped made it, and nil when no task did. A
     client that cannot read inlet events, such as a test double, gets an accessor whose methods return an error.
   * ``airflow.AssetStateStore`` takes an asset that is an inlet or an outlet of the task, or a reference to one. An
     ``Asset`` and an ``AssetRef`` by name address the state by name, whatever the URI of the asset, as Python's
     accessor does, and an ``AssetRef`` by URI addresses it by the URI it was declared with, so it has to be declared
     as a reference by URI. Any other asset, and an alias, make every method of the store return an error. Python
     expands an alias inlet to its assets, which Go does not. ``Get`` returns an error that wraps
     ``sdk.AssetStateNotFound`` for a key that is not there. ``Set`` takes the values that an asset's ``Extra``
     takes, which are what JSON holds: a string, a number, a bool, nil, a slice, and a map with string keys. It
     refuses a struct, a byte slice and a ``json.RawMessage``, where ``TaskStateStore.Set`` takes them, and a value
     that refers back to itself, NaN, infinity and a string that is not valid UTF-8, and the error names the
     element. It also refuses ``nil``, which Airflow reads as no value, and a map with the key
     ``__airflow_state_ref__`` at its top level, which Airflow reserves, and has no retention. A key has to be valid
     UTF-8. Airflow applies ``[workers] state_store_backend`` to the calls of this store. A request to the state
     store waits at most 150 seconds for Airflow and fails with an error then, and a request for an asset or its
     events waits as long as Airflow takes.
   * A task that fails, retries or is skipped reports no event. A loop gate and a task from ``airflow.TriggerDagRun``
     report their outlets when they succeed. A reference that points at no asset makes the accessor return an error
     from every method, and ``actx.OutletEvents`` returns one from a context that no runtime made, such as the one
     ``airflow.NewContext`` builds.
   * Before a task that lists an inlet or an outlet runs, after its template fields are rendered, the runtime looks up
     each inlet that is an ``AssetRef`` and has Airflow check that none of the task's assets is inactive, which is
     what a Python task does. An ``AssetRef`` among the inlets that points at no asset fails the task, and the task
     retries as it does for any error. An inactive asset fails it without a retry. An outlet reference is looked up
     when the task first uses it. The run context carries a task's assets as Airflow stores them. From an Airflow
     that does not send them, the runtime sends the URIs the task declares to Airflow to be normalized.
   * A check of the SDK that fails, such as an invalid ``Asset``, an invalid timetable argument or a string of an
     asset or a timetable that is not valid UTF-8, panics in ``airflow.Dag`` or in the method that adds the task.
     The panic ends the parse of the whole bundle, so the Dag processor reports an import error for every Dag of
     the bundle, not only for the invalid one.

Order-only dependencies
~~~~~~~~~~~~~~~~~~~~~~~

When a task only has to run after another, without receiving its value, draw the dependency with ``Before`` and
``After``, the Go spelling of Python's ``>>`` and ``<<``:

.. code-block:: go

    cleaned := dag.Task(cleanup)

    loaded.Before(cleaned)                           // loaded >> cleaned
    cleaned.After(loaded, summarized)                // [loaded, summarized] >> cleaned
    loaded.Before(airflow.Label("done").On(cleaned)) // a labelled edge

Both take any number of tasks or task groups, and drawing a dependency that already exists changes nothing.
``airflow.Label`` takes the text, and ``On`` names the tasks the label's edges reach, which is Python's
``loaded >> Label("done") >> cleaned``. The Airflow UI shows the label on the graph.

Pass a value through ``airflow.Inputs`` when the downstream task needs it, and use ``Before`` or ``After`` when it
only needs to run in order.

Task groups
~~~~~~~~~~~

``dag.TaskGroup(groupID)`` opens a group with the same ``Task``, ``TaskGroup``, ``If`` and ``Switch`` methods as
the Dag. Every id declared in it is prefixed with the group's, as in Python:

.. code-block:: go

    staging := dag.TaskGroup("staging")
    staging.Task(stageRows)                    // task id "staging.stageRows"
    staging.TaskGroup("checks").Task(checkNulls) // task id "staging.checks.checkNulls"

    staging.Before(loaded)                     // staging >> loaded

A group takes ``Before`` and ``After`` too, which orders the whole group against a task or another group.

Tasks and groups share one id namespace, so a Dag cannot hold both a task and a group called ``staging``. Set
``PrefixGroupID`` in an ``airflow.TaskGroupSpec`` to a pointer to ``false`` to keep the ids declared in a group
as written. A group id is made of letters, digits, dashes and underscores, and is at most 200 characters.

Setup and teardown
~~~~~~~~~~~~~~~~~~

``dag.Setup`` and ``dag.Teardown`` take what ``dag.Task`` takes, and a task group has both too. They are Python's
``@setup`` and ``@teardown``, and the tasks run like any other. A teardown runs once its upstream tasks are done and
at least one of its setups succeeded, and it is paired with the setups upstream of it. An edge that already exists
draws the pairing, such as ``Inputs`` or ``After``, so there is no call for it:

.. code-block:: go

    created := dag.Setup(createCluster)
    queried := dag.Task(runQuery, airflow.Inputs(created))
    dag.Teardown(deleteCluster, airflow.Inputs(created), airflow.TaskSpec{OnFailureFailDagrun: true}).
        After(queried)

``OnFailureFailDagrun`` fails the Dag run when the teardown fails. Only a teardown may set it, as Python's setter has
it, and a teardown may not set ``TriggerRule``, as Python's ``@teardown`` decorator has it. Both panic when the Dag is
defined. So does a task directly downstream of a setup that is not a teardown and sets a ``TriggerRule`` other than
``all_success``, which Python's ``validate_setup_teardown`` rejects too; the Go SDK checks it when the bundle
registers the Dag. A group holds setups and teardowns, and is never one. An edge out of a group leaves from its last
tasks that are not teardowns, so the group's teardown runs beside the tasks that follow the group. A group has none
when each of its last tasks is a teardown that follows only setups, as when each setup leads only to its teardown. The
edge then leaves from the tasks before the group; for a group inside another, it tries the last tasks of the group
that holds it next, then the tasks before that group, and so on up. If it still finds none, registration panics,
whatever the edge leads to. Python leaves from the last tasks of the whole Dag instead, which fails with a cycle error
when the edge leads to one of them and otherwise draws edges from unrelated tasks, so the tasks after the group do not
wait for the group either way. A loop body cannot hold a setup or a teardown, and ``Loop`` panics on one. A task from
``airflow.TriggerDagRun`` can be a setup or a teardown; a condition from ``dag.If`` or a switch from ``dag.Switch``
cannot.

Conditional branching
~~~~~~~~~~~~~~~~~~~~~

``dag.If`` declares a task from a function that returns ``(bool, error)``, and names the task each outcome runs:

.. code-block:: go

    func hasRows(_ airflow.Context, summary Summary) (bool, error) {
        return summary.Total > 0, nil
    }

    dag.If(hasRows, airflow.Inputs(summarized)).Then(loaded).Else(reportedEmpty)

``If`` takes inputs and task options as ``Task`` does. ``Then`` is required, and ``Else`` is optional: without it,
the ``Then`` task is skipped when the condition is false.

The condition skips only the side not taken, which stays skipped if it is cleared later. Tasks after it follow their
own trigger rule, so with the default ``all_success``, a task after both sides is skipped too. To run such a task when
at least one side succeeds and none fails, give it ``airflow.TriggerRuleNoneFailedMinOneSuccess``:

.. code-block:: go

    dag.Task(finish, airflow.TaskSpec{
        TriggerRule: airflow.TriggerRuleNoneFailedMinOneSuccess,
    }).After(loaded, reportedEmpty)

Multi-way branching
~~~~~~~~~~~~~~~~~~~

``dag.Switch`` declares a task from a function that returns the reference of the task to run, and lists the
candidates with ``Case``:

.. code-block:: go

    daily := dag.Task(publishDaily)
    weekly := dag.Task(publishWeekly)

    pickCadence := func(actx airflow.Context) (*airflow.TaskRef, error) {
        cadence, err := actx.Client().GetVariable(actx, "cadence")
        if err != nil {
            return nil, err
        }
        if cadence == "weekly" {
            return weekly, nil
        }
        return daily, nil
    }

    dag.Switch(pickCadence, airflow.TaskSpec{TaskID: "pick_cadence"}).Case(daily).Case(weekly)

Exactly one case runs, and the others are skipped. There is no default: a decider that returns anything other
than a case fails, naming what it returned and the cases it could have returned. The deciding task's value is
the id of the task it chose.

Task loops
~~~~~~~~~~

``group.Loop`` runs a task group again and again, up to ``maxIterations``, until the function given to
``airflow.Until`` says stop. That function runs after every iteration as the loop's gate task, and
``actx.Loop()`` gives a task its iteration and the previous iteration's result:

.. code-block:: go

    type Metrics struct {
        Estimate float64 `json:"estimate"`
        Error    float64 `json:"error"`
    }

    func improve(actx airflow.Context) (float64, error) {
        loop, err := actx.Loop()
        if err != nil {
            return 0, err
        }
        // UnmarshalPrevious leaves previous as it is in the first iteration.
        previous := Metrics{Estimate: 1.0}
        if err := loop.UnmarshalPrevious(&previous); err != nil {
            return 0, err
        }
        return (previous.Estimate + 2.0/previous.Estimate) / 2.0, nil
    }

    func evaluate(_ airflow.Context, estimate float64) (Metrics, error) {
        return Metrics{Estimate: estimate, Error: math.Abs(estimate*estimate - 2)}, nil
    }

    func accurateEnough(_ airflow.Context, result Metrics) (airflow.LoopDecision, error) {
        return airflow.LoopDecision{
            Stop:   result.Error < 1e-6,
            Reason: fmt.Sprintf("error %.2g", result.Error),
        }, nil
    }

    func report(actx airflow.Context, history airflow.XComSequence) error {
        n, err := history.Len()
        if err != nil {
            return err
        }
        actx.Logger().Info("settled", "iterations", n)
        return nil
    }

    refine := dag.TaskGroup("refine")
    improved := refine.Task(improve)
    evaluated := refine.Task(evaluate, airflow.Inputs(improved))
    refinement := refine.Loop(10, airflow.Until(accurateEnough, airflow.Inputs(evaluated)))

    dag.Task(report, airflow.Inputs(evaluated)) // every iteration's Metrics, as an XComSequence
    refinement.Before(dag.Task(cleanup))        // after the whole loop

The body of a loop ends in exactly one task, its terminal task, whose result is what an iteration answers, and the
gate runs after it. ``Loop`` closes the group, so add every task of the body, and every edge between them, before
it. An until function returns ``(airflow.LoopDecision, error)``, or ``(bool, error)`` for a decision with no reason.
A decision to continue at the last iteration fails the gate without a retry, and an error the function returns
fails it like any other task. An until function that returns ``airflow.SkipTask`` ends the gate as skipped, and
Airflow starts no further iteration.

Without ``airflow.Until``, ``poll.Loop(3)`` runs the group a fixed number of times, with a gate called
``__loop_gate``. A task outside the loop runs after its last iteration. One that takes a body task's result through
``airflow.Inputs`` reads every iteration of it, so it declares the parameter as ``airflow.XComSequence`` and reads
an element with ``At`` or ``UnmarshalAt``, a range with ``Slice`` or ``UnmarshalSlice``, or every element with
``All``, which reads in pages. Offsets count from 0, and a negative offset or bound is an error. Registration
rejects any other parameter type there. To order a task after the loop without passing data, call ``Before`` on the
``*airflow.LoopRef`` that ``Loop`` returns: an edge that only orders cannot leave a task of the body. Loops do not
nest. See :ref:`loops-and-mapped-tasks` for when to use a loop.

.. note::

    A Python Dag can run a ``@task.stub`` task of a loop body in Go. The handler takes ``actx.Loop()`` and an
    ``airflow.XComSequence`` parameter exactly as above, and the Python side declares the loop and its gate.

Mapping a task
~~~~~~~~~~~~~~

``dag.MappedTask`` adds a task that runs once for each element of an input marked ``airflow.Expand``, as Python's
``expand()`` does. The inputs that are not marked are the same for every instance, which Python calls ``partial``:

.. code-block:: go

    func listFiles(actx airflow.Context) ([]string, error) { return []string{"a.csv", "b.csv"}, nil }

    func measure(actx airflow.Context, format string, file string) (int, error) { return 0, nil }

    func total(actx airflow.Context, sizes airflow.XComSequence) error { return nil }

    files := dag.Task(listFiles)
    sizes := dag.MappedTask(measure, airflow.Inputs(airflow.Literal("csv"), airflow.Expand(files)))
    dag.Task(total, airflow.Inputs(sizes)) // every instance's result, in map index order

``Expand`` takes a task whose result is a slice, an array or a ``map[string]T``, or an ``airflow.Literal`` of one.
An instance gets one element of a slice, or one ``airflow.Entry[V]`` of a map, whose ``Key`` is a string and whose
``Value`` is a ``V``. With more than one ``Expand``, the task runs over their cross product and the last one varies
fastest. A task that takes a mapped task's result without ``Expand`` declares the parameter as
``airflow.XComSequence``, which reads every instance's result. ``MappedTask`` is on ``*airflow.TaskGroupRef`` too. A
mapped task is not a setup, a teardown, a condition, a switch, the gate of a loop, a sensor or a task that
runs a Python provider's operator.

``Expand(files).Map(f)`` runs ``f``, a ``func(T) (U, error)``, on each element before the instance gets it. Chained
``Map`` calls run in order, and a callable that returns ``airflow.SkipTask`` skips the instance. A callable runs in
the Go bundle, once per instance. ``Expand(a).Zip(b)`` gives each instance a slice of one element from each part,
and stops at the shortest; ``.FillValue(v)`` pads the others with ``v``, which can be ``nil``.
``Expand(a).Concat(b)`` chains the sources. ``Map``, ``Zip`` and ``Concat`` need a task to read, so ``MappedTask``
panics for an ``Expand`` of a ``Literal`` that has one of them. ``Zip`` and ``Concat`` take other ``Expand``
results and read a task whose result is a slice; over a map, use ``Map``, because Python hands ``zip()`` and
``concat()`` a dict's keys and not the ``Entry`` pairs. A fill value cannot be or hold a map.

.. code-block:: go

    trimmed := func(file string) (string, error) { return strings.TrimSpace(file), nil }

    dag.MappedTask(measure, airflow.Inputs(airflow.Literal("csv"), airflow.Expand(files).Map(trimmed)))
    dag.MappedTask(compare, airflow.Inputs(airflow.Expand(old).Zip(airflow.Expand(fresh)).FillValue("")))

The method panics when the element cannot be assigned to its parameter, when a literal is not a list or a dict, when
nothing is marked ``Expand``, and when the task has the trigger rule ``airflow.TriggerRuleAlways`` over a task it
expands.

A mapped task can be in the body of a loop, through ``refine.MappedTask``. Inside the loop, ``Expand`` reads one
iteration's results, and a task of the loop that takes the mapped task's result declares an ``airflow.XComSequence``.
The terminal task of a loop can be mapped, and then ``loop.Previous`` is an ``airflow.XComSequence``. A task outside
the loop cannot expand over a task of the loop, and the method panics: outside the loop, only an
``airflow.XComSequence`` reads every iteration.

.. note::

    An instance that returns ``nil`` is an element like any other, read as ``null``, where Python's returns no value.
    When a struct parameter is filled from an element that is a JSON object, an instance fails, and is retried,
    if the object leaves out a key the struct reads, unless the field is tagged ``omitempty``. A key matches a field
    as ``encoding/json`` matches it, ignoring case. An ``Expand`` of a
    literal map reads its keys in sorted order. With 11 or more parameters, the cross product varies the arguments in
    the order of their names, so ``arg10`` comes before ``arg2``. Every instance sees the same order, so the
    instances still cover each combination once.

Triggering another Dag
~~~~~~~~~~~~~~~~~~~~~~

``airflow.TriggerDagRun`` makes a task that starts a run of another Dag. Pass it to ``dag.Task`` in place of a
function:

.. code-block:: go

    triggered := dag.Task(
        airflow.TriggerDagRun(airflow.TriggerDagRunSpec{
            DagID:             "downstream_etl",
            Conf:              map[string]any{"source": "go_etl"},
            WaitForCompletion: true,
        }),
        airflow.TaskSpec{TaskID: "trigger_downstream"},
    )
    triggered.After(loaded)

The task has no function to take an id from, so it needs a ``TaskID``, and it takes no inputs.
``TriggerDagRunSpec`` takes the options of Python's ``TriggerDagRunOperator``, such as ``Conf``,
``WaitForCompletion``, ``Deferrable``, ``PokeInterval``, ``AllowedStates``, ``FailedStates`` and
``SkipWhenAlreadyExists``. Values are sent as written, so Jinja in ``Conf`` is not rendered.

When ``Deferrable`` is unset, it follows ``[operators] default_deferrable``. A deferred task waits in the
triggerer, which needs the standard provider installed. Without it, ``WaitForCompletion`` polls from the task
and holds its worker slot.

.. _go-sdk/sensors:

Waiting for a condition
~~~~~~~~~~~~~~~~~~~~~~~

``dag.Sensor`` adds a task that calls a ``poke`` function until it reports done, as Python's sensors do. ``poke``
takes a ``Context`` and the inputs, like a task function, and returns ``(bool, error)``, or ``(V, bool, error)`` to
push ``V`` when the sensor is done. The settings are Python's, in Go casing, in an ``airflow.SensorSpec`` that goes
next to the ``TaskSpec`` and the ``Inputs``:

.. code-block:: go

    func waitForReport(actx airflow.Context) (string, bool, error) {
        path, err := actx.Client().GetVariable(actx, "report_path")
        if err != nil {
            return "", false, err
        }
        found, err := exists(actx, path)
        return path, found, err
    }

    report := dag.Sensor(waitForReport,
        airflow.TaskSpec{TaskID: "wait_for_report_file", Retries: 1},
        airflow.SensorSpec{
            Mode:         &reschedule, // airflow.SensorModeReschedule
            PokeInterval: &fiveMinutes,
            Timeout:      &sixHours,
        },
    )
    dag.Task(load, airflow.Inputs(report))

Every ``SensorSpec`` field is a pointer, and a nil field is unset and takes Python's default:

.. list-table::
   :header-rows: 1
   :widths: 24 20 56

   * - Field
     - Default
     - Meaning
   * - ``PokeInterval``
     - 60 seconds
     - The time between pokes.
   * - ``Timeout``
     - ``[sensors] default_timeout``
     - How long the sensor waits before it fails. Airflow's default is 7 days.
   * - ``Mode``
     - ``airflow.SensorModePoke``
     - ``SensorModePoke`` keeps the worker slot between pokes. ``SensorModeReschedule`` ends the run after a poke
       that is not done and frees the slot, and Airflow starts the task again, as a new process, when the next
       poke is due.
   * - ``ExponentialBackoff``
     - false
     - Makes the interval grow with each poke, with a jitter.
   * - ``MaxWait``
     - none
     - Caps the interval of a backoff. Zero is no cap.
   * - ``SoftFail``
     - false
     - Skips the task when the sensor times out, and when a poke returns a timeout error.
   * - ``NeverFail``
     - false
     - Skips the task when a poke returns an error, and when it returns a timeout error. It is exclusive with
       ``SoftFail``.
   * - ``SilentFail``
     - false
     - Logs the error of a poke and counts the poke as not done.

A sensor that times out fails without a retry, whatever its retries are. Any other error from a poke fails the task
and follows its retries. ``dag.Sensor`` and ``group.Sensor`` panic for a negative duration, a mode that is not one of
the constants, ``SoftFail`` and ``NeverFail`` both true, a second ``SensorSpec``, an input marked ``airflow.Expand``,
and a poke whose results are not ``(bool, error)`` or ``(V, bool, error)``. A ``SensorSpec`` on any other task
panics.

A Python Dag runs the same sensor as a stub task. ``airflow.Sensor(poke, spec)`` makes the body that
``airflow.TaskHandler`` takes, and the Python side declares a plain ``@task.stub``:

.. code-block:: go

    bundle.Register(airflow.TaskHandler("reports", "wait_for_report_file",
        airflow.Sensor(waitForReport, airflow.SensorSpec{Mode: &reschedule})))

A provider sensor is an ``airflow.BaseSensor`` that the constructor given to ``provider.Define`` returns, with a
``Poker`` in place of ``Execute``. It runs with Python's defaults.

.. note::

    In ``poke`` mode ``Timeout`` counts from the start of the run. In ``reschedule`` mode it counts from the first
    reschedule of the try, which Airflow records when the try's first run ends, so it does not count that run, and a
    retry starts the count again, in both modes. That is how Airflow 3.5.0 and later keep reschedules: Airflow 3.4.x
    kept them across a retry. A poke always runs at least once, even in a run that starts after the deadline, and the
    sensor fails only if that poke is not done.

.. note::

    A sensor in ``reschedule`` mode starts a new process for each poke, which resolves its arguments again, and the
    task context does not show how often it rescheduled. ``execution_timeout`` bounds each run, and a run that
    passes it fails and follows the retries, whatever ``SoftFail`` and ``NeverFail`` say. The arguments of a sensor
    are resolved once for all the pokes of a run, so a poke that needs a fresh read reads it through
    ``actx.Client()``.

.. note::

    ``SilentFail`` and ``NeverFail`` apply to the errors that a poke returns. A panic in a poke is a bug and fails
    the task, and a stop of the task, by SIGTERM or ``execution_timeout``, ends the loop at once and is never
    swallowed or skipped. A sensor that is done with a nil pointer or a nil interface pushes nothing, as Python's
    ``PokeReturnValue`` with no value does, where an ordinary task pushes ``null`` for a nil result. With
    ``ExponentialBackoff`` the first interval is about half of ``PokeInterval`` plus a jitter, no shorter than a
    second, and the formula and the jitter are Python's, so Python and Go sensors space their pokes the same way.

.. note::

    A sensor cannot be mapped, a setup, a teardown, a condition or a switch, and a task function written in Go
    cannot defer, so a long wait uses ``reschedule`` mode.

Generating Dags from data
~~~~~~~~~~~~~~~~~~~~~~~~~

A Dag is an ordinary Go value, so ``main`` can build any number of them, for example from a loop over a
configuration file. ``go-sdk/example/dynamic`` builds one Dag per entry of a ``dags.yaml`` file deployed next to
the bundle, so changing the file changes the Dags with no rebuild.

Registering Dags
~~~~~~~~~~~~~~~~

``bundle.Register`` takes the Dags, and ``Serve`` runs the bundle, so call it last in ``main``. ``Register``
checks each Dag as a whole: a cycle, an ``If`` with no ``Then``, a ``Switch`` with no ``Case``, or two Dags with
the same ``dag_id`` panic, and the Dag processor reports an import error.

A complete example
~~~~~~~~~~~~~~~~~~

``go-sdk/example/native`` has Dags that use the features of the sections above, such as a task group, a condition, a
multi-way branch, a triggered Dag run, setup and teardown tasks, a sensor, an operator, assets and callbacks.
``go-sdk/example/README.md`` lists them.

.. _go-sdk/stub-tasks:

Implementing stub tasks of a Python Dag
---------------------------------------

Here a Python Dag declares the tasks and their dependencies, and Go implements some of them. Use it when the Dag
needs something a Go Dag cannot express yet (see :ref:`go-sdk/limitations`), or to mix Python and Go tasks in
one Dag.

The Python Dag
~~~~~~~~~~~~~~

.. code-block:: python

    from airflow.sdk import dag, task


    @dag
    def simple_dag():
        @task.stub(queue="golang")
        def extract(): ...

        @task.stub(queue="golang")
        def transform(country: str, extracted: dict): ...

        transform("uk", extract())


    simple_dag()

``@task.stub`` declares a task that is implemented elsewhere, and ``queue`` sends it to the Go coordinator.

The Go side
~~~~~~~~~~~

Create a ``TaskHandler`` per stub task, naming the ``dag_id`` and ``task_id`` it implements, and register them on
the bundle:

.. code-block:: go

    func extract(actx airflow.Context) (any, error) {
        return map[string]any{"rows": 42}, nil
    }

    func transform(actx airflow.Context, country string, extracted map[string]any) error {
        actx.Logger().InfoContext(actx, "transforming", "country", country, "rows", extracted["rows"])
        return nil
    }

    func main() {
        bundle := airflow.Bundle()
        bundle.Register(
            airflow.TaskHandler("simple_dag", "extract", extract),
            airflow.TaskHandler("simple_dag", "transform", transform),
        )
        if err := bundle.Serve(); err != nil {
            log.Fatal(err)
        }
    }

The ``task_id`` must match the stub's task id, including any task group prefix. Neither id comes from the Go
function's name, so a handler can be named whatever reads best in Go.

``TaskHandler`` checks the function's signature and panics on a bad one, so a mistake stops the bundle as soon
as it starts rather than when the task first runs.

``Register`` takes any number of task handlers and Dags, so one bundle can implement the tasks of several Python
Dags and declare Dags of its own. A package can export its handlers as a ``[]airflow.Registerable`` for
``main`` to pass on with ``bundle.Register(reports.Handlers()...)``.

.. _go-sdk/arguments:

TaskFlow arguments
~~~~~~~~~~~~~~~~~~

A Python Dag that calls a stub task TaskFlow-style passes those arguments to the handler. They bind in one of two
ways.

**By position.** Each parameter after the ``airflow.Context`` takes the argument in the same position, as
``transform("uk", extract())`` fills ``country`` and ``extracted`` above.

**By name.** When the handler's only parameter after the Context is a struct, its fields take the arguments by
name:

.. code-block:: go

    type CombineInput struct {
        Region    string `arg:"region_code"`
        Threshold float64
    }

    // The Python Dag calls combine(region_code="uk", threshold=0.5).
    func combine(actx airflow.Context, input CombineInput) (any, error) {
        return nil, nil
    }

A field takes the argument whose name matches its own, ignoring case and underscores, so ``Threshold`` takes
``threshold``. An ``arg:"<name>"`` tag maps a field to a different name. A field the call does not pass keeps its
zero value, and an argument no field takes is ignored. Both are logged as a warning.

A handler whose only parameter is an ``airflow.Entry[V]`` takes it whole instead. Airflow gives each instance of a
mapped task that expands over a dict a two-item ``[key, value]`` array, and ``Entry`` decodes it into ``Key``, a
string, and ``Value``, a ``V``. A struct with an ``airflow.XComSequence`` field is refused when the handler
registers, because a sequence reaches a handler only as a parameter of its own.

Either way, an argument filled from another task, as ``extract()`` above, arrives as that task's value. An
argument the call leaves at its default needs no Go parameter, so adding a defaulted parameter to a stub does
not break the handler. An argument that cannot fill its Go type fails the task before the handler runs.

A path that a Python task returned as an ``ObjectStoragePath`` fills a parameter of type
``*airflow.ObjectStoragePathRef`` whole, including when it is the only parameter after the Context. See
:ref:`go-sdk/object-storage`.

.. note::

  A dependency drawn with ``>>`` in the Python Dag orders the tasks and passes nothing. To read a value the
  call did not pass, use ``actx.Client().GetXCom``.

Writing tasks
-------------

A task is an ordinary Go function. It works the same in both ways of using the SDK.

Its first parameter is an ``airflow.Context``, which gives it what Airflow provides:

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Method
     - Returns
   * - ``actx.Logger()``
     - An ``*slog.Logger`` that writes to the Airflow task log. See :ref:`go-sdk/logging`.
   * - ``actx.Client()``
     - An ``sdk.Client`` for Airflow Variables, Connections, XComs and the task state store. See
       :ref:`go-sdk/client`.
   * - ``actx.TaskInstance()``
     - ``TaskID`` (including any task group prefix), ``MapIndex`` (``nil`` for an unmapped task),
       ``ExpandedTICount`` (how many instances a mapped task expanded into, ``nil`` for an unmapped task),
       ``TryNumber``, ``MaxTries`` (as Airflow sends it, and Airflow raises it when a task is cleared),
       ``StartDate`` (in UTC; the first start of a task that resumed after a deferral) and ``DagRun``, the same
       Dag run as ``actx.DagRun()``. ``DagID`` and ``RunID`` are deprecated: read them from ``DagRun``, where
       the Dag run is stored once. The two flat fields stay until the next major release.
   * - ``actx.DagRun()``
     - The Dag run of ``actx.TaskInstance().DagRun``. ``DagID``, ``RunID``, ``RunAfter``, ``RunType`` (an
       ``airflow.DagRunType`` such as ``airflow.DagRunTypeManual``), ``Conf`` (empty when no configuration was
       supplied), ``ClearNumber`` (how many times the run was cleared, 0 for a run never cleared), and the
       ``*time.Time`` fields ``LogicalDate``, ``DataIntervalStart`` and ``DataIntervalEnd`` (``nil`` when the run has
       no such value, such as a manual run), ``StartDate`` and ``PartitionDate``. ``PartitionKey``,
       ``TriggeringUserName`` and ``Note`` are ``*string`` fields, ``nil`` when the run has none. ``Note`` is the
       note as the task started: it does not show a note set since, by anyone, so a retry sees the note as it was
       when the retry started.
   * - ``actx.Loop()``
     - The iteration of a task in a loop and the previous iteration's result. See :ref:`loops-and-mapped-tasks`
       and the loop section above.
   * - ``actx.OutletEvents(asset)``
     - The accessor that attaches an extra, partition keys or alias events to an outlet of the task. See
       :ref:`go-sdk/assets-and-schedules`.
   * - ``actx.TriggeringAssetEvents(asset)``
     - The events that caused the Dag run of a task that an asset schedule started. See
       :ref:`go-sdk/assets-and-schedules`.

``airflow.Context`` is a ``context.Context``, so pass it to a client call or to ``http.NewRequestWithContext``. Its
``Done()`` fires when Airflow stops the task, so long-running work can stop cleanly. Cleanup that must outlive
that runs under ``context.WithoutCancel(actx)``. A helper that takes a plain ``context.Context`` gets the
``airflow.Context`` back with ``airflow.FromContext``.

When the task runs past its ``execution_timeout``, ``Done()`` fires with ``sdk.TaskTimeout`` as the cause, so
``errors.Is(context.Cause(actx), sdk.TaskTimeout)`` tells a timeout from Airflow stopping the task. The task then
has :ref:`core.killed_task_cleanup_time <config:core__killed_task_cleanup_time>` seconds to clean up and return.
It fails with the timeout whatever it returns, and retries if it has retries. A value it returns after the timeout
is not pushed as an XCom. A task that has not returned by then is reported as timed out and its process is stopped.
As in Python, only the task function counts against the timeout: reading its arguments from upstream XComs,
pushing its return value and skipping downstream tasks do not.

``Conf`` is a ``map[string]any`` whose values follow the :ref:`XCom type mapping <go-sdk/types>`. Use a map lookup
or ``len`` to check for configuration entries, or :ref:`read the conf into a struct <go-sdk/dag-run-conf>` with
typed fields.

A value the task returns becomes its ``return_value`` XCom. A function that returns only ``error`` pushes nothing.
A nil pointer or nil interface stores null. A nil slice or map is pushed as an empty one, which stores an empty
list or mapping, or an empty string for a ``[]byte``. A nil slice or map whose type has its own ``MarshalJSON``
or ``MarshalText`` method is not replaced, so that method decides what is stored. A nil ``json.RawMessage``
stores null.
A task whose ``TaskSpec`` sets ``DoXComPush`` to false pushes nothing, and a condition from ``dag.If`` or
``dag.Switch`` still skips its tasks. A ``TaskHandler`` always pushes, because the runtime does not read the
``do_xcom_push`` of a task of a Python Dag.
A non-nil ``error``, or a panic, fails the task, and retries it if the task has retries.

A task that returns ``airflow.SkipTask``, or an error that wraps it, ends as skipped, as Python's
``AirflowSkipException`` does. It is not retried and pushes nothing, and the tasks after it follow their trigger
rules. The function of ``airflow.Until`` is a task too: one that returns ``airflow.SkipTask`` ends its gate as
skipped, and Airflow starts no further iteration.

A task that Airflow resumes with a ``next_method`` fails before it runs; only a deferrable ``airflow.TriggerDagRun``
resumes. It retries if the task has retries, and the retry starts the task from the beginning.

``airflow.SetRenderedMapIndex(actx, label)`` labels the task instance in the Airflow UI in place of its map index,
as Python's ``map_index_template`` does. The server refuses an empty label, and its refusal is the error returned.
``TaskSpec.MapIndexTemplate`` is deprecated and has no effect, because nothing renders its Jinja template for a Go
task. Any method that adds a task logs a warning for it and drops the value.

The Context stores the Dag run once, as ``TaskInstance().DagRun``. ``actx.DagRun()`` and ``actx.TaskInstance()``
return shallow copies, so writing to a field of one changes nothing the other returns, except through what they
share, the ``Conf`` map and the pointer fields such as ``StartDate`` and ``Note``, which a task must not write
through.

``airflow.NewContext`` builds a Context, so a unit test calls a task as an ordinary function. Pass the same Dag
run in the ``DagRun`` field of the task instance and as the last argument, or leave the field ``nil`` as code
written for the 1.0.0 release does. With ``nil``, ``DagRun()`` returns exactly what was passed, and the flat
``DagID`` and ``RunID`` stay as passed. With the field set, ``NewContext`` panics, naming the field, when it
differs from a last argument that is not the zero value. The ``TaskInstance()`` of the Context is not equal to
the task instance passed in, because its ``DagRun`` points at the stored Dag run, so a test that compares them
sets ``DagRun`` on the expected value:

.. code-block:: go

    actx := airflow.NewContext(
        t.Context(), slog.Default(), fakeClient,
        airflow.TaskInstance{TaskID: "transform", TryNumber: 1},
        airflow.DagRun{DagID: "simple_dag", RunID: "run1"},
    )
    require.NoError(t, transform(actx, "uk", map[string]any{"rows": 42}))

.. _go-sdk/operators:

Writing operators
~~~~~~~~~~~~~~~~~

An operator is the Go form of a Python ``BaseOperator``: a struct with an ``Execute`` method, declared under the
Python class path that Airflow shows as the task type. Use one when a task needs more than a function: arguments
that Airflow renders as Jinja templates, steps before and after ``Execute``, or cleanup when the task is stopped.
A task function and a ``TaskHandler`` run through the same steps, the ``assets`` one included, and have no
``PreExecute``, ``PostExecute`` or ``OnKill``. The ``onExecute`` step runs for a task function; a ``TaskHandler`` of a
``@task.stub`` task has no task callbacks to run there.

.. code-block:: go

    type EchoArgs struct {
        Message  airflow.Templated[string] `airflow:"message,required"`
        Attempts int                       `airflow:"attempts,required"`
        Note     *string                   `airflow:"note"`
    }

    type Echo struct{}

    func (Echo) Execute(actx airflow.Context, args EchoArgs) (string, error) {
        return args.Message.Value(), nil
    }

    var NewEcho = provider.Define(
        provider.Meta{Module: "example.operators", ClassName: "Echo"},
        func() airflow.Operator[EchoArgs, string] { return Echo{} },
    )

    dag.Task(NewEcho(EchoArgs{Message: airflow.Of("run on {{ ds }}"), Attempts: 3}), airflow.TaskSpec{TaskID: "echo"})

``provider.Define`` takes the class path and a function that makes the operator, and returns the function that makes
a task. Every exported field of the argument struct has an ``airflow`` tag with the name of the Python
argument. A struct embedded by value, with no tag, is flattened, and its fields are arguments too, as
``encoding/json`` promotes them; this is a convention of this SDK, and an embedded pointer is refused. A field is
``required``, or it is a pointer, a slice or a map that an argument can leave out. An ``airflow.Templated`` field is
always ``required``: make it with ``airflow.Of`` for a value, or ``airflow.ResultOf`` for the result of another
task, which also makes that task an upstream of this one. That task has to be in the same Dag, return a value
that fits the field, and not be mapped or in a loop that the operator's task is outside of. Add the task with
``DagRef.Task`` or ``TaskGroupRef.Task``; it needs a ``TaskID`` and takes no ``airflow.Inputs``.

The runtime makes a new operator for each run, and takes these steps in order. Each logs ``Operator step`` with its
name:

#. ``resolve`` and ``construct`` make the operator and fill the argument struct.
#. ``render`` sends every template field that the call set with ``airflow.Of`` to Airflow, which renders it with the
   context of a Python task. The task fails with Airflow's message when a template does not render.
#. ``assets``, for a task that lists an inlet or an outlet, looks up each inlet reference and has Airflow check that
   none of the task's assets is inactive (see :ref:`go-sdk/assets-and-schedules`). A task with neither logs no such
   step.
#. ``preExecute`` calls ``PreExecute``, when the operator has it.
#. ``onExecute`` runs the task's ``OnExecuteCallback`` functions. It is logged only when the task has one, it is not
   under ``execution_timeout``, and it fails nothing.
#. ``execute`` calls ``Execute``. Only this step counts against ``execution_timeout``.
#. ``postExecute`` calls ``PostExecute`` with the result, when the operator has it.
#. ``push`` pushes the result as the ``return_value`` XCom.

An error or a panic in a step fails the task, and retries it if the task has retries, except that an error that
wraps ``airflow.SkipTask`` skips the task instead, and an inactive asset fails it without a retry. No later step
runs, and nothing is pushed. A result is pushed as a task function's is, a nil pointer included. An operator whose
result type is ``struct{}`` pushes nothing, and so does a task whose ``TaskSpec`` sets ``DoXComPush`` to false.

``PreExecute``, ``PostExecute`` and ``OnKill`` are optional interfaces, found by their method names. A method with
the name but another signature is ignored, and the runtime logs a warning. Check it at compile time:

.. code-block:: go

    var _ airflow.PostExecuter[EchoArgs, string] = Echo{}

``OnKill(ctx context.Context)`` runs once when the task is stopped, either because ``execution_timeout`` passed or
because Airflow asked the runtime to stop, for example when someone marks the task instance failed. The context of
``Execute`` is cancelled first, so ``Execute`` can return, and ``OnKill`` runs beside it to stop work that the
operator started elsewhere. Its context keeps the values of the task, so ``airflow.FromContext`` works, and it ends
after 30 seconds. It ends sooner only when ``AIRFLOW__CORE__KILLED_TASK_CLEANUP_TIME`` is set in the worker's
environment to a shorter number of seconds, because Airflow does not pass that setting to the runtime. The runtime
waits for ``OnKill`` before it reports the task, and an error or a panic in it does not change the outcome. A task of
a Python Dag run by a ``TaskHandler`` has no ``OnKill``.

.. note::

    ``OnKill`` runs on its own goroutine, beside ``Execute``, and can run before ``Execute`` stored anything. Guard
    what both of them touch with a mutex or an atomic value, and check it for nil. When the supervisor stops a
    task after too many failed heartbeats, it sends ``SIGKILL`` five seconds after ``SIGTERM``, which cuts ``OnKill``
    short. When the API server refuses a heartbeat, for example because someone marked the task instance failed, the
    delay is ``core.killed_task_cleanup_time``. As for a task function, a value that ``Execute`` returns after a
    ``SIGTERM`` is pushed with the task's cancelled context, so the push fails and the task fails. Python succeeds
    and pushes it. Set ``DoXComPush`` to false, or return an error, for an operator that expects to be stopped.

.. note::

    Template fields are rendered by Airflow's Python sidecar with the built-in context only. ``user_defined_macros``,
    ``template_ext`` files and the Dag's ``params`` defaults are not there, only the run conf is, and the rendered
    value is a string. A field that holds no string comes back unchanged, and the value of an ``airflow.ResultOf``
    argument is passed as it is and not rendered. A rendered string has to decode into the field's type. Airflow shows
    the rendered fields of the task instance in the Rendered Template tab.

.. note::

    A ``time.Duration`` argument is written as a number of seconds and a ``time.Time`` as an RFC 3339 string in UTC,
    and Airflow converts both back for Python. Only a field of exactly that type, or a pointer to it, is converted.
    A value that holds one anywhere else that ``encoding/json`` would write, such as a map, a slice, a struct or an
    ``any``, is refused when the task is added. A field that ``encoding/json`` skips, and a value with its own
    ``MarshalJSON`` or ``MarshalText``, are not looked into. A required ``*time.Duration`` must not be nil.
    An operator task needs an Airflow whose Execution API version is 2027-02-28 or later, because the runtime reads
    its arguments from the ``provider_operator`` of the run context.

.. _go-sdk/python-operators:

Running a Python provider's operator
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A Go Dag can run an operator that a Python provider defines, such as ``BashOperator``. Add it with
``airflow.UseOperator``, which takes the Python class path and the arguments under their Python names:

.. code-block:: go

    dag.Task(
        airflow.UseOperator("airflow.providers.standard.operators.bash.BashOperator", map[string]any{
            "bash_command": "echo {{ ds }}",
            "env":          map[string]any{"STAGE": "prod"},
            "append_env":   true,
        }),
        airflow.TaskSpec{TaskID: "shell"},
    )

An argument is a JSON value, a ``time.Duration`` (written as seconds), a ``time.Time`` (written as an RFC 3339
string in UTC), or the ``*airflow.TaskRef`` that ``Task`` returned for another task, as the whole argument. That
task becomes an upstream of this one and its result is the argument. A ``time.Duration`` and a ``time.Time``
convert only as a whole argument, and a ``*TaskRef`` inside a map, a slice or a struct is refused. So is an
``airflow.ObjectStoragePath`` at any depth: the worker passes a literal to the operator as JSON, so the operator
would get a dict and not a path. Pass the text of the path as a string.

If the class is a sensor, add it with ``airflow.UseSensor``, which takes the same arguments, or set
``IsSensor: true`` in the ``provider.Meta`` of a binding. Airflow then holds a task of it that reschedules until
its next poke, as it does for a Python sensor; a task added without that has no check that holds it until its next
poke. The settings of the sensor, such as ``poke_interval`` and ``mode``, are arguments, and the Python worker
applies them.

To check the arguments when the Dag is built, declare a binding: ``provider.Define`` with a nil constructor takes
the same argument struct as an operator of your own, and returns the function that makes the task.

.. code-block:: go

    type BashArgs struct {
        BashCommand airflow.Templated[string] `airflow:"bash_command,required"`
        AppendEnv   *bool                     `airflow:"append_env"`
    }

    var Bash = provider.Define[BashArgs, any](
        provider.Meta{Module: "airflow.providers.standard.operators.bash", ClassName: "BashOperator"}, nil,
    )

    dag.Task(Bash(BashArgs{BashCommand: airflow.Of("echo {{ ds }}")}), airflow.TaskSpec{TaskID: "shell"})

Airflow runs such a task on a Python worker, not in Go: it builds the operator from its class path and the
arguments, renders the template fields as for any Python operator, runs it, and pushes its ``return_value`` XCom.
The provider has to be installed on that worker. The task goes to the queue of its own ``TaskSpec``, or to
``[operators] default_queue``, and not to the queue of the Dag, which routes to the coordinator of this SDK. A task
that reaches the Go runtime by mistake fails without a retry.

An operator that Python implements applies the arguments and ``ExecutionTimeout``, and Airflow itself applies the
other settings it reads from the Dag, such as ``Retries``, ``Pool``, ``TriggerRule`` and ``Queue``. The task
cannot be mapped, a condition or a switch, takes no ``airflow.Inputs``, and takes the result of a mapped task, or of
a loop from outside it, in no argument. ``DagRef.Task`` and ``TaskGroupRef.Task`` panic when the ``TaskSpec`` sets
a field that the worker would ignore: ``DoXComPush``, ``MapIndexTemplate``, ``EmailOnFailure``, ``EmailOnRetry``,
``Inlets``, ``Outlets`` and the five ``On*Callback`` fields.

.. note::

    Only a template field of the Python operator takes the result of another task. ``UseOperator`` cannot know which
    fields those are, and writes none, so a result in another argument fails the task when it starts, without a
    retry, and so does a wrong class path or argument name. A binding's ``airflow.Templated`` fields are the
    template fields.

.. note::

    An argument that is set is written, even when it equals the default of the Python operator, and an argument
    left out takes the Python default. The keyword arguments of ``UseOperator`` reach the constructor as they
    are, so a ``do_xcom_push`` key takes effect on the worker, and a ``task_id`` key fails the task. They are
    written in the order of their names.

.. _go-sdk/hooks:

Hooks
~~~~~

A hook turns an Airflow connection into a client of a library, as a Python hook's ``get_conn()`` does. Embed
``airflow.Hook`` in a struct, set its ``ConnID``, and implement ``airflow.ConnHook[C]``, whose ``Conn`` returns the
client:

.. code-block:: go

    type DBHook struct{ airflow.Hook }

    var _ airflow.ConnHook[*sql.DB] = (*DBHook)(nil)

    func NewDBHook(connID string) *DBHook {
        return &DBHook{airflow.Hook{ConnID: connID, ConnTypes: []string{"postgres"}}}
    }

    func (h *DBHook) Conn(actx airflow.Context) (*sql.DB, error) {
        conn, err := h.Connection(actx)
        if err != nil {
            return nil, err
        }
        return sql.Open("pgx", conn.GetURI().String())
    }

``Hook.Connection`` reads the connection with ``actx.Client().GetConnection``, once for each hook: while
``ConnID`` is unchanged, a later call returns the same connection, and a failed read is tried again by the next call.
It returns a copy, so changing its
``Login``, ``Password`` or ``Extra`` does not change what the hook returns next. A missing connection returns an
error that wraps ``sdk.ConnectionNotFound``, and an empty ``ConnID`` is an error. ``ConnTypes`` lists the Python
``conn_type`` values the hook accepts, and ``Connection`` does not read it. A hook is safe for concurrent use, and
must not be copied once it has read.

.. note::

    The supervisor masks the password and the ``extra`` field of the connection in the task log, each as one string.
    A value that a hook derives from ``extra``, such as one key of it, is not masked.

.. _go-sdk/dag-run-conf:

Reading the Dag run conf
~~~~~~~~~~~~~~~~~~~~~~~~

Reading ``Conf`` directly gives the value of a key as an ``any``, so a task that reads several keys asserts a Go
type per key. ``UnmarshalConf`` reads the conf into a struct with typed fields instead:

.. code-block:: go

    type etlConf struct {
        TargetTable string
        Limit       int
        Since       time.Time
    }

    func load(actx airflow.Context) error {
        etl := etlConf{Limit: 100}
        if err := actx.DagRun().UnmarshalConf(&etl); err != nil {
            return err
        }
        ...
    }

For a run triggered with the conf ``{"target_table": "sales", "since": "2024-01-31T00:00:00Z"}``,
``etl.TargetTable`` is ``"sales"``, ``etl.Since`` is that date, and ``etl.Limit`` stays ``100``.

For how keys match fields and when it returns an error,
see `DagRun.UnmarshalConf <https://pkg.go.dev/github.com/apache/airflow/go-sdk/sdk#DagRun.UnmarshalConf>`__.

.. _go-sdk/previous-dag-run:

Reading the previous successful Dag run
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``airflow.GetPreviousSuccessfulDagRun(actx)`` returns the most recent earlier run of the same Dag that succeeded,
as Python's ``prev_start_date_success``, ``prev_end_date_success``, ``prev_data_interval_start_success`` and
``prev_data_interval_end_success`` give it:

.. code-block:: go

    prev, err := airflow.GetPreviousSuccessfulDagRun(actx)
    if err != nil {
        return err
    }
    if prev == nil || prev.DataIntervalEnd == nil {
        // No earlier run, or one without a data interval: load everything.
        return loadAll(actx)
    }
    return loadSince(actx, *prev.DataIntervalEnd)

The result has the ``*time.Time`` fields ``DataIntervalStart``, ``DataIntervalEnd``, ``StartDate`` and
``EndDate``, each ``nil`` when Airflow has no value for it. Airflow picks the run of the same Dag with the
latest logical date before this run's whose state is success, of any run type, so a manual run with a logical
date counts and a run in any other state is skipped.

The result is ``nil`` with no error for a first run, for a Dag run without a logical date, and when no earlier
run succeeded. In Python, ``prev_start_date_success`` and ``prev_end_date_success`` are ``None`` then, and the
two ``prev_data_interval_*_success`` keys are absent when the run has no logical date.

Each call asks Airflow again. A client that cannot read it, such as a fake client passed to
``airflow.NewContext``, returns an error and not ``nil``, because ``nil`` would say there is no previous run. The
reading belongs to ``sdk.DagRunClient``, which is not part of ``sdk.Client``, so a fake that implements
``sdk.Client`` keeps compiling.

.. _go-sdk/dag-run-note:

Setting the Dag run note
~~~~~~~~~~~~~~~~~~~~~~~~

``airflow.UpdateDagRunNote(actx, note)`` sets the note of the task's Dag run, as Python's ``update_dagrun_note``
does. The note shows in the Airflow UI with no author. A note replaces the one the run has, and an empty note
removes it:

.. code-block:: go

    if err := airflow.UpdateDagRunNote(actx, "loaded 3 rows"); err != nil {
        return err
    }

A note has at most 1000 characters, counted in Unicode code points as Python counts them, so one emoji counts
once. It must be valid UTF-8. The call returns an error and sends nothing for a longer note or an invalid
one, with the text ``UpdateDagRunNote: the note has 1001 characters; Airflow takes a note of at most 1000``
or ``UpdateDagRunNote: the note is not valid UTF-8; the supervisor cannot decode it``. A NUL is sent unchanged.
A refusal by Airflow, or a transport failure, comes back as the error of the call.

``actx.DagRun().Note`` is the note as the task started. It does not show a note set since, including one the task
set, so a retry sees the note as it was when the retry started.

.. _go-sdk/callbacks:

Callbacks and deadline alerts
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A Dag and a task can name callbacks, which Airflow calls when a Dag run or a task instance ends and, for a task,
when it starts. Each entry of a callback list is either an ``airflow.CallbackFunc``, a Go function that the Go runtime
calls, or a ``python.CallbackRef``, which names a Python callback that Airflow calls as it calls one of a Python Dag:

.. code-block:: go

    func page(ctx airflow.CallbackContext) error {
        ctx.Logger().Info("run failed", "reason", ctx.Reason())
        return nil
    }

    dag := airflow.Dag("etl", airflow.DagSpec{
        OnFailureCallback: []airflow.Callback{
            airflow.CallbackFunc(page),
            python.CallbackRef("my_plugin.alerts.notify", python.Kwargs{"channel": "#etl"}),
        },
        Deadline: []airflow.DeadlineAlert{{
            Reference: deadline.DagRunQueuedAt(),
            Interval:  time.Hour,
            Callback:  python.CallbackRef("my_plugin.alerts.notify", python.Kwargs{"channel": "#late"}),
        }},
    })
    dag.Task(load, airflow.TaskSpec{
        OnRetryCallback: []airflow.Callback{airflow.CallbackFunc(page)},
    })

A Dag takes ``OnSuccessCallback`` and ``OnFailureCallback``. A task takes ``OnExecuteCallback``,
``OnSuccessCallback``, ``OnFailureCallback``, ``OnRetryCallback`` and ``OnSkippedCallback``. The callbacks of a list
run in the order listed, and one that returns an error or panics is logged and the next still runs.

Where a function runs depends on what ends:

* A task's own callbacks run in the process of the task. ``OnExecuteCallback`` runs after the task's pre-execute hook
  and before its function, and again when a deferred task resumes. The callbacks of the state the task ended in run
  after the Go runtime has sent that state, so a callback cannot change it. ``OnExecuteCallback`` gets the task's
  own client; the callbacks of a state get a new client without the task's assets.
  Airflow stops the process once ``[core] task_success_overtime`` has passed, which ends a callback still running.
  For ``OnExecuteCallback`` the ``python.CallbackRef`` entries of the task run before its Go functions, and for the
  callbacks of a state they run after them.
* The callbacks of a Dag run, and of a task that Airflow ended itself, such as one that lost its heartbeat, run in the
  Dag processor, in a process that the bundle starts just for them. Their client reads Variables, Connections and
  XComs, and a call that would change something returns an error.
* A ``python.CallbackRef`` runs in Python, in the process Airflow uses for the callbacks of a Python Dag.

A ``CallbackContext`` is a ``context.Context`` that is cancelled when Airflow asks the process to stop. Its
``Source`` says what the callback is for, and ``TaskInstance``, ``DagRun``, ``ErrorMessage``, ``Reason`` and
``MissedDeadline`` return what applies to that source and nothing for any other:

.. list-table::
   :header-rows: 1
   :widths: 25 12 13 12 12 12 14

   * - Callback
     - ``Source``
     - ``TaskInstance``
     - ``DagRun``
     - ``ErrorMessage``
     - ``Reason``
     - ``MissedDeadline``
   * - A task's own run
     - ``task``
     - set
     - none
     - the failure of a failed or retried task
     - empty
     - none
   * - A task that Airflow ended
     - ``task``
     - set
     - none
     - why Airflow ended it
     - empty
     - none
   * - A Dag run that ended
     - ``dag``
     - none
     - set
     - empty
     - why the run ended
     - none
   * - A missed deadline
     - ``deadline``
     - none
     - set
     - empty
     - empty
     - set

The Dag run of a task callback is ``TaskInstance().DagRun``. Airflow sends none for a task it ended in the triggerer,
so it is nil there. A Dag callback has the reason Airflow gives, such as ``success``, ``task_failure`` or
``all_tasks_deadlocked``.

The callbacks of a task's own run run in the task's process after the Go runtime has sent the state. A task that
failed, is retried or is skipped keeps its state in the supervisor until the process exits, so it stays ``running`` in
Airflow until its callbacks finish, and they share ``[core] task_success_overtime``. A task that succeeded is already
recorded as ``success``.

Every task of a Dag declared in Go tells Airflow what it is when it starts, which costs one round trip to the
supervisor. Python listeners, such as the OpenLineage listener, then see the task as they see a Python task.

.. note::

  * ``ctx.AsContext()`` returns an ``airflow.Context`` on the callback's own client and logger, for what takes one:
    ``Hook.Connection`` and the methods of an ``airflow.ObjectStoragePath`` that read or write. The rules of the
    client are unchanged, so a callback that runs outside a task's own run reads only. ``TaskInstance`` of that
    context is set for a task callback and empty for a Dag or a deadline callback.
  * A callback has no access to the asset accessors, which are inlet events, the asset state store, outlet events
    and triggering asset events. They take the assets of a task's run, which a callback does not have. A Python
    callback gets the whole context of the task and can read them.
  * A callback that fails never changes the state of a task or a Dag run, and one that is stopped is logged.
  * ``ErrorMessage`` holds the text of the error that failed or retried the task, and is empty when Airflow sent none.
  * A Dag callback gets no Dag run when Airflow sent none, and a task that ended in the triggerer gets a task
    instance whose ``DagRun`` is nil.
  * ``DagSpec.Deadline`` takes ``python.CallbackRef`` and ``python.AsyncCallbackRef`` callbacks. An
    ``airflow.CallbackFunc`` is refused, and so is a negative ``Interval``, which Airflow's Dag processor does not
    accept for a Dag declared in Go.
  * ``deadline.FixedDatetime`` keeps microseconds, and takes times from the year 1 up to 9999-12-31
    23:59:59.999984 UTC.
  * ``EmailOnFailure`` and ``EmailOnRetry`` have no effect. Send the email from a failure callback with
    ``python.CallbackRef``.

For the fields and the rules for each value, see the
`API reference <https://pkg.go.dev/github.com/apache/airflow/go-sdk/airflow>`__.

.. _go-sdk/client:

The ``sdk.Client``
~~~~~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Method
     - Description
   * - ``GetVariable(ctx, key)``
     - The Variable as a string.
   * - ``UnmarshalJSONVariable(ctx, key, pointer)``
     - Decodes a JSON Variable into the pointer.
   * - ``SetVariable(ctx, key, value, description)``
     - Stores a Variable, replacing any existing value. Values are strings, so encode structured data, for
       example with ``json.Marshal``.
   * - ``DeleteVariable(ctx, key)``
     - Removes a Variable.
   * - ``GetConnection(ctx, connID)``
     - A ``Connection`` with ``ID``, ``Type``, ``Host``, ``Port``, ``Login``, ``Password``, ``Path`` and ``Extra``,
       and a ``GetURI()`` helper.
   * - ``GetXCom(ctx, dagID, runID, taskID, mapIndex, key, nil)``
     - An XCom value, as an ``any``, or ``nil`` when none was pushed. A ``nil`` ``mapIndex`` reads the task's
       result: its value, or for a mapped task the values of all its instances in a ``[]any`` ordered by map
       index. A map index reads one instance of a mapped task; one that selects no task instance reads ``nil``.
       See :ref:`go-sdk/types`.
   * - ``PushXCom(ctx, ti, key, value)``
     - Publishes an XCom value. ``nil``, including a nil slice or map, stores null.
   * - ``TaskStateStore()``
     - This task instance's key/value store. See :ref:`go-sdk/task-state-store`.

A missing Variable, Connection or task state value returns an error that wraps ``sdk.VariableNotFound``,
``sdk.ConnectionNotFound`` or ``sdk.TaskStateNotFound``, so test for it with ``errors.Is``.

``sdk.Client`` is made of ``VariableClient``, ``ConnectionClient``, ``XComClient`` and ``TaskStateStoreClient``,
so a helper can take only the one it needs, and a test can pass a fake.

.. note::

   A value from a secrets backend, such as an ``AIRFLOW_VAR_*`` environment variable, still wins over the
   stored value when the Variable is read back. ``SetVariable`` with an empty description clears the existing
   description.

.. _go-sdk/task-state-store:

Task state store
~~~~~~~~~~~~~~~~

The task state store is a per-task-instance key/value store, scoped to the Dag, run, task and map index, but not
the try number, so a value written by one attempt is still readable by the next. It survives worker crashes and
retries, which makes it a good place to record an external job id or a checkpoint. See
:doc:`/core-concepts/task-state-store` for the concept.

.. code-block:: go

    func runSparkJob(actx airflow.Context) error {
        store := actx.Client().TaskStateStore()

        var jobID string
        stored, err := store.Get(actx, "job_id")
        switch {
        case errors.Is(err, sdk.TaskStateNotFound):
            if jobID, err = submitSparkJob(actx); err != nil {
                return err
            }
            if err := store.Set(actx, "job_id", jobID, sdk.WithRetention(sdk.NeverExpire)); err != nil {
                return err
            }
        case err != nil:
            return err
        default:
            jobID = stored.(string)
        }

        return waitForSparkJob(actx, jobID)
    }

The store has ``Get``, ``UnmarshalJSONValue`` (decodes the value into a pointer), ``Set``, ``Delete``
and ``Clear``.

* A value must be JSON, and not ``nil``. It is stored as ``encoding/json`` writes it, so a ``time.Time`` becomes
  an RFC 3339 string and a ``[]byte`` a base64 string, and ``UnmarshalJSONValue`` reads them back. A float stays
  a float, even a whole number such as ``5.0``, except in the cases that
  `PushXCom <https://pkg.go.dev/github.com/apache/airflow/go-sdk/sdk#XComClient.PushXCom>`__ describes. A
  non-finite float is refused before it is sent.
* ``Set`` without options keeps the key for ``[state_store] default_retention_days``.
  ``sdk.WithRetention(d)`` keeps it for a positive ``time.Duration``, and ``sdk.NeverExpire`` keeps it forever.
* ``[workers] state_store_backend`` is not used by the task state store of a Go task, so values are always stored in
  the database; the asset state store does use it. A key a Python task's backend offloaded reads back as the
  backend's reference marker; a value the backend kept in the database reads back as-is.

.. _go-sdk/resumable-jobs:

Resumable jobs
~~~~~~~~~~~~~~

A task that starts a job in an external system and waits for it loses the job when its worker dies, and the retry
starts a second one. ``airflow.ExecuteResumable`` runs the job so that a retry finds it again. It is the Go form
of Python's ``ResumableJobMixin``, and a task that runs it shows the same durable execution banner on its logs
page. See :ref:`concepts-resumable-tasks` for the concept.

The job implements ``airflow.ResumableJob[ID]``, where ``ID`` is the type of the job's ID:

.. code-block:: go

    type sparkJob struct{ cluster string }

    func (j sparkJob) SubmitJob(actx airflow.Context) (string, error) { return startApp(actx, j.cluster) }
    func (sparkJob) JobStatus(actx airflow.Context, id string) (string, error) { return appState(actx, id) }
    func (sparkJob) IsJobActive(status string) bool    { return status == "SUBMITTED" || status == "RUNNING" }
    func (sparkJob) IsJobSucceeded(status string) bool { return status == "FINISHED" }
    func (sparkJob) PollUntilComplete(actx airflow.Context, id string) error { return waitForApp(actx, id) }
    func (sparkJob) JobResult(actx airflow.Context, id string) (any, error)  { return appOutput(actx, id) }

    func runSpark(actx airflow.Context) (any, error) {
        return airflow.ExecuteResumable(actx, sparkJob{cluster: "prod"}, airflow.ExternalIDKey("spark_app_id"))
    }

On the first try ``ExecuteResumable`` submits the job, stores its ID in the task state store, waits for the job and
returns its ``JobResult``, which a task function returns as its XCom. On a retry it reads the stored ID and asks
for the status of the job, and the status decides:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - The stored job is
     - The retry
   * - Active (``IsJobActive``)
     - Waits for it with ``PollUntilComplete``, then returns its ``JobResult``.
   * - Succeeded (``IsJobSucceeded``)
     - Returns its ``JobResult`` without waiting.
   * - Neither
     - Asks ``ResumeFailedJob`` to resume it, when the job implements ``airflow.FailedJobResumer[ID]``, and
       otherwise submits a new job.

A job that implements ``ResumeFailedJob(actx, id, status) (*ID, error)`` returns the ID to wait for, which is
the stored ID when the engine resumed the job under it, or ``nil`` to submit a new job. The options of
``ExecuteResumable`` are:

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Option
     - Effect
   * - ``ExternalIDKey(key)``
     - The task state key of the ID. The default is ``remote_job_id``.
   * - ``NotDurable()``
     - Stores no ID, so every try submits a new job.
   * - ``NoResumeOnRetry()``
     - Submits a new job for a failed one, without asking ``ResumeFailedJob``.
   * - ``ResumeStatusChecks(n)``
     - How many times the status is read after ``ResumeFailedJob`` returned an error, to see whether the resume
       went through. The default is 3.
   * - ``ResumeStatusCheckInterval(d)``
     - The time between those reads. The default is 10 seconds.

.. note::

    ``ID`` is any type that encodes to JSON and not to null. It is stored as ``encoding/json`` writes it, and a
    retry decodes it back into ``ID``, so a concrete type such as ``string`` or a struct comes back as the same
    type. An ``ID`` of type ``any`` comes back as the decoder gives it, which is a ``float64`` for a number.
    An ID that encodes to null makes the try fail after the job started, with the error of the store.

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

    ``JobResult`` may be called without ``PollUntilComplete`` in the same process, because a retry that finds the
    job succeeded calls it alone. ``ExecuteResumable`` never cancels the external job when the task is stopped:
    ``PollUntilComplete`` should return when ``actx`` is done, and a retry reconnects to a job that is still
    active. The wait between the status reads of ``ResumeStatusChecks`` is not cut short by a stop, as Python's
    is not.

.. note::

    The record has one entry for each try of one task instance, so two jobs in one task need two keys, and the
    second job's entry replaces the first's for the same try. A task that is not durable has no record. The record
    names the previous job when a try replaces or resumes one under another ID, including an ID of ``0`` or an
    empty string, which Python's mixin leaves out. A failed write of the record is logged and does not fail
    the task, and a record that cannot be read is not rewritten.

.. _go-sdk/object-storage:

Object storage
~~~~~~~~~~~~~~

``airflow.ObjectStoragePath`` is the Go form of Python's ``ObjectStoragePath``: the location of an object in a store,
such as ``s3://aws_default@bucket/key``. It is a value. Building one reads nothing and needs no connection, so a Dag
can build it when it is parsed:

.. code-block:: go

    base := airflow.ObjectStoragePath("s3://aws_default@airflow-tutorial-data/")
    report := base.Join("reports", "2026-12-24.json")
    // report.String() is s3://aws_default@airflow-tutorial-data/reports/2026-12-24.json
    other := airflow.ObjectStoragePath("s3://bucket/key", airflow.WithConnID("reports_default"))

The URL is ``scheme://[conn_id@]container/key``. The text before the last ``@`` of the authority is the Airflow
connection that gives access, and a path without one names no connection. An absolute path such as ``/tmp/x``, or
``file:///tmp/x``, is a file on the machine that runs the task. ``WithConnID`` replaces the connection of the URL.
An empty one is a connection of its own, as in Python, which writes it as ``""``: the text of the path has no ``@``
for it, and only the envelope carries it, so ``ConnID`` reads ``""`` for it and for no connection.
``WithStorageOptions`` sets the options of the storage service, which must be JSON: a
number must fit in 64 bits, a key or a string that is not valid UTF-8 panics naming the option, because JSON would
write other text, and the keys ``conn_id`` and ``protocol`` are refused, because Python's
``ObjectStoragePath`` takes them as arguments of its own and cannot read a path that has them in its options.
``Protocol``, ``ConnID``, ``Container``, ``Key``, ``StorageOptions`` and ``Name`` read the parts, and ``Parent`` and
``Join`` return new paths.

``airflow.ObjectStoragePath`` panics, as ``airflow.Dag`` does, on a URL it cannot read: an empty or relative one, one
without a container, one with a ``?`` or a ``#`` in a store URL, one with a tab, a carriage return or a line feed,
one that is not valid UTF-8, a ``file`` or ``local`` URL with no path or one that names a host. ``Join`` panics for a
part with the same characters, and ``WithConnID`` for a connection ID with them. The panic of a task fails the try,
and a panic while the Dag is built names the mistake. The text of a path reads back as the same path, so a path whose
text would read back as another one is refused when it is built. The text does not carry a connection in two
cases: a path with no scheme, and an empty connection ID. Only the envelope has it.

.. note::

    A path reads as Python's does. The scheme is lower-cased and the container is not, ``%`` is not decoded, and empty
    segments and ``.`` and ``..`` stay in the key as written, except in a path with no scheme (see the next note). The
    slashes at the start of the key of a store path stay in the text of the path, so ``s3://bucket//x`` is not
    ``s3://bucket/x``, and ``Key`` leaves them out, as Python's ``key`` does. A ``file://`` or ``local://`` URL keeps
    none: ``file:////tmp/x`` is ``file:///tmp/x``. The slashes at the end of a key are dropped for ``s3://``,
    ``s3a://``, ``memory://``, ``file://`` and ``local://`` and kept for the other schemes, as in the Python that
    Airflow installs: ``s3://bucket/dir/`` is ``s3://bucket/dir``, and ``gs://bucket/dir/`` is not changed. A path
    with a connection is written from the path of its file system, as Python writes it, so ``gs://conn@bucket/dir/``
    is ``gs://conn@bucket/dir`` although ``Key`` still ends with the slash, and a path in memory is
    ``memory://conn@/bucket/key``. For ``http://`` Python writes ``http://conn@http://host/path``, which it cannot
    read back, and the SDK writes ``http://conn@host/path``. ``Join`` keeps ``..`` too, because an object key is not a
    file tree. On a file path ``..`` still reaches the parent directory, and the task author owns that.

    A part that starts with a slash adds an empty segment, as in Python, except on ``abfss://`` and ``memory://``,
    where it replaces the path, as in Python: ``abfss://b/dir`` joined with ``/x`` is ``abfss://b/x``, and
    ``memory://b/dir`` is ``memory://x``, where the first segment is the bucket. A part that would leave a path in
    memory with no bucket, such as ``/``, is refused unless a later part gives one: ``memory://b`` joined with ``/``
    and ``x`` is ``memory://x``. On ``http://`` and ``https://`` a part is appended to the key as it is, so every slash
    is kept, as in Python: ``http://h/a//`` joined with ``b`` is ``http://h/a//b``. ``Name`` and ``Parent`` follow
    Python, including the name of a key that ends in a slash on ``http://`` and ``https://``, which is empty, and the
    name of the root of a bucket in ``memory://``, which is the bucket. The one difference is that the parent of a root
    is the root: Python's parent of the root of a bucket in ``memory://`` is ``memory://``, which has no bucket and is
    no path of this SDK.

.. note::

    A file path is read more strictly than Python reads it. Python normalises a path with no scheme, so
    ``Path("/tmp/x") / "/x"`` is ``/x``. ``Join`` on a file path only appends, so a part that starts with a slash does
    not replace the path. A path with no scheme drops its empty and ``.`` segments, keeps ``..`` and keeps two slashes
    at its start, as pathlib does, while a ``file://`` or ``local://`` URL keeps every segment as written, as Python
    does, except that the slashes after the first at its start are dropped: ``file:////x`` is ``file:///x``. A ``?``
    or a ``#`` in a file path is part of its name, as in Python, where the URL of a store refuses both.

.. note::

    Some inputs that Python's ``ObjectStoragePath`` accepts are refused, because it reads them with the current
    directory or drops part of them: a relative path, ``file://host/path``, ``file://`` with no path, which Python
    takes for the current directory and this SDK would take for ``/``, a ``?`` or a ``#`` in a store URL, a tab, a
    carriage return or a line feed, which Python removes without a word, and a URL with no container such as
    ``s3://``. The connection of ``WithConnID`` beats the one in the URL, as Python's ``conn_id`` argument does not.
    A scheme that no backend serves, such as ``foo://x``, builds, and a read or a write of it fails with
    ``airflow.ErrNoStorageBackend``, where Python refuses the scheme when it builds the path.

A path reads and writes the object it names. Every method takes the ``airflow.Context`` of the task, which is the
context of each call to the storage and stops a transfer when the task is stopped:

.. code-block:: go

    func archive(actx airflow.Context) error {
        report := airflow.ObjectStoragePath("file:///tmp/reports").Join("daily.json")
        if err := report.Parent().Mkdir(actx, true); err != nil {
            return err
        }
        if err := report.WriteBytes(actx, []byte(`{"rows": 3}`)); err != nil {
            return err
        }
        found, err := report.Exists(actx) // a missing object is false, not an error
        if err != nil {
            return err
        }
        if !found {
            return fmt.Errorf("%s was not written", report)
        }
        for child, err := range report.Parent().List(actx) {
            if err != nil {
                return err
            }
            actx.Logger().Info("found", "path", child.String())
        }
        return report.CopyTo(actx, report.Parent().Join("daily.bak"))
    }

``Exists``, ``Stat``, ``List``, ``OpenRead``, ``OpenWrite``, ``ReadBytes``, ``WriteBytes``, ``Mkdir`` and ``Remove``
work on one path. ``List`` yields the direct children as paths on the same connection, never the directory itself. A
child whose name cannot be part of a path, which is a tab, a carriage return or a line feed, and on a store a ``?`` or
a ``#``, ends the list with an error that names the child, after the children before it.
``OpenWrite`` and ``WriteBytes`` commit the object when the writer is closed, so a write that fails, or that a stopped
task interrupts, leaves the object as it was, except for a target that is not a regular file (see the note below). The
writers are not buffered: wrap one in a ``bufio.Writer`` for many small writes, and check the error of its ``Flush``,
because a ``bufio.Writer`` that holds data back, or whose error the caller drops, can let a task succeed with a
partial object. A writer that failed keeps returning the error of the write, and ``Close`` discards the write and
returns that error too, so a body that dropped the error of a write still sees it from ``Close``. A body that gives up
on the writer after it caught the error of a write closes it and ignores the error of that close. A second ``Close``
does nothing. A missing object is an error that wraps ``fs.ErrNotExist``, and ``Mkdir`` of one that exists, without
``existOK``, wraps ``fs.ErrExist``. A file path below a file, such as ``/tmp/file/x``, is answered by the disk with
``ENOTDIR``, as Python raises ``NotADirectoryError``, and the error does not wrap ``fs.ErrNotExist``. ``Exists`` is
false for it, and for any other failure of the disk to look the path up, such as a path that the task may not look up,
one that loops through symbolic links, a name that is too long or an I/O error, as Python's ``exists`` is, so an I/O
error reads as false. ``Stat`` and the reads say why.

``CopyTo`` and ``MoveTo`` take the path of the copy, not a directory to copy into. When both paths have the same
backend and the same connection, which ``file://`` and ``local://`` do, the backend copies or moves the object itself.
Otherwise the bytes are streamed through the task in 1 MiB chunks, and a move deletes the source only after the
destination is committed, so a failure keeps it. A copy that fails or is stopped commits nothing, except onto a target
that is not a regular file. A directory is not copied or moved: the ``file`` backend refuses it, and a store gives its
own error. No connection and an empty connection ID are one connection for this, as for the backend, which is given
``""`` for both.

A copy or a move of an object onto itself fails and changes nothing, unless the source is not there, which is the
error of a missing object, as in Python. In Python a copy there raises ``SameFileError``, except between two paths with
no scheme under different connections, which it copies onto themselves. A move on the disk does nothing for the same
path or a hard link and replaces a symbolic link with the moved file. It raises ``SameFileError`` between a path with
no scheme and a ``file://`` URL, and between two ``file://`` URLs with different connections. Between two paths with no
scheme under different connections it succeeds and deletes the file. This SDK refuses all of these, so that no move
can lose the file. The two paths are one object when they
are the same path under one connection, when they are two names of one file, such as a link, and, for a backend that
gives every connection the same objects, as the ``file`` backend does, when they are the same path under any two
connections. A backend that gives each connection its own storage has two objects there, and the bytes are streamed
from one to the other. Storage options are not compared, as in Python: two paths that differ only in their options are
one object.

This SDK serves the ``file`` and ``local`` schemes, from the disk of the worker. A path with another scheme, such as
``s3://``, builds and travels between tasks, but a read or a write of it fails with an error that wraps
``airflow.ErrNoStorageBackend``. The ``file`` backend ignores the connection and takes no storage options, because
it cannot honour them, so a path with one fails instead of dropping it. It writes through a temporary file in the
directory of the target, and a path is written as ``container/key`` for every backend, so the root of a bucket is
``bucket/``.

.. note::

    The ``file`` backend writes by renaming a temporary file over the target, so that a reader never sees half a
    file. A write follows a symbolic link and writes the file it points at, and it refuses a file that the task may
    not write, as Python's does. Because the file is replaced, a write loses what belongs to the old file and not to
    its name: the owner when the task runs as another user, ACLs and extended attributes, and the setuid, setgid and
    sticky bits, while the permission bits are kept. Another hard link to the file keeps the old content, where Python
    writes in place and every name sees the new content, so a write to a hard-linked target does not reach its other
    names. A directory that the task cannot write refuses a write even when the file in it is writable. The
    temporary file, named ``.<name>.<number>.tmp`` with the name cut to 64 bytes at a character, is in the directory
    of the target, so ``List`` shows it while the write runs, and a task that is killed with SIGKILL leaves it behind.
    Nothing is fsynced before the rename, as in Python's local file system.

    A target that exists and is not a regular file, such as a named pipe or ``/dev/null``, is written in place, as
    Python opens it, because a regular file could not stand in for it. Such a write is not atomic: a task that is
    stopped leaves what was written, and the write to a pipe waits until a reader has opened it.

A path travels between tasks as an XCom, in the form that Python writes for an ``ObjectStoragePath``, so a Python
task, a Go task and a stub task all read each other's paths. Return a ``*airflow.ObjectStoragePathRef`` from a
task, put one in a ``[]``, a ``map`` or a struct that the task returns, or pass one with ``airflow.Literal``. A
parameter of type ``*airflow.ObjectStoragePathRef``, or a struct, slice or map of them, takes the path from the
result of another task, from a literal and from an argument of a stub task, and ``UnmarshalAt`` and
``UnmarshalJSONValue`` read one into a pointer to it:

.. code-block:: go

    func extract(actx airflow.Context) (*airflow.ObjectStoragePathRef, error) {
        return airflow.ObjectStoragePath("s3://aws_default@bucket/raw/data.json"), nil
    }

    func load(actx airflow.Context, source *airflow.ObjectStoragePathRef) error {
        actx.Logger().Info("loading", "from", source.String())
        return nil
    }

A read with no type, such as ``GetXCom`` or a parameter of type ``any``, returns the envelope as a
``map[string]any``.

.. note::

    Keep a path in a struct field, a map or a slice as a ``*airflow.ObjectStoragePathRef``. A path held by value is
    written by ``encoding/json`` as ``{}``, with no error, wherever it cannot take the address of the value, because
    ``MarshalJSON`` has a pointer receiver. So the Dag refuses a path by value anywhere, in a slice too, when it is
    built: ``DagRef.Task``, ``DagRef.Sensor``, ``airflow.TaskHandler`` and ``airflow.Sensor`` panic for a task or an
    operator, a ``BaseSensor`` included, whose result type is or holds an ``airflow.ObjectStoragePathRef`` by value,
    at any depth, and ``airflow.Literal`` fails for a value that holds one. The check looks where ``encoding/json``
    looks: it goes into the exported fields and into an embedded unexported struct, and it skips a field tagged
    ``json:"-"`` and a type that ``encoding/json`` writes with its own ``MarshalJSON`` or ``MarshalText``, which for a
    method with a pointer receiver is a value behind a pointer or in a slice, and not the value that is returned or
    one in a struct field or a map. The error says to use ``*airflow.ObjectStoragePathRef``. A path inside an ``any``
    cannot be checked before it is written, so keep to the pointer there too. A parameter may be a path by value,
    which only decodes.

.. note::

    Python's serde writes ``kwargs``, the storage options, for every path, so the envelope always holds it and its
    bytes are the ones that Python writes; a task reads an envelope without it, as Python's ``deserialize`` does. A
    number in the options is stored as ``encoding/json`` writes it, so ``5.0`` arrives in Python as ``5``. A task reads
    what Python's ``deserialize`` reads, except that the envelope must name its version as an integer, the ``conn_id``
    must be a string or ``null``, and ``kwargs`` must not hold ``conn_id`` or ``protocol``, which Python's reader
    takes as arguments of its own and refuses. A version above ``1`` fails with Python's text. The connection in the
    URL wins over the ``conn_id`` field, as in Python. A ``conn_id`` that is used is held to what ``WithConnID`` is
    held to: it must not hold a ``/``, a tab, a carriage return or a line feed, and for a store a ``?`` or a ``#``. A
    ``conn_id`` of ``""`` is a connection of its own, as in Python, and the envelope of a path built with
    ``WithConnID("")`` carries it, where the text of the path cannot.

.. _go-sdk/logging:

Logging
~~~~~~~

``actx.Logger()`` writes to the Airflow task log, at the level ``[logging] logging_level`` sets.
``[logging] namespace_levels`` applies to a logger named with ``WithGroup``:

.. code-block:: go

    databaseLog := actx.Logger().WithGroup("example.database")
    databaseLog.Debug("query complete", "rows", 42)

A namespace level applies to the longest matching dotted prefix, so ``example=DEBUG`` also applies to
``example.database``.

.. _go-sdk/types:

XCom type mapping
-----------------

XComs are stored as JSON, so a value read with ``GetXCom`` arrives as the matching Go type. The same mapping
applies to a value read with ``TaskStateStore().Get`` and to the values in ``actx.DagRun().Conf``:

.. list-table::
   :header-rows: 1
   :widths: 25 35 40

   * - Python type
     - JSON
     - Go type
   * - ``int``
     - number (integer)
     - ``int64`` (see note)
   * - ``float``
     - number (decimal)
     - ``float64``
   * - ``str``
     - string
     - ``string``
   * - ``bool``
     - boolean
     - ``bool``
   * - ``None``
     - null
     - ``nil``
   * - ``list``
     - array
     - ``[]any``
   * - ``dict``
     - object
     - ``map[string]any``

.. note::

  An integer arrives as ``int64``, or as ``uint64`` when it is above ``math.MaxInt64``. This also applies to
  values in nested maps and arrays. To get a typed Go value, round-trip the value through ``json.Marshal`` and
  ``json.Unmarshal``. A task input from ``airflow.Inputs`` or a TaskFlow argument is already decoded into its
  parameter type. In a parameter of type ``any``, ``map[string]any`` or ``[]any``, every number is a ``float64``,
  integers included.

A Python ``ObjectStoragePath`` is stored as a ``dict`` with the keys ``__classname__``, ``__version__`` and
``__data__``. A task that reads it with no type gets that ``map[string]any``, and a parameter of type
``*airflow.ObjectStoragePathRef`` gets the path. See :ref:`go-sdk/object-storage`.

.. _go-sdk/build:

Building a bundle
-----------------

``airflow-go-pack`` builds your ``main`` package into a single executable, the bundle. It also embeds the
entrypoint file and the file that declares each Dag, which the Airflow UI's **Code** view shows, and a manifest
of the bundle's Dags and task handlers. That file is all you deploy, and Airflow refuses to run a bundle whose
content was changed after it was built.

.. code-block:: bash

    go tool airflow-go-pack --output dist/my_dags ./cmd/my_dags -- -trimpath

* ``--output <path>`` sets the output file. By default, the bundle is written to the current directory, named
  after the package's directory.
* Flags after ``--`` are passed to ``go build``.
* ``go tool airflow-go-pack inspect <bundle>`` prints a bundle's manifest.

The Dag processor reads a bundle only when its file name has no extension, such as ``dags/orders``, not
``dags/orders.bin``.

.. _go-sdk/cross-platform:

Cross-platform builds
~~~~~~~~~~~~~~~~~~~~~

The workers and the Dag processor often run a different operating system or CPU architecture than your build
machine. Pass ``--goos`` and ``--goarch`` to build for them:

.. code-block:: bash

    go tool airflow-go-pack --goos linux --goarch amd64 --output dist/my_dags ./cmd/my_dags

``airflow-go-pack`` runs the built binary to read its manifest. When it cannot do that for a cross-compiled
binary, build and read the manifest on a machine of the target platform, then pack the binary with
``--executable``:

.. code-block:: bash

    # On a linux/amd64 machine:
    go build -o my_dags ./cmd/my_dags
    ./my_dags --airflow-metadata > airflow-metadata.yaml

    # On the build machine:
    go tool airflow-go-pack --executable ./my_dags --source cmd/my_dags/main.go \
      --airflow-metadata airflow-metadata.yaml --output dist/my_dags

Deploying
---------

Where the bundle goes depends on what it contains.

Dag definition
~~~~~~~~~~~~~~

Put the bundle in a Dag bundle, such as the default ``dags-folder`` bundle. The Dag processor runs each bundle it
finds to read its Dags, as it reads any other Dag file, so it needs the same ``[sdk]`` configuration as the workers,
shown in the :ref:`quick start <go-sdk/quick-start>`, and a bundle built for its platform.

With more than one ``ExecutableCoordinator``, map each Dag bundle that holds Go Dags to one of them in
``[sdk] dag_bundle_to_coordinator``, such as ``{"dags-folder": "go"}``, or its bundles fail to parse.

Their tasks run from the same Dag bundle, at the version their Dag run was created with, so a Dag declared in Go
needs no coordinator option to find its bundle.

A bundle that cannot be read, or whose Dags fail a check, shows up as an import error, and the Dags of the other
bundles keep working.

Python Dag with stub TaskHandler
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

By default, the coordinator loads the bundle that implements a stub task from the stub task's own Dag bundle, at
the version its Dag run was created with, so the bundle goes next to the Python Dag that declares the stub.

A task handler uses the inlets and outlets that the Python Dag declares on its ``@task.stub`` task, through the same
calls as a task of a Dag declared in Go: ``actx.OutletEvents``, ``actx.TriggeringAssetEvents``,
``airflow.InletEvents`` and ``airflow.AssetStateStore``. Airflow sends the task's assets with the run context, and
the runtime reports its outlets when the handler succeeds, so the stub task emits its events.

To keep such bundles in a Dag bundle of their own, name it with ``task_handler_bundle_name``. A task then uses the
version that bundle is on when the task starts:

.. code-block:: ini

    [dag_processor]
    dag_bundle_config_list = [
        {"name": "dags-folder", "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle", "kwargs": {}},
        {
          "name": "go-task-handlers",
          "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
          "kwargs": {"path": "/opt/airflow/go-task-handlers"}
        }
      ]

    [sdk]
    coordinators = {
      "go": {
        "classpath": "airflow.sdk.coordinators.executable.ExecutableCoordinator",
        "kwargs": {"task_handler_bundle_name": "go-task-handlers"}
      }
    }
    queue_to_coordinator = {"golang": "go"}

The coordinator finds the bundle for a task by the ``dag_id`` in each bundle's manifest, not by file name, so one
Dag bundle can hold several bundles. Any Dag bundle type works, including an object-store one such as
``S3DagBundle``.

The Dag processor checks the stub tasks of each Python Dag against the task handlers the bundles register, so
it needs the bundles too, built for its platform.

The Dag processor also parses a bundle that only implements stub tasks, which runs it once per parse and finds
no Dags. Skip that with the Dag bundle's ``.airflowignore``; the coordinator still finds the bundles. For a Dag
bundle that holds only such bundles, as ``go-task-handlers`` above:

.. code-block:: bash

    # [core] dag_ignore_file_syntax = glob (the default)
    echo '*' > /opt/airflow/go-task-handlers/.airflowignore

    # [core] dag_ignore_file_syntax = regexp
    echo '.' > /opt/airflow/go-task-handlers/.airflowignore

For bundles next to a Python Dag, put them in a folder such as ``bin/`` and ignore it with ``bin/*`` (glob) or
``^bin/`` (regexp).

Where the configuration is needed
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The coordinator runs where tasks run, so the ``[sdk]`` configuration and the bundles are needed on the workers.
With ``CeleryExecutor``, set them on the Celery workers. With ``LocalExecutor``, tasks run in subprocesses on the
scheduler's host, so set them there. The Dag processor needs them too, as described above. Register every Dag bundle in
``[dag_processor] dag_bundle_config_list`` on each of these components. The API server never needs them.

There is no separate Go service to run: the worker starts the bundle once per task instance.

.. _go-sdk/coordinator-config:

:class:`~airflow.sdk.coordinators.executable.ExecutableCoordinator` configuration
---------------------------------------------------------------------------------

The ``kwargs`` of a ``coordinators`` entry are passed to
:class:`~airflow.sdk.coordinators.executable.ExecutableCoordinator`, and all of them are optional:

.. list-table::
   :header-rows: 1
   :widths: 30 15 55

   * - Parameter
     - Default
     - Description
   * - ``task_handler_bundle_name``
     - *(unset)*
     - The Dag bundle to load the bundles that implement stub tasks from. When unset, a stub task loads its
       bundle from its own Dag bundle. It must be registered in ``[dag_processor] dag_bundle_config_list``.
   * - ``task_startup_timeout``
     - ``10.0``
     - Seconds to wait for a task's bundle to start. Increase it if your bundle starts slowly, for example on
       constrained hardware.

``task_handler_bundle_name`` only concerns stub tasks: a Dag declared in Go always runs from the Dag bundle it was
read from.

``queue_to_coordinator`` maps a queue to a coordinator entry, so every task on that queue runs in a Go bundle. Do not
route the queue of a Python provider's operator there.

.. _go-sdk/limitations:

Limitations
-----------

* **A Dag declared in Go does not cover everything.** Dag params and human-in-the-loop tasks have no Go form.
  Declare such a Dag in Python, and implement its tasks in Go with :func:`@task.stub <airflow.sdk.task.stub>`.
* **Some asset features have no Go form.** A Dag has no Go form of Python's ``@asset`` decorator, which defines an
  asset together with the task that produces it, and a trigger cannot be written in Go.
* **Template fields differ from Python's.** An operator's template fields are rendered with the built-in macros
  only: no ``user_defined_macros``, no ``template_ext`` files and no Dag ``params`` defaults, and the result is a
  string.
* **A sensor is a plain task.** It cannot be mapped, a setup, a teardown, a condition or a switch.
* **Mapping has a Go form for tasks only.** A mapped task group, a mapped ``airflow.TriggerDagRun`` task, a
  mapped operator task, a mapped condition, switch, setup, teardown or loop gate, and ``expand_kwargs`` have none:
  take a struct parameter for a dict of keyword arguments, or declare such a Dag in Python.
* **Cluster policies do not apply to Dags declared in Go.** ``dag_policy`` and ``task_policy`` do not run when the
  Dag processor reads them.
* **Some CLI commands do not take a Dag declared in Go.** ``airflow dags test``, ``tasks test`` and
  ``tasks render`` refuse it, and ``airflow dags reserialize`` skips it.
* **One process per task instance.** Tasks cannot share in-process state; use XComs or an external store.
* **Object storage reads and writes only files.** ``airflow.ObjectStoragePath`` builds a path for any scheme and
  carries it between tasks, but a read or a write of an ``s3://``, ``gs://`` or ``abfs://`` path fails with
  ``airflow.ErrNoStorageBackend``. ``sign``, ``checksum``, ``read_block``, ``glob``, ``walk`` and the lineage that
  Python's path emits have no Go form. ``CopyTo`` and ``MoveTo`` take one object, not a directory.
* **A Python provider's operator keeps only its arguments.** ``UseOperator`` and a binding apply the arguments and
  ``ExecutionTimeout``; the settings that the worker reads from the operator it builds are refused. Such a task
  cannot be mapped, and has no Go form of the operator's ``ui_color``.
* **Callbacks have a narrow reach.** A ``@task.stub`` task gets no task callbacks, and the Dag callbacks of a Python
  Dag stay Python. A deadline alert cannot call an ``airflow.CallbackFunc`` or take a ``VariableInterval``, and an
  async deadline callback is Python. The functions of a Dag run and of an interrupted task run in the Dag processor.
  A function that runs outside a task's own run has a client that reads only.
* **Listeners are Python.** A Go task feeds the listeners that Airflow has registered, and a Go function cannot be
  one. A task handler of a Python Dag fires no listener hook.
* **Resumable jobs have no metrics or traces, and a task function written in Go cannot defer.**
  ``ExecuteResumable`` does not emit the metrics and traces of Python's ``ResumableJobMixin``, and it waits for
  the job in the task, which holds its worker slot.
