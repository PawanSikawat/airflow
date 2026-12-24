/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.airflow.sdk

import org.apache.airflow.sdk.execution.Logger
import org.apache.airflow.sdk.internal.DagSource
import org.apache.airflow.sdk.internal.GROUP_ID
import org.apache.airflow.sdk.internal.PythonOperatorSettings
import org.apache.airflow.sdk.internal.SENSOR_CONFIG_KEYS
import org.apache.airflow.sdk.internal.SchemaFields
import org.apache.airflow.sdk.internal.TEARDOWN_TRIGGER_RULE
import org.apache.airflow.sdk.internal.TimetableImpl
import org.apache.airflow.sdk.internal.applySensorConfig
import org.apache.airflow.sdk.internal.checkConfigValue
import org.apache.airflow.sdk.internal.deriveJoinNodeIds
import org.apache.airflow.sdk.internal.deriveTaskId
import org.apache.airflow.sdk.internal.validateTaskInput
import org.apache.airflow.sdk.provider.BaseSensor
import java.util.concurrent.atomic.AtomicLong
import kotlin.Throws

private val logger = Logger(TaskDef::class)

/**
 * A collection of tasks with directional dependencies.
 *
 * Create a [DagDef] directly and register [TaskDef]s with [addTask].
 *
 * The [Airflow.Dag] annotation should generally be preferred in user code,
 * where the annotation processor generates the wiring for you. Only use this
 * class directly if you need to do low-level plumbing:
 *
 * ```java
 * var dag = new DagDef("java_etl").schedule("@daily");
 * var extract = dag.task("extract", Extract.class).config("retries", 2);
 * extract.before(dag.task("load", Load.class));
 * ```
 *
 * Callbacks and deadline alerts are added with methods, [onSuccessCallback], [onFailureCallback] and [deadline] for
 * the Dag and the callback methods of a task handle, since Airflow has no setting for a list of functions.
 *
 * Dag and task IDs are validated authoritatively by the Airflow server. This
 * class does not check the characters or length of a Dag or task ID. IDs the
 * server would reject are reported as best-effort build-time warnings by the
 * Gradle plugin's `checkAirflowBundle` task, which runs [BundleInspector]
 * against the assembled [Bundle].
 *
 * @param id Dag identifier; must be unique within a [Bundle].
 *
 * @see Airflow.Dag
 */
class DagDef(
  val id: String,
) {
  internal val tasks = linkedMapOf<String, TaskDef>()
  internal val dagConfig = linkedMapOf<String, Any>()

  /** The Dag's own callbacks, which `config` does not take: Airflow has no setting for a list of functions. */
  internal val callbackLists = CallbackLists("Dag '$id'")

  /** The deadline alerts of the Dag, in the order they were declared. */
  internal val deadlines = mutableListOf<DeadlineAlert>()

  /** Task groups keyed by their full ID, parents before the groups nested in them. */
  internal val groups = linkedMapOf<String, TaskGroupRef>()

  /** Edges with a task group at either end, in the order drawn. */
  internal val groupEdges = linkedSetOf<Pair<Endpoint, Endpoint>>()

  /** The labels that [Label.on] put on [groupEdges], keyed by the edge. */
  internal val groupEdgeLabels = mutableMapOf<Pair<Endpoint, Endpoint>, EdgeLabel>()

  /**
   * Whether a [Bundle] has taken this Dag. A decider checked when the Dag was
   * registered cannot be changed afterwards, because nothing would check the
   * change.
   */
  internal var registered: Boolean = false

  /** Outermost class that declared this Dag, or `null` if it could not be told. */
  internal var declaringClass: Class<*>? = DagSource.capture()

  /**
   * Sets one Dag-level configuration value.
   *
   * Keys are Airflow's own Dag setting names (for example `"schedule"`,
   * `"description"`, `"tags"`, `"catchup"`); unknown keys and
   * mismatched value types are rejected on the call, so mistakes surface where
   * the Dag is defined.
   *
   * `"queue"` is the one key Airflow's Dag has no setting for.
   * It is the queue every task of the Dag runs on, unless the task sets its own `"queue"`, and it cannot be blank.
   *
   * @param key Airflow Dag setting name.
   * @param value Value matching the key's schema type. `"schedule"` takes a [String] or a [Timetable]. Durations take
   *    [java.time.Duration], date-times [java.time.OffsetDateTime] or
   *    [java.time.Instant], string arrays any `Iterable` of `String`.
   * @return This Dag, for chaining.
   * @throws IllegalArgumentException if the key is unknown, the value type
   *    does not match, or `"queue"` is blank.
   */
  fun config(
    key: String,
    value: Any?,
  ): DagDef {
    dagConfig[key] =
      if (key == "schedule" &&
        value != null &&
        value !is String
      ) {
        checkTimetable(value)
      } else {
        checkConfigValue("Dag", SchemaFields.DAG, key, value)
      }
    return this
  }

  /**
   * Sets when the Dag runs, from a cron expression or a preset such as `"@daily"`, or `"@once"` or `"@continuous"`.
   * Airflow builds the timetable from the string, so `[scheduler] create_cron_data_intervals` applies, as it does to a
   * Python Dag.
   *
   * @param expression The schedule. A blank one, or one that is not the shape of a cron expression, is refused when the
   *    Dag is serialized, which makes it an import error for this Dag alone.
   * @return This Dag, for chaining.
   */
  fun schedule(expression: String): DagDef = config("schedule", expression)

  /**
   * Sets when the Dag runs, from a timetable built with [org.apache.airflow.sdk.schedule.Schedules] or
   * [org.apache.airflow.sdk.python.Python.timetableRef].
   *
   * @param timetable The timetable.
   * @return This Dag, for chaining.
   * @throws IllegalArgumentException if [timetable] is not one of those.
   */
  fun schedule(timetable: Timetable): DagDef = config("schedule", timetable)

  /**
   * Adds [callbacks] for when a Dag run succeeds, as Python's `on_success_callback` does. Each call adds to the
   * earlier ones, so the callbacks are in the order of the calls.
   *
   * A [Callback] is a function of this SDK and a [PythonCallback] a Python function or class that Airflow runs. The
   * two are listed apart, and each keeps its order. A lambda is fine here.
   *
   * @param callbacks The callbacks to add.
   * @return This Dag, for chaining.
   * @throws IllegalArgumentException if a callback is `null`, or a [PythonCallback] has an executor, which only the
   *    callback of a deadline alert takes.
   */
  fun onSuccessCallback(vararg callbacks: Callback?): DagDef {
    callbackLists.add(CallbackType.ON_SUCCESS, "onSuccessCallback", callbacks)
    return this
  }

  /**
   * As [onSuccessCallback] with [Callback]s, for Python callbacks built with
   * [org.apache.airflow.sdk.python.Python.callbackRef].
   */
  fun onSuccessCallback(vararg callbacks: PythonCallback?): DagDef {
    callbackLists.add(CallbackType.ON_SUCCESS, "onSuccessCallback", callbacks)
    return this
  }

  /** As [onSuccessCallback], for when a Dag run fails, as Python's `on_failure_callback` does. */
  fun onFailureCallback(vararg callbacks: Callback?): DagDef {
    callbackLists.add(CallbackType.ON_FAILURE, "onFailureCallback", callbacks)
    return this
  }

  /**
   * As [onFailureCallback] with [Callback]s, for Python callbacks built with
   * [org.apache.airflow.sdk.python.Python.callbackRef].
   */
  fun onFailureCallback(vararg callbacks: PythonCallback?): DagDef {
    callbackLists.add(CallbackType.ON_FAILURE, "onFailureCallback", callbacks)
    return this
  }

  /**
   * Adds deadline alerts, as Python's `deadline` does: a call that adds to the alerts of the earlier ones. Airflow
   * calls an alert's callback when its reference time plus its interval has passed and the Dag run is still running.
   *
   * The callback of an alert is a [PythonCallback] or a [PythonAsyncCallback]. A function of this SDK is refused,
   * since a worker runs it through a coordinator and that needs a callback queue this SDK does not take.
   *
   * @param alerts The alerts to add.
   * @return This Dag, for chaining.
   * @throws IllegalArgumentException if an alert is `null` or has a [Callback], with the reason and what to pass.
   */
  fun deadline(vararg alerts: DeadlineAlert?): DagDef {
    val added =
      alerts.mapIndexed { index, alert ->
        requireNotNull(alert) { "deadline of Dag '$id': alerts[$index] is null" }
        alert.checkCallbackDeclared(deadlines.size + index)
        alert
      }
    deadlines += added
    return this
  }

  private fun checkTimetable(value: Any): Timetable {
    require(value is TimetableImpl) {
      if (value is Timetable) {
        "Dag config 'schedule' takes a Timetable that Schedules or Python.timetableRef built; ${value.javaClass.name} is not one"
      } else {
        "Dag config 'schedule' takes a String or a Timetable, not ${value.javaClass.simpleName}"
      }
    }
    return value
  }

  /**
   * Registers a task from its ID and implementation class.
   *
   * @param id Task identifier, unique within this Dag.
   * @param definition Class that implements [Task]. Must have a public no-arg
   *    constructor.
   * @return This Dag, for chaining.
   * @throws IllegalArgumentException if a task with the same ID is already
   *    registered.
   */
  fun addTask(
    id: String,
    definition: Class<out Task>,
  ): DagDef = addTask(TaskDef(id, definition))

  /**
   * Creates a task, registers it, and hands back its handle, ready to carry
   * configuration and to wire edges with [Deps.Flow.before].
   *
   * ```java
   * var extract = dag.task("extract", Extract.class).config("retries", 2);
   * var load = dag.task("load", Load.class);
   * extract.before(load);
   * ```
   *
   * @param id Task identifier, unique within this Dag.
   * @param definition Class that implements [Task], or that extends [org.apache.airflow.sdk.provider.BaseSensor], which declares
   *    a sensor. Must have a public no-arg constructor. A sensor takes the sensor keys in [TaskDef.config], and is never made
   *    until the Dag is serialized or the task runs.
   * @return The handle representing this task.
   * @throws IllegalArgumentException if a task with the same ID is already
   *    registered, or if [definition] is a [TaskDefinition] that is neither a [Task] nor a sensor.
   */
  fun <T> task(
    id: String,
    definition: Class<out TaskDefinition>,
  ): TaskRef<T> {
    val def = TaskDef.of(id, this@DagDef.id, definition)
    addTask(def)
    return TaskRef(def)
  }

  /**
   * Declares a setup task, which provisions what the tasks after it use: Python's `@setup`.
   *
   * ```java
   * var createCluster = dag.setup("create_cluster", CreateCluster.class);
   * ```
   *
   * A setup task runs like any other task. Airflow reads its role from the Dag, so the Dag run
   * and clearing treat it as a setup.
   *
   * @param id Task identifier, unique within this Dag.
   * @param definition Class that implements [Task]. Must have a public no-arg
   *    constructor.
   * @return The handle representing this task.
   * @throws IllegalArgumentException if a task with the same ID is already
   *    registered.
   */
  fun <T> setup(
    id: String,
    definition: Class<out Task>,
  ): TaskRef<T> {
    val def = TaskDef.setup(id, definition)
    addTask(def)
    return TaskRef(def)
  }

  /**
   * Declares a setup task that starts a run of another Dag, as Python's `as_setup` makes a
   * `TriggerDagRunOperator` one.
   *
   * @param id Task identifier, unique within this Dag.
   * @param trigger What to trigger, and how.
   * @return The handle representing this task.
   * @throws IllegalArgumentException if a task with the same ID is already
   *    registered.
   */
  fun setup(
    id: String,
    trigger: TriggerDagRun,
  ): TaskRef<Void> {
    val def = TaskDef.setup(id, trigger)
    addTask(def)
    return TaskRef(def)
  }

  /**
   * Declares a teardown task, which cleans up what a setup task provisioned: Python's `@teardown`.
   *
   * A teardown pairs with the setup tasks upstream of it, whether the edge carries a value or only
   * orders the two. It always gets the `all_done_setup_success` trigger rule, so `trigger_rule` cannot
   * be configured on it. `on_failure_fail_dagrun` can be, and only on a teardown:
   *
   * ```java
   * dag.teardown("delete_cluster", DeleteCluster.class)
   *     .config("on_failure_fail_dagrun", true)
   *     .after(createCluster, runQuery);
   * ```
   *
   * @param id Task identifier, unique within this Dag.
   * @param definition Class that implements [Task]. Must have a public no-arg
   *    constructor.
   * @return The handle representing this task.
   * @throws IllegalArgumentException if a task with the same ID is already
   *    registered.
   */
  fun <T> teardown(
    id: String,
    definition: Class<out Task>,
  ): TaskRef<T> {
    val def = TaskDef.teardown(id, definition)
    addTask(def)
    return TaskRef(def)
  }

  /**
   * Declares a teardown task that starts a run of another Dag, as Python's `as_teardown` makes a
   * `TriggerDagRunOperator` one. It takes the same settings as [teardown] for a class.
   *
   * @param id Task identifier, unique within this Dag.
   * @param trigger What to trigger, and how.
   * @return The handle representing this task.
   * @throws IllegalArgumentException if a task with the same ID is already
   *    registered.
   */
  fun teardown(
    id: String,
    trigger: TriggerDagRun,
  ): TaskRef<Void> {
    val def = TaskDef.teardown(id, trigger)
    addTask(def)
    return TaskRef(def)
  }

  /**
   * Registers a task with this Dag.
   *
   * A [TaskDef] belongs to at most one [DagDef]; registering the same instance
   * with a second Dag, or twice with the same one, fails. Task IDs must be
   * unique within a Dag. Tasks named as upstreams by [Deps.Flow.before] or
   * [Deps.Flow.after] must be registered with the same Dag by the time it is
   * added to a [Bundle].
   *
   * @param task Task definition to register.
   * @return This Dag, for chaining.
   * @throws IllegalArgumentException if the task already belongs to a Dag or a
   *    task with the same ID is already registered.
   */
  fun addTask(task: TaskDef): DagDef {
    task.owner?.let { owner ->
      throw IllegalArgumentException("Task '${task.id}' already belongs to Dag '${owner.id}'")
    }
    require(task.id !in groups) { "Dag '$id' already has a task group with ID: ${task.id}" }
    requireNotJoinNode(task.id)
    require(tasks.putIfAbsent(task.id, task) == null) {
      "Tasks in Dag have duplicate ID: ${task.id}"
    }
    task.owner = this
    return this
  }

  /**
   * Declares a task that starts a run of another Dag.
   *
   * ```java
   * dag.task("trigger_downstream", new TriggerDagRun("downstream_etl"));
   * ```
   *
   * The task runs no Java code and takes no arguments, so it has no ID to
   * derive and names one here.
   *
   * @param id Task identifier, unique within this Dag.
   * @param trigger What to trigger, and how.
   * @return The handle representing this task.
   * @throws IllegalArgumentException if a task with the same ID is already
   *    registered.
   */
  fun task(
    id: String,
    trigger: TriggerDagRun,
  ): TaskRef<Void> {
    val def = TaskDef(id, trigger)
    addTask(def)
    return TaskRef(def)
  }

  /**
   * Declares a task that runs an [org.apache.airflow.sdk.provider.Operator], with the arguments its generated binding
   * collected:
   *
   * ```java
   * var submit = dag.task("submit", SubmitJobOperator.builder().jobName("nightly").build());
   * var report = dag.task("report", ReportOperator.builder().text(submit).build());
   * ```
   *
   * The operator has no Java function to take an ID from, so the ID is named here. A templated argument that takes
   * another task's result draws a dependency edge to that task.
   *
   * @param id Task identifier, unique within this Dag.
   * @param operatorTask The operator and its arguments.
   * @return The handle representing this task, whose result is what the operator returns.
   * @throws IllegalArgumentException if a task with the same ID is already registered.
   */
  fun <R> task(
    id: String,
    operatorTask: OperatorTask<R>,
  ): TaskRef<R> {
    val def = TaskDef(id, operatorTask)
    addTask(def)
    return TaskRef(def)
  }

  /**
   * Declares a setup task that runs an operator, as [setup] does for a class.
   *
   * @param id Task identifier, unique within this Dag.
   * @param operatorTask The operator and its arguments.
   * @return The handle representing this task.
   * @throws IllegalArgumentException if a task with the same ID is already registered.
   */
  fun <R> setup(
    id: String,
    operatorTask: OperatorTask<R>,
  ): TaskRef<R> {
    val def = TaskDef.setup(id, operatorTask)
    addTask(def)
    return TaskRef(def)
  }

  /**
   * Declares a teardown task that runs an operator, as [teardown] does for a class.
   *
   * @param id Task identifier, unique within this Dag.
   * @param operatorTask The operator and its arguments.
   * @return The handle representing this task.
   * @throws IllegalArgumentException if a task with the same ID is already registered.
   */
  fun <R> teardown(
    id: String,
    operatorTask: OperatorTask<R>,
  ): TaskRef<R> {
    val def = TaskDef.teardown(id, operatorTask)
    addTask(def)
    return TaskRef(def)
  }

  /**
   * Declares a task whose boolean picks one of two tasks; the other is
   * skipped.
   *
   * The task's ID is the class's simple name with its first character
   * lowercased, so `HasRows.class` becomes `hasRows`. Use
   * [If(id, definition)][If] to set it, and [ConditionRef.config] for the
   * task's other settings:
   *
   * ```java
   * dag.If(HasRows.class).config("retries", 2).Then(load).Else(reportEmpty);
   * ```
   *
   * @param definition Class that implements [ConditionTask]. Must have a
   *    public no-arg constructor.
   * @return The condition, to name each side on.
   * @throws IllegalArgumentException if a task with the same ID is already
   *    registered.
   */
  @Suppress("ktlint:standard:function-naming")
  fun If(definition: Class<out ConditionTask>): ConditionRef = If(deriveTaskId(definition), definition)

  /**
   * Declares a task whose boolean picks one of two tasks, under the task ID
   * [id].
   *
   * @param id Task identifier, unique within this Dag.
   * @param definition Class that implements [ConditionTask]. Must have a
   *    public no-arg constructor.
   * @return The condition, to name each side on.
   * @throws IllegalArgumentException if a task with the same ID is already
   *    registered.
   *
   * @see If
   */
  @Suppress("ktlint:standard:function-naming")
  fun If(
    id: String,
    definition: Class<out ConditionTask>,
  ): ConditionRef = ConditionRef.of(task(id, definition))

  /**
   * Declares a task that chooses one of several tasks to run; every other one
   * is skipped.
   *
   * The task's ID is the class's simple name with its first character
   * lowercased, so `PickPath.class` becomes `pickPath`. Use
   * [Switch(id, definition)][Switch] to set it, and [SwitchRef.config] for the
   * task's other settings:
   *
   * ```java
   * dag.Switch(PickPath.class).Case(handleLong).Case(handleShort);
   * ```
   *
   * @param definition Class that implements [SwitchTask]. Must have a public
   *    no-arg constructor.
   * @return The switch, to list its cases on.
   * @throws IllegalArgumentException if a task with the same ID is already
   *    registered.
   */
  @Suppress("ktlint:standard:function-naming")
  fun Switch(definition: Class<out SwitchTask>): SwitchRef = Switch(deriveTaskId(definition), definition)

  /**
   * Declares a task that chooses one of several tasks to run, under the task
   * ID [id].
   *
   * @param id Task identifier, unique within this Dag.
   * @param definition Class that implements [SwitchTask]. Must have a public
   *    no-arg constructor.
   * @return The switch, to list its cases on.
   * @throws IllegalArgumentException if a task with the same ID is already
   *    registered.
   *
   * @see Switch
   */
  @Suppress("ktlint:standard:function-naming")
  fun Switch(
    id: String,
    definition: Class<out SwitchTask>,
  ): SwitchRef = SwitchRef.of(task<Any?>(id, definition))

  /**
   * Declares a task group of this Dag.
   *
   * ```java
   * var staging = dag.taskGroup("staging");
   * var stage = staging.task("stage", Stage.class); // task "staging.stage"
   * extract.before(staging);
   * ```
   *
   * @param id Group ID. Must contain only ASCII letters, digits, underscores,
   *    or dashes, and differ from every task and group ID in this Dag.
   * @return The group, to declare tasks in and to wire edges with.
   * @throws IllegalArgumentException if [id] is not a valid group ID, or the
   *    Dag already has a task or task group with that ID. Also thrown if a
   *    task already has the ID of one of the group's join nodes.
   *    [TaskGroupRef] explains join nodes.
   */
  fun taskGroup(id: String): TaskGroupRef = addGroup(null, id)

  /**
   * Creates a task loop: a task group whose tasks run again and again, up to
   * [maxIterations] times, until its gate says stop. See [LoopRef].
   *
   * @param id Group ID of the loop. Must contain only ASCII letters, digits,
   *    underscores, or dashes.
   * @param maxIterations The most iterations the loop runs. At least 1.
   * @return The loop, to add its tasks and its gate to.
   * @throws IllegalArgumentException for the reasons [taskGroup] lists, or if
   *    [maxIterations] is less than 1.
   */
  fun loop(
    id: String,
    maxIterations: Int,
  ): LoopRef = addGroup(null, id, maxIterations) as LoopRef

  internal fun addGroup(
    parent: TaskGroupRef?,
    localId: String,
    maxIterations: Int? = null,
  ): TaskGroupRef {
    if (maxIterations != null) {
      require(maxIterations >= 1) { "Loop '$localId' of Dag '$id' got maxIterations $maxIterations; a loop runs at least once" }
      parent.enclosingLoop()?.let { outer ->
        throw IllegalArgumentException("Loop '$localId' of Dag '$id' is inside loop '${outer.id}', and loops do not nest")
      }
    }
    require(GROUP_ID.matches(localId)) {
      "Task group ID '$localId' must contain only ASCII letters, digits, underscores, or dashes"
    }
    val groupId = parent?.qualify(localId) ?: localId
    require(groupId !in tasks && groupId !in groups) {
      "Dag '$id' already has a task or task group with ID: $groupId"
    }
    requireNotJoinNode(groupId)
    // Python accepts a task that took a join node ID of the new group before
    // the group existed. The Graph view then draws the edges into or out of
    // the group through that task. This check rejects that order. The Go SDK
    // rejects it too. Only a task can already have a join node ID of the new
    // group. A group with that ID would have to be nested inside the new
    // group, which does not exist yet.
    deriveJoinNodeIds(groupId).firstOrNull { it in tasks }?.let { taken ->
      throw IllegalArgumentException(
        "Dag '$id' already has a task with ID: $taken, which is the ID of a join node of task group '$groupId'",
      )
    }
    val group = if (maxIterations == null) TaskGroupRef(this, groupId, parent) else LoopRef(this, groupId, parent, maxIterations)
    return group.also {
      groups[groupId] = it
      parent?.children?.add(it)
    }
  }

  /**
   * Rejects [nodeId] if a task group of this Dag has a join node with the ID
   * [nodeId]. A join node's ID is its group's ID, a dot, and a suffix with no
   * dot in it. So at most one group can have a join node with the ID [nodeId].
   * That group's ID is the part of [nodeId] before its last dot.
   */
  private fun requireNotJoinNode(nodeId: String) {
    val groupId = nodeId.substringBeforeLast('.', "")
    require(groupId !in groups || nodeId !in deriveJoinNodeIds(groupId)) {
      "Dag '$id' already has a join node of task group '$groupId' with ID: $nodeId"
    }
  }

  /**
   * What this Dag's task-group edges mean in terms of tasks.
   *
   * A group upstream stands for its leaves and a group downstream for its
   * roots. Edges are read in the order they were drawn, each seeing the ones
   * before it, which is how Python resolves a group's endpoints at every
   * `>>`. The result is computed on demand and stored nowhere, so a task
   * added to a group after the Dag was registered still counts.
   */
  internal fun expandGroupEdges(): GroupExpansion {
    val upstreams = mutableMapOf<String, MutableSet<String>>()
    val edges = mutableMapOf<String, MutableGroupEdges>()
    val labels = mutableMapOf<Pair<String, String>, EdgeLabel>()
    val grouped = groups.values.flatMapTo(mutableSetOf()) { it.taskIds }

    fun edgesOf(groupId: String) = edges.getOrPut(groupId) { MutableGroupEdges() }

    fun upstreamIds(def: TaskDef): Set<String> = def.upstreams.mapTo(linkedSetOf()) { it.id } + upstreams[def.id].orEmpty()

    fun roots(group: TaskGroupRef): List<TaskDef> {
      val members = group.nodes()
      val ids = members.mapTo(mutableSetOf()) { it.id }
      return members.filter { task -> upstreamIds(task).none { it in ids } }
    }

    // Python's TaskGroup.get_leaves: the tasks nothing else in the group runs after, except that a
    // teardown is not a leaf. In its place stands the first task before it that is not a teardown, and
    // that no other task of the group that is not a teardown runs after.
    fun leaves(group: TaskGroupRef): List<TaskDef> {
      val members = group.nodes()
      val ids = members.mapTo(mutableSetOf()) { it.id }
      val byId = members.associateBy { it.id }
      val upstreamInGroup = members.associate { task -> task.id to upstreamIds(task).filterTo(linkedSetOf()) { it in ids } }
      // One pass over the edges, so the group is not scanned again for each task.
      val downstreamInGroup = members.associate { it.id to mutableListOf<TaskDef>() }
      members.forEach { task -> upstreamInGroup.getValue(task.id).forEach { downstreamInGroup.getValue(it) += task } }

      fun hasNonTeardownDownstream(
        task: TaskDef,
        exclude: String,
      ): Boolean = downstreamInGroup.getValue(task.id).any { it.id != exclude && !it.isTeardown }

      // A teardown is expanded once. What it stands for depends on it alone, and a cycle among
      // teardowns, which the cycle check reports after this, would otherwise recurse without end.
      val expanded = mutableSetOf<String>()

      fun firstNonTeardownBefore(task: TaskDef): List<TaskDef> {
        if (!expanded.add(task.id)) return emptyList()
        return upstreamInGroup.getValue(task.id).map { byId.getValue(it) }.flatMap { upstream ->
          when {
            upstream.isTeardown -> firstNonTeardownBefore(upstream)
            // Not through the path from a setup to its teardown.
            task.isTeardown && upstream.isSetup -> emptyList()
            hasNonTeardownDownstream(upstream, task.id) -> emptyList()
            else -> listOf(upstream)
          }
        }
      }

      return members
        .filter { downstreamInGroup.getValue(it.id).isEmpty() }
        .flatMap { if (it.isTeardown) firstNonTeardownBefore(it) else listOf(it) }
        .distinct()
    }

    // Python's find_leaves: the group's own leaves, else whatever already runs
    // before it, else the group it is nested in.
    fun leavesOf(endpoint: Endpoint): List<TaskDef> =
      when (endpoint) {
        is TaskDef -> listOf(endpoint)
        is TaskGroupRef -> {
          var group: TaskGroupRef? = endpoint
          var found: List<TaskDef> = emptyList()
          while (group != null && found.isEmpty()) {
            found = leaves(group).ifEmpty { edgesOf(group.id).upstreamTaskIds.map { tasks.getValue(it) } }
            group = group.parent
          }
          found
        }
      }

    fun rootsOf(endpoint: Endpoint): List<TaskDef> =
      when (endpoint) {
        is TaskDef -> listOf(endpoint)
        is TaskGroupRef -> roots(endpoint)
      }

    for ((upstream, downstream) in groupEdges) {
      val from = leavesOf(upstream).map { it.id }
      val roots = rootsOf(downstream)
      // A group whose last tasks are all teardowns that follow only setups has no task to leave from.
      // With none upstream of it, or of a group that holds it, either, Python leaves from the last
      // tasks of the whole Dag as they stand when the edge is declared: that fails with a cycle error
      // when the edge leads to one of them, and otherwise draws edges from unrelated tasks, or none.
      // Either way the tasks after the group do not wait for it, so the edge is rejected whatever it
      // leads to. A group that holds no task, or no setup or teardown, is left as it was: with tasks
      // and no last task, it holds a cycle, which checkNoCycle reports.
      require(
        upstream !is TaskGroupRef ||
          from.isNotEmpty() ||
          upstream.nodes().none { it.isSetup || it.isTeardown },
      ) {
        val target = if (downstream is TaskGroupRef) "task group '${downstream.id}'" else "task '${(downstream as TaskDef).id}'"
        "The edge from task group '${(upstream as TaskGroupRef).id}' to $target leaves from no task: each last " +
          "task of the group is a teardown that follows only setups, and no task is found upstream of the group " +
          "or in a group that holds it. Add a task after the setups that is not a teardown, or an upstream to " +
          "the group, in Dag '$id'"
      }
      roots.forEach { task -> upstreams.getOrPut(task.id) { linkedSetOf() } += from }
      // Python's `extract >> Label("x") >> group` also writes the label on
      // the edge from extract to each root of the group. The code below does
      // the same when no group holds extract. It does not copy the rarer
      // cases where Python labels such edges. The UI never draws the edges
      // from extract to the roots, because it draws an edge to the group's
      // node instead.
      val label = groupEdgeLabels[upstream to downstream]
      if (label != null && upstream is TaskDef && upstream.id !in grouped && downstream is TaskGroupRef) {
        roots.forEach { root ->
          val ends = upstream.id to root.id
          if (labels[ends].let { it == null || it.order < label.order }) labels[ends] = label
        }
      }
      if (downstream is TaskGroupRef) {
        edgesOf(downstream.id).upstreamTaskIds += from
        if (upstream is TaskGroupRef) edgesOf(downstream.id).upstreamGroupIds += upstream.id
      }
      // When both ends are groups, the upstream records the downstream group
      // only, not its tasks, which is how Python leaves it.
      when {
        upstream is TaskGroupRef && downstream is TaskGroupRef ->
          edgesOf(upstream.id).downstreamGroupIds += downstream.id
        upstream is TaskGroupRef && downstream is TaskDef ->
          edgesOf(upstream.id).downstreamTaskIds += downstream.id
      }
    }
    return GroupExpansion(upstreams, edges, labels)
  }
}

/**
 * A label that [Label.on] put on an edge.
 * [order] grows with each label set, so when two labels land on the same edge, the one set later wins, as in Python.
 */
internal class EdgeLabel(
  val text: String,
) {
  val order: Long = nextOrder.getAndIncrement()

  private companion object {
    val nextOrder = AtomicLong()
  }
}

/**
 * The task edges a Dag's task-group edges stand for, and the edges each group
 * records for itself, as [DagDef.expandGroupEdges] worked them out.
 *
 * @property labels The label that each of those task edges takes from its
 *    group edge. Each key is the pair of task IDs at the two ends of the
 *    task edge, upstream first.
 */
internal class GroupExpansion(
  private val upstreams: Map<String, Set<String>>,
  private val edges: Map<String, GroupEdges>,
  val labels: Map<Pair<String, String>, EdgeLabel>,
) {
  /** Every task [def] runs after: the edges it carries, plus the ones a group edge implies. */
  fun upstreamsOf(def: TaskDef): Set<String> = def.upstreams.mapTo(linkedSetOf()) { it.id } + upstreams[def.id].orEmpty()

  /** The edges the group with full ID [groupId] records for itself. */
  fun edgesOf(groupId: String): GroupEdges = edges[groupId] ?: EMPTY_GROUP_EDGES
}

/** One task group's own edges, as Python's `TaskGroup` records them. */
internal open class GroupEdges {
  open val upstreamGroupIds: Set<String> = emptySet()
  open val downstreamGroupIds: Set<String> = emptySet()
  open val upstreamTaskIds: Set<String> = emptySet()
  open val downstreamTaskIds: Set<String> = emptySet()
}

private class MutableGroupEdges : GroupEdges() {
  override val upstreamGroupIds = linkedSetOf<String>()
  override val downstreamGroupIds = linkedSetOf<String>()
  override val upstreamTaskIds = linkedSetOf<String>()
  override val downstreamTaskIds = linkedSetOf<String>()
}

private val EMPTY_GROUP_EDGES = GroupEdges()

/**
 * One task definition: its ID, the class that implements it, its upstream
 * dependencies, and its task-level configuration.
 *
 * Edges are drawn on the handles that [DagDef.task] returns, not here:
 *
 * ```java
 * var dag = new DagDef("java_etl");
 * dag.addTask(new TaskDef("extract", Extract.class).config("retries", 2));
 * ```
 *
 * @param id Task identifier, unique within a [DagDef].
 * @param definition Class that implements [Task]. Must have a public no-arg
 *    constructor.
 * @throws IllegalArgumentException if [definition] is an [InputTask] whose
 *    declared input cannot be bound, so that a mis-declared input fails while
 *    the [Bundle] is built rather than mid-run.
 *
 * @see Airflow.Task
 */
class TaskDef(
  val id: String,
  val definition: Class<out Task>,
) : Endpoint {
  /**
   * Declares a task that starts a run of another Dag instead of running Java
   * code.
   *
   * [DagDef.task] is the spelling user code uses; this is what a generated
   * wiring view calls.
   *
   * @param id Task identifier, unique within a [DagDef].
   * @param trigger What to trigger, and how; settings made on it later do not
   *    reach this task.
   */
  constructor(id: String, trigger: TriggerDagRun) : this(id, TriggerDagRunPlaceholder::class.java) {
    this.trigger = trigger.snapshot()
  }

  /**
   * Declares a task that runs an [org.apache.airflow.sdk.provider.Operator] with the arguments of [operatorTask],
   * instead of a [Task] class.
   *
   * [DagDef.task] is the spelling user code uses; this is what a generated wiring view calls.
   *
   * @param id Task identifier, unique within a [DagDef].
   * @param operatorTask The operator and its arguments, as the build method of a generated binding returns them;
   *    settings made on the operator later do not reach this task.
   */
  constructor(id: String, operatorTask: OperatorTask<*>) : this(id, OperatorTaskPlaceholder::class.java) {
    val implementation =
      operatorTask as? OperatorTaskImpl<*> ?: throw IllegalArgumentException(
        "Task '$id' takes the OperatorTask that the build method of a generated binding returns; ${operatorTask.javaClass.name} is not one",
      )
    this.operatorTask = implementation
    implementation.upstreams.values.forEach { dependsOn(it.def) }
  }

  init {
    validateTaskInput(definition)
  }

  internal val configValues = linkedMapOf<String, Any>()

  /** The callbacks of this task, which `config` does not take: Airflow has no setting for a list of functions. */
  internal val callbackLists = CallbackLists("task '$id'")
  internal val inputs = mutableListOf<Arg<*>>()

  /** Name of the task parameter each of [inputs] feeds, in the same order. */
  internal val inputNames = mutableListOf<String>()
  internal val upstreams = linkedSetOf<TaskDef>()

  /** The labels that [Label.on] put on edges from [upstreams], keyed by the upstream task. */
  internal val upstreamLabels = mutableMapOf<TaskDef, EdgeLabel>()
  internal var owner: DagDef? = null

  /** Whether this task is a setup, as declared by [setup]; it never changes afterwards. */
  var isSetup: Boolean = false
    private set

  /** Whether this task is a teardown, as declared by [teardown]; it never changes afterwards. */
  var isTeardown: Boolean = false
    private set

  /** Whether a failure of this teardown fails the Dag run, as `on_failure_fail_dagrun` says. */
  internal var onFailureFailDagrun: Boolean = false

  /** What this task decides to run, for a condition or a switch; null otherwise. */
  internal var decider: DeciderDef? = null

  /** The loop whose gate this task is, or `null` for any other task. */
  internal var loopGate: LoopRef? = null

  /** The [inputNames] whose parameters are [XComSequence]s, which read every iteration of a loop task. */
  internal val sequenceInputNames = mutableSetOf<String>()

  /** The boxed type the task method returns, when wiring recorded it for a mapped task. */
  internal var returnTypeName: String? = null

  /** Whether the task method returns a primitive, which is never `null`, unlike a boxed type. */
  internal var returnsPrimitive: Boolean = false

  /** The primitive parameters of the task method, by name, with their type. */
  internal var primitiveParams: Map<String, String> = emptyMap()

  /** Parameters that javac lets a mapped task's whole output reach but that are not an XComSequence: name to type and a suggested element. */
  internal val sequenceLookalikes = mutableMapOf<String, Pair<String, String>>()

  /** What the task method returns, when wiring recorded it. */
  internal var resultClass: Class<*>? = null

  /** The `T` of the task method's `Loop<T>` parameter, when wiring recorded one. */
  internal var loopValueClass: Class<*>? = null

  /** The assets this task reads, as `inlets` lists them. */
  internal val inlets = mutableListOf<AssetLike>()

  /** The assets this task writes, as `outlets` lists them. */
  internal val outlets = mutableListOf<AssetLike>()

  /** Lists [assets] as inlets of this task, after the ones already listed. */
  internal fun addInlets(assets: Array<out AssetLike>) {
    checkPythonApplies("inlets(...)")
    inlets += checkedAssets("inlets", assets)
  }

  /** Lists [assets] as outlets of this task, after the ones already listed. */
  internal fun addOutlets(assets: Array<out AssetLike>) {
    checkPythonApplies("outlets(...)")
    outlets += checkedAssets("outlets", assets)
  }

  private fun checkedAssets(
    method: String,
    assets: Array<out AssetLike?>,
  ): List<AssetLike> = assets.mapIndexed { index, asset -> requireNotNull(asset) { "Task '$id': $method argument ${index + 1} is null" } }

  /**
   * Lists [assets] as inlets of the task, as [TaskRef.inlets] does. A later call adds to the earlier ones.
   *
   * @param assets Assets, aliases and references; a condition is not an inlet.
   * @return This task definition, for chaining.
   * @throws IllegalArgumentException if an asset is `null`.
   */
  fun inlets(vararg assets: AssetLike): TaskDef {
    addInlets(assets)
    return this
  }

  /**
   * Lists [assets] as outlets of the task, as [TaskRef.outlets] does. A later call adds to the earlier ones.
   *
   * @param assets Assets, aliases and references; a condition is not an outlet.
   * @return This task definition, for chaining.
   * @throws IllegalArgumentException if an asset is `null`.
   */
  fun outlets(vararg assets: AssetLike): TaskDef {
    addOutlets(assets)
    return this
  }

  /** The Dag run this task starts, for a task declared from a [TriggerDagRun]; null otherwise. */
  internal var trigger: TriggerDagRun? = null

  /** The operator this task runs and its arguments, for a task declared from an [OperatorTask]; null otherwise. */
  internal var operatorTask: OperatorTaskImpl<*>? = null

  /** The sensor class this task runs, for a task declared from a [BaseSensor]; null otherwise. */
  internal var sensorClass: Class<out BaseSensor<*>>? = null

  /** What the Dag set with `config` for a sensor: Python's names, never written to the serialized Dag. */
  internal var sensorConfig: SensorSettings = SensorSettings.defaults()

  /** What a mapped task is given for each parameter; null for a task that is not mapped. */
  internal var mapped: MappedSpec? = null

  /** Whether the task runs once for each element of what it expands over. */
  internal val isMapped: Boolean get() = mapped != null

  /**
   * Sets one task-level configuration value.
   *
   * Keys are Airflow's own task setting names (for example `"retries"`,
   * `"queue"`, `"retry_delay"`); unknown keys, mismatched
   * value types and a blank `"queue"` are rejected on the call, so mistakes
   * surface where the task is defined.
   *
   * A sensor, which is a task declared from a [org.apache.airflow.sdk.provider.BaseSensor] class, also takes the keys of Python's
   * `BaseSensorOperator`: `"mode"` ([SensorMode]), `"poke_interval"`, `"timeout"` and `"max_wait"` ([java.time.Duration], not
   * negative), and `"exponential_backoff"`, `"soft_fail"`, `"never_fail"` and `"silent_fail"` ([Boolean]). They override what the
   * class says in its `settings()`, and any other task refuses them as unknown keys.
   *
   * `"on_failure_fail_dagrun"` is a setting of a teardown alone, as in Python: `true` is rejected on any
   * other task, and `false` is accepted and ignored. `"trigger_rule"` is not a setting of a teardown, which
   * always gets `all_done_setup_success`.
   *
   * @param key Airflow task setting name, e.g. `"retries"`.
   * @param value Value matching the key's schema type. Durations take
   *    [java.time.Duration], date-times [java.time.OffsetDateTime] or
   *    [java.time.Instant].
   * @return This task definition, for chaining.
   * @throws IllegalArgumentException if the key is unknown, the value type
   *    does not match, or `"queue"` is blank. Also if the key is `"on_failure_fail_dagrun"`, the value
   *    is `true` and this task is not a teardown, or if the key is `"trigger_rule"` and this task is a
   *    teardown.
   */
  fun config(
    key: String,
    value: Any?,
  ): TaskDef {
    val annotation = takeAnnotation()
    if (key in PythonOperatorSettings.rejected) checkPythonApplies("config(\"$key\")", annotation)
    when {
      // A sensor keeps its settings apart from the schema keys: Python serializes none of them.
      sensorClass != null && key in SENSOR_CONFIG_KEYS -> sensorConfig = applySensorConfig(sensorConfig, key, value)
      else -> configSchemaKey(key, value)
    }
    return this
  }

  /**
   * Refuses [setting], which is a way to set something that a Python worker never applies, on a task that runs an
   * operator that Python implements.
   *
   * @throws IllegalArgumentException if this task is one.
   */
  private fun checkPythonApplies(
    setting: String,
    annotation: String? = takeAnnotation(),
  ) {
    if (operatorTask?.implementedInPython != true) return
    val dag = owner?.let { " of Dag \"${it.id}\"" } ?: ""
    throw IllegalArgumentException(
      "Task \"$id\"$dag is an operator that Python implements, which does not apply ${annotation ?: setting}: the Python worker " +
        "builds the operator from its arguments and applies no other task setting",
    )
  }

  private var annotation: String? = null

  /**
   * Names the annotation that declares the setting of the next call, so that a refusal says what the author wrote and not
   * the method that the generated code calls. Generated code calls it before each setting that an annotation declares,
   * and the next call of a setting takes the name, so it is not for user code.
   *
   * @param annotation How the author spelled the setting, such as `@Airflow.OnFailureCallback`.
   * @return This task definition, for chaining.
   */
  fun viaAnnotation(annotation: String): TaskDef {
    this.annotation = annotation
    return this
  }

  private fun takeAnnotation(): String? = annotation.also { annotation = null }

  private fun configSchemaKey(
    key: String,
    value: Any?,
  ) {
    when (key) {
      "on_failure_fail_dagrun" -> {
        val enabled = checkConfigValue("task", mapOf(key to SchemaFields.ON_FAILURE_FAIL_DAGRUN), key, value) as Boolean
        // Python rejects only True on a task that is not a teardown, and keeps False.
        require(!enabled || isTeardown) { "Cannot set task on_failure_fail_dagrun for '$id' because it is not a teardown task." }
        if (isTeardown) onFailureFailDagrun = enabled
      }
      "trigger_rule" -> {
        require(!isTeardown) { "Cannot set trigger_rule on teardown task '$id'; a teardown always gets $TEARDOWN_TRIGGER_RULE" }
        configValues[key] = checkConfigValue("task", SchemaFields.TASK, key, value)
      }
      "map_index_template" -> {
        // Nothing renders the Jinja template, so the value is checked and dropped. It shipped as an
        // attribute in 1.0.0, so it is not refused until 2.0.
        checkConfigValue("task", SchemaFields.TASK, key, value)
        logger.warning(
          "mapIndexTemplate of task '$id' is deprecated and ignored, because nothing renders its Jinja template; " +
            "label an instance with client.setRenderedMapIndex(label)",
        )
      }
      else -> configValues[key] = checkConfigValue("task", SchemaFields.TASK, key, value)
    }
  }

  /**
   * Adds [callbacks] to the callbacks of each type, as [TaskRef.onExecuteCallback] and its siblings do. A task built
   * with [DagDef.addTask] is configured here, before the Dag takes it.
   *
   * @throws IllegalArgumentException if a callback is `null`, or a [PythonCallback] has an executor.
   */
  fun onExecuteCallback(vararg callbacks: Callback?): TaskDef {
    checkPythonApplies("onExecuteCallback(...)")
    callbackLists.add(CallbackType.ON_EXECUTE, "onExecuteCallback", callbacks)
    return this
  }

  fun onExecuteCallback(vararg callbacks: PythonCallback?): TaskDef {
    checkPythonApplies("onExecuteCallback(...)")
    callbackLists.add(CallbackType.ON_EXECUTE, "onExecuteCallback", callbacks)
    return this
  }

  fun onSuccessCallback(vararg callbacks: Callback?): TaskDef {
    checkPythonApplies("onSuccessCallback(...)")
    callbackLists.add(CallbackType.ON_SUCCESS, "onSuccessCallback", callbacks)
    return this
  }

  fun onSuccessCallback(vararg callbacks: PythonCallback?): TaskDef {
    checkPythonApplies("onSuccessCallback(...)")
    callbackLists.add(CallbackType.ON_SUCCESS, "onSuccessCallback", callbacks)
    return this
  }

  fun onFailureCallback(vararg callbacks: Callback?): TaskDef {
    checkPythonApplies("onFailureCallback(...)")
    callbackLists.add(CallbackType.ON_FAILURE, "onFailureCallback", callbacks)
    return this
  }

  fun onFailureCallback(vararg callbacks: PythonCallback?): TaskDef {
    checkPythonApplies("onFailureCallback(...)")
    callbackLists.add(CallbackType.ON_FAILURE, "onFailureCallback", callbacks)
    return this
  }

  fun onRetryCallback(vararg callbacks: Callback?): TaskDef {
    checkPythonApplies("onRetryCallback(...)")
    callbackLists.add(CallbackType.ON_RETRY, "onRetryCallback", callbacks)
    return this
  }

  fun onRetryCallback(vararg callbacks: PythonCallback?): TaskDef {
    checkPythonApplies("onRetryCallback(...)")
    callbackLists.add(CallbackType.ON_RETRY, "onRetryCallback", callbacks)
    return this
  }

  fun onSkippedCallback(vararg callbacks: Callback?): TaskDef {
    checkPythonApplies("onSkippedCallback(...)")
    callbackLists.add(CallbackType.ON_SKIPPED, "onSkippedCallback", callbacks)
    return this
  }

  fun onSkippedCallback(vararg callbacks: PythonCallback?): TaskDef {
    checkPythonApplies("onSkippedCallback(...)")
    callbackLists.add(CallbackType.ON_SKIPPED, "onSkippedCallback", callbacks)
    return this
  }

  companion object {
    /**
     * The task that runs [definition], which a Dag declares as a [TaskDefinition]. [dagId] only names the Dag in the message of
     * a refusal.
     */
    internal fun of(
      id: String,
      dagId: String,
      definition: Class<out TaskDefinition>,
    ): TaskDef {
      if (BaseSensor::class.java.isAssignableFrom(definition)) return sensor(id, definition.asSubclass(BaseSensor::class.java))
      require(Task::class.java.isAssignableFrom(definition)) {
        "Task '$id' of Dag '$dagId' runs class ${definition.name}, which is a TaskDefinition but neither a Task nor a BaseSensor"
      }
      return TaskDef(id, definition.asSubclass(Task::class.java))
    }

    /**
     * Creates a task that runs the sensor [definition], as [DagDef.task] does for a Dag.
     *
     * [DagDef.task] is the spelling user code uses; this is what a generated builder calls. The class has no instance until the Dag
     * is serialized or the task runs, so a constructor with side effects of a sensor that is only declared never runs. The
     * task's `definition` is an internal placeholder, because a sensor is not a [Task].
     */
    @JvmStatic
    fun sensor(
      id: String,
      definition: Class<out BaseSensor<*>>,
    ): TaskDef = TaskDef(id, SensorPlaceholder::class.java).also { it.sensorClass = definition }

    /**
     * Creates a setup task, as [DagDef.setup] does for a Dag.
     *
     * [DagDef.setup] is the spelling user code uses; this is what a generated builder calls.
     */
    @JvmStatic
    fun setup(
      id: String,
      definition: Class<out Task>,
    ): TaskDef = TaskDef(id, definition).also { it.isSetup = true }

    /** Creates a setup task that starts a run of another Dag, as [DagDef.setup] does for a Dag. */
    @JvmStatic
    fun setup(
      id: String,
      trigger: TriggerDagRun,
    ): TaskDef = TaskDef(id, trigger).also { it.isSetup = true }

    /** Creates a setup task that runs an operator, as [DagDef.setup] does for a Dag. */
    @JvmStatic
    fun setup(
      id: String,
      operatorTask: OperatorTask<*>,
    ): TaskDef = TaskDef(id, operatorTask).also { it.isSetup = true }

    /**
     * Creates a teardown task, as [DagDef.teardown] does for a Dag.
     *
     * [DagDef.teardown] is the spelling user code uses; this is what a generated builder calls.
     */
    @JvmStatic
    fun teardown(
      id: String,
      definition: Class<out Task>,
    ): TaskDef = TaskDef(id, definition).also { it.isTeardown = true }

    /** Creates a teardown task that starts a run of another Dag, as [DagDef.teardown] does for a Dag. */
    @JvmStatic
    fun teardown(
      id: String,
      trigger: TriggerDagRun,
    ): TaskDef = TaskDef(id, trigger).also { it.isTeardown = true }

    /** Creates a teardown task that runs an operator, as [DagDef.teardown] does for a Dag. */
    @JvmStatic
    fun teardown(
      id: String,
      operatorTask: OperatorTask<*>,
    ): TaskDef = TaskDef(id, operatorTask).also { it.isTeardown = true }
  }

  /** Records that this task runs after [upstreams], backing [Deps.Flow.before] and [Deps.Flow.after]. */
  internal fun dependsOn(vararg upstreams: TaskDef): TaskDef {
    this.upstreams += upstreams
    return this
  }
}

/**
 * A single unit of work executed by Airflow.
 *
 * Prefer using the [Airflow.Task] annotation with [Airflow.Dag] to have the
 * annotation processor generate an implementation for you. Only use this
 * interface if you need to do low-level plumbing.
 *
 * Implement this interface to define task logic. Airflow instantiates the class
 * via its no-argument constructor, then calls [execute] once per task-instance
 * run.
 *
 * Implement [InputTask] instead for a task the Python Dag file calls with
 * TaskFlow arguments; the SDK then resolves those arguments and injects them.
 *
 * @see Airflow.Dag
 * @see Airflow.Task
 * @see InputTask
 * @see StoppableTask
 */
interface Task : TaskDefinition {
  /**
   * Executes this task.
   *
   * Any exception thrown marks the task instance as failed. Use [client] to
   * read connections, variables, pull XComs, or to push an XCom for downstream
   * tasks.
   *
   * @param context Runtime context for the current execution workload.
   * @param client Client for Airflow API calls scoped to this exxecution.
   * @throws Exception on failure; the task instance is marked failed.
   */
  @Throws(Exception::class)
  fun execute(
    context: Context,
    client: Client,
  )
}
