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

import org.apache.airflow.sdk.execution.Cancellation
import org.apache.airflow.sdk.execution.Logger
import org.apache.airflow.sdk.execution.RunAssets
import org.apache.airflow.sdk.execution.SensorRun
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.internal.bindConf
import java.time.Duration
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.concurrent.TimeUnit
import org.apache.airflow.sdk.execution.comm.DagRun.DagRunType as CommDagRunType

private val logger = Logger(Context::class)

internal fun Any?.toDateTime(): OffsetDateTime? =
  when (this) {
    null -> null
    is OffsetDateTime -> this
    is String ->
      runCatching { OffsetDateTime.parse(this) }.getOrElse {
        logger.warning("Ignoring unparsable date-time in run context", mapOf("value" to this))
        null
      }
    else -> {
      logger.warning("Ignoring unexpected date-time value in run context", mapOf("value" to this))
      null
    }
  }

private fun Any?.toNullableString(field: String): String? =
  when (this) {
    null -> null
    is String -> this
    else -> {
      logger.warning("Ignoring a value that is not a string in the run context", mapOf("field" to field, "value" to this))
      null
    }
  }

private fun OffsetDateTime.toUtc(): OffsetDateTime = withOffsetSameInstant(ZoneOffset.UTC)

private fun Any?.toConf(): Map<String, Any?> =
  when (this) {
    null -> emptyMap()
    is Map<*, *> -> entries.mapNotNull { (key, value) -> (key as? String)?.let { it to value } }.toMap()
    else -> {
      logger.warning("Ignoring unexpected conf value in run context", mapOf("value" to this))
      emptyMap()
    }
  }

private fun CommDagRunType?.toDagRunType(): DagRunType? =
  when (this) {
    null -> null
    CommDagRunType.BACKFILL -> DagRunType.BACKFILL
    CommDagRunType.SCHEDULED -> DagRunType.SCHEDULED
    CommDagRunType.MANUAL -> DagRunType.MANUAL
    CommDagRunType.OPERATOR_TRIGGERED -> DagRunType.OPERATOR_TRIGGERED
    CommDagRunType.ASSET_TRIGGERED -> DagRunType.ASSET_TRIGGERED
    CommDagRunType.ASSET_MATERIALIZATION -> DagRunType.ASSET_MATERIALIZATION
  }

enum class DagRunType {
  BACKFILL,
  SCHEDULED,
  MANUAL,
  OPERATOR_TRIGGERED,
  ASSET_TRIGGERED,
  ASSET_MATERIALIZATION,
}

/**
 * Identifies the Dag run that the current task instance belongs to.
 *
 * The last six properties below are body properties, not constructor parameters, because `DagRun` is a data class that
 * shipped in 1.0.0: a new constructor parameter would change its constructor, `copy` and `equals`. The runtime sets
 * them, and a `DagRun` built with its constructor has the defaults described. `copy` and `equals` ignore them. Java
 * reads `getStartDate()` and so on.
 *
 * @property dagId ID of the Dag being run.
 * @property runId Unique identifier for this Dag run.
 * @property logicalDate A date-time that logically identifies the current Dag run.
 * @property dataIntervalStart Start of the data interval.
 * @property dataIntervalEnd End of the data interval.
 * @property runAfter A date-time tells the scheduler when the Dag run can be scheduled.
 * @property runType How the run was created.
 * @property conf The configuration for this run. [getConf] reads it into an
 *    instance of a class with typed fields.
 * @property startDate When the Dag run started, or `null` when it has not.
 * @property clearNumber How many times the Dag run was cleared; 0 for a run never cleared.
 * @property partitionKey The run's partition key, or `null` when it has none.
 * @property partitionDate The run's partition date, or `null` when it has none.
 * @property triggeringUserName Who triggered the run, or `null` when nobody did, such as a scheduled run.
 * @property note The Dag run's note as the task instance started, or `null` when the run has none. An empty note stays
 *    empty, so that "no note" and "removed note" differ. It does not show a note set since, by anyone, so a retry sees
 *    the note as it was when the retry started.
 */
data class DagRun(
  @JvmField val dagId: String,
  @JvmField val runId: String,
  @JvmField val logicalDate: OffsetDateTime?,
  @JvmField val dataIntervalStart: OffsetDateTime?,
  @JvmField val dataIntervalEnd: OffsetDateTime?,
  @JvmField val runAfter: OffsetDateTime?,
  @JvmField val runType: DagRunType?,
  @JvmField val conf: Map<String, Any?>,
) {
  /**
   * Reads [conf] into a new instance of [type]. For example, [type] can be a
   * class with one field per conf key.
   *
   * ```java
   * public static class EtlConf {
   *   public String targetTable; // set from the "target_table" key
   *   public int limit = 100;    // stays 100 when the conf has no "limit" key
   * }
   *
   * EtlConf etl = context.dagRun.getConf(EtlConf.class);
   * ```
   *
   * Each key goes to the field, setter or record component whose name matches
   * the key when case and underscores are ignored. If one key matches a name
   * exactly, that key wins over keys that match the same name only when case
   * and underscores are ignored. Objects nested in the conf follow the same
   * rules, including objects in lists and objects that are map values. The keys
   * of a map field stay as written.
   *
   * A value declared as `Object`, such as the values of a `Map<String, Object>`
   * field, holds a `java.util.Map` for a JSON object and a `java.util.List` for
   * an array, whatever Jackson modules the bundle includes.
   *
   * Keys that match no field are ignored, because other tasks in the run may
   * read them. A field with no matching key keeps its default value. The conf
   * holds only the values that the run was triggered with. This method does not
   * add the defaults of the Dag's params, so in a scheduled run, where the conf
   * is empty, no field has a matching key.
   *
   * The class needs a no-argument constructor and public fields or setters, so
   * a nested class must be `static`. A record also works. A record component
   * with no matching key is null. If the component has a primitive type, this
   * method throws instead, so a task that reads the conf into a record with a
   * primitive component fails in a scheduled run. In Kotlin, declare the fields
   * with `@JvmField` so that a property such as `isEnabled` keeps its name.
   *
   * Annotating a field with [ArgName] has no effect on this method. To set a
   * field from a key that no Java name can match, such as `target-table`, add
   * `@JsonProperty("target-table")` to that field. `@JsonProperty` needs
   * `com.fasterxml.jackson.core:jackson-annotations` in your build, because the
   * SDK keeps Jackson off your compile classpath. You can also read the key
   * from [conf].
   *
   * This method throws [IllegalArgumentException] in these cases:
   *
   * * A value, such as an empty string for an `int` field, cannot be converted
   *   to the type of its field.
   * * A key holds null for a primitive field, a list holds null for a primitive
   *   array such as `int[]`, or a primitive record component has no matching
   *   key. To let a field or a component receive null, declare it with a boxed
   *   type, such as `Integer`.
   * * Two keys, such as `target_table` and `TARGET_TABLE`, match the same field
   *   after case and underscores are ignored, but neither key matches the field
   *   name exactly.
   * * The class has two fields whose names differ only in case or underscores,
   *   such as `targetTable` and `target_table`. This method checks the class
   *   even when the conf is empty, so it throws in a scheduled run too.
   *
   * @param type Class to read the conf into.
   * @throws IllegalArgumentException in the cases listed above.
   */
  fun <T : Any> getConf(type: Class<T>): T = bindConf(conf, type)

  var startDate: OffsetDateTime? = null
    internal set

  var clearNumber: Int = 0
    internal set

  var partitionKey: String? = null
    internal set

  var partitionDate: OffsetDateTime? = null
    internal set

  var triggeringUserName: String? = null
    internal set

  var note: String? = null
    internal set
}

/**
 * Identifies the task instance that is currently executing.
 *
 * @property dagId ID of the parent Dag. Deprecated: the Dag run is stored once, under the task instance, so read
 *    `dagRun.dagId`. The field stays until the next major release removes it.
 * @property runId ID of the Dag run that triggered this instance. Deprecated for the same reason: read `dagRun.runId`.
 *    The field stays until the next major release removes it.
 * @property taskId ID of the task within the Dag.
 * @property mapIndex Index of a mapped task.
 * @property tryNumber How many times this task instance has been attempted.
 * @property expandedTiCount How many instances the task's expansion has, for "instance 3 of 10"; `null` for a task that
 *    is not mapped. Airflow knows it only once the task is expanded, so it is never used to resolve the task's arguments.
 * @property maxTries How many tries Airflow allows after the first, as Airflow sends it; Airflow raises it when a task is
 *    cleared. It is 0 on a task instance built by hand.
 * @property startDate When this task instance first started; for a task that resumed after a deferral, the first start. It
 *    is `null` only on a task instance built by hand, because the 1.0.0 constructor cannot take it.
 * @property dagRun The Dag run this task instance belongs to. For a task the SDK runs it is the same object as
 *    [Context.dagRun]: the runtime builds one context for the task. Building a [Context] sets it, so it is also set for a
 *    context built by hand, and it is `null` only on a task instance that no [Context] was built with. A task instance
 *    that more than one context holds, which includes a context made with `copy`, holds the Dag run of the context built
 *    last. Java reads it with `getDagRun()`.
 */
data class TaskInstance(
  @Deprecated("Read dagRun.dagId. The next major release removes this field.", ReplaceWith("dagRun!!.dagId"))
  @JvmField val dagId: String,
  @Deprecated("Read dagRun.runId. The next major release removes this field.", ReplaceWith("dagRun!!.runId"))
  @JvmField val runId: String,
  @JvmField val taskId: String,
  @JvmField val mapIndex: Int?,
  @JvmField val tryNumber: Int,
) {
  // A body property for the reason `expandedTiCount` is one, so the 1.0.0 constructor, `copy` and `equals` stay. The two
  // deprecated members above stay constructor parameters, because a 1.0.0 caller passes them. The SDK never reads them.
  // Volatile, so that a task that hands its context to another thread sees the Dag run the last context set.
  @Volatile
  var dagRun: DagRun? = null
    internal set

  var maxTries: Int = 0
    internal set

  var startDate: OffsetDateTime? = null
    internal set

  // A property of the body and not a `@JvmField` constructor parameter like the fields above: TaskInstance is a data
  // class that shipped in 1.0.0, so a new constructor parameter would change its constructor, `copy` and `equals`, and
  // a field cannot have the internal setter the runtime sets it through after the object is built, which keeps a task
  // from changing what it was told. Java reads it through `getExpandedTiCount()`.
  var expandedTiCount: Int? = null
    internal set
}

/**
 * Runtime context passed to the task execution.
 *
 * Provides metadata about the current Dag run and task instance. Use [Client]
 * to interact with Airflow at runtime.
 *
 * The context stores the Dag run once under the task instance: building it sets `ti.dagRun` to [dagRun], so a unit test
 * that builds `Context(dagRun, ti)` gets it too, and the two are one object until another context is built with the same
 * `ti`. The task instance cannot be copied, because it is a constructor parameter of a 1.0.0 data class, so a task
 * instance shared by two contexts, which includes one made with `copy`, holds the Dag run of the context built last. The
 * runtime builds one context per task and never shares one. The deprecated `ti.dagId` and `ti.runId` stay as the caller
 * passed them, and nothing fills them from the Dag run or compares them.
 *
 * @property dagRun Dag run the currently executing task instance belongs to.
 * @property ti Currently executing task instance.
 */
data class Context(
  @JvmField val dagRun: DagRun,
  @JvmField val ti: TaskInstance,
) {
  init {
    // Whatever the flat ids of `ti` say stays as passed: a 1.0.0 caller built them, and nothing compares them.
    ti.dagRun = dagRun
  }

  /** Registration of the executing task; resolves wired data inputs. */
  internal var taskDef: TaskDef? = null

  // Set by the runtime for every run, and read by a sensor for its reschedule count and first reschedule date.
  internal var sensorRun: SensorRun? = null

  // Set by the runtime for every run, and read by the accessors of the task's assets. A context built in any other way
  // has none.
  internal var runAssets: RunAssets? = null

  /**
   * The accessor for the events this task records about [asset], an outlet of the task: the extra information of the
   * event Airflow records when the task succeeds, its partition keys, and for an alias the assets it made events for.
   * Airflow records an event for each outlet of a task that succeeds, whether or not the task calls this; getting the
   * accessor of an asset records one with empty extra information, as in Python.
   *
   * An asset or an alias that is not an outlet of the task gets an accessor too, as in Python, and its events are
   * dropped after one error in the task log. A reference is looked up when the task first uses it, and the SDK keeps
   * the result for the task instance.
   *
   * @param asset An asset, an alias or a reference. Assets are matched by name and URI, so the object need not be
   *    the one that declares the outlet.
   * @return The accessor, which is the same for the same outlet.
   * @throws IllegalStateException if [asset] is a reference that points at no asset, or this context was not made by
   *    the runtime of a task.
   * @throws IllegalArgumentException if [asset] is `null`.
   */
  fun outletEvents(asset: AssetLike?): OutletEventAccessor {
    val assets = runAssets ?: throw IllegalStateException("Context.outletEvents: this context has no task assets; the runtime sets them")
    return assets.outletEvents(notNull("Context.outletEvents", "asset", asset))
  }

  /**
   * The events that caused this Dag run, for [asset]: those of the asset itself, or, for an [AssetAlias], those that
   * arrived through it. Airflow lists them in the run's start-up details, so no request is made for an asset or an
   * alias. An `Asset` matches an event by name and URI, so one of the name of an event's asset and another URI does
   * not match; a URI that is not one of the task's own, or of the Dag's schedule, is normalized by the supervisor
   * once. A reference is looked up once and matched with the asset it points at, as in Python.
   *
   * @param asset An asset, an alias or a reference. It need not be an inlet or an outlet, nor be in the Dag's
   *    schedule.
   * @return The events, in the order Airflow lists them. The list is empty when the run had no event for [asset], as
   *    for a run that nothing triggered, as Python's accessor, which is a `defaultdict`, answers.
   * @throws IllegalStateException if [asset] is a reference that points at no asset, or this context was not made by
   *    the runtime of a task.
   * @throws IllegalArgumentException if [asset] is `null`.
   */
  fun triggeringAssetEvents(asset: AssetLike?): List<TriggeringAssetEvent> {
    val assets =
      runAssets ?: throw IllegalStateException("Context.triggeringAssetEvents: this context has no task assets; the runtime sets them")
    return assets.triggeringEvents(notNull("Context.triggeringAssetEvents", "asset", asset))
  }

  // Set by the runtime for a task that runs in a task loop. A failed read is not kept, so a second call asks again.
  internal var loopReader: Lazy<Loop<Any?>>? = null

  /**
   * The iteration of a task loop that this task runs in, for a task in a loop's
   * body or its gate.
   *
   * From the second iteration on, the first call reads the previous iteration's
   * result, and a gate's first call also reads this iteration's result, so it can
   * fail as a read of an XCom can. Later calls return the same values without a
   * request.
   *
   * @throws IllegalStateException if the task does not run in a task loop.
   */
  fun loop(): Loop<Any?> = loopReader?.value ?: throw IllegalStateException("Task '${ti.taskId}' does not run in a task loop")

  // Only from() sets this field. A context made in any other way, including with copy(), keeps it null.
  private var cancellation: Cancellation? = null

  /**
   * Whether Airflow has asked this task to stop.
   *
   * Airflow asks a running task to stop when, for example, a user marks its task
   * instance as failed. The supervisor, which is the Airflow process that started
   * the JVM, then sends the JVM SIGTERM. If the JVM is still running after a
   * grace period, the supervisor sends SIGKILL.
   *
   * Only a [StoppableTask], and an [org.apache.airflow.sdk.provider.Operator] that overrides `onKill`, can call this
   * method, because the SDK catches the stop signal only for those. For any other task, the JVM handles the
   * signal as it would without the SDK: by default the JVM runs its shutdown hooks
   * and exits. Such a task could never see a stop request, so this method throws
   * instead of returning false. If the exception fails the task, Airflow does not
   * retry the task, because a retry would fail the same way.
   *
   * The context that the SDK passes to the task keeps seeing the stop request
   * after the task returns. A context made in any other way never sees a stop
   * request, and this method returns false for it. That includes a context that
   * a unit test makes to call a task directly, and a context made with `copy()`.
   *
   * @throws IllegalStateException if the running task is not a [StoppableTask] or an operator with an `onKill`.
   */
  fun isCancelled(): Boolean = cancellation?.check() ?: false

  /**
   * Whether Airflow has asked this task to stop, without the exception that [isCancelled] throws for a task that
   * cannot see the request. It is `false` for such a task, for a context a test builds and for one made with `copy()`.
   */
  internal fun stopRequested(): Boolean = cancellation?.isRequested() ?: false

  /** Whether the task was asked to stop, as its own thread sees it, also when onKill asks. */
  internal fun stopRequestedForTask(): Boolean = cancellation?.isRequestedForTask() ?: false

  /**
   * Waits until Airflow asks this task to stop, or until [timeout] passes.
   *
   * Use this method in place of [Thread.sleep] in a polling loop, so the task
   * stops waiting as soon as Airflow asks it to stop. See [isCancelled] for when
   * Airflow asks a task to stop, and for which tasks can call this method.
   *
   * On a context that never sees a stop request, as described in [isCancelled],
   * this method waits for the whole [timeout] and returns false.
   *
   * @param timeout How long to wait at most.
   * @return `true` if Airflow asked the task to stop, `false` if [timeout]
   *    passed first.
   * @throws IllegalStateException if the running task is not a [StoppableTask].
   * @throws InterruptedException if the waiting thread is interrupted.
   */
  @Throws(InterruptedException::class)
  fun awaitCancellation(timeout: Duration): Boolean {
    val cancellation = cancellation
    if (cancellation == null) {
      TimeUnit.NANOSECONDS.sleep(TimeUnit.NANOSECONDS.convert(timeout))
      return false
    }
    return cancellation.await(timeout)
  }

  internal companion object {
    fun from(
      request: StartupDetails,
      taskDef: TaskDef? = null,
      cancellation: Cancellation? = null,
    ): Context {
      // The supervisor schema requires start_date. Server.dispatchTask refuses a frame without it, so only a request built
      // by hand gets here without one.
      val startDate = checkNotNull(request.startDate) { "StartupDetails has no start_date" }
      return Context(
        dagRun =
          with(request.tiContext.dagRun) {
            DagRun(
              dagId = dagId,
              runId = runId,
              logicalDate = logicalDate.toDateTime(),
              dataIntervalStart = dataIntervalStart.toDateTime(),
              dataIntervalEnd = dataIntervalEnd.toDateTime(),
              runAfter = runAfter.toDateTime(),
              runType = runType.toDagRunType(),
              conf = conf.toConf(),
            ).also {
              it.startDate = this.startDate.toDateTime()?.toUtc()
              it.clearNumber = clearNumber ?: 0
              it.partitionKey = partitionKey.toNullableString("partition_key")
              it.partitionDate = this.partitionDate.toDateTime()?.toUtc()
              it.triggeringUserName = triggeringUserName.toNullableString("triggering_user_name")
              it.note = note.toNullableString("note")
            }
          },
        ti =
          with(request.ti) { TaskInstance(dagId, runId, taskId, mapIndex, tryNumber) }
            .also {
              it.expandedTiCount = request.tiContext.expandedTiCount
              it.maxTries = request.tiContext.maxTries ?: 0
              it.startDate = startDate.toUtc()
            },
      ).also {
        it.taskDef = taskDef
        it.cancellation = cancellation
      }
    }
  }
}
