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

import org.apache.airflow.sdk.execution.ArgBinding
import org.apache.airflow.sdk.execution.AssetStateStoreImpl
import org.apache.airflow.sdk.execution.Client
import org.apache.airflow.sdk.execution.InletEvents
import org.apache.airflow.sdk.execution.RunAssets
import org.apache.airflow.sdk.execution.UnsupportedArgBindingException
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.decodeArgBindings
import org.apache.airflow.sdk.internal.ArgValues
import java.time.Duration
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.time.temporal.ChronoUnit
import kotlin.math.floor

/**
 * A connection registered in Airflow's connection store.
 *
 * @property id Connection ID as configured in Airflow.
 * @property type Connection type (e.g. `"http"`, `"postgres"`), if configured.
 * @property host Hostname, if configured.
 * @property schema Schema or database name, if configured.
 * @property login Username, if configured.
 * @property password Password, if configured.
 * @property port Port number, if configured.
 * @property extra JSON blob of extra connection parameters, if configured.
 */
data class Connection(
  @JvmField val id: String,
  @JvmField val type: String?,
  @JvmField val host: String?,
  @JvmField val schema: String?,
  @JvmField val login: String?,
  @JvmField val password: String?,
  @JvmField val port: Int?,
  @JvmField val extra: Any?,
)

/**
 * The most recent earlier run of the same Dag that succeeded. Each property is `null` when Airflow has no value for it,
 * such as the data interval of a run without a logical date. The times are in UTC.
 *
 * @property dataIntervalStart Start of the run's data interval.
 * @property dataIntervalEnd End of the run's data interval.
 * @property startDate When the run started.
 * @property endDate When the run ended.
 */
class PreviousSuccessfulDagRun(
  @JvmField val dataIntervalStart: OffsetDateTime?,
  @JvmField val dataIntervalEnd: OffsetDateTime?,
  @JvmField val startDate: OffsetDateTime?,
  @JvmField val endDate: OffsetDateTime?,
) {
  internal fun isEmpty() = dataIntervalStart == null && dataIntervalEnd == null && startDate == null && endDate == null
}

// A date that does not parse is an error and not null, because null would say there is no previous run. A MessagePack
// timestamp reaches here as an ISO string, because the reply is converted through Jackson.
private fun Any?.toResultDate(field: String): OffsetDateTime? =
  when (this) {
    null -> null
    is String ->
      runCatching { OffsetDateTime.parse(this).withOffsetSameInstant(ZoneOffset.UTC) }.getOrElse {
        throw ApiError("decoding previous successful Dag run result: $field is not a date-time: $this")
      }
    else -> throw ApiError("decoding previous successful Dag run result: $field is not a date-time: $this")
  }

/**
 * Client for Airflow API calls scoped to the current task instance.
 *
 * An instance is provided when a task is being executed. All reads and writes
 * are automatically scoped to the current Dag run and task instance unless you
 * pass explicit IDs.
 *
 * A [Callback] that Airflow runs outside a task's own run, for a Dag run that ended, a task that Airflow ended or
 * a missed deadline, gets a client that has no task instance. It reads Variables, Connections and XComs, taking the
 * Dag run of the request as the default, since those are all the supervisor that hosts it serves. Every other
 * method throws an [IllegalStateException] that says so, and sends nothing. A callback that runs for the task's
 * own run, after its state was sent, gets the task's own client.
 */
class Client private constructor(
  private val taskDetails: StartupDetails?,
  private val callbackScope: CallbackScope?,
  internal val impl: Client,
  env: (String) -> String?,
) {
  /** A client of the run of a task: every call is scoped to the task instance that [details] describes. */
  internal constructor(
    details: StartupDetails,
    impl: Client,
    env: (String) -> String? = System::getenv,
  ) : this(details, null, impl, env)

  /**
   * A client of a callback that runs outside a task's own run, which has no task instance: it reads Variables,
   * Connections and XComs, since those are all the supervisor that hosts it serves, and everything else throws.
   */
  internal constructor(scope: CallbackScope, impl: Client) : this(null, scope, impl, System::getenv)

  // What an XCom read takes as its Dag and its run when the call names none: those of the task instance, or of the
  // callback's request.
  private val defaultDagId: String get() = callbackScope?.dagId ?: details.ti.dagId
  private val defaultRunId: String get() = callbackScope?.runId ?: details.ti.runId

  /** The start-up details of the task this client belongs to; a client of a callback has none. */
  internal val details: StartupDetails
    get() = checkNotNull(taskDetails) { "This client belongs to a callback, which has no task instance" }

  internal companion object {
    /**
     * Default XCom key used for a task's return value ({@value}).
     */
    const val XCOM_RETURN_KEY = "return_value"
  }

  // Set by the runtime for every run, and read by the accessors of the task's assets. A client built in any other way
  // has none.
  internal var runAssets: RunAssets? = null

  /** Whether this client belongs to a callback that runs outside a task's own run. */
  private val isCallbackClient: Boolean get() = taskDetails == null

  /** Refuses a call that needs a task instance when this client belongs to a callback with none. */
  private fun requireTask(method: String) {
    check(!isCallbackClient) { "$method is not available in a callback: it has no task instance" }
  }

  /** Refuses a call that the supervisor hosting a callback does not serve, which is any that is not a read. */
  private fun requireServed(method: String) {
    check(!isCallbackClient) { callbackUnavailable(method) }
  }

  /**
   * The events of [asset], an inlet of this task, which Airflow has recorded: the oldest or the newest one, or those
   * that filters select, as Python's `inlet_events[asset]` does. Each call of the accessor asks Airflow, and nothing
   * is kept. An `Asset` is matched by its name and its URI as Airflow stores it, so the object need not be the one
   * that declares the inlet, but one of the name of an inlet and another URI is not an inlet. An inlet that is a
   * reference is matched with the asset it points at, and a reference by its name or its URI.
   *
   * @param asset An asset, an alias or a reference, which is an inlet of the task.
   * @return The accessor.
   * @throws IllegalStateException if [asset] is not an inlet of the task, or this client was not made by the runtime
   *    of a task.
   * @throws IllegalArgumentException if [asset] is `null`.
   */
  fun inletEvents(asset: AssetLike?): InletEventAccessor {
    requireTask("inletEvents")
    val assets = runAssets ?: throw IllegalStateException("Client.inletEvents: this client has no task assets; the runtime sets them")
    return InletEvents(assets.inletTarget(notNull("Client.inletEvents", "asset", asset)), impl)
  }

  /**
   * The state store of [asset], an inlet or an outlet of this task, as Python's `asset_state_store[asset]`: key-value
   * state that Airflow keeps for the asset across Dag runs, shared by every task that uses it. An asset is addressed
   * by its name. Airflow's `[workers] state_store_backend` applies to it as it does to a Python task.
   *
   * An alias is not accepted, and an alias inlet is not expanded into its assets, which Python does.
   *
   * @param asset An inlet or outlet of the task: an asset, or a reference by name.
   * @return The store.
   * @throws IllegalStateException if [asset] is neither an inlet nor an outlet of the task, or this client was not
   *    made by the runtime of a task.
   * @throws IllegalArgumentException if [asset] is `null`.
   */
  fun assetStateStore(asset: Asset?): AssetStateStore = assetStateStoreOf(notNull("Client.assetStateStore", "asset", asset))

  /**
   * As [assetStateStore] for an asset, for a reference: one by name addresses the asset by name, and one by URI by the
   * URI it was declared with.
   */
  fun assetStateStore(asset: AssetRef?): AssetStateStore = assetStateStoreOf(notNull("Client.assetStateStore", "asset", asset))

  private fun assetStateStoreOf(asset: AssetLike): AssetStateStore {
    requireTask("assetStateStore")
    val assets = runAssets ?: throw IllegalStateException("Client.assetStateStore: this client has no task assets; the runtime sets them")
    return AssetStateStoreImpl(assets.stateTarget(asset), impl)
  }

  /**
   * Key-value state scoped to the current task instance.
   *
   * Entries survive retries of the task instance within the same Dag run, so
   * they can carry things like an external job ID across attempts.
   */
  val taskStateStore: TaskStateStore = TaskStateStore(taskDetails, impl, env)

  /**
   * Retrieves a connection from the Airflow connection store.
   *
   * @param id Connection ID as configured in Airflow.
   * @return The connection.
   * @throws ApiError if the connection does not exist or the API call fails.
   */
  fun getConnection(id: String): Connection =
    with(impl.getConnection(id)) {
      Connection(
        id = connId,
        type = connType,
        host = host as String?,
        schema = schema as String?,
        login = login as String?,
        password = password as String?,
        // The msgpack decoder yields Long for wire integers, so convert
        // numerically instead of casting.
        port = (port as Number?)?.toInt(),
        extra = extra,
      )
    }

  /**
   * Retrieves an Airflow variable.
   *
   * @param key Variable key.
   * @return The variable value, or `null` if the variable is not set.
   * @throws ApiError if the API call fails.
   */
  fun getVariable(key: String): Any? = impl.getVariable(key)?.value

  /**
   * Stores an Airflow variable, replacing any existing value.
   *
   * The value is stored as-is. Serialize structured data (for example to
   * JSON) before storing it.
   *
   * @param key Variable key.
   * @param value Value to store.
   * @param description Description of the variable.
   * @throws ApiError if the API call fails.
   */
  @JvmOverloads fun setVariable(
    key: String,
    value: String,
    description: String? = null,
  ) {
    requireServed("setVariable")
    impl.setVariable(key = key, value = value, description = description)
  }

  /**
   * Deletes an Airflow variable.
   *
   * @param key Variable key.
   * @throws ApiError if the API call fails.
   */
  fun deleteVariable(key: String) {
    requireServed("deleteVariable")
    impl.deleteVariable(key)
  }

  /**
   * Reads an XCom value pushed by another task.
   *
   * The current Dag run's [dagId][TaskInstance.dagId] and
   * [runId][TaskInstance.runId] are used by default; override them only when
   * reading across Dags or runs.
   *
   * @param key XCom key to read; defaults to [XCOM_RETURN_KEY].
   * @param dagId Dag that owns the XCom; defaults to the current Dag.
   * @param taskId Task that pushed the XCom.
   * @param runId Run that produced the XCom; defaults to the current run.
   * @param mapIndex Map index of the task instance to read, or `null` to read
   *    the task's result. See below.
   * @param includePriorDates If `true`, also search earlier Dag-run dates.
   * @return The XCom value, or `null` if none was pushed.
   * @throws ApiError if the API call fails.
   *
   * With [mapIndex] `null`, what is read depends on whether the task is mapped,
   * as its definition in the Dag says, not on how many instances it ran:
   *
   * - For a task that is not mapped, its value.
   * - For a mapped task, its "collective result": the values of all its
   *   instances in a list, ordered by map index. Instances that pushed nothing
   *   are left out. If none pushed a value, including when the task expanded
   *   to no instances, the result is `null`.
   *
   * A map index reads that one instance's value. One that selects no task
   * instance of the task, such as any map index of a task that is not mapped,
   * reads `null`.
   */
  @JvmOverloads fun getXCom(
    key: String = XCOM_RETURN_KEY,
    dagId: String = defaultDagId,
    taskId: String,
    runId: String = defaultRunId,
    mapIndex: Int? = null,
    includePriorDates: Boolean = false,
  ): Any? =
    impl
      .getXCom(
        key = key,
        dagId = dagId,
        taskId = taskId,
        runId = runId,
        mapIndex = mapIndex,
        includePriorDates = includePriorDates,
      ).value

  /**
   * Reads an XCom value as the untyped [getXCom] does, decoded into [type] as a
   * task argument is.
   *
   * @param type The class to decode the value into.
   * @param key XCom key to read; defaults to [XCOM_RETURN_KEY].
   * @param dagId Dag that owns the XCom; defaults to the current Dag.
   * @param taskId Task that pushed the XCom.
   * @param runId Run that produced the XCom; defaults to the current run.
   * @param mapIndex Map index of the task instance to read, or `null` to read
   *    the task's result, as the untyped [getXCom] reads it.
   * @param includePriorDates If `true`, also search earlier Dag-run dates.
   * @return The value, or `null` if none was pushed.
   * @throws ApiError if the API call fails.
   */
  @JvmOverloads fun <T> getXCom(
    type: Class<T>,
    key: String = XCOM_RETURN_KEY,
    dagId: String = defaultDagId,
    taskId: String,
    runId: String = defaultRunId,
    mapIndex: Int? = null,
    includePriorDates: Boolean = false,
  ): T? {
    val value = getXCom(key, dagId, taskId, runId, mapIndex, includePriorDates)
    @Suppress("UNCHECKED_CAST")
    return ArgValues.decode(value, type) as T?
  }

  /**
   * Every value that task [taskId] stored under [key] in a Dag run, each decoded
   * into [elementType] when it is read: every iteration of a task in a loop's
   * body, read from outside the loop. Nothing is fetched until the sequence is
   * read.
   *
   * It takes [getXCom]'s parameters but `mapIndex` and `includePriorDates`: a
   * sequence holds every value of one run, so it has neither one instance nor
   * earlier runs to pick.
   *
   * @param elementType The class to decode each value into.
   * @param key XCom key to read; defaults to [XCOM_RETURN_KEY].
   * @param dagId Dag that owns the values; defaults to the current Dag.
   * @param taskId Task that pushed the values.
   * @param runId Run that produced the values; defaults to the current run.
   */
  @JvmOverloads fun <E> getXComSequence(
    elementType: Class<E>,
    key: String = XCOM_RETURN_KEY,
    dagId: String = defaultDagId,
    taskId: String,
    runId: String = defaultRunId,
  ): XComSequence<E> {
    requireServed("getXComSequence")
    return LazyXComSequence(
      impl,
      dagId,
      runId,
      taskId,
      key,
      previousIteration = false,
      elementType = elementType,
    )
  }

  /**
   * Pushes an XCom value for downstream tasks to read.
   *
   * @param key XCom key; defaults to [XCOM_RETURN_KEY].
   * @param value Value to push. Must be JSON-serializable; `null` stores a null
   *    XCom. The SDK rejects byte arrays, so encode binary data as a string
   *    first, for example with Base64. Objects are encoded with Jackson and the
   *    Jackson modules in the bundle, so Scala values need `jackson-module-scala`.
   *    A Java bean, record or Kotlin data class is stored as an object of its
   *    properties. Without `jackson-module-scala`, a Scala collection or `Option`
   *    is stored as its bean properties, and a case class, which has none, is
   *    rejected. A Jackson module that fails to load or register, such as one
   *    built for another Jackson version, is skipped with a warning in the task
   *    log.
   * @throws ApiError if the API call fails.
   * @throws IllegalArgumentException if [value] is or contains a type that the
   *    SDK cannot send, such as a byte array or an object with no properties to
   *    encode.
   */
  @JvmOverloads fun setXCom(
    key: String = XCOM_RETURN_KEY,
    value: Any?,
  ) {
    requireServed("setXCom")
    impl.setXCom(
      key = key,
      value = value,
      dagId = details.ti.dagId,
      taskId = details.ti.taskId,
      runId = details.ti.runId,
      mapIndex = details.ti.mapIndex ?: -1,
    )
  }

  /**
   * Labels this task instance in the UI, as `map_index_template` does for a Python
   * task, such as the file a mapped instance reads. The label shows in the grid and
   * the instance's details, whether the instance succeeds, fails or is skipped.
   *
   * Nothing renders a Jinja template for a Java task, so this call is the only way
   * to label an instance. It is not limited to a mapped task: Airflow accepts it on
   * any task instance.
   *
   * @param label The label. An empty one is refused by Airflow.
   * @throws ApiError if Airflow refuses the label or the call fails.
   */
  fun setRenderedMapIndex(label: String) {
    requireTask("setRenderedMapIndex")
    impl.setRenderedMapIndex(label)
  }

  /**
   * Reads the previous successful run of this task's Dag, as Python's `prev_start_date_success`,
   * `prev_end_date_success`, `prev_data_interval_start_success` and `prev_data_interval_end_success` give it. It is the
   * run of the same Dag with the latest logical date before this run's whose state is success, of any run type, so a
   * manual run with a logical date counts and a run in any other state is skipped.
   *
   * Each call asks Airflow again.
   *
   * @return The previous successful run, or `null` when there is none: for a first run, for a Dag run without a logical
   *    date, and when no earlier run succeeded. In Python, `prev_start_date_success` and `prev_end_date_success` are
   *    `None` then, and the two `prev_data_interval_*_success` keys are absent when the run has no logical date.
   * @throws ApiError if the API call fails, or Airflow answers with a value that is not a date-time.
   */
  fun getPreviousSuccessfulDagRun(): PreviousSuccessfulDagRun? {
    requireTask("getPreviousSuccessfulDagRun")
    val result = impl.getPreviousSuccessfulDagRun(details.ti.id)
    val previous =
      PreviousSuccessfulDagRun(
        dataIntervalStart = result.dataIntervalStart.toResultDate("data_interval_start"),
        dataIntervalEnd = result.dataIntervalEnd.toResultDate("data_interval_end"),
        startDate = result.startDate.toResultDate("start_date"),
        endDate = result.endDate.toResultDate("end_date"),
      )
    return previous.takeUnless { it.isEmpty() }
  }

  /**
   * Sets the note of this task's Dag run, as Python's `update_dagrun_note` does. A note replaces the one the run has, and
   * an empty note removes it, so pass `""` and not `null` to remove it. Airflow stores the note without an author.
   *
   * A note has at most 1000 characters, counted in Unicode code points as Python counts them, so one emoji counts once.
   * A NUL is sent unchanged. [DagRun.note] of this context is the note as the task started, so it does not show the note
   * set here, and a retry sees the note as it was when the retry started.
   *
   * @param note The note.
   * @throws IllegalArgumentException if the note has more than 1000 characters, or a lone surrogate, which has no UTF-8
   *    encoding and would be stored as `?`. Nothing is sent then.
   * @throws ApiError if Airflow refuses the note, or the call fails, for example for a Dag run cleared while the task runs.
   */
  fun updateDagRunNote(note: String) {
    requireTask("updateDagRunNote")
    impl.updateDagRunNote(details.ti.id, note)
  }

  /** The bindings as `ti_run` stored them: for a mapped task, the `param` entries Airflow resolves per instance. */
  internal val storedBindings: List<ArgBinding> by lazy {
    decodeArgBindings(details.tiContext?.argBindings)
  }

  /** What Airflow resolved for this instance, once the runtime of a mapped task of a Dag definition asked it to. */
  internal var resolvedBindings: List<ArgBinding>? = null

  /** The bindings the task's parameters read: what Airflow resolved for a mapped instance, else the stored ones. */
  internal val argBindings: List<ArgBinding> get() = resolvedBindings ?: storedBindings

  /** Whether this run is a mapped instance whose arguments Airflow resolved, so each is one object of its source. */
  internal val isMappedInstance: Boolean get() = resolvedBindings != null

  // A literal binding carries the inline value from the Dag file; an XCom
  // binding pulls the bound upstream task's return-value XCom. A sequence is
  // read lazily by a parameter that declares an XComSequence, never here, and a
  // param or kwargs binding is the stored form that Airflow resolves first.
  internal fun resolveBinding(binding: ArgBinding): Any? =
    when (binding) {
      is ArgBinding.Literal -> binding.value
      is ArgBinding.XCom -> getXCom(taskId = binding.taskId)
      is ArgBinding.Sequence ->
        throw UnsupportedArgBindingException(
          "Task argument \"${binding.name}\" is every result of task \"${binding.taskId}\", " +
            "so its parameter must be an XComSequence<E>",
        )
      is ArgBinding.Param ->
        throw UnsupportedArgBindingException(
          "Task argument \"${binding.name}\" arrived unresolved, but Airflow resolves a mapped instance's " +
            "arguments before it starts a stub task, so this Airflow and this SDK disagree about who resolves them",
        )
    }
}

/**
 * Key-value state scoped to one task instance, shared across its retries
 * within the same Dag run.
 *
 * Values must be JSON-serializable. Every key has an expiry: by default the
 * deployment's `[state_store] default_retention_days`, which the coordinator
 * passes to the JVM as `AIRFLOW__STATE_STORE__DEFAULT_RETENTION_DAYS`; [set]
 * also takes an explicit retention, or [NEVER_EXPIRE] for a key that garbage
 * collection skips.
 *
 * Values are stored in the metadata database as-is; the `[workers]
 * state_store_backend` used by Python tasks is not applied here.
 */
class TaskStateStore internal constructor(
  private val taskDetails: StartupDetails?,
  private val impl: Client,
  private val env: (String) -> String?,
) {
  /** The task instance this store belongs to; a store of a callback outside a task's own run has none and refuses. */
  private fun details(method: String): StartupDetails = taskDetails ?: throw IllegalStateException(callbackUnavailable(method))

  companion object {
    /**
     * Pass as the retention of [set] to store a key that never expires and is
     * skipped by Airflow's periodic garbage collection.
     */
    @JvmField val NEVER_EXPIRE: Duration = ChronoUnit.FOREVER.duration

    internal const val DEFAULT_RETENTION_DAYS_ENV = "AIRFLOW__STATE_STORE__DEFAULT_RETENTION_DAYS"
  }

  /**
   * Reads the value stored under [key].
   *
   * @return The stored value, or `null` if the key is not set.
   * @throws ApiError if the API call fails.
   */
  fun get(key: String): Any? = impl.getTaskStateStore(details("taskStateStore.get").ti.id, key)?.value

  /**
   * Stores [value] under [key], replacing any existing value.
   *
   * @param key State key.
   * @param value Value to store, encoded as for [setXCom][Client.setXCom].
   * @param retention How long to keep the key. Must be positive, or
   *   [NEVER_EXPIRE]; `null` uses `[state_store] default_retention_days`.
   * @throws IllegalArgumentException if [value] cannot be sent, if [retention] is
   *   zero or negative, or if the default retention from the environment is not a
   *   non-negative integer.
   * @throws IllegalStateException if [retention] is `null` and the coordinator
   *   did not pass `[state_store] default_retention_days` to the JVM.
   * @throws ApiError if the API call fails.
   */
  @JvmOverloads fun set(
    key: String,
    value: Any,
    retention: Duration? = null,
  ) {
    val tiId = details("taskStateStore.set").ti.id
    val now = OffsetDateTime.now(ZoneOffset.UTC)
    val expiresAt =
      when {
        retention == null -> resolveDefaultExpiry(now)
        retention == NEVER_EXPIRE -> null
        retention.isNegative || retention.isZero ->
          throw IllegalArgumentException(
            "Task state retention must be positive or TaskStateStore.NEVER_EXPIRE, got $retention for key '$key'",
          )
        else -> now.plus(retention)
      }
    impl.setTaskStateStore(tiId = tiId, key = key, value = value, expiresAt = expiresAt)
  }

  /**
   * Deletes the value stored under [key]. Does nothing if the key is not set.
   *
   * @throws ApiError if the API call fails.
   */
  fun delete(key: String) = impl.deleteTaskStateStore(details("taskStateStore.delete").ti.id, key)

  /**
   * Deletes every key stored for this task instance.
   *
   * @throws ApiError if the API call fails.
   */
  fun clear() = impl.clearTaskStateStore(details("taskStateStore.clear").ti.id)

  private fun resolveDefaultExpiry(now: OffsetDateTime): OffsetDateTime? {
    val raw =
      env(DEFAULT_RETENTION_DAYS_ENV)
        ?: throw IllegalStateException(
          "$DEFAULT_RETENTION_DAYS_ENV is not set, so the default retention is unknown. The coordinator passes " +
            "[state_store] default_retention_days to the JVM; pass a retention or TaskStateStore.NEVER_EXPIRE " +
            "to set the expiry explicitly.",
        )
    val days = parseRetentionDays(raw)
    return if (days == 0) null else now.plusDays(days.toLong())
  }

  // Accepts "7.0" because Python's conf.getint does.
  private fun parseRetentionDays(raw: String): Int {
    val days =
      raw.trim().toIntOrNull()
        ?: raw
          .trim()
          .toDoubleOrNull()
          ?.takeIf { it.isFinite() && it == floor(it) }
          ?.toInt()
        ?: throw IllegalArgumentException(
          "Failed to convert value to int. Please check 'default_retention_days' key in 'state_store' section. " +
            "Current value: '$raw'",
        )
    require(days >= 0) { "[state_store] default_retention_days must be >= 0, got $days. Set to 0 to disable expiry." }
    return days
  }
}

/**
 * Thrown when a task's input resolves to nothing where a value is required —
 * a data parameter or a [TaskInput] field with a primitive type.
 */
class MissingXComException(
  message: String,
) : IllegalStateException(message) {
  constructor(
    taskId: String,
    paramName: String,
  ) : this(
    "Task parameter '$paramName' requires an XCom from task '$taskId', but none was pushed. " +
      "This parameter has a primitive type that cannot be null; declare it with a boxed type " +
      "(e.g. Integer instead of int) to receive null.",
  )
}

/**
 * What a call says that a callback outside a task's own run cannot make: the supervisor that hosts it serves reads of
 * Variables, Connections and XComs only.
 */
internal fun callbackUnavailable(method: String): String =
  "$method is not available in a callback that runs outside a task's own run, because the supervisor that hosts it " +
    "serves reads of Variables, Connections and XComs only"

/** The Dag run that a callback outside a task's own run is about, which an XCom read takes its defaults from. */
internal class CallbackScope(
  val dagId: String,
  val runId: String,
)
