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

package org.apache.airflow.sdk.execution

import kotlinx.coroutines.runBlocking
import org.apache.airflow.sdk.ApiError
import org.apache.airflow.sdk.execution.comm.ArgBindingsFailed
import org.apache.airflow.sdk.execution.comm.ArgBindingsResult
import org.apache.airflow.sdk.execution.comm.AssetEventResponse
import org.apache.airflow.sdk.execution.comm.AssetEventsResult
import org.apache.airflow.sdk.execution.comm.AssetProfile
import org.apache.airflow.sdk.execution.comm.AssetResult
import org.apache.airflow.sdk.execution.comm.AssetStateStoreResult
import org.apache.airflow.sdk.execution.comm.ClearAssetStateStoreByName
import org.apache.airflow.sdk.execution.comm.ClearAssetStateStoreByUri
import org.apache.airflow.sdk.execution.comm.ClearTaskStateStore
import org.apache.airflow.sdk.execution.comm.ConnectionResult
import org.apache.airflow.sdk.execution.comm.DagResult
import org.apache.airflow.sdk.execution.comm.DagRunStateResult
import org.apache.airflow.sdk.execution.comm.DeleteAssetStateStoreByName
import org.apache.airflow.sdk.execution.comm.DeleteAssetStateStoreByUri
import org.apache.airflow.sdk.execution.comm.DeleteTaskStateStore
import org.apache.airflow.sdk.execution.comm.DeleteVariable
import org.apache.airflow.sdk.execution.comm.ErrorResponse
import org.apache.airflow.sdk.execution.comm.GetAssetByName
import org.apache.airflow.sdk.execution.comm.GetAssetByUri
import org.apache.airflow.sdk.execution.comm.GetAssetEventByAsset
import org.apache.airflow.sdk.execution.comm.GetAssetEventByAssetAlias
import org.apache.airflow.sdk.execution.comm.GetAssetStateStoreByName
import org.apache.airflow.sdk.execution.comm.GetAssetStateStoreByUri
import org.apache.airflow.sdk.execution.comm.GetConnection
import org.apache.airflow.sdk.execution.comm.GetDag
import org.apache.airflow.sdk.execution.comm.GetDagRunState
import org.apache.airflow.sdk.execution.comm.GetPrevSuccessfulDagRun
import org.apache.airflow.sdk.execution.comm.GetTaskRescheduleStartDate
import org.apache.airflow.sdk.execution.comm.GetTaskStateStore
import org.apache.airflow.sdk.execution.comm.GetVariable
import org.apache.airflow.sdk.execution.comm.GetXCom
import org.apache.airflow.sdk.execution.comm.GetXComCount
import org.apache.airflow.sdk.execution.comm.GetXComSequenceItem
import org.apache.airflow.sdk.execution.comm.GetXComSequenceSlice
import org.apache.airflow.sdk.execution.comm.InactiveAssetsResult
import org.apache.airflow.sdk.execution.comm.NormalizeAssetUris
import org.apache.airflow.sdk.execution.comm.NormalizedAssetUris
import org.apache.airflow.sdk.execution.comm.OKResponse
import org.apache.airflow.sdk.execution.comm.PrevSuccessfulDagRunResult
import org.apache.airflow.sdk.execution.comm.PutVariable
import org.apache.airflow.sdk.execution.comm.RenderTemplateFields
import org.apache.airflow.sdk.execution.comm.RenderedTemplateFieldsResult
import org.apache.airflow.sdk.execution.comm.SetAssetStateStoreByName
import org.apache.airflow.sdk.execution.comm.SetAssetStateStoreByUri
import org.apache.airflow.sdk.execution.comm.SetRenderedMapIndex
import org.apache.airflow.sdk.execution.comm.SetTaskStateStore
import org.apache.airflow.sdk.execution.comm.SetXCom
import org.apache.airflow.sdk.execution.comm.SkipDownstreamTasks
import org.apache.airflow.sdk.execution.comm.TaskRescheduleStartDate
import org.apache.airflow.sdk.execution.comm.TaskStateStoreResult
import org.apache.airflow.sdk.execution.comm.TriggerDagRun
import org.apache.airflow.sdk.execution.comm.UpdateDagRunNote
import org.apache.airflow.sdk.execution.comm.ValidateInletsAndOutlets
import org.apache.airflow.sdk.execution.comm.VariableResult
import org.apache.airflow.sdk.execution.comm.XComCountResponse
import org.apache.airflow.sdk.execution.comm.XComResult
import org.apache.airflow.sdk.execution.comm.XComSequenceIndexResult
import org.apache.airflow.sdk.execution.comm.XComSequenceSliceResult
import org.apache.airflow.sdk.internal.hasLoneSurrogate
import org.apache.airflow.sdk.toDateTime
import java.time.OffsetDateTime
import java.time.format.DateTimeFormatter
import java.util.UUID
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * @suppress
 *
 * The filters of an asset event query, as Python's `InletEventsAccessor` sends them.
 *
 * @property after Only events at or after this date.
 * @property before Only events at or before this date.
 * @property limit At most this many events.
 * @property ascending Oldest first when `true`.
 * @property partitionKey Only events with this partition key.
 * @property partitionKeyRegexpPattern Only events whose partition key matches this regular expression.
 * @property extra Only events whose extra holds each of these pairs.
 */
class AssetEventFilter(
  val after: OffsetDateTime? = null,
  val before: OffsetDateTime? = null,
  val limit: Int? = null,
  val ascending: Boolean = true,
  val partitionKey: String? = null,
  val partitionKeyRegexpPattern: String? = null,
  val extra: Map<String, String> = emptyMap(),
)

/** Airflow could not render a template field, and says why in its own words. */
internal class TemplateRenderException(
  message: String,
) : RuntimeException(message)

/** What Airflow answers to [Client.resolveArgBindings]. */
sealed class ArgBindingsReply {
  /** The arguments at this map index, as the raw bindings `ArgBindingsResult` carries. */
  class Resolved(
    val bindings: List<Any?>,
  ) : ArgBindingsReply()

  /** Airflow could not resolve them, and says what to do with the instance. */
  class Failed(
    val outcome: ArgBindingsFailed.Outcome,
    val error: String,
  ) : ArgBindingsReply()
}

/**
 * @suppress
 *
 * Transport contract between [org.apache.airflow.sdk.Client] and the coordinator.
 *
 * Implementations translate each SDK method call into the appropriate message
 * and unwrap the raw response model into the value expected by the public SDK
 * layer.
 *
 * Currently, the only production implementation is [CoordinatorClient]. A test
 * double can be supplied via the internal [org.apache.airflow.sdk.Client]
 * constructor to exercise task logic without a live coordinator.
 */
interface Client {
  fun getConnection(id: String): ConnectionResult

  /** Returns `null` when the variable does not exist. */
  fun getVariable(key: String): VariableResult?

  fun setVariable(
    key: String,
    value: String,
    description: String?,
  )

  fun deleteVariable(key: String)

  fun getXCom(
    key: String,
    dagId: String,
    taskId: String,
    runId: String,
    mapIndex: Int? = null,
    includePriorDates: Boolean = false,
  ): XComResult

  fun setXCom(
    key: String,
    value: Any?,
    dagId: String,
    taskId: String,
    runId: String,
    mapIndex: Int,
  )

  /** Returns `null` when the key is not stored for the task instance. */
  fun getTaskStateStore(
    tiId: UUID,
    key: String,
  ): TaskStateStoreResult?

  fun setTaskStateStore(
    tiId: UUID,
    key: String,
    value: Any,
    expiresAt: OffsetDateTime?,
  )

  fun deleteTaskStateStore(
    tiId: UUID,
    key: String,
  )

  fun clearTaskStateStore(tiId: UUID)

  /**
   * Marks [taskIds] of the running Dag run skipped, as a decider's untaken
   * branches are. Airflow leaves a task instance that is already running,
   * succeeded or failed alone.
   */
  fun skipDownstreamTasks(taskIds: List<String>)

  /**
   * Starts a run of another Dag, as a task declared from a
   * [org.apache.airflow.sdk.TriggerDagRun] does.
   *
   * @return True when a run with that ID already exists, which the task
   *    decides what to do about, rather than an error.
   */
  fun triggerDagRun(
    dagId: String,
    runId: String,
    logicalDate: OffsetDateTime?,
    runAfter: OffsetDateTime?,
    conf: Map<String, Any?>?,
    resetDagRun: Boolean,
    note: String?,
  ): Boolean

  /** State of one Dag run, which a task that waits polls. */
  fun getDagRunState(
    dagId: String,
    runId: String,
  ): String

  /** Whether the Dag is paused, which a task may refuse to trigger. */
  fun isDagPaused(dagId: String): Boolean

  // The reads below serve task loops. Each has a body so that a Client written for
  // a test that does not read a loop need not implement it.

  /**
   * How many values task [taskId] stored under [key]: one per iteration of a loop
   * body task read from outside the loop, or in the iteration before the
   * caller's when [previousIteration] is set.
   */
  fun getXComCount(
    dagId: String,
    runId: String,
    taskId: String,
    key: String,
    previousIteration: Boolean,
  ): Int = throw UnsupportedOperationException("GetXComCount")

  /** The value at [offset] of what [getXComCount] counts, or `null` when there is none. */
  fun getXComSequenceItem(
    dagId: String,
    runId: String,
    taskId: String,
    key: String,
    offset: Int,
    previousIteration: Boolean,
  ): XComSequenceIndexResult? = throw UnsupportedOperationException("GetXComSequenceItem")

  /**
   * The values that [getXComCount] counts from [start] up to [stop], in order: every
   * value when both are `null`. The supervisor slices as Python does, so a bound past
   * the end is clamped.
   */
  fun getXComSequenceSlice(
    dagId: String,
    runId: String,
    taskId: String,
    key: String,
    previousIteration: Boolean,
    start: Int? = null,
    stop: Int? = null,
  ): List<Any?> = throw UnsupportedOperationException("GetXComSequenceSlice")

  /**
   * Asks Airflow to resolve the arguments of the mapped task instance this run is, from the serialized Dag
   * [document], which is `{"__version": ..., "dag": {...}}`. Airflow starts a Python process to read the sources
   * the task expands over, so the call can take as long as importing a Dag file.
   */
  fun resolveArgBindings(document: Map<String, Any?>): ArgBindingsReply = throw UnsupportedOperationException("ResolveArgBindings")

  /**
   * Labels the running mapped task instance in the UI. The supervisor keeps the label
   * until the instance ends, unless the final message carries another.
   */
  fun setRenderedMapIndex(label: String): Unit = throw UnsupportedOperationException("SetRenderedMapIndex")

  /**
   * The previous successful Dag run of the task instance [tiId]: the run of the same Dag with the latest logical date
   * before this run's whose state is success, of any run type. The result carries no field when there is none, which is
   * also how Airflow answers for a run without a logical date.
   */
  fun getPreviousSuccessfulDagRun(tiId: UUID): PrevSuccessfulDagRunResult = throw UnsupportedOperationException("GetPrevSuccessfulDagRun")

  /**
   * Sets the note of the Dag run of the task instance [tiId] to [note], replacing any note the run has; an empty [note]
   * removes it. Airflow stores it without an author.
   */
  fun updateDagRunNote(
    tiId: UUID,
    note: String,
  ): Unit = throw UnsupportedOperationException("UpdateDagRunNote")

  /**
   * Has Airflow render the template fields in [values], by Python name, with the built-in Jinja context of the run, and
   * returns the rendered values by the same names. Airflow stores them for the Rendered Template tab. The call can take as
   * long as starting a Python process and rendering, and has no time limit of its own.
   *
   * @throws TemplateRenderException with Airflow's own message when a template does not render.
   */
  fun renderTemplateFields(values: Map<String, Any?>): Map<String, Any?> = throw UnsupportedOperationException("renderTemplateFields")

  /**
   * The date of the first reschedule of the running task instance's try, which a sensor in reschedule mode counts its timeout
   * from, or `null` when Airflow has none. The supervisor's route ignores the try number, so the message keeps its default.
   */
  fun getTaskRescheduleStartDate(tiId: UUID): OffsetDateTime? = throw UnsupportedOperationException("GetTaskRescheduleStartDate")

  /**
   * The value task [taskId] stored under [key] in the loop iteration before the
   * caller's, or `null` when it stored none. The server works the iteration out
   * from the caller's token.
   */
  fun getPreviousIterationXCom(
    dagId: String,
    runId: String,
    taskId: String,
    key: String,
  ): Any? = throw UnsupportedOperationException("GetXCom with previous_iteration")

  // The calls below serve the assets of a task. Each has a body, as the loop reads above do.

  /** The asset named [name], or `null` when Airflow has no active asset of that name. */
  fun getAssetByName(name: String): AssetResult? = throw UnsupportedOperationException("GetAssetByName")

  /** The asset with the URI [uri], or `null` when Airflow has no active asset with it. */
  fun getAssetByUri(uri: String): AssetResult? = throw UnsupportedOperationException("GetAssetByUri")

  /**
   * The assets among the inlets and outlets of the task instance [tiId] that no Dag declares any more, as the
   * profiles Airflow keeps; empty when every asset is active.
   */
  fun validateInletsAndOutlets(tiId: UUID): List<AssetProfile> = throw UnsupportedOperationException("ValidateInletsAndOutlets")

  /**
   * Has Airflow normalize [uris] as a Python `Asset` does when it is built, with the handler of the URI's scheme, and
   * returns each raw URI with its normalized form. Airflow starts a Python process to run the handlers.
   *
   * @throws ApiError with Airflow's message when a URI is not valid.
   */
  fun normalizeAssetUris(uris: List<String>): Map<String, String> = throw UnsupportedOperationException("NormalizeAssetUris")

  /**
   * The events of an asset that [filter] selects. The asset is named by [name], by [uri], or by both, and the others
   * are left out of the request.
   */
  fun getAssetEventByAsset(
    name: String?,
    uri: String?,
    filter: AssetEventFilter,
  ): List<AssetEventResponse> = throw UnsupportedOperationException("GetAssetEventByAsset")

  /** The events that arrived through the alias [aliasName] that [filter] selects. */
  fun getAssetEventByAssetAlias(
    aliasName: String,
    filter: AssetEventFilter,
  ): List<AssetEventResponse> = throw UnsupportedOperationException("GetAssetEventByAssetAlias")

  // The asset state store addresses an asset by its name or by its URI, which are the two parameters of each call:
  // exactly one of them is set.

  /** The value stored under [key] for the asset, or `null` when there is none. */
  fun getAssetStateStore(
    name: String?,
    uri: String?,
    key: String,
  ): Any? = throw UnsupportedOperationException("GetAssetStateStore")

  /** Stores [value] under [key] for the asset, replacing any value there. */
  fun setAssetStateStore(
    name: String?,
    uri: String?,
    key: String,
    value: Any,
  ): Unit = throw UnsupportedOperationException("SetAssetStateStore")

  /** Deletes the value under [key] for the asset. */
  fun deleteAssetStateStore(
    name: String?,
    uri: String?,
    key: String,
  ): Unit = throw UnsupportedOperationException("DeleteAssetStateStore")

  /** Deletes every key of the asset. */
  fun clearAssetStateStore(
    name: String?,
    uri: String?,
  ): Unit = throw UnsupportedOperationException("ClearAssetStateStore")
}

/**
 * @suppress
 *
 * Production [Client] implementation backed by a live comm.
 *
 * Each method serializes the request into the appropriate message type (e.g.
 * [GetConnection], [GetXCom]), sends it over the comm, and returns the
 * unwrapped response model. All calls block the calling thread because task
 * [execute][org.apache.airflow.sdk.Task.execute] runs on a plain thread, not
 * inside a coroutine.
 */
class CoordinatorClient(
  val exec: CoordinatorComm,
) : Client {
  internal companion object {
    /**
     * How long a call about the state store of an asset waits for the supervisor: it waits up to 60 seconds for the
     * state store backend and up to 60 for a new sidecar to start, and this adds a margin. It backstops a supervisor
     * that never answers, and only fires after the supervisor's own limits would have. The other calls have no bound
     * of their own, because the supervisor bounds them.
     */
    internal var assetStateStoreTimeout: Duration = 150.seconds

    /** The longest note Airflow takes, counted in code points as Python's `len` counts them: its `Note` model has `max_length=1000`. */
    const val MAX_DAG_RUN_NOTE_CHARACTERS = 1000
  }

  override fun getConnection(id: String) =
    runBlocking {
      exec.communicate<ConnectionResult>(GetConnection().apply { connId = id })
    }

  override fun getVariable(key: String) =
    runBlocking {
      exec.communicateOrNullIf<VariableResult>(
        GetVariable().also { it.key = key },
        ErrorResponse.ErrorType.VARIABLE_NOT_FOUND,
      )
    }

  override fun setVariable(
    key: String,
    value: String,
    description: String?,
  ) {
    val message =
      PutVariable().also {
        it.key = key
        it.value = value
        it.description = description
      }
    runBlocking { exec.communicate<Unit>(message) }
  }

  override fun deleteVariable(key: String) {
    runBlocking { exec.communicate<OKResponse>(DeleteVariable().also { it.key = key }) }
  }

  override fun setXCom(
    key: String,
    value: Any?,
    dagId: String,
    taskId: String,
    runId: String,
    mapIndex: Int,
  ) {
    val message =
      SetXCom().also {
        it.key = key
        it.value = value
        it.dagId = dagId
        it.taskId = taskId
        it.runId = runId
        it.mapIndex = mapIndex
      }
    runBlocking { exec.communicate<Unit>(message) }
  }

  override fun getXCom(
    key: String,
    dagId: String,
    taskId: String,
    runId: String,
    mapIndex: Int?,
    includePriorDates: Boolean,
  ): XComResult {
    val message =
      GetXCom().also {
        it.key = key
        it.dagId = dagId
        it.taskId = taskId
        it.runId = runId
        it.mapIndex = mapIndex
        it.includePriorDates = includePriorDates
      }
    return runBlocking { exec.communicate<XComResult>(message) }
  }

  override fun getXComCount(
    dagId: String,
    runId: String,
    taskId: String,
    key: String,
    previousIteration: Boolean,
  ): Int {
    val message =
      GetXComCount().also {
        it.dagId = dagId
        it.runId = runId
        it.taskId = taskId
        it.key = key
        it.previousIteration = previousIteration
      }
    return runBlocking { exec.communicate<XComCountResponse>(message) }.len
  }

  override fun getXComSequenceItem(
    dagId: String,
    runId: String,
    taskId: String,
    key: String,
    offset: Int,
    previousIteration: Boolean,
  ): XComSequenceIndexResult? {
    val message =
      GetXComSequenceItem().also {
        it.dagId = dagId
        it.runId = runId
        it.taskId = taskId
        it.key = key
        it.offset = offset
        it.previousIteration = previousIteration
      }
    return runBlocking {
      exec.communicateOrNullIf<XComSequenceIndexResult>(message, ErrorResponse.ErrorType.XCOM_NOT_FOUND)
    }
  }

  override fun getXComSequenceSlice(
    dagId: String,
    runId: String,
    taskId: String,
    key: String,
    previousIteration: Boolean,
    start: Int?,
    stop: Int?,
  ): List<Any?> {
    // Without bounds, start and stop stay null, which the supervisor reads as Python's [:]. Step is never set.
    val message =
      GetXComSequenceSlice().also {
        it.dagId = dagId
        it.runId = runId
        it.taskId = taskId
        it.key = key
        it.previousIteration = previousIteration
        it.start = start
        it.stop = stop
      }
    return runBlocking { exec.communicate<XComSequenceSliceResult>(message) }.root ?: emptyList()
  }

  override fun resolveArgBindings(document: Map<String, Any?>): ArgBindingsReply {
    // A map body is sent as it stands, so a null in the Dag stays in it.
    val message = linkedMapOf("type" to "ResolveArgBindings", "dag" to document)
    return when (val reply = runBlocking { exec.communicateImpl(message) }) {
      is ArgBindingsResult -> ArgBindingsReply.Resolved(reply.bindings.toList())
      is ArgBindingsFailed -> ArgBindingsReply.Failed(reply.outcome, reply.error)
      is ErrorResponse -> throw ApiError("[${reply.error}] ${reply.detail}")
      else -> throw ApiError("Unexpected response type ${reply::class.java}")
    }
  }

  override fun renderTemplateFields(values: Map<String, Any?>): Map<String, Any?> {
    val message = RenderTemplateFields().also { it.values = values }
    return when (val reply = runBlocking { exec.communicateImpl(message) }) {
      is RenderedTemplateFieldsResult -> reply.values
      // The detail's message is what Airflow's render job said, for example that a template names an undefined variable.
      is ErrorResponse ->
        throw TemplateRenderException(
          (reply.detail as? Map<*, *>)?.get("message") as? String ?: "[${reply.error}] ${reply.detail}",
        )
      else -> throw ApiError("Unexpected response type ${reply::class.java}")
    }
  }

  override fun setRenderedMapIndex(label: String) {
    val message = SetRenderedMapIndex().also { it.renderedMapIndex = label }
    runBlocking { exec.communicate<Unit>(message) }
  }

  override fun getPreviousSuccessfulDagRun(tiId: UUID): PrevSuccessfulDagRunResult {
    val message = GetPrevSuccessfulDagRun().also { it.tiId = tiId }
    return runBlocking { exec.communicate<PrevSuccessfulDagRunResult>(message) }
  }

  override fun getTaskRescheduleStartDate(tiId: UUID): OffsetDateTime? {
    val message = GetTaskRescheduleStartDate().also { it.tiId = tiId }
    // The reply carries the date as an Object, because the schema types it `date-time or null`.
    return runBlocking { exec.communicate<TaskRescheduleStartDate>(message) }.startDate.toDateTime()
  }

  override fun updateDagRunNote(
    tiId: UUID,
    note: String,
  ) {
    // The MessagePack writer does not fail on a lone surrogate: it writes a '?' in its place, so the stored note would
    // differ from the one given. Refuse it instead.
    require(!note.hasLoneSurrogate()) { "Dag run note has a lone surrogate, which has no UTF-8 encoding and would be stored as `?`" }
    val characters = note.codePointCount(0, note.length)
    require(characters <= MAX_DAG_RUN_NOTE_CHARACTERS) {
      "Dag run note has $characters characters; Airflow takes a note of at most $MAX_DAG_RUN_NOTE_CHARACTERS"
    }
    val message =
      UpdateDagRunNote().also {
        it.tiId = tiId
        it.note = note
      }
    when (val reply = runBlocking { exec.communicateImpl(message) }) {
      is Unit, is OKResponse -> Unit
      is ErrorResponse -> throw ApiError("[${reply.error}] ${reply.detail}")
      else -> throw ApiError("Unexpected response type ${reply::class.java}")
    }
  }

  override fun getPreviousIterationXCom(
    dagId: String,
    runId: String,
    taskId: String,
    key: String,
  ): Any? {
    val message =
      GetXCom().also {
        it.dagId = dagId
        it.runId = runId
        it.taskId = taskId
        it.key = key
        it.previousIteration = true
      }
    return runBlocking {
      exec.communicateOrNullIf<XComResult>(message, ErrorResponse.ErrorType.XCOM_NOT_FOUND)
    }?.value
  }

  override fun getTaskStateStore(
    tiId: UUID,
    key: String,
  ): TaskStateStoreResult? {
    val message =
      GetTaskStateStore().also {
        it.tiId = tiId
        it.key = key
      }
    return runBlocking {
      exec.communicateOrNullIf<TaskStateStoreResult>(message, ErrorResponse.ErrorType.TASK_STORE_NOT_FOUND)
    }
  }

  override fun setTaskStateStore(
    tiId: UUID,
    key: String,
    value: Any,
    expiresAt: OffsetDateTime?,
  ) {
    val message =
      SetTaskStateStore().also {
        it.tiId = tiId
        it.key = key
        it.value = value
        it.expiresAt = expiresAt
      }
    runBlocking { exec.communicate<OKResponse>(message) }
  }

  override fun deleteTaskStateStore(
    tiId: UUID,
    key: String,
  ) {
    val message =
      DeleteTaskStateStore().also {
        it.tiId = tiId
        it.key = key
      }
    runBlocking { exec.communicate<OKResponse>(message) }
  }

  override fun clearTaskStateStore(tiId: UUID) {
    runBlocking { exec.communicate<OKResponse>(ClearTaskStateStore().also { it.tiId = tiId }) }
  }

  override fun getAssetByName(name: String): AssetResult? =
    runBlocking {
      exec.communicateOrNullIf<AssetResult>(GetAssetByName().also { it.name = name }, ErrorResponse.ErrorType.ASSET_NOT_FOUND)
    }

  override fun getAssetByUri(uri: String): AssetResult? =
    runBlocking {
      exec.communicateOrNullIf<AssetResult>(GetAssetByUri().also { it.uri = uri }, ErrorResponse.ErrorType.ASSET_NOT_FOUND)
    }

  override fun validateInletsAndOutlets(tiId: UUID): List<AssetProfile> {
    val reply = runBlocking { exec.communicate<InactiveAssetsResult>(ValidateInletsAndOutlets().also { it.tiId = tiId }) }
    // The schema types the list `array or null`, so jsonschema2pojo reads it as an Object that Jackson fills with
    // maps.
    return (reply.inactiveAssets as? List<*>).orEmpty().map { item ->
      val fields = item as? Map<*, *> ?: throw ApiError("Unexpected inactive asset ${item?.javaClass}")
      AssetProfile().also {
        it.type = fields["type"] as? String ?: ""
        it.name = fields["name"]
        it.uri = fields["uri"]
      }
    }
  }

  override fun normalizeAssetUris(uris: List<String>): Map<String, String> {
    val reply = runBlocking { exec.communicate<NormalizedAssetUris>(NormalizeAssetUris().also { it.uris = ArrayList(uris) }) }
    return reply.uris.mapValues { (_, normalized) -> normalized as String }
  }

  override fun getAssetEventByAsset(
    name: String?,
    uri: String?,
    filter: AssetEventFilter,
  ): List<AssetEventResponse> {
    val message =
      GetAssetEventByAsset().also {
        it.name = name
        it.uri = uri
        it.after = filter.after?.let(DateTimeFormatter.ISO_OFFSET_DATE_TIME::format)
        it.before = filter.before?.let(DateTimeFormatter.ISO_OFFSET_DATE_TIME::format)
        it.limit = filter.limit
        it.ascending = filter.ascending
        it.partitionKey = filter.partitionKey
        it.partitionKeyRegexpPattern = filter.partitionKeyRegexpPattern
        it.extra = filter.extra.ifEmpty { null }
      }
    return runBlocking { exec.communicate<AssetEventsResult>(message) }.assetEvents
  }

  override fun getAssetEventByAssetAlias(
    aliasName: String,
    filter: AssetEventFilter,
  ): List<AssetEventResponse> {
    val message =
      GetAssetEventByAssetAlias().also {
        it.aliasName = aliasName
        it.after = filter.after?.let(DateTimeFormatter.ISO_OFFSET_DATE_TIME::format)
        it.before = filter.before?.let(DateTimeFormatter.ISO_OFFSET_DATE_TIME::format)
        it.limit = filter.limit
        it.ascending = filter.ascending
        it.partitionKey = filter.partitionKey
        it.partitionKeyRegexpPattern = filter.partitionKeyRegexpPattern
        it.extra = filter.extra.ifEmpty { null }
      }
    return runBlocking { exec.communicate<AssetEventsResult>(message) }.assetEvents
  }

  override fun getAssetStateStore(
    name: String?,
    uri: String?,
    key: String,
  ): Any? {
    val message: Any =
      if (name != null) {
        GetAssetStateStoreByName().also {
          it.name = name
          it.key = key
        }
      } else {
        GetAssetStateStoreByUri().also {
          it.uri = uri
          it.key = key
        }
      }
    return runBlocking {
      exec.communicateOrNullIf<AssetStateStoreResult>(message, ErrorResponse.ErrorType.ASSET_STORE_NOT_FOUND, assetStateStoreTimeout)
    }?.value
  }

  override fun setAssetStateStore(
    name: String?,
    uri: String?,
    key: String,
    value: Any,
  ) {
    val message: Any =
      if (name != null) {
        SetAssetStateStoreByName().also {
          it.name = name
          it.key = key
          it.value = value
        }
      } else {
        SetAssetStateStoreByUri().also {
          it.uri = uri
          it.key = key
          it.value = value
        }
      }
    runBlocking { exec.communicate<OKResponse>(message, assetStateStoreTimeout) }
  }

  override fun deleteAssetStateStore(
    name: String?,
    uri: String?,
    key: String,
  ) {
    val message: Any =
      if (name != null) {
        DeleteAssetStateStoreByName().also {
          it.name = name
          it.key = key
        }
      } else {
        DeleteAssetStateStoreByUri().also {
          it.uri = uri
          it.key = key
        }
      }
    runBlocking { exec.communicate<OKResponse>(message, assetStateStoreTimeout) }
  }

  override fun clearAssetStateStore(
    name: String?,
    uri: String?,
  ) {
    val message: Any =
      if (name != null) {
        ClearAssetStateStoreByName().also { it.name = name }
      } else {
        ClearAssetStateStoreByUri().also { it.uri = uri }
      }
    runBlocking { exec.communicate<OKResponse>(message, assetStateStoreTimeout) }
  }

  override fun skipDownstreamTasks(taskIds: List<String>) {
    if (taskIds.isEmpty()) return
    val message = SkipDownstreamTasks().also { it.tasks = ArrayList<Any>(taskIds) }
    runBlocking { exec.communicate<Unit>(message) }
  }

  override fun triggerDagRun(
    dagId: String,
    runId: String,
    logicalDate: OffsetDateTime?,
    runAfter: OffsetDateTime?,
    conf: Map<String, Any?>?,
    resetDagRun: Boolean,
    note: String?,
  ): Boolean {
    val message =
      TriggerDagRun().also {
        it.dagId = dagId
        it.runId = runId
        it.logicalDate = logicalDate
        it.runAfter = runAfter
        it.conf = conf
        it.resetDagRun = resetDagRun
        it.note = note
      }
    // The supervisor answers a trigger with an OKResponse, and reports a run that already exists as
    // the DAGRUN_ALREADY_EXISTS error, which the task decides what to do about.
    val response =
      runBlocking {
        exec.communicateOrNullIf<OKResponse>(message, ErrorResponse.ErrorType.DAGRUN_ALREADY_EXISTS)
      }
    return response == null
  }

  override fun getDagRunState(
    dagId: String,
    runId: String,
  ): String {
    val message =
      GetDagRunState().also {
        it.dagId = dagId
        it.runId = runId
      }
    return runBlocking { exec.communicate<DagRunStateResult>(message) }.state.toString()
  }

  override fun isDagPaused(dagId: String): Boolean =
    runBlocking { exec.communicate<DagResult>(GetDag().also { it.dagId = dagId }) }.isPaused == true
}
