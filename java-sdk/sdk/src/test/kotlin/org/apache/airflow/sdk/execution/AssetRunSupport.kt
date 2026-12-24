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

import org.apache.airflow.sdk.ApiError
import org.apache.airflow.sdk.Bundle
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.FakeXComTransport
import org.apache.airflow.sdk.Task
import org.apache.airflow.sdk.execution.comm.AssetAliasReferenceAssetEventDagRun
import org.apache.airflow.sdk.execution.comm.AssetEventDagRunReference
import org.apache.airflow.sdk.execution.comm.AssetEventResponse
import org.apache.airflow.sdk.execution.comm.AssetProfile
import org.apache.airflow.sdk.execution.comm.AssetReferenceAssetEventDagRun
import org.apache.airflow.sdk.execution.comm.AssetResponse
import org.apache.airflow.sdk.execution.comm.AssetResult
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.comm.SucceedTask
import java.time.OffsetDateTime
import java.util.UUID

/** A task that records that it ran, and what it was given. */
class AssetRecordingTask : Task {
  override fun execute(
    context: Context,
    client: Client,
  ) {
    ran += 1
  }

  companion object {
    @JvmStatic var ran = 0
  }
}

/** A task that runs [body], which a test sets to what it wants the task to do with its assets. */
class AssetBodyTask : Task {
  override fun execute(
    context: Context,
    client: Client,
  ) {
    body(context, client)
  }

  companion object {
    @JvmStatic var body: (Context, Client) -> Unit = { _, _ -> }
  }
}

/** The `task_outlets` of a final message, whose schema types it `array or null`. */
@Suppress("UNCHECKED_CAST")
internal val SucceedTask.outlets: List<AssetProfile> get() = taskOutlets as List<AssetProfile>

/** The `outlet_events` of a final message. */
@Suppress("UNCHECKED_CAST")
internal val SucceedTask.events: List<Map<String, Any?>> get() = outletEvents as List<Map<String, Any?>>

/** One `AssetProfile` as the supervisor sends it, as a map, the way Jackson reads an `Object` field. */
internal fun wireProfile(
  type: String,
  name: String? = null,
  uri: String? = null,
): Map<String, Any?> = linkedMapOf("name" to name, "uri" to uri, "type" to type)

/** The `task_assets` of a run context, as the supervisor sends it. */
internal fun taskAssetsWire(
  inlets: List<Map<String, Any?>> = emptyList(),
  outlets: List<Map<String, Any?>> = emptyList(),
  schedule: List<Map<String, Any?>> = emptyList(),
): Map<String, Any?> = linkedMapOf("inlets" to inlets, "outlets" to outlets, "schedule_assets" to schedule)

/** One of the events that caused the Dag run, as the run context lists it. */
internal fun consumedEvent(
  name: String,
  uri: String,
  extra: Map<String, Any?> = emptyMap(),
  aliases: List<String> = emptyList(),
  timestamp: String = "2026-11-22T10:00:00Z",
  sourceTaskId: String? = "produce",
  sourceDagId: String? = "producer",
  sourceRunId: String? = "run_1",
  sourceMapIndex: Int? = -1,
  partitionKey: String? = null,
): AssetEventDagRunReference =
  AssetEventDagRunReference().also {
    it.asset =
      AssetReferenceAssetEventDagRun().also { asset ->
        asset.name = name
        asset.uri = uri
        asset.extra = extra
      }
    it.extra = extra
    it.sourceTaskId = sourceTaskId
    it.sourceDagId = sourceDagId
    it.sourceRunId = sourceRunId
    it.sourceMapIndex = sourceMapIndex
    it.sourceAliases = aliases.map { alias -> AssetAliasReferenceAssetEventDagRun().also { ref -> ref.name = alias } }
    it.timestamp = OffsetDateTime.parse(timestamp)
    it.partitionKey = partitionKey
  }

/** The details of a run of [taskId], with the assets [taskAssets] unless it is null, which is a run on an older API server. */
internal fun assetDetails(
  taskId: String,
  taskAssets: Map<String, Any?>?,
  shouldRetry: Boolean = false,
  dagId: String = "test_dag",
  consumed: List<AssetEventDagRunReference> = emptyList(),
): StartupDetails =
  operatorDetails(taskId, kwargs = null, shouldRetry = shouldRetry).also {
    it.ti.dagId = dagId
    it.tiContext.dagRun.dagId = dagId
    it.tiContext.dagRun.consumedAssetEvents = consumed
    it.tiContext.taskAssets = taskAssets
  }

internal fun assetOf(
  name: String,
  uri: String,
  extra: Map<String, Any?> = emptyMap(),
): AssetResult =
  AssetResult().also {
    it.name = name
    it.uri = uri
    it.group = "asset"
    it.extra = extra
  }

/** One event as the supervisor answers an asset event query. */
internal fun eventResponse(
  id: Int,
  name: String = "orders",
  uri: String = "s3://lake/orders",
  group: String = "sales",
  extra: Map<String, Any?>? = mapOf("rows" to id),
  timestamp: String = "2026-11-22T10:00:00Z",
  sourceDagId: String? = "producer",
  sourceTaskId: String? = "produce",
  sourceRunId: String? = "run_1",
  sourceMapIndex: Int? = -1,
  partitionKey: String? = null,
): AssetEventResponse =
  AssetEventResponse().also {
    it.id = id
    it.timestamp = OffsetDateTime.parse(timestamp)
    it.extra = extra
    it.asset =
      AssetResponse().also { asset ->
        asset.name = name
        asset.uri = uri
        asset.group = group
        asset.extra = mapOf("owner" to "sales")
      }
    it.sourceDagId = sourceDagId
    it.sourceTaskId = sourceTaskId
    it.sourceRunId = sourceRunId
    it.sourceMapIndex = sourceMapIndex
    it.partitionKey = partitionKey
  }

internal fun profileOf(
  type: String,
  name: String?,
  uri: String?,
): AssetProfile =
  AssetProfile().also {
    it.type = type
    it.name = name
    it.uri = uri
  }

/**
 * Plays the supervisor for the asset requests of a run, and records each as `"Name:arguments"` in [calls]. The assets
 * it knows are those of [byName] and [byUri]; every other lookup finds none.
 */
internal class AssetSupervisor(
  base: org.apache.airflow.sdk.execution.Client = FakeXComTransport(),
) : org.apache.airflow.sdk.execution.Client by base {
  val calls = mutableListOf<String>()
  val byName = mutableMapOf<String, AssetResult>()
  val byUri = mutableMapOf<String, AssetResult>()
  var inactive: List<AssetProfile> = emptyList()

  /** What the supervisor makes of a URI: lower case, as the handler of an `s3` URI does. */
  var normalize: (String) -> String = { it.lowercase() }
  var failure: ApiError? = null

  /** What each asset event query carried, as the keys of the message and their values. */
  val eventQueries = mutableListOf<Map<String, Any?>>()

  /** What the supervisor answers to an asset event query. */
  var events: List<AssetEventResponse> = emptyList()

  /** The XComs and the other things the run pushes are recorded in the transport. */
  override fun getAssetByName(name: String): AssetResult? {
    calls += "GetAssetByName:$name"
    failure?.let { throw it }
    return byName[name]
  }

  override fun getAssetByUri(uri: String): AssetResult? {
    calls += "GetAssetByUri:$uri"
    failure?.let { throw it }
    return byUri[uri]
  }

  private fun record(
    kind: String,
    target: Map<String, Any?>,
    filter: AssetEventFilter,
  ): List<AssetEventResponse> {
    calls += "$kind:$target"
    failure?.let { throw it }
    eventQueries +=
      linkedMapOf<String, Any?>("kind" to kind).also {
        it += target
        it["after"] = filter.after
        it["before"] = filter.before
        it["limit"] = filter.limit
        it["ascending"] = filter.ascending
        it["partition_key"] = filter.partitionKey
        it["partition_key_regexp_pattern"] = filter.partitionKeyRegexpPattern
        it["extra"] = filter.extra
      }
    return events
  }

  override fun getAssetEventByAsset(
    name: String?,
    uri: String?,
    filter: AssetEventFilter,
  ): List<AssetEventResponse> = record("GetAssetEventByAsset", mapOf("name" to name, "uri" to uri), filter)

  override fun getAssetEventByAssetAlias(
    aliasName: String,
    filter: AssetEventFilter,
  ): List<AssetEventResponse> = record("GetAssetEventByAssetAlias", mapOf("alias_name" to aliasName), filter)

  /** The state the store holds, by `name:<name>` or `uri:<uri>` and then by key. */
  val state = mutableMapOf<String, MutableMap<String, Any>>()

  private fun scope(
    name: String?,
    uri: String?,
  ) = if (name != null) "name:$name" else "uri:$uri"

  override fun getAssetStateStore(
    name: String?,
    uri: String?,
    key: String,
  ): Any? {
    calls += "GetAssetStateStore:${scope(name, uri)}:$key"
    return state[scope(name, uri)]?.get(key)
  }

  override fun setAssetStateStore(
    name: String?,
    uri: String?,
    key: String,
    value: Any,
  ) {
    calls += "SetAssetStateStore:${scope(name, uri)}:$key=$value"
    state.getOrPut(scope(name, uri)) { mutableMapOf() }[key] = value
  }

  override fun deleteAssetStateStore(
    name: String?,
    uri: String?,
    key: String,
  ) {
    calls += "DeleteAssetStateStore:${scope(name, uri)}:$key"
    state[scope(name, uri)]?.remove(key)
  }

  override fun clearAssetStateStore(
    name: String?,
    uri: String?,
  ) {
    calls += "ClearAssetStateStore:${scope(name, uri)}"
    state.remove(scope(name, uri))
  }

  override fun validateInletsAndOutlets(tiId: UUID): List<AssetProfile> {
    calls += "ValidateInletsAndOutlets"
    failure?.let { throw it }
    return inactive
  }

  override fun normalizeAssetUris(uris: List<String>): Map<String, String> {
    calls += "NormalizeAssetUris:$uris"
    failure?.let { throw it }
    return uris.associateWith(normalize)
  }
}

internal fun dagBundle(configure: DagDef.() -> Unit): Bundle = Bundle(listOf(DagDef("test_dag").also(configure)))
