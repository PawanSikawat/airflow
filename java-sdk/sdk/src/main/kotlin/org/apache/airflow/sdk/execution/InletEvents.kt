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

import org.apache.airflow.sdk.AssetEvent
import org.apache.airflow.sdk.AssetEventAsset
import org.apache.airflow.sdk.InletEventAccessor
import org.apache.airflow.sdk.InletEventQueryParams
import org.apache.airflow.sdk.execution.comm.AssetEventResponse
import java.util.Collections
import java.util.function.Consumer

/**
 * The events of one inlet, which each call asks [requests] for. The filters are read from the [Consumer] of the call,
 * which runs once, before the request.
 */
internal class InletEvents(
  private val target: RunAssets.InletTarget,
  private val requests: Client,
) : InletEventAccessor {
  override fun query(): List<AssetEvent> = fetch(InletEventQueryParams())

  override fun query(params: Consumer<InletEventQueryParams>): List<AssetEvent> = fetch(configured(params))

  override fun first(): AssetEvent? = first(Consumer { })

  override fun first(params: Consumer<InletEventQueryParams>): AssetEvent? = one("first", params, ascending = true)

  override fun last(): AssetEvent? = last(Consumer { })

  override fun last(params: Consumer<InletEventQueryParams>): AssetEvent? = one("last", params, ascending = false)

  private fun configured(params: Consumer<InletEventQueryParams>): InletEventQueryParams =
    InletEventQueryParams().also { params.accept(it) }

  /** The event at one end of the order: the query takes the first of the oldest or the newest. */
  private fun one(
    method: String,
    params: Consumer<InletEventQueryParams>,
    ascending: Boolean,
  ): AssetEvent? {
    val filters = configured(params)
    require(!filters.setsOrderOrLimit) {
      "InletEventAccessor.$method: the params cannot set ascending or limit, which $method sets itself"
    }
    filters.ascending = ascending
    filters.limit = 1
    return fetch(filters).firstOrNull()
  }

  private fun fetch(filters: InletEventQueryParams): List<AssetEvent> {
    val filter =
      AssetEventFilter(
        filters.after,
        filters.before,
        filters.limit,
        filters.ascending,
        filters.partitionKey,
        filters.partitionKeyRegexpPattern,
        LinkedHashMap(filters.extra),
      )
    val events =
      when (target) {
        is RunAssets.InletTarget.Asset -> requests.getAssetEventByAsset(target.name, target.uri, filter)
        is RunAssets.InletTarget.Alias -> requests.getAssetEventByAssetAlias(target.name, filter)
      }
    return Collections.unmodifiableList(events.map(::eventOf))
  }

  private fun eventOf(event: AssetEventResponse): AssetEvent =
    AssetEvent(
      id = event.id,
      timestamp = event.timestamp,
      extra = frozen(event.extra),
      asset = AssetEventAsset(event.asset.name, event.asset.uri, event.asset.group, frozen(event.asset.extra)),
      sourceDagId = event.sourceDagId as? String,
      sourceTaskId = event.sourceTaskId as? String,
      sourceRunId = event.sourceRunId as? String,
      sourceMapIndex = (event.sourceMapIndex as? Number)?.toInt(),
      partitionKey = event.partitionKey as? String,
    )

  private fun frozen(extra: Any?): Map<String, Any?> {
    @Suppress("UNCHECKED_CAST")
    return Collections.unmodifiableMap(LinkedHashMap((extra as? Map<String, Any?>) ?: emptyMap()))
  }
}
