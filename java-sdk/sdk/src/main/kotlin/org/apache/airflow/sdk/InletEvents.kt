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

import org.apache.airflow.sdk.internal.requireEncodable
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.function.Consumer

/**
 * One event of an asset, as an inlet of a task reads it with [Client.inletEvents].
 *
 * Every property is a getter for a Java caller, such as `getTimestamp()`.
 *
 * @property id The event's ID.
 * @property timestamp When the event happened.
 * @property extra The extra information of the event; empty when it has none.
 * @property asset The asset the event is about.
 * @property sourceDagId The Dag whose task made the event, or `null` for an event no task made.
 * @property sourceTaskId The task that made the event, or `null`.
 * @property sourceRunId The Dag run of that task, or `null`.
 * @property sourceMapIndex The map index of that task instance, which is -1 for an unmapped task, or `null` for an
 *    event no task made.
 * @property partitionKey The partition key of the event, or `null`.
 */
class AssetEvent internal constructor(
  val id: Int,
  val timestamp: OffsetDateTime,
  val extra: Map<String, Any?>,
  val asset: AssetEventAsset,
  val sourceDagId: String?,
  val sourceTaskId: String?,
  val sourceRunId: String?,
  val sourceMapIndex: Int?,
  val partitionKey: String?,
)

/**
 * The filters of an inlet event query, as Python's `InletEventsAccessor` methods. A filter that is not set is not
 * sent. [InletEventAccessor.query], [InletEventAccessor.first] and [InletEventAccessor.last] give a [Consumer] of one,
 * and apply it once.
 */
class InletEventQueryParams internal constructor() {
  internal var after: OffsetDateTime? = null
  internal var before: OffsetDateTime? = null
  internal var ascending: Boolean = true
  internal var limit: Int? = null
  internal var partitionKey: String? = null
  internal var partitionKeyRegexpPattern: String? = null
  internal val extra: MutableMap<String, String> = LinkedHashMap()
  internal var setsOrderOrLimit: Boolean = false

  /**
   * Only events at or after [after].
   *
   * @throws IllegalArgumentException if [after] is `null`.
   */
  fun after(after: OffsetDateTime?): InletEventQueryParams {
    this.after = notNull("InletEventQueryParams.after", "after", after)
    return this
  }

  /**
   * Only events at or after [after], read in UTC.
   *
   * @throws IllegalArgumentException if [after] is `null`.
   */
  fun after(after: Instant?): InletEventQueryParams = after(notNull("InletEventQueryParams.after", "after", after).atOffset(ZoneOffset.UTC))

  /**
   * Only events at or before [before].
   *
   * @throws IllegalArgumentException if [before] is `null`.
   */
  fun before(before: OffsetDateTime?): InletEventQueryParams {
    this.before = notNull("InletEventQueryParams.before", "before", before)
    return this
  }

  /**
   * Only events at or before [before], read in UTC.
   *
   * @throws IllegalArgumentException if [before] is `null`.
   */
  fun before(before: Instant?): InletEventQueryParams =
    before(notNull("InletEventQueryParams.before", "before", before).atOffset(ZoneOffset.UTC))

  /** Oldest first when `true`, which is the default, newest first when `false`. */
  fun ascending(ascending: Boolean): InletEventQueryParams {
    this.ascending = ascending
    setsOrderOrLimit = true
    return this
  }

  /**
   * At most [limit] events; Airflow reads 0 as no limit.
   *
   * @throws IllegalArgumentException if [limit] is negative, which Airflow's database refuses.
   */
  fun limit(limit: Int): InletEventQueryParams {
    require(limit >= 0) { "InletEventQueryParams.limit: limit $limit is negative; use 0 for no limit" }
    this.limit = limit
    setsOrderOrLimit = true
    return this
  }

  /**
   * Only events whose partition key is [key].
   *
   * @throws IllegalArgumentException if [key] is `null` or holds a lone surrogate, which has no UTF-8 encoding.
   */
  fun partitionKey(key: String?): InletEventQueryParams {
    this.partitionKey = text("partitionKey", "key", key)
    return this
  }

  /**
   * Only events whose partition key matches the regular expression [pattern], which Airflow's database evaluates.
   *
   * @throws IllegalArgumentException if [pattern] is `null` or holds a lone surrogate.
   */
  fun partitionKeyRegexpPattern(pattern: String?): InletEventQueryParams {
    this.partitionKeyRegexpPattern = text("partitionKeyRegexpPattern", "pattern", pattern)
    return this
  }

  /**
   * Only events whose extra information holds [value] under [key]. A call is repeatable and every pair has to match;
   * a later value for a key replaces an earlier one.
   *
   * @throws IllegalArgumentException if [key] or [value] is `null` or holds a lone surrogate, or if [key] holds an
   *    `=`, which Airflow reads as the end of the key.
   */
  fun extra(
    key: String?,
    value: String?,
  ): InletEventQueryParams {
    val checkedKey = text("extra", "key", key)
    require('=' !in checkedKey) {
      "InletEventQueryParams.extra: key \"$checkedKey\" has an \"=\", which Airflow reads as the end of the key"
    }
    extra[checkedKey] = text("extra", "value", value)
    return this
  }

  private fun text(
    method: String,
    field: String,
    value: String?,
  ): String {
    val checked = notNull("InletEventQueryParams.$method", field, value)
    requireEncodable("InletEventQueryParams.$method: $field", checked)
    return checked
  }
}

/**
 * The events of one inlet of the task. Get one with [Client.inletEvents]. Each call asks Airflow, and nothing is kept.
 */
interface InletEventAccessor {
  /** Every event of the asset, oldest first. */
  fun query(): List<AssetEvent>

  /** The events [params] selects, which is applied once. */
  fun query(params: Consumer<InletEventQueryParams>): List<AssetEvent>

  /** The oldest event, or `null` when the asset has none. */
  fun first(): AssetEvent?

  /**
   * The oldest event that [params] selects, or `null`.
   *
   * @throws IllegalArgumentException if [params] sets `ascending` or `limit`, which this call sets itself.
   */
  fun first(params: Consumer<InletEventQueryParams>): AssetEvent?

  /** The newest event, or `null` when the asset has none. */
  fun last(): AssetEvent?

  /**
   * The newest event that [params] selects, or `null`.
   *
   * @throws IllegalArgumentException if [params] sets `ascending` or `limit`, which this call sets itself.
   */
  fun last(params: Consumer<InletEventQueryParams>): AssetEvent?
}
