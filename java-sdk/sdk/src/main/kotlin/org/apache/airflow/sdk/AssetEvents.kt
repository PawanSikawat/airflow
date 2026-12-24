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

import java.time.OffsetDateTime

/**
 * The asset an event is about, as Airflow reports it, in an event of an inlet or one that caused the Dag run.
 *
 * @property name The asset's name.
 * @property uri The asset's URI, as Airflow stores it.
 * @property group The asset's group, or `null` for a [TriggeringAssetEvent], whose asset carries none.
 * @property extra The extra information of the asset.
 */
class AssetEventAsset internal constructor(
  val name: String,
  val uri: String,
  val group: String?,
  val extra: Map<String, Any?>,
)

/**
 * One event that caused the Dag run, as [Context.triggeringAssetEvents] returns it. Airflow reports it in the run's
 * start-up details, so it has no ID, its asset has no group, and it names the aliases it arrived through.
 *
 * @property timestamp When the event happened.
 * @property extra The extra information of the event.
 * @property asset The asset the event is about; its group is `null`.
 * @property sourceDagId The Dag whose task made the event, or `null`.
 * @property sourceTaskId The task that made the event, or `null`.
 * @property sourceRunId The Dag run of that task, or `null`.
 * @property sourceMapIndex The map index of that task instance, or `null`.
 * @property partitionKey The partition key of the event, or `null`.
 * @property sourceAliases The names of the asset aliases the event arrived through; empty when it did not use one.
 */
class TriggeringAssetEvent internal constructor(
  val timestamp: OffsetDateTime,
  val extra: Map<String, Any?>,
  val asset: AssetEventAsset,
  val sourceDagId: String?,
  val sourceTaskId: String?,
  val sourceRunId: String?,
  val sourceMapIndex: Int?,
  val partitionKey: String?,
  val sourceAliases: List<String>,
)
