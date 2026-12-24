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

package org.apache.airflow.sdk.schedule

import org.apache.airflow.sdk.AssetLike
import org.apache.airflow.sdk.PartitionMapper
import java.time.Duration

/**
 * What [Schedules.cron] and [Schedules.multipleCron] take besides the expression and the timezone. A setting that is
 * never called is left out, so Airflow's default applies.
 */
class CronOptions internal constructor() {
  internal var interval: Duration? = null
  internal var runImmediately: Any? = null

  /** How long a run's data interval is, from its logical date. Airflow's default is zero. */
  fun interval(interval: Duration): CronOptions {
    this.interval = interval
    return this
  }

  /** Whether to run the most recent missed time at once when the Dag has no runs, instead of waiting for the next one. */
  fun runImmediately(runImmediately: Boolean): CronOptions {
    this.runImmediately = runImmediately
    return this
  }

  /**
   * Runs the most recent missed time at once, when its data interval ends within [within] of now. The last call of this
   * and of the `Boolean` overload wins.
   */
  fun runImmediately(within: Duration): CronOptions {
    this.runImmediately = within
    return this
  }
}

/** What [Schedules.cronPartition] takes besides the expression and the timezone. */
class CronPartitionOptions internal constructor() {
  internal var runOffset: Int? = null
  internal var runImmediately: Any? = null
  internal var keyFormat: String? = null

  /**
   * How many cron intervals after the run date the partition date is. A negative one is before it. Airflow's default is
   * none.
   */
  fun runOffset(runOffset: Int): CronPartitionOptions {
    this.runOffset = runOffset
    return this
  }

  /** As [CronOptions.runImmediately]. */
  fun runImmediately(runImmediately: Boolean): CronPartitionOptions {
    this.runImmediately = runImmediately
    return this
  }

  /** As [CronOptions.runImmediately]. The last call of this and of the `Boolean` overload wins. */
  fun runImmediately(within: Duration): CronPartitionOptions {
    this.runImmediately = within
    return this
  }

  /** How the partition date becomes the partition key, a `strftime` format. Airflow's default is `%Y-%m-%dT%H:%M:%S`. */
  fun keyFormat(keyFormat: String): CronPartitionOptions {
    this.keyFormat = keyFormat
    return this
  }
}

/** What [Schedules.events] takes besides the dates. */
class EventsOptions internal constructor() {
  internal var restrictToEvents: Boolean? = null
  internal var description: String? = null

  /** Whether a manual run uses the most recent event, rather than the current time. Airflow's default is `false`. */
  fun restrictToEvents(restrictToEvents: Boolean): EventsOptions {
    this.restrictToEvents = restrictToEvents
    return this
  }

  /** A name for the timetable in the Airflow UI. Airflow's default says how many events there are. */
  fun description(description: String): EventsOptions {
    this.description = description
    return this
  }
}

/** What [Schedules.partitionedAsset] takes besides the condition. */
class PartitionedAssetOptions internal constructor() {
  internal var defaultMapper: PartitionMapper? = null
  internal val mappers = LinkedHashMap<AssetLike, PartitionMapper>()
  internal var batchAssetEvents: Boolean? = null

  /** The mapper of every asset that has none of its own. Airflow's default is the identity mapper. */
  fun defaultMapper(defaultMapper: PartitionMapper): PartitionedAssetOptions {
    this.defaultMapper = defaultMapper
    return this
  }

  /**
   * The mapper of one asset of the condition. Setting an asset a second time replaces its mapper, as a Python dict
   * does. Airflow refuses an asset that is not in the condition.
   */
  fun mapper(
    asset: AssetLike,
    mapper: PartitionMapper,
  ): PartitionedAssetOptions {
    mappers[asset] = mapper
    return this
  }

  /**
   * Whether the Dag consumes queued events together in one run. Leaving it unset takes Airflow's default, which is `true`
   * when the condition or a mapper needs batching, and `false` is refused for those.
   */
  fun batchAssetEvents(batchAssetEvents: Boolean): PartitionedAssetOptions {
    this.batchAssetEvents = batchAssetEvents
    return this
  }
}

/** What the temporal mappers of [Mappers] take. A setting that is never called is left out, so Airflow's default applies. */
class TemporalOptions internal constructor() {
  internal var timezone: String? = null
  internal var inputFormat: String? = null
  internal var outputFormat: String? = null
  internal var maxDownstreamKeys: Int? = null

  /** The timezone the upstream key is read in and the mapped key is written in. Airflow's default is `UTC`. */
  fun timezone(timezone: String): TemporalOptions {
    this.timezone = timezone
    return this
  }

  /** The `strftime` format the upstream key is read with. Airflow's default is `%Y-%m-%dT%H:%M:%S`. */
  fun inputFormat(inputFormat: String): TemporalOptions {
    this.inputFormat = inputFormat
    return this
  }

  /** The `strftime` format the mapped key is written with. Airflow's default depends on the mapper. */
  fun outputFormat(outputFormat: String): TemporalOptions {
    this.outputFormat = outputFormat
    return this
  }

  /** The most downstream keys one upstream key may map to. It has to be positive. */
  fun maxDownstreamKeys(maxDownstreamKeys: Int): TemporalOptions {
    this.maxDownstreamKeys = maxDownstreamKeys
    return this
  }
}

/** What [Mappers.product] takes besides the mappers. */
class ProductOptions internal constructor() {
  internal var delimiter: String? = null
  internal var maxDownstreamKeys: Int? = null

  /** What joins the keys of the mappers. Airflow's default is `|`. Airflow refuses an empty one when it maps a key. */
  fun delimiter(delimiter: String): ProductOptions {
    this.delimiter = delimiter
    return this
  }

  /** The most downstream keys one upstream key may map to. It has to be positive. */
  fun maxDownstreamKeys(maxDownstreamKeys: Int): ProductOptions {
    this.maxDownstreamKeys = maxDownstreamKeys
    return this
  }
}

/** What [Mappers.rollup] takes besides the upstream mapper and the window. */
class RollupOptions internal constructor() {
  internal var waitPolicy: WaitPolicy? = null
  internal var maxDownstreamKeys: Int? = null

  /** When the Dag run may start: the default is [Mappers.waitForAll]. */
  fun waitPolicy(waitPolicy: WaitPolicy): RollupOptions {
    this.waitPolicy = waitPolicy
    return this
  }

  /** The most downstream keys one upstream key may map to. It has to be positive. */
  fun maxDownstreamKeys(maxDownstreamKeys: Int): RollupOptions {
    this.maxDownstreamKeys = maxDownstreamKeys
    return this
  }
}

/** What [Mappers.fanOut] takes besides the upstream mapper and the window. */
class FanOutOptions internal constructor() {
  internal var downstream: PartitionMapper? = null
  internal var maxDownstreamKeys: Int? = null

  /**
   * The mapper that maps each key of the window. Leaving it out takes Airflow's default for the window, which an hour
   * window and a segment window have none of.
   */
  fun downstream(downstream: PartitionMapper): FanOutOptions {
    this.downstream = downstream
    return this
  }

  /** The most downstream keys one upstream key may map to. It has to be positive. */
  fun maxDownstreamKeys(maxDownstreamKeys: Int): FanOutOptions {
    this.maxDownstreamKeys = maxDownstreamKeys
    return this
  }
}

/** Which way a window reaches from the upstream key. */
enum class Direction {
  /** The period that starts at the upstream key. Airflow's default. */
  FORWARD,

  /** The trailing period that ends at the upstream key. */
  BACKWARD,
}

/**
 * The period a rollup collects or a fan-out spreads over: built with the window methods of [Mappers]. It has no members:
 * the SDK sends it to Airflow, which builds it.
 */
interface Window

/** When a rollup's Dag run may start: built with [Mappers.waitForAll] or [Mappers.minimumCount]. */
interface WaitPolicy
