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

import org.apache.airflow.sdk.PartitionMapper
import org.apache.airflow.sdk.internal.MapperImpl
import org.apache.airflow.sdk.internal.WaitPolicyImpl
import org.apache.airflow.sdk.internal.WindowImpl
import org.apache.airflow.sdk.internal.sortedByCodePoint
import java.util.function.Consumer

/**
 * The partition mappers of a [Schedules.partitionedAsset] Dag, and the windows and wait policies of the mappers that
 * collect or spread keys. Each follows the Python class of the same name; a setting that is not set is left out, so
 * Airflow's default applies. Every mapper takes `maxDownstreamKeys`, which has to be positive.
 *
 * A rollup and a fan-out take a window that reads the same kind of key as the mapper: a date window with a temporal
 * mapper, and a segment window with a mapper that reads text. The SDK checks it for the mappers it knows, as Python
 * checks a rollup. [org.apache.airflow.sdk.python.Python.partitionMapperRef], [chain] and [product] are not classified, so
 * they pass.
 */
object Mappers {
  private const val BASE = "airflow.partition_mappers."

  /** Maps a key to itself. */
  @JvmStatic
  fun identity(): PartitionMapper = mapper("identity.IdentityMapper", "identity", emptyMap(), false)

  /** As [identity], with at most [maxDownstreamKeys] downstream keys. */
  @JvmStatic
  fun identity(maxDownstreamKeys: Int): PartitionMapper =
    mapper("identity.IdentityMapper", "identity", maxKeys("Mappers.identity", maxDownstreamKeys), false)

  /**
   * Maps every key to [downstreamKey].
   *
   * @throws IllegalArgumentException if [downstreamKey] is empty.
   */
  @JvmStatic
  fun fixedKey(downstreamKey: String): PartitionMapper = fixedKey(downstreamKey, null)

  /** As [fixedKey], with at most [maxDownstreamKeys] downstream keys. */
  @JvmStatic
  fun fixedKey(
    downstreamKey: String,
    maxDownstreamKeys: Int,
  ): PartitionMapper = fixedKey(downstreamKey, maxDownstreamKeys as Int?)

  private fun fixedKey(
    downstreamKey: String,
    maxDownstreamKeys: Int?,
  ): PartitionMapper {
    require(downstreamKey.isNotEmpty()) { "Mappers.fixedKey: downstreamKey cannot be empty" }
    val kwargs = linkedMapOf<String, Any?>("downstream_key" to downstreamKey)
    maxDownstreamKeys?.let { kwargs.putAll(maxKeys("Mappers.fixedKey", it)) }
    return mapper("fixed_key.FixedKeyMapper", "fixedKey", kwargs, false)
  }

  /** Maps a key to itself when it is one of [allowedKeys], and refuses any other. */
  @JvmStatic
  fun allowedKey(allowedKeys: List<String>): PartitionMapper = allowedKey(allowedKeys, null)

  /** As [allowedKey], with at most [maxDownstreamKeys] downstream keys. */
  @JvmStatic
  fun allowedKey(
    allowedKeys: List<String>,
    maxDownstreamKeys: Int,
  ): PartitionMapper = allowedKey(allowedKeys, maxDownstreamKeys as Int?)

  private fun allowedKey(
    allowedKeys: List<String>,
    maxDownstreamKeys: Int?,
  ): PartitionMapper {
    val kwargs = linkedMapOf<String, Any?>("allowed_keys" to allowedKeys.toList())
    maxDownstreamKeys?.let { kwargs.putAll(maxKeys("Mappers.allowedKey", it)) }
    return mapper("allowed_key.AllowedKeyMapper", "allowedKey", kwargs, false)
  }

  /** Maps a date key to the start of its hour. */
  @JvmStatic fun startOfHour(): PartitionMapper = temporal("StartOfHourMapper", "startOfHour", Consumer { })

  /** As [startOfHour], with the settings [options] makes. */
  @JvmStatic fun startOfHour(options: Consumer<TemporalOptions>): PartitionMapper = temporal("StartOfHourMapper", "startOfHour", options)

  /** Maps a date key to the start of its day. */
  @JvmStatic fun startOfDay(): PartitionMapper = temporal("StartOfDayMapper", "startOfDay", Consumer { })

  /** As [startOfDay], with the settings [options] makes. */
  @JvmStatic fun startOfDay(options: Consumer<TemporalOptions>): PartitionMapper = temporal("StartOfDayMapper", "startOfDay", options)

  /** Maps a date key to the start of its week. */
  @JvmStatic fun startOfWeek(): PartitionMapper = temporal("StartOfWeekMapper", "startOfWeek", Consumer { })

  /** As [startOfWeek], with the settings [options] makes. */
  @JvmStatic fun startOfWeek(options: Consumer<TemporalOptions>): PartitionMapper = temporal("StartOfWeekMapper", "startOfWeek", options)

  /** Maps a date key to the start of its month. */
  @JvmStatic fun startOfMonth(): PartitionMapper = temporal("StartOfMonthMapper", "startOfMonth", Consumer { })

  /** As [startOfMonth], with the settings [options] makes. */
  @JvmStatic fun startOfMonth(options: Consumer<TemporalOptions>): PartitionMapper = temporal("StartOfMonthMapper", "startOfMonth", options)

  /** Maps a date key to the start of its quarter. */
  @JvmStatic fun startOfQuarter(): PartitionMapper = temporal("StartOfQuarterMapper", "startOfQuarter", Consumer { })

  /** As [startOfQuarter], with the settings [options] makes. */
  @JvmStatic
  fun startOfQuarter(options: Consumer<TemporalOptions>): PartitionMapper = temporal("StartOfQuarterMapper", "startOfQuarter", options)

  /** Maps a date key to the start of its year. */
  @JvmStatic fun startOfYear(): PartitionMapper = temporal("StartOfYearMapper", "startOfYear", Consumer { })

  /** As [startOfYear], with the settings [options] makes. */
  @JvmStatic fun startOfYear(options: Consumer<TemporalOptions>): PartitionMapper = temporal("StartOfYearMapper", "startOfYear", options)

  /**
   * Applies [mappers] one after the other, the key each gives going into the next.
   *
   * @throws IllegalArgumentException if there are fewer than two mappers.
   */
  @JvmStatic
  fun chain(mappers: List<PartitionMapper>): PartitionMapper = chain(mappers, null)

  /** As [chain], with at most [maxDownstreamKeys] downstream keys. */
  @JvmStatic
  fun chain(
    mappers: List<PartitionMapper>,
    maxDownstreamKeys: Int,
  ): PartitionMapper = chain(mappers, maxDownstreamKeys as Int?)

  private fun chain(
    mappers: List<PartitionMapper>,
    maxDownstreamKeys: Int?,
  ): PartitionMapper {
    val kwargs = linkedMapOf<String, Any?>("mappers" to forms("Mappers.chain", mappers))
    maxDownstreamKeys?.let { kwargs.putAll(maxKeys("Mappers.chain", it)) }
    return mapper("chain.ChainMapper", "chain", kwargs, false)
  }

  /**
   * Maps a key to the keys of [mappers] joined by a delimiter, one dimension for each.
   *
   * @throws IllegalArgumentException if there are fewer than two mappers.
   */
  @JvmStatic
  fun product(mappers: List<PartitionMapper>): PartitionMapper = product(mappers, Consumer { })

  /** As [product], with the settings [options] makes. */
  @JvmStatic
  fun product(
    mappers: List<PartitionMapper>,
    options: Consumer<ProductOptions>,
  ): PartitionMapper {
    val settings = ProductOptions().also { options.accept(it) }
    val kwargs = linkedMapOf<String, Any?>("mappers" to forms("Mappers.product", mappers))
    settings.delimiter?.let { kwargs["delimiter"] = it }
    settings.maxDownstreamKeys?.let { kwargs.putAll(maxKeys("Mappers.product", it)) }
    return mapper("product.ProductMapper", "product", kwargs, false)
  }

  /**
   * Collects the keys of [window] that [upstream] maps into one key, and waits for them as the wait policy says. The
   * window and the upstream mapper have to read the same kind of key: the temporal mappers read dates, and the others
   * read text, including [chain], [product], [rollup] and [fanOut], which Python decodes to text whatever they hold. A
   * mapper from [org.apache.airflow.sdk.python.Python.partitionMapperRef] is checked by Airflow.
   *
   * @throws IllegalArgumentException if [window] reads dates and [upstream] reads text, or the other way round.
   */
  @JvmStatic
  fun rollup(
    upstream: PartitionMapper,
    window: Window,
  ): PartitionMapper = rollup(upstream, window, Consumer { })

  /** As [rollup], with the settings [options] makes. */
  @JvmStatic
  fun rollup(
    upstream: PartitionMapper,
    window: Window,
    options: Consumer<RollupOptions>,
  ): PartitionMapper {
    val settings = RollupOptions().also { options.accept(it) }
    val up = upstream as? MapperImpl ?: notBuilt("Mappers.rollup", upstream)
    val win = window as? WindowImpl ?: notBuilt("Mappers.rollup", window)
    val reads = up.readsDates
    require(reads == null || reads == win.readsDates) {
      "Mappers.rollup: window ${win.name} reads ${kind(win.readsDates)} but upstream ${up.name} reads ${kind(reads)}; pair them"
    }
    val kwargs = linkedMapOf<String, Any?>("upstream_mapper" to up.form, "window" to win.form)
    settings.waitPolicy?.let { kwargs["wait_policy"] = (it as? WaitPolicyImpl ?: notBuilt("Mappers.rollup", it)).form }
    settings.maxDownstreamKeys?.let { kwargs.putAll(maxKeys("Mappers.rollup", it)) }
    return mapper("base.RollupMapper", "rollup", kwargs, false, isRollup = true)
  }

  /**
   * Spreads the key [upstream] maps to over the keys of [window]. An hour window and a segment window have no default
   * mapper for the keys, so they need [FanOutOptions.downstream].
   *
   * @throws IllegalArgumentException if [window] has no default and no downstream mapper is set.
   */
  @JvmStatic
  fun fanOut(
    upstream: PartitionMapper,
    window: Window,
  ): PartitionMapper = fanOut(upstream, window, Consumer { })

  /** As [fanOut], with the settings [options] makes. */
  @JvmStatic
  fun fanOut(
    upstream: PartitionMapper,
    window: Window,
    options: Consumer<FanOutOptions>,
  ): PartitionMapper {
    val settings = FanOutOptions().also { options.accept(it) }
    val up = upstream as? MapperImpl ?: notBuilt("Mappers.fanOut", upstream)
    val win = window as? WindowImpl ?: notBuilt("Mappers.fanOut", window)
    require(settings.downstream != null || win.name !in NO_DEFAULT_DOWNSTREAM) {
      "Mappers.fanOut: downstream is required for ${win.name}; set FanOutOptions.downstream"
    }
    val kwargs = linkedMapOf<String, Any?>("upstream_mapper" to up.form, "window" to win.form)
    settings.downstream?.let { kwargs["downstream_mapper"] = (it as? MapperImpl ?: notBuilt("Mappers.fanOut", it)).form }
    settings.maxDownstreamKeys?.let { kwargs.putAll(maxKeys("Mappers.fanOut", it)) }
    return mapper("temporal.FanOutMapper", "fanOut", kwargs, false)
  }

  /** A window of one hour. */
  @JvmStatic fun hourWindow(): Window = window("HourWindow", "hourWindow", null, true)

  /** As [hourWindow], reaching [direction] from the upstream key. */
  @JvmStatic fun hourWindow(direction: Direction): Window = window("HourWindow", "hourWindow", direction, true)

  /** A window of one day. */
  @JvmStatic fun dayWindow(): Window = window("DayWindow", "dayWindow", null, true)

  /** As [dayWindow], reaching [direction] from the upstream key. */
  @JvmStatic fun dayWindow(direction: Direction): Window = window("DayWindow", "dayWindow", direction, true)

  /** A window of one week. */
  @JvmStatic fun weekWindow(): Window = window("WeekWindow", "weekWindow", null, true)

  /** As [weekWindow], reaching [direction] from the upstream key. */
  @JvmStatic fun weekWindow(direction: Direction): Window = window("WeekWindow", "weekWindow", direction, true)

  /** A window of one month. */
  @JvmStatic fun monthWindow(): Window = window("MonthWindow", "monthWindow", null, true)

  /** As [monthWindow], reaching [direction] from the upstream key. */
  @JvmStatic fun monthWindow(direction: Direction): Window = window("MonthWindow", "monthWindow", direction, true)

  /** A window of one quarter. */
  @JvmStatic fun quarterWindow(): Window = window("QuarterWindow", "quarterWindow", null, true)

  /** As [quarterWindow], reaching [direction] from the upstream key. */
  @JvmStatic fun quarterWindow(direction: Direction): Window = window("QuarterWindow", "quarterWindow", direction, true)

  /** A window of one year. */
  @JvmStatic fun yearWindow(): Window = window("YearWindow", "yearWindow", null, true)

  /** As [yearWindow], reaching [direction] from the upstream key. */
  @JvmStatic fun yearWindow(direction: Direction): Window = window("YearWindow", "yearWindow", direction, true)

  /**
   * A window of named segments, such as regions, which reads text keys.
   *
   * @throws IllegalArgumentException if [segments] is empty or has an empty segment.
   */
  @JvmStatic
  fun segmentWindow(segments: List<String>): Window {
    require(segments.isNotEmpty()) { "Mappers.segmentWindow: segments needs at least one segment" }
    segments.forEachIndexed {
      index,
      segment,
      ->
      require(segment.isNotEmpty()) { "Mappers.segmentWindow: segment ${index + 1} cannot be empty" }
    }
    return WindowImpl(form("window.SegmentWindow", mapOf("segments" to segments.toList())), "segmentWindow", false)
  }

  /** Starts the Dag run when every key of the window has an event. */
  @JvmStatic
  fun waitForAll(): WaitPolicy = WaitPolicyImpl(form("wait_policy.WaitForAll", emptyMap()))

  /**
   * Starts the Dag run when [n] keys of the window have an event. A negative [n] counts from the number of keys the window
   * expects, so `-2` is all but two.
   *
   * @throws IllegalArgumentException if [n] is 0.
   */
  @JvmStatic
  fun minimumCount(n: Int): WaitPolicy {
    require(n != 0) { "Mappers.minimumCount: n cannot be 0, which is degenerate; use waitForAll() to wait for every key" }
    return WaitPolicyImpl(form("wait_policy.MinimumCount", mapOf("n" to n)))
  }

  private val NO_DEFAULT_DOWNSTREAM = setOf("hourWindow", "segmentWindow")

  private fun kind(readsDates: Boolean?): String = if (readsDates == true) "dates" else "text"

  private fun form(
    path: String,
    kwargs: Map<String, Any?>,
  ): Map<String, Any?> = linkedMapOf("__type" to BASE + path, "__kwargs" to sortedByCodePoint(kwargs))

  private fun mapper(
    path: String,
    name: String,
    kwargs: Map<String, Any?>,
    readsDates: Boolean?,
    isRollup: Boolean = false,
  ): PartitionMapper = MapperImpl(form(path, kwargs), name, readsDates, isRollup)

  private fun temporal(
    className: String,
    name: String,
    options: Consumer<TemporalOptions>,
  ): PartitionMapper {
    val settings = TemporalOptions().also { options.accept(it) }
    val kwargs = linkedMapOf<String, Any?>()
    settings.timezone?.let {
      require(it.isNotBlank()) { "Mappers.$name: timezone cannot be empty" }
      kwargs["timezone"] = it
    }
    settings.inputFormat?.let { kwargs["input_format"] = it }
    settings.outputFormat?.let { kwargs["output_format"] = it }
    settings.maxDownstreamKeys?.let { kwargs.putAll(maxKeys("Mappers.$name", it)) }
    return mapper("temporal.$className", name, kwargs, true)
  }

  private fun window(
    className: String,
    name: String,
    direction: Direction?,
    readsDates: Boolean,
  ): Window =
    WindowImpl(
      form("window.$className", direction?.let { mapOf("direction" to it.name.lowercase()) } ?: emptyMap()),
      name,
      readsDates,
    )

  private fun maxKeys(
    method: String,
    maxDownstreamKeys: Int,
  ): Map<String, Any?> {
    require(maxDownstreamKeys > 0) { "$method: maxDownstreamKeys must be positive, not $maxDownstreamKeys" }
    return mapOf("max_downstream_keys" to maxDownstreamKeys)
  }

  private fun forms(
    method: String,
    mappers: List<PartitionMapper>,
  ): List<Map<String, Any?>> {
    require(mappers.size >= 2) { "$method: needs two or more mappers, not ${mappers.size}" }
    return mappers.map { (it as? MapperImpl ?: notBuilt(method, it)).form }
  }

  private fun notBuilt(
    method: String,
    value: Any,
  ): Nothing = throw IllegalArgumentException("$method: ${value.javaClass.name} is not a value that Mappers or Python built")
}
