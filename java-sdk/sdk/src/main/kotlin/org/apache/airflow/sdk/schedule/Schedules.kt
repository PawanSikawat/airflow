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

import org.apache.airflow.sdk.Timetable
import org.apache.airflow.sdk.execution.CRON_PRESET_NAMES
import org.apache.airflow.sdk.execution.isCronExpression
import org.apache.airflow.sdk.internal.TimetableImpl
import org.apache.airflow.sdk.internal.sortedByCodePoint
import java.time.Duration
import java.time.OffsetDateTime
import java.time.format.DateTimeFormatter
import java.util.function.Consumer

/**
 * The timetables a Dag can run on, as values for [org.apache.airflow.sdk.DagDef.schedule].
 *
 * Each builder follows the constructor of Python's timetable of the same name. A required argument is a positional one,
 * one optional argument is an overload, and two or more are the settings of a [Consumer] of an options object. An
 * option that is not set is left out, so Airflow's own default applies.
 *
 * The SDK checks only what needs no Python: a timezone that is blank, a cron expression or preset that is not the shape
 * of one, and a delta that is not positive or rounds to zero microseconds. Airflow checks the rest when it parses the
 * Dag, such as whether a timezone names a zone, or whether the values of a cron expression are in range, so
 * `"99 99 99 99 99"` has the shape of one. An error there is an import error for the Dag.
 */
object Schedules {
  private const val TRIGGER = "airflow.timetables.trigger."
  private const val INTERVAL = "airflow.timetables.interval."
  private const val SIMPLE = "airflow.timetables.simple."
  private const val EVENTS = "airflow.timetables.events.EventsTimetable"

  /**
   * Runs at the times a cron expression gives, in [timezone], with the data interval and the first run as
   * [CronOptions] sets them; Python's `CronTriggerTimetable`.
   *
   * @param expression A cron expression, or a preset such as `@daily`.
   * @param timezone A timezone name such as `UTC` or `Europe/Amsterdam`. Airflow checks that it names a zone.
   * @throws IllegalArgumentException if [expression] is not the shape of a cron expression or a preset, or [timezone] is blank.
   */
  @JvmStatic
  fun cron(
    expression: String,
    timezone: String,
  ): Timetable = cron(expression, timezone, Consumer { })

  /** As [cron], with the settings [options] makes. */
  @JvmStatic
  fun cron(
    expression: String,
    timezone: String,
    options: Consumer<CronOptions>,
  ): Timetable {
    checkCron("Schedules.cron", expression)
    checkTimezone("Schedules.cron", timezone)
    val settings = CronOptions().also { options.accept(it) }
    val kwargs = linkedMapOf<String, Any?>("expression" to expression, "timezone" to timezone)
    settings.interval?.let { kwargs["interval"] = seconds(it) }
    settings.runImmediately?.let { kwargs["run_immediately"] = runImmediately(it) }
    return build(TRIGGER + "CronTriggerTimetable", kwargs, "Schedules.cron($expression)")
  }

  /**
   * Runs at the times a cron expression gives, with each run's data interval ending at its time; Python's
   * `CronDataIntervalTimetable`.
   *
   * @throws IllegalArgumentException as [cron].
   */
  @JvmStatic
  fun cronDataInterval(
    expression: String,
    timezone: String,
  ): Timetable {
    checkCron("Schedules.cronDataInterval", expression)
    checkTimezone("Schedules.cronDataInterval", timezone)
    return build(
      INTERVAL + "CronDataIntervalTimetable",
      mapOf("expression" to expression, "timezone" to timezone),
      "Schedules.cronDataInterval($expression)",
    )
  }

  /**
   * Runs at the times of any of several cron expressions, at most once for a time two of them share; Python's
   * `MultipleCronTriggerTimetable`.
   *
   * @throws IllegalArgumentException if [expressions] is empty, or as [cron].
   */
  @JvmStatic
  fun multipleCron(
    expressions: List<String>,
    timezone: String,
  ): Timetable = multipleCron(expressions, timezone, Consumer { })

  /** As [multipleCron], with the settings [options] makes. */
  @JvmStatic
  fun multipleCron(
    expressions: List<String>,
    timezone: String,
    options: Consumer<CronOptions>,
  ): Timetable {
    require(expressions.isNotEmpty()) { "Schedules.multipleCron: expressions needs at least one cron expression" }
    expressions.forEach { checkCron("Schedules.multipleCron", it) }
    checkTimezone("Schedules.multipleCron", timezone)
    val settings = CronOptions().also { options.accept(it) }
    val kwargs = linkedMapOf<String, Any?>("crons" to expressions.toList(), "timezone" to timezone)
    settings.interval?.let { kwargs["interval"] = seconds(it) }
    settings.runImmediately?.let { kwargs["run_immediately"] = runImmediately(it) }
    return build(TRIGGER + "MultipleCronTriggerTimetable", kwargs, "Schedules.multipleCron($expressions)")
  }

  /**
   * Runs at the times a cron expression gives and creates a run for the partition key derived from each; Python's
   * `CronPartitionTimetable`.
   *
   * @throws IllegalArgumentException as [cron].
   */
  @JvmStatic
  fun cronPartition(
    expression: String,
    timezone: String,
  ): Timetable = cronPartition(expression, timezone, Consumer { })

  /** As [cronPartition], with the settings [options] makes. */
  @JvmStatic
  fun cronPartition(
    expression: String,
    timezone: String,
    options: Consumer<CronPartitionOptions>,
  ): Timetable {
    checkCron("Schedules.cronPartition", expression)
    checkTimezone("Schedules.cronPartition", timezone)
    val settings = CronPartitionOptions().also { options.accept(it) }
    val kwargs = linkedMapOf<String, Any?>("cron" to expression, "timezone" to timezone)
    settings.runOffset?.let { kwargs["run_offset"] = it }
    settings.runImmediately?.let { kwargs["run_immediately"] = runImmediately(it) }
    settings.keyFormat?.let { kwargs["key_format"] = it }
    return build(TRIGGER + "CronPartitionTimetable", kwargs, "Schedules.cronPartition($expression)")
  }

  /**
   * Runs every [delta], starting at the Dag's start date; Python's `DeltaTriggerTimetable`.
   *
   * @throws IllegalArgumentException if [delta] is not positive, or rounds to zero microseconds.
   */
  @JvmStatic
  fun delta(delta: Duration): Timetable {
    checkDelta("Schedules.delta", delta)
    return build(TRIGGER + "DeltaTriggerTimetable", mapOf("delta" to seconds(delta)), "Schedules.delta($delta)")
  }

  /**
   * As [delta], with each run's data interval [interval] long.
   *
   * @throws IllegalArgumentException if [delta] is not positive, or rounds to zero microseconds.
   */
  @JvmStatic
  fun delta(
    delta: Duration,
    interval: Duration,
  ): Timetable {
    checkDelta("Schedules.delta", delta)
    return build(
      TRIGGER + "DeltaTriggerTimetable",
      mapOf("delta" to seconds(delta), "interval" to seconds(interval)),
      "Schedules.delta($delta)",
    )
  }

  /**
   * Runs every [delta], with each run's data interval ending at its time; Python's `DeltaDataIntervalTimetable`.
   *
   * @throws IllegalArgumentException if [delta] is not positive, or rounds to zero microseconds.
   */
  @JvmStatic
  fun deltaDataInterval(delta: Duration): Timetable {
    checkDelta("Schedules.deltaDataInterval", delta)
    return build(INTERVAL + "DeltaDataIntervalTimetable", mapOf("delta" to seconds(delta)), "Schedules.deltaDataInterval($delta)")
  }

  /**
   * Runs at each of [dates]; Python's `EventsTimetable`. The dates are sorted by instant and written with their offset,
   * seconds of it included, and an instant finer than a microsecond is cut to one.
   *
   * @throws IllegalArgumentException if a date is in a year Python does not take, 1 to 9999.
   */
  @JvmStatic
  fun events(dates: List<OffsetDateTime>): Timetable = events(dates, Consumer { })

  /** As [events], with the settings [options] makes. */
  @JvmStatic
  fun events(
    dates: List<OffsetDateTime>,
    options: Consumer<EventsOptions>,
  ): Timetable {
    dates.forEachIndexed { index, date ->
      require(date.year in 1..9999) {
        "Schedules.events: dates[$index] is in the year ${date.year}, but Python takes the years 1 to 9999"
      }
    }
    val settings = EventsOptions().also { options.accept(it) }
    val kwargs = linkedMapOf<String, Any?>("event_dates" to dates.sortedBy { it.toInstant() }.map(::isoDate))
    settings.restrictToEvents?.let { kwargs["restrict_to_events"] = it }
    settings.description?.let { kwargs["description"] = it }
    return build(EVENTS, kwargs, "Schedules.events(${dates.size} dates)")
  }

  /** Runs once, as `"@once"` does. */
  @JvmStatic
  fun once(): Timetable = build(SIMPLE + "OnceTimetable", emptyMap(), "Schedules.once()")

  /**
   * Runs again as soon as the last run is done; as `"@continuous"` does. A Dag on it has to set `max_active_runs` to 1 or less.
   */
  @JvmStatic
  fun continuous(): Timetable = build(SIMPLE + "ContinuousTimetable", emptyMap(), "Schedules.continuous()", activeRunsLimit = 1)

  /** Never runs by itself; a Dag with no schedule runs only when something triggers it. */
  @JvmStatic
  fun none(): Timetable = TimetableImpl(null, "Schedules.none()", canBeScheduled = false, isNone = true)

  /** A Dag whose runs have partition keys that a task or an API call decides at run time. It never runs by itself. */
  @JvmStatic
  fun partitionedAtRuntime(): Timetable =
    build(SIMPLE + "PartitionedAtRuntime", emptyMap(), "Schedules.partitionedAtRuntime()", canBeScheduled = false)

  internal fun build(
    path: String,
    kwargs: Map<String, Any?>,
    name: String,
    canBeScheduled: Boolean = true,
    activeRunsLimit: Int? = null,
    takesAssets: Boolean = false,
  ): Timetable =
    TimetableImpl(
      linkedMapOf("__type" to path, "__kwargs" to sortedByCodePoint(kwargs)),
      name,
      canBeScheduled,
      activeRunsLimit,
      takesAssets,
    )

  internal fun checkCron(
    method: String,
    expression: String,
  ) {
    require(isCronExpression(expression)) {
      "$method: expression \"$expression\" is not a cron expression or a preset " +
        "(${CRON_PRESET_NAMES.joinToString()}); a schedule the scheduler cannot parse would leave the Dag unschedulable"
    }
  }

  internal fun checkTimezone(
    method: String,
    timezone: String,
  ) {
    require(timezone.isNotBlank()) { "$method: timezone cannot be empty" }
  }

  private fun checkDelta(
    method: String,
    delta: Duration,
  ) {
    require(!delta.isZero && !delta.isNegative) { "$method: delta must be positive, got $delta" }
    // Python counts a timedelta in microseconds, and Airflow reads the seconds sent as one, which rounds half to even.
    require(delta.seconds > 0 || delta.nano > 500) { "$method: delta must be at least a microsecond, got $delta" }
  }

  /** A duration as the seconds Airflow reads, with its fraction. */
  internal fun seconds(duration: Duration): Double = duration.seconds + duration.nano / 1e9

  private fun runImmediately(setting: Any): Any = if (setting is Duration) seconds(setting) else setting

  /** A date as Python's `datetime.isoformat()` writes it: the microseconds only when there are some, and the offset. */
  private fun isoDate(date: OffsetDateTime): String {
    val micros = date.nano / 1000
    val base = date.format(DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss"))
    val fraction = if (micros == 0) "" else ".%06d".format(micros)
    return base + fraction + date.format(DateTimeFormatter.ofPattern("xxxxx"))
  }
}
