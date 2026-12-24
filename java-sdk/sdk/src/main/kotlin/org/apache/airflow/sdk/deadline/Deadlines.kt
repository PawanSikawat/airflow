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

package org.apache.airflow.sdk.deadline

import org.apache.airflow.sdk.DeadlineReference
import java.math.BigDecimal
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter

/**
 * The built-in references a deadline alert counts its interval from: the same ones as Python's `DeadlineReference`. A
 * reference that a plugin provides is [org.apache.airflow.sdk.python.Python.deadlineReferenceRef].
 */
object Deadlines {
  /** Six fractional digits and an explicit offset, which Python 3.10's `datetime.fromisoformat` reads. */
  private val FIXED = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSSSSS'+00:00'")

  /** The timestamp of 10000-01-01T00:00:00Z, which no `datetime` holds. */
  private const val FIRST_FLOAT_OF_YEAR_10000 = 253_402_300_800.0

  /** The logical date of the Dag run, as Python's `DAGRUN_LOGICAL_DATE`. */
  @JvmStatic
  fun dagRunLogicalDate(): DeadlineReference = DeadlineReference(linkedMapOf("kind" to "dag_run_logical_date"))

  /** When the Dag run was queued, as Python's `DAGRUN_QUEUED_AT`. */
  @JvmStatic
  fun dagRunQueuedAt(): DeadlineReference = DeadlineReference(linkedMapOf("kind" to "dag_run_queued_at"))

  /**
   * A fixed point in time, as Python's `FIXED_DATETIME`. It is written in UTC with microseconds, since Python's
   * `datetime` holds no finer time.
   *
   * Airflow stores the time as a float number of seconds, as it does for a Python Dag, so a time keeps its microseconds
   * only as far as a float does: one of today exactly, and one far from 1970 to within about 30 microseconds. The
   * year 1 and one microsecond is read back as the year 1.
   *
   * @param at The time, with its offset.
   * @throws IllegalArgumentException if [at] is `null`, its year in UTC is not from 1 to 9999, or it is one of the last
   *    15 microseconds of the year 9999, which the float rounds up to the year 10000.
   */
  @JvmStatic
  fun fixedDatetime(at: OffsetDateTime?): DeadlineReference {
    requireNotNull(at) { "Deadlines.fixedDatetime: at must not be null" }
    val utc = at.withOffsetSameInstant(ZoneOffset.UTC)
    require(utc.year in 1..9999) {
      "Deadlines.fixedDatetime takes a time from the year 1 to 9999 in UTC, not $utc"
    }
    // Airflow stores the time as a float number of seconds, so the last microseconds of the year 9999 round up to the
    // year 10000 and the Dag processor cannot load them. Python rounds the same quotient, so this is its float.
    val micros = utc.nano / 1000
    val timestamp =
      BigDecimal
        .valueOf(utc.toEpochSecond())
        .add(BigDecimal.valueOf(micros.toLong(), 6))
        .toPlainString()
        .toDouble()
    require(timestamp < FIRST_FLOAT_OF_YEAR_10000) {
      "Deadlines.fixedDatetime cannot take $utc: Airflow stores the time as a float number of seconds, which rounds the " +
        "last microseconds of the year 9999 up to the year 10000, and the Dag processor then cannot load it. The last time " +
        "it takes is 9999-12-31T23:59:59.999984Z"
    }
    return DeadlineReference(linkedMapOf("kind" to "fixed_datetime", "at" to FIXED.format(utc)))
  }

  /**
   * The average runtime of the last runs of the Dag, as Python's `AVERAGE_RUNTIME` with its default of 10 runs and no
   * fewer.
   */
  @JvmStatic
  fun averageRuntime(): DeadlineReference = DeadlineReference(linkedMapOf("kind" to "average_runtime"))

  /**
   * The average runtime of the last [maxRuns] runs of the Dag. Python asks for as many runs as it averages.
   *
   * @throws IllegalArgumentException if [maxRuns] is below 1.
   */
  @JvmStatic
  fun averageRuntime(maxRuns: Int): DeadlineReference = averageRuntime(maxRuns, null)

  /**
   * The average runtime of the last [maxRuns] runs of the Dag, once at least [minRuns] have run. Python takes a
   * [minRuns] above [maxRuns] too, so this does.
   *
   * @throws IllegalArgumentException if [maxRuns] or [minRuns] is below 1.
   */
  @JvmStatic
  fun averageRuntime(
    maxRuns: Int,
    minRuns: Int,
  ): DeadlineReference = averageRuntime(maxRuns, minRuns as Int?)

  private fun averageRuntime(
    maxRuns: Int,
    minRuns: Int?,
  ): DeadlineReference {
    require(maxRuns >= 1) { "Deadlines.averageRuntime maxRuns must be 1 or more, not $maxRuns" }
    require(minRuns == null || minRuns >= 1) { "Deadlines.averageRuntime minRuns must be 1 or more, not $minRuns" }
    val form = linkedMapOf<String, Any?>("kind" to "average_runtime", "max_runs" to maxRuns)
    minRuns?.let { form["min_runs"] = it }
    return DeadlineReference(form)
  }
}
