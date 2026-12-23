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

import org.apache.airflow.sdk.internal.MAX_SENSOR_SECONDS_TEXT
import org.apache.airflow.sdk.internal.tooLongForSensor
import java.time.Duration

/** How a sensor waits between pokes. */
enum class SensorMode {
  /** The task keeps its worker slot and sleeps between pokes. */
  POKE,

  /** The task gives up its worker slot between pokes: each poke is a run of the task, and Airflow starts the next. */
  RESCHEDULE,
}

/**
 * The settings of a sensor, which Python's `BaseSensorOperator` takes as arguments, under its names.
 *
 * Every setting is optional, and one that is left out takes Python's default: [pokeInterval] 60 seconds, [timeout] the
 * `[sensors] default_timeout` of the Airflow that runs the task (7 days unless it is set), [mode] [SensorMode.POKE], no
 * [maxWait], and every flag off. Each method returns a copy with that one setting changed, so a settings object is never
 * modified after it is built, and [defaults] can be shared.
 *
 * ```java
 * @Override
 * public SensorSettings settings() {
 *   return SensorSettings.defaults().mode(SensorMode.RESCHEDULE).pokeInterval(Duration.ofMinutes(5));
 * }
 * ```
 *
 * A duration is at most 86399999999999 seconds. A longer one is refused.
 */
class SensorSettings private constructor(
  internal val mode: SensorMode? = null,
  internal val pokeInterval: Duration? = null,
  internal val timeout: Duration? = null,
  internal val maxWait: Duration? = null,
  internal val exponentialBackoff: Boolean? = null,
  internal val softFail: Boolean? = null,
  internal val neverFail: Boolean? = null,
  internal val silentFail: Boolean? = null,
) {
  /** Whether the task waits in [SensorMode.POKE] or [SensorMode.RESCHEDULE] mode. */
  fun mode(mode: SensorMode): SensorSettings = copy(mode = mode)

  /** How long to wait between two pokes. It is also the base of the backoff when [exponentialBackoff] is on. */
  fun pokeInterval(duration: Duration): SensorSettings = copy(pokeInterval = nonNegative("pokeInterval", duration))

  /**
   * How long the sensor may run before it fails with a timeout, without a retry. In [SensorMode.POKE] it counts from the start of
   * the run. In [SensorMode.RESCHEDULE] it counts from the first reschedule of the try, which is the end of the try's first run, so
   * that run is not counted in the runs after it. The first run still times out when the timeout is zero, or when its first poke
   * takes longer than the timeout, since it counts from its own start.
   */
  fun timeout(duration: Duration): SensorSettings = copy(timeout = nonNegative("timeout", duration))

  /** The longest wait between two pokes when [exponentialBackoff] is on. Zero is no limit. */
  fun maxWait(duration: Duration): SensorSettings = copy(maxWait = nonNegative("maxWait", duration))

  /** Whether the wait between pokes grows from [pokeInterval] by a factor of two for each poke. */
  fun exponentialBackoff(on: Boolean): SensorSettings = copy(exponentialBackoff = on)

  /**
   * Whether a timeout skips the task instead of failing it. A poke that throws [org.apache.airflow.sdk.AirflowSkipException] skips
   * the task whatever this says.
   */
  fun softFail(on: Boolean): SensorSettings = copy(softFail = on)

  /** Whether any failure of a poke skips the task. It excludes [softFail]. */
  fun neverFail(on: Boolean): SensorSettings = copy(neverFail = on)

  /** Whether a poke that throws an [Exception] is logged and counts as not done, so the sensor goes on. */
  fun silentFail(on: Boolean): SensorSettings = copy(silentFail = on)

  /** This settings object with every setting that [on] sets replaced by it. A setting that [on] sets to `false` wins. */
  internal fun overlay(on: SensorSettings): SensorSettings =
    SensorSettings(
      mode = on.mode ?: mode,
      pokeInterval = on.pokeInterval ?: pokeInterval,
      timeout = on.timeout ?: timeout,
      maxWait = on.maxWait ?: maxWait,
      exponentialBackoff = on.exponentialBackoff ?: exponentialBackoff,
      softFail = on.softFail ?: softFail,
      neverFail = on.neverFail ?: neverFail,
      silentFail = on.silentFail ?: silentFail,
    )

  private fun copy(
    mode: SensorMode? = this.mode,
    pokeInterval: Duration? = this.pokeInterval,
    timeout: Duration? = this.timeout,
    maxWait: Duration? = this.maxWait,
    exponentialBackoff: Boolean? = this.exponentialBackoff,
    softFail: Boolean? = this.softFail,
    neverFail: Boolean? = this.neverFail,
    silentFail: Boolean? = this.silentFail,
  ) = SensorSettings(mode, pokeInterval, timeout, maxWait, exponentialBackoff, softFail, neverFail, silentFail)

  override fun equals(other: Any?): Boolean = other is SensorSettings && toString() == other.toString()

  override fun hashCode(): Int = toString().hashCode()

  override fun toString(): String =
    "SensorSettings(mode=$mode, pokeInterval=$pokeInterval, timeout=$timeout, maxWait=$maxWait, " +
      "exponentialBackoff=$exponentialBackoff, softFail=$softFail, neverFail=$neverFail, silentFail=$silentFail)"

  companion object {
    /** Settings with nothing set, so every setting takes its default. */
    @JvmStatic
    fun defaults(): SensorSettings = SensorSettings()

    private fun nonNegative(
      name: String,
      duration: Duration,
    ): Duration {
      require(!duration.isNegative) { "SensorSettings.$name must not be negative, got: $duration" }
      require(!tooLongForSensor(duration)) { "SensorSettings.$name must be at most $MAX_SENSOR_SECONDS_TEXT seconds, got: $duration" }
      return duration
    }
  }
}
