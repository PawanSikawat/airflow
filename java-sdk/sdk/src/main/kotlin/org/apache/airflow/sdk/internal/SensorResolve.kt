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

package org.apache.airflow.sdk.internal

import org.apache.airflow.sdk.SensorMode
import org.apache.airflow.sdk.SensorSettings
import org.apache.airflow.sdk.execution.SensorFailureException
import java.time.Duration

/** The default `poke_interval` of Python's `BaseSensorOperator`, in seconds. */
internal const val DEFAULT_SENSOR_POKE_INTERVAL = 60.0

/** `[sensors] default_timeout`, in seconds, for a run that gets none from Airflow: Airflow's own default of 7 days. */
internal const val DEFAULT_SENSOR_TIMEOUT = 604800.0

/** The variable through which the coordinator passes `[sensors] default_timeout` to the runtime. */
internal const val SENSOR_DEFAULT_TIMEOUT_ENV = "AIRFLOW__SENSORS__DEFAULT_TIMEOUT"

/**
 * The longest span Python's `timedelta` holds, less one second, which is the cap that Python puts on a poke interval. It is also the
 * largest timeout the SDK takes.
 */
internal const val MAX_SENSOR_SECONDS = 86399999999999.0

/** What a run of a sensor uses, with every default applied, in seconds as Python keeps them. */
internal class ResolvedSensorSettings(
  val pokeInterval: Double,
  val timeout: Double,
  /** Zero is no cap, as in Python, where `if self.max_wait:` skips a zero. */
  val maxWait: Double,
  val reschedule: Boolean,
  val exponentialBackoff: Boolean,
  val softFail: Boolean,
  val neverFail: Boolean,
  val silentFail: Boolean,
)

/** [MAX_SENSOR_SECONDS] as the refusals of a longer duration print it. */
internal const val MAX_SENSOR_SECONDS_TEXT = "86399999999999"

/** The longest [Duration] a setting takes: [MAX_SENSOR_SECONDS]. Python raises an `OverflowError` for a longer one, as the SDK does. */
internal val MAX_SENSOR_DURATION: Duration = Duration.ofSeconds(MAX_SENSOR_SECONDS.toLong())

/** Whether [duration] is longer than [MAX_SENSOR_DURATION]. */
internal fun tooLongForSensor(duration: Duration): Boolean = duration > MAX_SENSOR_DURATION

/** A [Duration] in seconds. It is at most [MAX_SENSOR_DURATION], which the settings and the Dag's `config` check. */
internal fun Duration.toSensorSeconds(): Double = seconds + nano / 1e9

/**
 * The settings that a sensor has once its layers are put together, in the order Python's defaults, then what the sensor says
 * for itself ([settings], the annotation of a generated one), then what the Dag set with `config` ([config]). Nothing here reads
 * the environment, so the Dag processor can use it. [softFail] and [neverFail] exclude each other, as Python's constructor
 * demands, and the layers may only set both together.
 *
 * @throws SensorFailureException if both flags are on, which fails the same way on every try.
 */
internal fun layeredSensorSettings(
  dagId: String,
  taskId: String,
  settings: SensorSettings,
  config: SensorSettings,
): SensorSettings {
  val merged = settings.overlay(config)
  if (merged.softFail == true && merged.neverFail == true) {
    // A flag that the Dag set with `config` is spelled as its key, and any other as its method.
    val keys = config.softFail == true || config.neverFail == true
    val (soft, never) = if (keys) "soft_fail" to "never_fail" else "softFail" to "neverFail"
    throw SensorFailureException("Sensor '$taskId' of Dag '$dagId' sets $soft and $never, which are mutually exclusive; set only one")
  }
  return merged
}

/**
 * Puts the layers together and applies the defaults. The timeout of a sensor that sets none is the value of
 * `AIRFLOW__SENSORS__DEFAULT_TIMEOUT`, which [env] reads; it is not part of the serialized Dag, so the settings are resolved when
 * the task runs.
 *
 * @throws SensorFailureException for both flags on, or for a bad environment value, because the same settings and the same
 *    environment fail the same way on every try.
 */
internal fun resolveSensorSettings(
  dagId: String,
  taskId: String,
  settings: SensorSettings,
  config: SensorSettings,
  env: (String) -> String?,
): ResolvedSensorSettings {
  val merged = layeredSensorSettings(dagId, taskId, settings, config)
  return ResolvedSensorSettings(
    pokeInterval = merged.pokeInterval?.toSensorSeconds() ?: DEFAULT_SENSOR_POKE_INTERVAL,
    timeout = merged.timeout?.toSensorSeconds() ?: defaultSensorTimeout(env),
    maxWait = merged.maxWait?.toSensorSeconds() ?: 0.0,
    reschedule = merged.mode == SensorMode.RESCHEDULE,
    exponentialBackoff = merged.exponentialBackoff == true,
    softFail = merged.softFail == true,
    neverFail = merged.neverFail == true,
    silentFail = merged.silentFail == true,
  )
}

/** A decimal number as Python's `float()` reads it, less the spellings Java would also take: a suffix such as `d`, hex, `NaN`. */
private val DECIMAL_NUMBER = Regex("[+-]?(\\d+\\.?\\d*|\\.\\d+)([eE][+-]?\\d+)?")

/**
 * Reads `[sensors] default_timeout` from the environment. Python rejects a negative timeout when it builds the sensor, and its
 * `timedelta` cannot hold more than [MAX_SENSOR_SECONDS].
 */
private fun defaultSensorTimeout(env: (String) -> String?): Double {
  val raw = env(SENSOR_DEFAULT_TIMEOUT_ENV)?.trim().orEmpty()
  if (raw.isEmpty()) return DEFAULT_SENSOR_TIMEOUT
  val timeout = if (DECIMAL_NUMBER.matches(raw)) raw.toDouble() else Double.NaN
  if (!(timeout >= 0 && timeout <= MAX_SENSOR_SECONDS)) {
    throw SensorFailureException("$SENSOR_DEFAULT_TIMEOUT_ENV is \"$raw\", which is not a non-negative number of seconds")
  }
  return timeout
}
