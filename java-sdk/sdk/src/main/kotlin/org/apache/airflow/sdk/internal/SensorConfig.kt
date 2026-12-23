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
import java.time.Duration

/** The keys of `config` that only a sensor takes, as Python names the arguments. They are not schema keys: Python writes none of them. */
internal val SENSOR_CONFIG_KEYS =
  setOf("mode", "poke_interval", "timeout", "max_wait", "exponential_backoff", "soft_fail", "never_fail", "silent_fail")

/**
 * [settings] with the sensor key [key] set to [value].
 *
 * @throws IllegalArgumentException if the value is null, is not of the type the key takes, or is a negative duration.
 */
internal fun applySensorConfig(
  settings: SensorSettings,
  key: String,
  value: Any?,
): SensorSettings {
  requireNotNull(value) { "Value for task config key '$key' must not be null" }

  fun mismatch(expected: String): Nothing =
    throw IllegalArgumentException("Value for task config key '$key' must be $expected, got: ${value.javaClass.name}")

  fun duration(): Duration {
    val duration = value as? Duration ?: mismatch("a java.time.Duration")
    require(!duration.isNegative) { "Value for task config key '$key' must not be negative, got: $duration" }
    require(!tooLongForSensor(duration)) {
      "Value for task config key '$key' must be at most $MAX_SENSOR_SECONDS_TEXT seconds, got: $duration"
    }
    return duration
  }

  fun flag(): Boolean = value as? Boolean ?: mismatch("a Boolean")
  return when (key) {
    "mode" -> settings.mode(value as? SensorMode ?: mismatch("a SensorMode"))
    "poke_interval" -> settings.pokeInterval(duration())
    "timeout" -> settings.timeout(duration())
    "max_wait" -> settings.maxWait(duration())
    "exponential_backoff" -> settings.exponentialBackoff(flag())
    "soft_fail" -> settings.softFail(flag())
    "never_fail" -> settings.neverFail(flag())
    "silent_fail" -> settings.silentFail(flag())
    else -> throw IllegalArgumentException("Unknown task config key: '$key'")
  }
}
