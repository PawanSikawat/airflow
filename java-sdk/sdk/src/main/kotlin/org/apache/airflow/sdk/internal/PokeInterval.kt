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

import java.math.BigDecimal
import java.math.BigInteger
import java.math.MathContext
import java.math.RoundingMode
import java.security.MessageDigest
import java.time.Duration
import java.time.Instant
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter

/**
 * The shortest delay of the poke with number [pokeCount]: [pokeInterval] times `2**(pokeCount-2)`, truncated, and at least a
 * second. Python's `int()` truncates toward zero, and its `2**-1` is 0.5 for the first poke.
 */
internal fun minBackoff(
  pokeInterval: Double,
  pokeCount: Int,
): Long {
  val raw = pokeInterval * Math.scalb(1.0, pokeCount - 2)
  if (raw.isInfinite() || raw >= MAX_SENSOR_SECONDS) return MAX_SENSOR_SECONDS.toLong()
  return maxOf(raw.toLong(), 1L)
}

/**
 * The delay before the poke with number [pokeCount] of a sensor with an exponential backoff, as
 * `BaseSensorOperator._get_next_poke_interval` computes it: `min_backoff` plus a jitter that is a pure function of the Dag, the
 * task, the date the sensor started and the poke number. [seed] is that date as Python prints it. Python raises an
 * `OverflowError` for a count above about 1025, where this returns the cap.
 */
internal fun backoffWithJitter(
  dagId: String,
  taskId: String,
  seed: String,
  pokeInterval: Double,
  pokeCount: Int,
): Double {
  val backoff = minBackoff(pokeInterval, pokeCount)
  // Python hashes with SHA-1 to spread the pokes of many sensors, not to secure anything.
  val digest = MessageDigest.getInstance("SHA-1").digest("$dagId#$taskId#$seed#$pokeCount".toByteArray(Charsets.UTF_8))
  val jitter = BigInteger(1, digest).mod(BigInteger.valueOf(backoff)).toLong()
  return minOf((backoff + jitter).toDouble(), MAX_SENSOR_SECONDS)
}

/**
 * How long a sensor waits after a poke that was not done, in seconds, as Python computes it. Without a backoff it is the poke
 * interval, and `max_wait` and `timeout` do not apply. With one, a sensor in reschedule mode does not know how many pokes ran, so
 * it takes the count whose cumulative delays pass its age. The result is capped by the time left to the timeout and by a
 * `max_wait` that is not zero. It is not clamped at zero: past the timeout it is negative, as in Python, and a negative wait
 * returns at once.
 */
internal fun nextPokeInterval(
  dagId: String,
  taskId: String,
  seed: String,
  settings: ResolvedSensorSettings,
  elapsed: () -> Double,
  pokeCount: Int,
): Double {
  if (!settings.exponentialBackoff) return settings.pokeInterval
  var count = pokeCount
  if (settings.reschedule) {
    val age = elapsed()
    var cumulative = 0.0
    var estimated = 0
    while (cumulative <= age) {
      estimated++
      cumulative += backoffWithJitter(dagId, taskId, seed, settings.pokeInterval, estimated)
    }
    // With a start date in the future the loop never runs, and Python keeps the count it had.
    if (estimated > 0) count = estimated
  }
  var interval =
    minOf(
      settings.timeout - truncate(elapsed()),
      backoffWithJitter(dagId, taskId, seed, settings.pokeInterval, count),
    )
  if (settings.maxWait != 0.0) interval = minOf(settings.maxWait, interval)
  return interval
}

private fun truncate(x: Double): Double = if (x < 0) Math.ceil(x) else Math.floor(x)

private val PYTHON_DATETIME = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")

/**
 * [instant] as Python's `str()` of an aware datetime in UTC: the date and time with a space between them, the microseconds only
 * when they are not zero, and `+00:00`.
 */
internal fun pythonDatetime(instant: Instant): String {
  val utc = instant.atOffset(ZoneOffset.UTC)
  val micros = utc.nano / 1000
  val text = PYTHON_DATETIME.format(utc)
  return (if (micros != 0) "$text.${micros.toString().padStart(6, '0')}" else text) + "+00:00"
}

/**
 * [x] as Python's `repr` of a float: the shortest text that reads back as [x], with `.0` after a whole number and an exponent for a
 * magnitude below 1e-4 or from 1e16.
 */
internal fun pyFloat(x: Double): String {
  if (x.isNaN()) return "nan"
  if (x.isInfinite()) return if (x > 0) "inf" else "-inf"
  if (x == 0.0) return if (1.0 / x < 0) "-0.0" else "0.0"
  // The fewest significant digits that read back as x. Java's own toString is not the shortest before JDK 19.
  val exact = BigDecimal(x)
  var digits = exact.round(MathContext(1, RoundingMode.HALF_EVEN))
  for (precision in 1..17) {
    digits = exact.round(MathContext(precision, RoundingMode.HALF_EVEN))
    if (digits.toDouble() == x) break
  }
  val sign = if (x < 0) "-" else ""
  val unscaled =
    digits
      .unscaledValue()
      .abs()
      .toString()
      .trimEnd('0')
      .ifEmpty { "0" }
  // digits = unscaled-without-trailing-zeros * 10**(exponent - len + 1), so the leading digit is at 10**exponent.
  val exponent = digits.precision() - digits.scale() - 1
  if (exponent < -4 || exponent >= 16) {
    val mantissa = if (unscaled.length == 1) unscaled else unscaled[0] + "." + unscaled.substring(1)
    val signOfExponent = if (exponent < 0) "-" else "+"
    return "$sign${mantissa}e$signOfExponent${Math.abs(exponent).toString().padStart(2, '0')}"
  }
  val fixed =
    when {
      exponent < 0 -> "0." + "0".repeat(-exponent - 1) + unscaled
      unscaled.length <= exponent + 1 -> unscaled + "0".repeat(exponent + 1 - unscaled.length) + ".0"
      else -> unscaled.substring(0, exponent + 1) + "." + unscaled.substring(exponent + 1)
    }
  return sign + fixed
}

/** Seconds as a [Duration], clamped to what one holds. A negative number of seconds stays negative, and a wait of it returns at once. */
internal fun secondsToDuration(seconds: Double): Duration =
  when {
    seconds.isNaN() -> Duration.ZERO
    seconds >= MAX_SENSOR_SECONDS -> Duration.ofSeconds(MAX_SENSOR_SECONDS.toLong())
    seconds <= -MAX_SENSOR_SECONDS -> Duration.ofSeconds(-MAX_SENSOR_SECONDS.toLong())
    // A long holds 9.2e9 seconds as nanoseconds; a span beyond that is whole seconds.
    Math.abs(seconds) < 9.0e9 -> Duration.ofNanos(Math.round(seconds * 1e9))
    else -> Duration.ofSeconds(seconds.toLong())
  }
