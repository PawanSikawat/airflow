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

import org.apache.airflow.sdk.AirflowSkipException
import org.apache.airflow.sdk.PokeResult
import org.apache.airflow.sdk.execution.Logger
import org.apache.airflow.sdk.execution.RescheduleException
import org.apache.airflow.sdk.execution.SensorFailureException
import org.apache.airflow.sdk.execution.SensorRun
import java.time.Duration
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneOffset

private val logger = Logger(PokeLoop::class)

/**
 * Python's `BaseSensorOperator.execute` over injected time, so that a test needs no waiting.
 *
 * @property poke One poke of the sensor.
 * @property now The wall clock, which a sensor in reschedule mode measures its age with, since the first reschedule is a date that
 *    Airflow recorded.
 * @property monotonic A clock in nanoseconds that only goes forward, which a sensor in poke mode measures its age with. Its zero is
 *    arbitrary.
 * @property sleep Waits for the duration and tells whether Airflow asked the sensor to stop, which ends the wait early. It returns
 *    at once for a duration that is not positive.
 * @property stopRequested Whether Airflow asked the sensor to stop. A poke that throws once this is true is not a poke failure.
 */
internal class PokeLoop(
  private val dagId: String,
  private val taskId: String,
  private val settings: ResolvedSensorSettings,
  private val run: SensorRun,
  private val poke: () -> PokeResult<*>,
  private val sleep: (Duration) -> Boolean,
  private val stopRequested: () -> Boolean = { false },
  private val now: () -> Instant = Instant::now,
  private val monotonic: () -> Long = System::nanoTime,
) {
  /**
   * Pokes until the sensor is done, and returns the value it is done with, or `null` when it is done with none. The other ways out
   * are exceptions: a [RescheduleException] in reschedule mode when a poke is not done, a [SensorFailureException] when the sensor
   * times out, an [AirflowSkipException], what a poke throws that the flags do not handle, a failure to read the first reschedule
   * date, and an [IllegalStateException] when Airflow asks the sensor to stop. An [Error] from a poke is not caught.
   */
  fun run(): Any? {
    val elapsed: () -> Double
    val seed: String
    if (settings.reschedule) {
      val start = firstRescheduleStart().toInstant()
      seed = pythonDatetime(start)
      elapsed = { seconds(Duration.between(start, now())) }
    } else {
      val started = monotonic()
      seed = pythonDatetime(now())
      elapsed = { (monotonic() - started) / 1e9 }
    }
    val mode = if (settings.reschedule) "reschedule" else "poke"

    var pokeCount = 1
    while (true) {
      val result = pokeOnce()
      if (result != null && result.isDone) {
        logger.info("Success criteria met. Exiting.")
        return result.value()
      }

      // The comparison is strict, as in Python.
      val age = elapsed()
      if (age > settings.timeout) {
        val message =
          "Sensor has timed out; run duration of ${pyFloat(age)} seconds exceeds the specified timeout of ${pyFloat(settings.timeout)}."
        throw if (settings.softFail) AirflowSkipException(message) else SensorFailureException(message)
      }

      val interval = nextPokeInterval(dagId, taskId, seed, settings, elapsed, pokeCount)
      if (settings.exponentialBackoff) logger.info("new $mode interval is ${pyFloat(interval)}")
      if (settings.reschedule) throw RescheduleException(now().atOffset(ZoneOffset.UTC).plus(secondsToDuration(interval)))
      logger.info("Sensor not done, poking again in ${pyFloat(interval)} seconds")
      if (sleep(secondsToDuration(interval))) throw IllegalStateException("Airflow asked the sensor to stop")
      pokeCount++
    }
  }

  private fun seconds(duration: Duration): Double = duration.seconds + duration.nano / 1e9

  /**
   * The date a sensor in reschedule mode counts its timeout from: the first reschedule of this try, which is now on the try's first
   * run. The context carries it, or the supervisor says, and a supervisor that has none leaves the sensor to start counting now,
   * which Python does silently.
   */
  private fun firstRescheduleStart(): OffsetDateTime {
    if (run.rescheduleCount == 0) return now().atOffset(ZoneOffset.UTC)
    run.firstStart?.let { return it }
    val fetch =
      run.fetchFirstStart
        ?: throw IllegalStateException("getting the first reschedule date: the runtime gave the sensor no way to ask for it")
    val start =
      try {
        fetch()
      } catch (e: Exception) {
        throw IllegalStateException("getting the first reschedule date: ${e.message}", e)
      }
    if (start == null) {
      logger.warning("Airflow has no first reschedule date for Dag \"$dagId\" task \"$taskId\"; counting its timeout from now")
      return now().atOffset(ZoneOffset.UTC)
    }
    return start
  }

  /**
   * Runs one poke and classifies what it throws as Python's `BaseSensorOperator.execute` does, in the same order. A stop request
   * wins over the flags: `silentFail` does not swallow it and `neverFail` does not skip on it, so the loop ends. A `null` result
   * is a poke that failed and was swallowed, which counts as not done.
   */
  private fun pokeOnce(): PokeResult<*>? {
    try {
      return poke()
    } catch (e: InterruptedException) {
      Thread.currentThread().interrupt()
      throw e
    } catch (e: Exception) {
      if (stopRequested()) throw e
      return when {
        e is AirflowSkipException -> throw e
        settings.silentFail -> {
          logger.error("Sensor poke failed", mapOf("error" to e, "trace" to e.stackTraceToString()))
          null
        }
        settings.neverFail -> throw AirflowSkipException("Skipping due to neverFail is set to true.")
        else -> throw e
      }
    }
  }
}
