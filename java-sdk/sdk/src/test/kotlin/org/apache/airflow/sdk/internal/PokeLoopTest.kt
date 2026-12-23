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
import org.apache.airflow.sdk.execution.Level
import org.apache.airflow.sdk.execution.LogSender
import org.apache.airflow.sdk.execution.RescheduleException
import org.apache.airflow.sdk.execution.SensorFailureException
import org.apache.airflow.sdk.execution.SensorRun
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import java.time.Duration
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.concurrent.TimeUnit

/**
 * The loop runs over a fake clock and a fake sleep, so a test needs no waiting. A loop that never ends fails after [GUARD] pokes
 * or sleeps instead of hanging, and every test has a deadline too.
 */
@Timeout(value = 20, unit = TimeUnit.SECONDS)
internal class PokeLoopTest {
  private val start = Instant.parse("2026-12-24T10:00:00.250Z")

  private companion object {
    const val GUARD = 2000
  }

  /** The clocks and the sleep of one loop: sleeping advances both clocks, so the loop sees time pass. */
  private inner class Fake(
    var wall: Instant = start,
  ) {
    var mono = 5_000_000_000L
    val sleeps = mutableListOf<Duration>()
    var stopAfterSleeps = Int.MAX_VALUE
    var stopped = false

    fun sleep(d: Duration): Boolean {
      sleeps += d
      check(sleeps.size < GUARD) { "the loop slept $GUARD times without ending" }
      if (sleeps.size >= stopAfterSleeps) {
        stopped = true
        return true
      }
      if (!d.isNegative) {
        wall = wall.plus(d)
        mono += d.toNanos()
      }
      return false
    }
  }

  private fun settings(
    pokeInterval: Double = 60.0,
    timeout: Double = 604800.0,
    maxWait: Double = 0.0,
    reschedule: Boolean = false,
    backoff: Boolean = false,
    soft: Boolean = false,
    never: Boolean = false,
    silent: Boolean = false,
  ) = ResolvedSensorSettings(pokeInterval, timeout, maxWait, reschedule, backoff, soft, never, silent)

  /** What a scripted poke does; the last step repeats. */
  private sealed class Step {
    object Done : Step()

    object NotDone : Step()

    class DoneWith(
      val value: Any?,
    ) : Step()

    class Throw(
      val error: Throwable,
    ) : Step()
  }

  private class Script(
    private val steps: List<Step>,
    private val onPoke: () -> Unit = {},
  ) {
    var calls = 0

    fun poke(): PokeResult<Any?> {
      check(calls < GUARD) { "the loop poked $GUARD times without ending" }
      onPoke()
      val step = steps[minOf(calls++, steps.size - 1)]
      return when (step) {
        Step.Done -> PokeResult.done(null)
        Step.NotDone -> PokeResult.notDone()
        is Step.DoneWith -> PokeResult.done(step.value)
        is Step.Throw -> throw step.error
      }
    }
  }

  private fun loop(
    fake: Fake,
    script: Script,
    settings: ResolvedSensorSettings = settings(),
    run: SensorRun = SensorRun(),
    stopRequested: () -> Boolean = { fake.stopped },
  ) = PokeLoop(
    "d",
    "wait",
    settings,
    run,
    script::poke,
    fake::sleep,
    stopRequested,
    now = { fake.wall },
    monotonic = { fake.mono },
  )

  @BeforeEach
  @AfterEach
  fun clearLog() {
    LogSender.messages.clear()
    Thread.interrupted()
  }

  private fun logged(level: Level? = null) = LogSender.messages.filter { level == null || it.level == level }.map { it.event }

  @Test
  fun `a sensor that is done at the first poke returns its value without waiting`() {
    val fake = Fake()
    val script = Script(listOf(Step.DoneWith("rows")))

    assertEquals("rows", loop(fake, script).run())

    assertEquals(1, script.calls)
    assertEquals(emptyList<Duration>(), fake.sleeps)
    assertEquals(listOf("Success criteria met. Exiting."), logged())
  }

  @Test
  fun `done with no value returns null, and a falsy value is returned`() {
    assertNull(loop(Fake(), Script(listOf(Step.Done))).run())
    for (value in listOf<Any>(0, false, "", emptyList<String>())) {
      assertEquals(value, loop(Fake(), Script(listOf(Step.DoneWith(value)))).run(), "$value")
    }
  }

  @Test
  fun `a poking sensor waits its poke interval between pokes and logs each wait`() {
    val fake = Fake()
    val script = Script(listOf(Step.NotDone, Step.NotDone, Step.DoneWith(7)))

    assertEquals(7, loop(fake, script, settings(pokeInterval = 7.5)).run())

    assertEquals(3, script.calls)
    assertEquals(listOf(Duration.ofMillis(7500), Duration.ofMillis(7500)), fake.sleeps)
    assertEquals(
      listOf(
        "Sensor not done, poking again in 7.5 seconds",
        "Sensor not done, poking again in 7.5 seconds",
        "Success criteria met. Exiting.",
      ),
      logged(),
    )
  }

  @Test
  fun `neverFail does not skip a timeout, which fails the task, in either mode`() {
    for (reschedule in listOf(false, true)) {
      val fake = Fake()
      val script = Script(listOf(Step.NotDone))

      // In reschedule mode the age is counted from the first reschedule, which is long past here.
      val run =
        if (reschedule) {
          SensorRun(rescheduleCount = 1, firstStart = OffsetDateTime.ofInstant(start.minusSeconds(500), ZoneOffset.UTC))
        } else {
          SensorRun()
        }
      val sensor = settings(pokeInterval = 50.0, timeout = 100.0, reschedule = reschedule, never = true)

      val error = assertThrows(SensorFailureException::class.java) { loop(fake, script, sensor, run).run() }

      assertTrue(error.message!!.startsWith("Sensor has timed out; run duration of "), "reschedule=$reschedule: ${error.message}")
    }
  }

  @Test
  fun `a poking sensor times out when its age passes the timeout, and the comparison is strict`() {
    val fake = Fake()
    val script = Script(listOf(Step.NotDone))

    val error =
      assertThrows(SensorFailureException::class.java) { loop(fake, script, settings(pokeInterval = 50.0, timeout = 100.0)).run() }

    // The pokes at 0, 50 and 100 seconds do not time out: an age equal to the timeout is not past it.
    assertEquals(4, script.calls)
    assertEquals("Sensor has timed out; run duration of 150.0 seconds exceeds the specified timeout of 100.0.", error.message)
  }

  @Test
  fun `a timeout of zero times out at the first poke that is not done, after the poke ran`() {
    val fake = Fake()
    // The poke takes a microsecond, as every poke takes some time.
    val script = Script(listOf(Step.NotDone)) { fake.mono += 1000 }

    val error = assertThrows(SensorFailureException::class.java) { loop(fake, script, settings(timeout = 0.0)).run() }

    assertEquals(1, script.calls)
    assertTrue(error.message!!.startsWith("Sensor has timed out; run duration of "), error.message)
    assertEquals(emptyList<Duration>(), fake.sleeps)
  }

  @Test
  fun `softFail skips on the timeout with the timeout sentence`() {
    val error =
      assertThrows(AirflowSkipException::class.java) {
        loop(Fake(), Script(listOf(Step.NotDone)), settings(pokeInterval = 60.0, timeout = 100.0, soft = true)).run()
      }

    assertEquals("Sensor has timed out; run duration of 120.0 seconds exceeds the specified timeout of 100.0.", error.message)
  }

  @Test
  fun `the timeout message prints floats as Python does`() {
    val error =
      assertThrows(SensorFailureException::class.java) {
        loop(Fake(), Script(listOf(Step.NotDone)), settings(pokeInterval = 301.2, timeout = 300.0)).run()
      }

    assertEquals("Sensor has timed out; run duration of 301.2 seconds exceeds the specified timeout of 300.0.", error.message)
  }

  @Test
  fun `an exponential backoff grows the wait with Python's jitter and logs each interval`() {
    val fake = Fake()
    val script = Script(listOf(Step.NotDone, Step.NotDone, Step.NotDone, Step.Done))

    loop(fake, script, settings(backoff = true)).run()

    // The seed is str() of the start time, so this is the sequence Python gives for it.
    assertEquals(3, fake.sleeps.size)
    assertEquals(listOf(30L, 60L, 120L), listOf(1, 2, 3).map { minBackoff(60.0, it) })
    assertEquals(
      fake.sleeps.map { pyFloat(it.toMillis() / 1000.0) },
      logged().filter { it.startsWith("new poke interval is ") }.map { it.removePrefix("new poke interval is ") },
    )
    val seed = "2026-12-24 10:00:00.250000+00:00"
    assertEquals((1..3).map { secondsToDuration(backoffWithJitter("d", "wait", seed, 60.0, it)) }, fake.sleeps)
  }

  @Test
  fun `a rescheduling sensor that is not done reschedules at now plus the interval, in UTC, and does not sleep`() {
    val fake = Fake()
    val script = Script(listOf(Step.NotDone))

    val error = assertThrows(RescheduleException::class.java) { loop(fake, script, settings(pokeInterval = 7.5, reschedule = true)).run() }

    assertEquals(1, script.calls)
    assertEquals(start.plusMillis(7500), error.at.toInstant())
    assertEquals(ZoneOffset.UTC, error.at.offset)
    assertEquals(emptyList<Duration>(), fake.sleeps)
    assertEquals(emptyList<String>(), logged(Level.ERROR))
  }

  @Test
  fun `a rescheduling sensor with a backoff logs the reschedule interval`() {
    val error =
      assertThrows(RescheduleException::class.java) {
        loop(Fake(), Script(listOf(Step.NotDone)), settings(reschedule = true, backoff = true)).run()
      }

    val seed = "2026-12-24 10:00:00.250000+00:00"
    val expected = backoffWithJitter("d", "wait", seed, 60.0, 1)
    assertEquals(listOf("new reschedule interval is ${pyFloat(expected)}"), logged())
    assertEquals(start.plusSeconds(expected.toLong()), error.at.toInstant())
  }

  @Test
  fun `a rescheduling sensor that is done returns its value`() {
    assertEquals("v", loop(Fake(), Script(listOf(Step.DoneWith("v"))), settings(reschedule = true)).run())
  }

  @Test
  fun `a rescheduling sensor counts its timeout from the first reschedule of the try`() {
    val fake = Fake()
    val first = OffsetDateTime.ofInstant(start.minusSeconds(500), ZoneOffset.UTC)
    val run = SensorRun(rescheduleCount = 2, firstStart = first)

    val error =
      assertThrows(SensorFailureException::class.java) {
        loop(fake, Script(listOf(Step.NotDone)), settings(timeout = 400.0, reschedule = true), run).run()
      }

    assertEquals("Sensor has timed out; run duration of 500.0 seconds exceeds the specified timeout of 400.0.", error.message)
  }

  @Test
  fun `the first run of a rescheduling sensor counts from now, so it cannot time out`() {
    val run = SensorRun(rescheduleCount = 0, firstStart = OffsetDateTime.ofInstant(start.minusSeconds(9999), ZoneOffset.UTC))

    assertThrows(RescheduleException::class.java) {
      loop(Fake(), Script(listOf(Step.NotDone)), settings(timeout = 1.0, reschedule = true), run).run()
    }
  }

  @Test
  fun `a context with a count and no date asks the supervisor for it`() {
    var asked = 0
    val run =
      SensorRun(rescheduleCount = 1, fetchFirstStart = {
        asked++
        OffsetDateTime.ofInstant(start.minusSeconds(500), ZoneOffset.UTC)
      })

    val error =
      assertThrows(SensorFailureException::class.java) {
        loop(Fake(), Script(listOf(Step.NotDone)), settings(timeout = 400.0, reschedule = true), run).run()
      }

    assertEquals(1, asked)
    assertTrue(error.message!!.contains("run duration of 500.0"), error.message)
  }

  @Test
  fun `a supervisor with no date leaves the sensor to count from now, with a warning`() {
    val run = SensorRun(rescheduleCount = 4, fetchFirstStart = { null })

    assertThrows(RescheduleException::class.java) {
      loop(Fake(), Script(listOf(Step.NotDone)), settings(timeout = 1.0, reschedule = true), run).run()
    }

    assertEquals(
      listOf("Airflow has no first reschedule date for Dag \"d\" task \"wait\"; counting its timeout from now"),
      logged(Level.WARNING),
    )
  }

  @Test
  fun `a failed ask for the first date fails the run with the cause`() {
    val cause = IllegalStateException("supervisor gone")
    val run = SensorRun(rescheduleCount = 1, fetchFirstStart = { throw cause })
    val script = Script(listOf(Step.Done))

    val error = assertThrows(IllegalStateException::class.java) { loop(Fake(), script, settings(reschedule = true), run).run() }

    assertEquals("getting the first reschedule date: supervisor gone", error.message)
    assertSame(cause, error.cause)
    assertEquals(0, script.calls, "nothing is poked before the clock is known")
  }

  @Test
  fun `a run with a count and no way to ask for the date fails`() {
    val error =
      assertThrows(IllegalStateException::class.java) {
        loop(Fake(), Script(listOf(Step.Done)), settings(reschedule = true), SensorRun(rescheduleCount = 1)).run()
      }

    assertEquals("getting the first reschedule date: the runtime gave the sensor no way to ask for it", error.message)
  }

  @Test
  fun `a poking sensor never asks for the first date`() {
    val run = SensorRun(rescheduleCount = 3, fetchFirstStart = { error("not asked") })

    assertNull(loop(Fake(), Script(listOf(Step.Done)), settings(), run).run())
  }

  /** What a poke that throws [error] ends the loop with, for a loop with these flags: the exception, or "swallowed" when it goes on. */
  private fun outcomeOf(
    error: Throwable,
    soft: Boolean = false,
    never: Boolean = false,
    silent: Boolean = false,
    stop: Boolean = false,
  ): String {
    val fake = Fake()
    val script = Script(listOf(Step.Throw(error), Step.DoneWith("later")))
    val loop = loop(fake, script, settings(soft = soft, never = never, silent = silent), stopRequested = { stop })
    return try {
      "returned ${loop.run()}"
    } catch (e: Throwable) {
      if (e is AirflowSkipException) "skip: ${e.message}" else "${e.javaClass.simpleName}: ${e.message}"
    }
  }

  @Test
  fun `an ordinary failure of a poke follows the flags`() {
    val boom = IllegalStateException("boom")

    assertEquals("IllegalStateException: boom", outcomeOf(boom))
    assertEquals("IllegalStateException: boom", outcomeOf(boom, soft = true), "softFail is for the timeout, not for a failing poke")
    assertEquals("returned later", outcomeOf(boom, silent = true))
    assertEquals("skip: Skipping due to neverFail is set to true.", outcomeOf(boom, never = true))
    assertEquals("returned later", outcomeOf(boom, silent = true, never = true), "silentFail comes first, as in Python")
    assertEquals("returned later", outcomeOf(boom, silent = true, soft = true))
  }

  @Test
  fun `a skip from a poke is rethrown whatever the flags are`() {
    val skip = AirflowSkipException("not today")

    for (flags in listOf(
      Triple(false, false, false),
      Triple(true, false, false),
      Triple(false, true, false),
      Triple(false, false, true),
      Triple(false, true, true),
    )) {
      assertEquals("skip: not today", outcomeOf(skip, soft = flags.first, never = flags.second, silent = flags.third), "$flags")
    }
  }

  @Test
  fun `a poke that throws after a stop request ends the loop with its own exception, whatever the flags are`() {
    val boom = IllegalStateException("closed by the stop")

    assertEquals("IllegalStateException: closed by the stop", outcomeOf(boom, silent = true, stop = true))
    assertEquals("IllegalStateException: closed by the stop", outcomeOf(boom, never = true, stop = true))
    assertEquals("IllegalStateException: closed by the stop", outcomeOf(boom, stop = true))
  }

  @Test
  fun `an InterruptedException sets the flag again and is rethrown, whatever the flags are`() {
    for (silent in listOf(false, true)) {
      val outcome = outcomeOf(InterruptedException("woken"), silent = silent, never = !silent)

      assertEquals("InterruptedException: woken", outcome)
      assertTrue(Thread.interrupted(), "the interrupt flag is set again")
    }
  }

  @Test
  fun `an Error is never swallowed, whatever the flags are`() {
    val error = LinkageError("broken class")
    var pokes = 0

    for ((silent, never) in listOf(false to false, true to false, false to true, true to true)) {
      val script = Script(listOf(Step.Throw(error), Step.Done))
      val caught = assertThrows(LinkageError::class.java) { loop(Fake(), script, settings(silent = silent, never = never)).run() }

      assertSame(error, caught)
      pokes += script.calls
    }
    assertEquals(4, pokes, "each loop poked once")
  }

  @Test
  fun `silentFail logs the failure at error level and pokes again after the interval`() {
    val fake = Fake()
    val script = Script(listOf(Step.Throw(IllegalStateException("flaky")), Step.Done))

    loop(fake, script, settings(pokeInterval = 5.0, silent = true)).run()

    assertEquals(2, script.calls)
    assertEquals(listOf(Duration.ofSeconds(5)), fake.sleeps)
    assertEquals(listOf("Sensor poke failed"), logged(Level.ERROR))
    assertTrue(
      LogSender.messages
        .single { it.level == Level.ERROR }
        .arguments["trace"]
        .toString()
        .contains("flaky"),
    )
  }

  @Test
  fun `silentFail does not stop the timeout`() {
    val error =
      assertThrows(SensorFailureException::class.java) {
        loop(
          Fake(),
          Script(listOf(Step.Throw(IllegalStateException("flaky")))),
          settings(pokeInterval = 60.0, timeout = 100.0, silent = true),
        ).run()
      }

    assertTrue(error.message!!.startsWith("Sensor has timed out"), error.message)
  }

  @Test
  fun `a stop request during the wait ends the loop`() {
    val fake = Fake()
    fake.stopAfterSleeps = 2
    val script = Script(listOf(Step.NotDone))

    val error = assertThrows(IllegalStateException::class.java) { loop(fake, script).run() }

    assertEquals("Airflow asked the sensor to stop", error.message)
    assertEquals(2, script.calls, "no poke follows the stop")
  }

  @Test
  fun `a poke result that is not done and one swallowed failure are the same to the loop`() {
    val a = Fake()
    val b = Fake()

    loop(a, Script(listOf(Step.NotDone, Step.Done)), settings(pokeInterval = 3.0)).run()
    loop(b, Script(listOf(Step.Throw(RuntimeException("x")), Step.Done)), settings(pokeInterval = 3.0, silent = true)).run()

    assertEquals(a.sleeps, b.sleeps)
    assertInstanceOf(Duration::class.java, a.sleeps.single())
  }
}
