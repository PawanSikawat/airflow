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

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.Instant

/** The outputs are those of Python's `BaseSensorOperator._get_next_poke_interval`, run for the same Dag, task and seed. */
internal class PokeIntervalTest {
  private val dag = "d"
  private val task = "t"
  private val seed = "2026-12-23 10:00:00.123456+00:00"
  private val cap = 86399999999999.0

  private fun settings(
    pokeInterval: Double = 60.0,
    timeout: Double = 604800.0,
    maxWait: Double = 0.0,
    backoff: Boolean = true,
    reschedule: Boolean = false,
  ) = ResolvedSensorSettings(pokeInterval, timeout, maxWait, reschedule, backoff, false, false, false)

  private fun interval(
    s: ResolvedSensorSettings,
    elapsed: Double,
    count: Int,
    seed: String = this.seed,
  ) = nextPokeInterval(dag, task, seed, s, { elapsed }, count)

  @Test
  fun `the jitter is Python's for each count`() {
    val want =
      listOf(
        Triple(1, 30L, 40.0),
        Triple(2, 60L, 80.0),
        Triple(3, 120L, 161.0),
        Triple(4, 240L, 313.0),
        Triple(5, 480L, 913.0),
        Triple(6, 960L, 1405.0),
        Triple(7, 1920L, 2254.0),
      )

    for ((count, min, delay) in want) {
      assertEquals(min, minBackoff(60.0, count), "min_backoff of count $count")
      assertEquals(delay, backoffWithJitter(dag, task, seed, 60.0, count), "delay of count $count")
    }
  }

  /** Python's int() truncates: 7.5 * 2**-1 is 3.75, which is 3 and not 4. */
  @Test
  fun `a poke interval of 7_5 truncates a fraction of a second`() {
    assertEquals(3L, minBackoff(7.5, 1))
    assertEquals(7L, minBackoff(7.5, 2))
    assertEquals(5L, minBackoff(2.5, 3))
    assertEquals(4.0, backoffWithJitter(dag, task, seed, 7.5, 1))
    assertEquals(8.0, backoffWithJitter(dag, task, seed, 7.5, 2))
    assertEquals(6.0, backoffWithJitter(dag, task, seed, 2.5, 3))
  }

  @Test
  fun `the jitter depends on every part of the hashed string`() {
    val base = backoffWithJitter(dag, task, seed, 60.0, 4)

    assertEquals(313.0, base)
    assertNotEquals(base, backoffWithJitter("e", task, seed, 60.0, 4), "dag id")
    assertNotEquals(base, backoffWithJitter(dag, "u", seed, 60.0, 4), "task id")
    assertNotEquals(base, backoffWithJitter(dag, task, "2026-12-23 10:00:00.123457+00:00", 60.0, 4), "seed")
  }

  @Test
  fun `a rescheduling sensor estimates its poke count from its age`() {
    val noCap = settings()
    // An age of 40 is exactly the first delay, which Python's <= counts as passed.
    val want =
      mapOf(
        0.0 to 40.0,
        0.5 to 40.0,
        40.0 to 80.0,
        45.0 to 80.0,
        100.0 to 80.0,
        400.0 to 313.0,
        5000.0 to 2254.0,
        100000.0 to 116154.0,
      )
    for ((elapsed, expected) in want) {
      assertEquals(expected, interval(noCap.copyAs(reschedule = true), elapsed, 1), "elapsed $elapsed")
    }
    val capped = settings(timeout = 3600.0, maxWait = 300.0, reschedule = true)
    for ((elapsed, expected) in mapOf(0.5 to 40.0, 400.0 to 300.0, 3500.0 to 100.0, 3599.9 to 1.0)) {
      assertEquals(expected, interval(capped, elapsed, 1), "capped, elapsed $elapsed")
    }
  }

  @Test
  fun `a zero poke interval backs off by at least a second`() {
    for (elapsed in listOf(0.5, 10.0, 50.0)) {
      assertEquals(1.0, interval(settings(pokeInterval = 0.0, timeout = 100.0, reschedule = true), elapsed, 1), "elapsed $elapsed")
    }
  }

  @Test
  fun `a poking sensor counts its own pokes from a monotonic seed`() {
    val want = listOf(40.0, 65.0, 199.0, 309.0, 915.0)

    want.forEachIndexed { i, expected -> assertEquals(expected, interval(settings(), 0.0, i + 1, seed = "1234.5"), "count ${i + 1}") }
  }

  @Test
  fun `max_wait and the time left cap the interval`() {
    val s = settings(pokeInterval = 2.0, timeout = 300.0, maxWait = 8.0)

    listOf(
      1.0,
      3.0,
      7.0,
      8.0,
      8.0,
    ).forEachIndexed { i, expected -> assertEquals(expected, interval(s, 290.4, i + 1, seed = "1234.5"), "count ${i + 1}") }
    assertEquals(1.0, interval(s, 299.5, 9, seed = "1234.5"), "the second left, not the backoff")
  }

  @Test
  fun `without a backoff the interval is the poke interval whatever else is set`() {
    val s = settings(pokeInterval = 7.5, timeout = 10.0, maxWait = 3.0, backoff = false)

    assertEquals(7.5, interval(s, 9.0, 1, seed = "1"), "poke mode ignores max_wait and timeout")
    assertEquals(7.5, interval(s.copyAs(reschedule = true), 9.0, 1), "so does reschedule mode")
  }

  @Test
  fun `a zero max_wait is no cap`() {
    assertEquals(5.0, interval(settings(maxWait = 5.0), 0.0, 1, seed = "1"))
    assertEquals(40.0, interval(settings(maxWait = 0.0, reschedule = true), 0.0, 1))
  }

  @Test
  fun `a start date in the future keeps the count the poke had`() {
    assertEquals(161.0, interval(settings(reschedule = true), -5.0, 3))
  }

  @Test
  fun `the backoff clamps where Python raises an OverflowError`() {
    assertEquals(86399999999999.0, MAX_SENSOR_SECONDS)
    for (count in listOf(1024, 1025, 1030, 5000, Int.MAX_VALUE)) {
      assertEquals(cap.toLong(), minBackoff(60.0, count), "min_backoff of count $count")
      assertEquals(cap, backoffWithJitter(dag, task, seed, 60.0, count), "count $count")
    }
    assertEquals(cap, backoffWithJitter(dag, task, seed, 1e300, 2), "a huge interval")
    assertEquals(cap, interval(settings(timeout = cap), 0.0, 1030, seed = "1"))
  }

  @Test
  fun `the backoff is exact below the cap`() {
    // 2**40 seconds is about 35 thousand years, still below timedelta.max.
    val raw = backoffWithJitter(dag, task, seed, 1.0, 42)

    assertTrue(raw >= Math.scalb(1.0, 40) && raw < Math.scalb(2.0, 40), "$raw")
    assertEquals(Math.floor(raw), raw, "an integral number of seconds")
  }

  @Test
  fun `an interval past the timeout is negative as in Python`() {
    val s = settings(timeout = 10.0)

    assertEquals(-40.0, interval(s, 50.0, 1, seed = "1"))
    assertEquals(-40.0, interval(s.copyAs(reschedule = true), 50.0, 1))
  }

  @Test
  fun `pythonDatetime is str of an aware UTC datetime`() {
    val cases =
      listOf(
        Instant.parse("2026-12-23T10:00:00.123456Z") to "2026-12-23 10:00:00.123456+00:00",
        Instant.parse("2026-12-23T10:00:00Z") to "2026-12-23 10:00:00+00:00",
        Instant.parse("2026-01-02T03:04:05.000006Z") to "2026-01-02 03:04:05.000006+00:00",
        Instant.parse("2026-12-23T10:00:00.123456999Z") to "2026-12-23 10:00:00.123456+00:00",
        Instant.parse("2026-12-23T10:00:00.000000999Z") to "2026-12-23 10:00:00+00:00",
        java.time.OffsetDateTime
          .parse("2026-12-23T12:00:00+02:00")
          .toInstant() to "2026-12-23 10:00:00+00:00",
      )

    for ((instant, expected) in cases) assertEquals(expected, pythonDatetime(instant), "$instant")
  }

  @Test
  fun `pyFloat is Python's repr`() {
    val cases =
      mapOf(
        300.0 to "300.0",
        300.5 to "300.5",
        301.2 to "301.2",
        0.0 to "0.0",
        -0.0 to "-0.0",
        -40.0 to "-40.0",
        -0.5 to "-0.5",
        0.0001 to "0.0001",
        0.00001 to "1e-05",
        1e-7 to "1e-07",
        2.4170149117708206e-06 to "2.4170149117708206e-06",
        86399999999999.0 to "86399999999999.0",
        9999999999999998.0 to "9999999999999998.0",
        1e16 to "1e+16",
        1.5e16 to "1.5e+16",
        1e100 to "1e+100",
        604800.0 to "604800.0",
        0.1 to "0.1",
        1.0 / 3 to "0.3333333333333333",
        123456789.125 to "123456789.125",
        5e-324 to "5e-324",
        1.7976931348623157e308 to "1.7976931348623157e+308",
        Double.POSITIVE_INFINITY to "inf",
        Double.NEGATIVE_INFINITY to "-inf",
      )

    for ((x, expected) in cases) assertEquals(expected, pyFloat(x), "$x")
    assertEquals("nan", pyFloat(Double.NaN))
  }

  @Test
  fun `secondsToDuration clamps and keeps the sign`() {
    assertEquals(Duration.ofMillis(1500), secondsToDuration(1.5))
    assertEquals(Duration.ofSeconds(-40), secondsToDuration(-40.0))
    assertEquals(Duration.ofSeconds(86399999999999L), secondsToDuration(86399999999999.0))
    assertEquals(Duration.ofSeconds(86399999999999L), secondsToDuration(Double.POSITIVE_INFINITY))
    assertEquals(Duration.ofSeconds(-86399999999999L), secondsToDuration(Double.NEGATIVE_INFINITY))
    assertEquals(Duration.ZERO, secondsToDuration(Double.NaN))
    assertEquals(Duration.ZERO, secondsToDuration(0.0))
    assertEquals(Duration.ofSeconds(1_000_000_000_000L), secondsToDuration(1e12), "beyond what nanoseconds hold, whole seconds")
  }

  private fun ResolvedSensorSettings.copyAs(reschedule: Boolean) =
    ResolvedSensorSettings(pokeInterval, timeout, maxWait, reschedule, exponentialBackoff, softFail, neverFail, silentFail)
}
