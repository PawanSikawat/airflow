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

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNotSame
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.time.Duration

internal class SensorSettingsTest {
  @Test
  fun `defaults sets nothing`() {
    val defaults = SensorSettings.defaults()

    assertNull(defaults.mode)
    assertNull(defaults.pokeInterval)
    assertNull(defaults.timeout)
    assertNull(defaults.maxWait)
    assertNull(defaults.exponentialBackoff)
    assertNull(defaults.softFail)
    assertNull(defaults.neverFail)
    assertNull(defaults.silentFail)
  }

  @Test
  fun `each method returns a copy that sets one setting, and changes nothing else`() {
    val defaults = SensorSettings.defaults()
    val setters: List<Pair<String, (SensorSettings) -> SensorSettings>> =
      listOf(
        "mode=RESCHEDULE" to { it.mode(SensorMode.RESCHEDULE) },
        "pokeInterval=PT5S" to { it.pokeInterval(Duration.ofSeconds(5)) },
        "timeout=PT1M" to { it.timeout(Duration.ofMinutes(1)) },
        "maxWait=PT10S" to { it.maxWait(Duration.ofSeconds(10)) },
        "exponentialBackoff=true" to { it.exponentialBackoff(true) },
        "softFail=false" to { it.softFail(false) },
        "neverFail=true" to { it.neverFail(true) },
        "silentFail=false" to { it.silentFail(false) },
      )

    for ((expected, set) in setters) {
      val changed = set(defaults)

      assertNotSame(defaults, changed, expected)
      assertEquals(SensorSettings.defaults(), defaults, "$expected: the receiver is never modified")
      assertTrue(changed.toString().contains(expected), "$expected in $changed")
    }
  }

  @Test
  fun `a setting that was set stays when another is set, and a later call replaces it`() {
    val settings =
      SensorSettings
        .defaults()
        .pokeInterval(Duration.ofSeconds(5))
        .softFail(true)
        .pokeInterval(Duration.ofSeconds(7))

    assertEquals(Duration.ofSeconds(7), settings.pokeInterval)
    assertEquals(true, settings.softFail)
    assertNull(settings.timeout)
  }

  @Test
  fun `a setting of false is a setting`() {
    val settings = SensorSettings.defaults().exponentialBackoff(false)

    assertEquals(false, settings.exponentialBackoff)
    assertNull(SensorSettings.defaults().exponentialBackoff)
  }

  @Test
  fun `a negative duration is refused by the setting that got it, with Java's text of the duration`() {
    val calls: Map<String, (SensorSettings) -> SensorSettings> =
      mapOf(
        "pokeInterval" to { it.pokeInterval(Duration.ofSeconds(-5)) },
        "timeout" to { it.timeout(Duration.ofSeconds(-5)) },
        "maxWait" to { it.maxWait(Duration.ofSeconds(-5)) },
      )

    for ((name, call) in calls) {
      val error = assertThrows(IllegalArgumentException::class.java) { call(SensorSettings.defaults()) }

      assertEquals("SensorSettings.$name must not be negative, got: PT-5S", error.message)
    }
  }

  @Test
  fun `a duration that Python's timedelta cannot hold is refused by the setting that got it, and the limit itself is accepted`() {
    val longest = Duration.ofSeconds(86399999999999)
    val calls: Map<String, (SensorSettings, Duration) -> SensorSettings> =
      mapOf(
        "pokeInterval" to { settings, duration -> settings.pokeInterval(duration) },
        "timeout" to { settings, duration -> settings.timeout(duration) },
        "maxWait" to { settings, duration -> settings.maxWait(duration) },
      )

    for ((name, call) in calls) {
      assertEquals(longest, call(SensorSettings.defaults(), longest).let { it.pokeInterval ?: it.timeout ?: it.maxWait }, name)
      for (tooLong in listOf(longest.plusNanos(1), Duration.ofSeconds(86400000000000), Duration.ofSeconds(Long.MAX_VALUE))) {
        val error = assertThrows(IllegalArgumentException::class.java) { call(SensorSettings.defaults(), tooLong) }

        assertEquals("SensorSettings.$name must be at most 86399999999999 seconds, got: $tooLong", error.message, name)
      }
    }
  }

  @Test
  fun `a duration of zero is accepted`() {
    val settings =
      SensorSettings
        .defaults()
        .pokeInterval(Duration.ZERO)
        .timeout(Duration.ZERO)
        .maxWait(Duration.ZERO)

    assertEquals(Duration.ZERO, settings.timeout)
  }

  @Test
  fun `equality is by value, and is not equal to anything that is not a settings object`() {
    val settings = SensorSettings.defaults().pokeInterval(Duration.ofSeconds(5)).softFail(true)

    assertEquals(settings, SensorSettings.defaults().pokeInterval(Duration.ofSeconds(5)).softFail(true))
    assertEquals(
      settings.hashCode(),
      SensorSettings
        .defaults()
        .pokeInterval(Duration.ofSeconds(5))
        .softFail(true)
        .hashCode(),
    )
    assertNotEquals(settings, SensorSettings.defaults().pokeInterval(Duration.ofSeconds(6)).softFail(true))
    assertNotEquals(settings, SensorSettings.defaults().pokeInterval(Duration.ofSeconds(5)))
    assertNotEquals(SensorSettings.defaults(), SensorSettings.defaults().softFail(false), "false is a setting, unset is not")
    assertFalse(settings.equals(settings.toString()), "a string of the same text is not equal")
    assertFalse(settings.equals(null))
    assertTrue(settings.equals(settings))
  }

  @Test
  fun `a settings object that is overlaid does not change either input`() {
    val below = SensorSettings.defaults().mode(SensorMode.POKE).timeout(Duration.ofSeconds(9))
    val on = SensorSettings.defaults().mode(SensorMode.RESCHEDULE).softFail(false)
    val belowText = below.toString()
    val onText = on.toString()

    val merged = below.overlay(on)

    assertEquals(SensorMode.RESCHEDULE, merged.mode)
    assertEquals(Duration.ofSeconds(9), merged.timeout)
    assertEquals(false, merged.softFail)
    assertEquals(belowText, below.toString())
    assertEquals(onText, on.toString())
  }
}
