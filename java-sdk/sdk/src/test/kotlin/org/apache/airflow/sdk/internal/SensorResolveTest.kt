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
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.time.Duration

internal class SensorResolveTest {
  private val none: (String) -> String? = { null }

  private fun resolve(
    settings: SensorSettings = SensorSettings.defaults(),
    config: SensorSettings = SensorSettings.defaults(),
    env: (String) -> String? = none,
  ) = resolveSensorSettings("d", "wait", settings, config, env)

  @Test
  fun `nothing set is Python's defaults`() {
    val resolved = resolve()

    assertEquals(60.0, resolved.pokeInterval)
    assertEquals(604800.0, resolved.timeout)
    assertEquals(0.0, resolved.maxWait)
    assertFalse(resolved.reschedule)
    assertFalse(resolved.exponentialBackoff)
    assertFalse(resolved.softFail)
    assertFalse(resolved.neverFail)
    assertFalse(resolved.silentFail)
  }

  @Test
  fun `every setting reaches the resolved settings, in seconds`() {
    val resolved =
      resolve(
        SensorSettings
          .defaults()
          .mode(SensorMode.RESCHEDULE)
          .pokeInterval(Duration.ofMillis(7500))
          .timeout(Duration.ofSeconds(90))
          .maxWait(Duration.ofMinutes(2))
          .exponentialBackoff(true)
          .softFail(true)
          .silentFail(true),
      )

    assertEquals(7.5, resolved.pokeInterval)
    assertEquals(90.0, resolved.timeout)
    assertEquals(120.0, resolved.maxWait)
    assertTrue(resolved.reschedule)
    assertTrue(resolved.exponentialBackoff)
    assertTrue(resolved.softFail)
    assertFalse(resolved.neverFail)
    assertTrue(resolved.silentFail)
  }

  @Test
  fun `neverFail alone is carried`() {
    assertTrue(resolve(SensorSettings.defaults().neverFail(true)).neverFail)
  }

  @Test
  fun `the config layer wins over the settings of the sensor, a false included`() {
    val settings =
      SensorSettings
        .defaults()
        .mode(SensorMode.RESCHEDULE)
        .timeout(Duration.ofSeconds(90))
        .softFail(true)
    val config =
      SensorSettings
        .defaults()
        .mode(SensorMode.POKE)
        .softFail(false)
        .pokeInterval(Duration.ofSeconds(3))

    val resolved = resolve(settings, config)

    assertFalse(resolved.reschedule)
    assertFalse(resolved.softFail)
    assertEquals(3.0, resolved.pokeInterval)
    assertEquals(90.0, resolved.timeout, "what the config leaves out stays")
  }

  @Test
  fun `a timeout that is set is used even when the environment is bad`() {
    val resolved = resolve(SensorSettings.defaults().timeout(Duration.ofSeconds(9)), env = { "abc" })

    assertEquals(9.0, resolved.timeout)
  }

  @Test
  fun `a zero timeout is a timeout, not an unset one`() {
    assertEquals(0.0, resolve(SensorSettings.defaults().timeout(Duration.ZERO), env = { "300" }).timeout)
  }

  @Test
  fun `the timeout of a sensor that sets none is the environment default`() {
    val cases =
      mapOf(
        "" to 604800.0,
        "   " to 604800.0,
        "300" to 300.0,
        " 300 " to 300.0,
        "0" to 0.0,
        "1e3" to 1000.0,
        "+5" to 5.0,
        ".5" to 0.5,
        "7." to 7.0,
        "86399999999999" to 86399999999999.0,
      )

    for ((raw, expected) in cases) {
      assertEquals(expected, resolve(env = { raw }).timeout, "\"$raw\"")
    }
  }

  @Test
  fun `the environment is read through the function it is given, by its name`() {
    val asked = mutableListOf<String>()

    resolve(env = {
      asked += it
      "5"
    })

    assertEquals(listOf("AIRFLOW__SENSORS__DEFAULT_TIMEOUT"), asked)
  }

  @Test
  fun `a bad environment default fails without a retry, with the text of the spec`() {
    for (raw in listOf(
      "abc",
      "-1",
      "-0.5",
      "NaN",
      "nan",
      "inf",
      "Infinity",
      "1d",
      "1f",
      "0x10",
      "1_0",
      "86400000000000",
      "1e400",
      "5 minutes",
    )) {
      val error = assertThrows(SensorFailureException::class.java) { resolve(env = { raw }) }

      assertEquals("AIRFLOW__SENSORS__DEFAULT_TIMEOUT is \"$raw\", which is not a non-negative number of seconds", error.message, raw)
    }
  }

  @Test
  fun `a bad environment value is quoted as it is after trimming`() {
    val error = assertThrows(SensorFailureException::class.java) { resolve(env = { "  abc  " }) }

    assertEquals("AIRFLOW__SENSORS__DEFAULT_TIMEOUT is \"abc\", which is not a non-negative number of seconds", error.message)
  }

  @Test
  fun `both flags in one layer are refused with the method spelling`() {
    val error =
      assertThrows(SensorFailureException::class.java) { resolve(SensorSettings.defaults().softFail(true).neverFail(true)) }

    assertEquals("Sensor 'wait' of Dag 'd' sets softFail and neverFail, which are mutually exclusive; set only one", error.message)
  }

  @Test
  fun `one flag in each layer is refused too, and a config flag is spelled as its key`() {
    val fromSettings = SensorSettings.defaults().softFail(true)
    val fromConfig = SensorSettings.defaults().neverFail(true)

    assertEquals(
      "Sensor 'wait' of Dag 'd' sets soft_fail and never_fail, which are mutually exclusive; set only one",
      assertThrows(SensorFailureException::class.java) { resolve(fromSettings, fromConfig) }.message,
    )
    assertEquals(
      "Sensor 'wait' of Dag 'd' sets soft_fail and never_fail, which are mutually exclusive; set only one",
      assertThrows(SensorFailureException::class.java) { resolve(fromConfig, fromSettings) }.message,
    )
  }

  @Test
  fun `a config false takes the flag off, so the other can be set`() {
    val resolved = resolve(SensorSettings.defaults().softFail(true), SensorSettings.defaults().softFail(false).neverFail(true))

    assertFalse(resolved.softFail)
    assertTrue(resolved.neverFail)
  }

  @Test
  fun `the longest duration a setting takes resolves to its seconds, exactly`() {
    val longest = Duration.ofSeconds(86399999999999)

    val resolved =
      resolve(
        SensorSettings
          .defaults()
          .timeout(longest)
          .pokeInterval(longest)
          .maxWait(longest),
      )

    assertEquals(86399999999999.0, resolved.timeout)
    assertEquals(86399999999999.0, resolved.pokeInterval)
    assertEquals(86399999999999.0, resolved.maxWait)
  }

  @Test
  fun `layering the settings reads no environment`() {
    val layered = layeredSensorSettings("d", "wait", SensorSettings.defaults().mode(SensorMode.RESCHEDULE), SensorSettings.defaults())

    assertEquals(SensorMode.RESCHEDULE, layered.mode)
  }
}
