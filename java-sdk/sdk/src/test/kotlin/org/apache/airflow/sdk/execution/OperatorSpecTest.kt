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

package org.apache.airflow.sdk.execution

import org.apache.airflow.sdk.Airflow
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.OperatorFixtures
import org.apache.airflow.sdk.internal.OperatorNames
import org.apache.airflow.sdk.internal.OperatorSpec
import org.apache.airflow.sdk.internal.decodeParam
import org.apache.airflow.sdk.provider.Operator
import org.apache.airflow.sdk.provider.ProviderOperator
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.Instant
import java.time.OffsetDateTime

/** Two fields that take one Python name, which the processor refuses but a hand-built class can still have. */
@ProviderOperator(module = "ops.bad", name = "Duplicate")
class DuplicateNames : Operator<String> {
  @JvmField @Airflow.Param
  var first: String? = null

  @JvmField
  @Airflow.Param(name = "first")
  var second: String? = null

  override fun execute(
    context: Context,
    client: Client,
  ): String = "x"
}

@ProviderOperator(module = "ops.bad", name = "BadName")
class BadPythonName : Operator<String> {
  @JvmField
  @Airflow.Param(name = "bad name")
  var first: String? = null

  override fun execute(
    context: Context,
    client: Client,
  ): String = "x"
}

@ProviderOperator(module = "ops.bad", name = "Private")
class PrivateField : Operator<String> {
  @Airflow.Param
  private var hidden: String? = null

  override fun execute(
    context: Context,
    client: Client,
  ): String = hidden ?: "x"
}

class NotAnOperator

internal class OperatorSpecTest {
  private val durationParam = OperatorSpec.of(OperatorFixtures.EchoOperator::class.java).paramByPythonName("wait")!!
  private val instantParam = OperatorSpec.of(OperatorFixtures.EchoOperator::class.java).paramByPythonName("since_time")!!
  private val offsetParam = OperatorSpec.of(OperatorFixtures.EchoOperator::class.java).paramByPythonName("until")!!

  @Test
  @DisplayName("Should read a number of seconds into a Duration to the nearest nanosecond, and refuse NaN and what is too large")
  fun shouldDecodeDurations() {
    assertEquals(Duration.ofMillis(1500), decodeParam(durationParam, 1.5))
    assertEquals(Duration.ofSeconds(7), decodeParam(durationParam, 7L))
    assertEquals(Duration.ofSeconds(-2, -500_000_000), decodeParam(durationParam, -2.5))
    // Halves go to the even nanosecond: 0.5 to 0, 1.5 to 2, 2.5 to 2 and 3.5 to 4.
    assertEquals(
      listOf(0L, 2L, 2L, 4L),
      listOf(5e-10, 1.5e-9, 2.5e-9, 3.5e-9).map { (decodeParam(durationParam, it) as Duration).toNanos() },
    )
    for (bad in listOf(Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY)) {
      assertTrue(
        assertThrows(IllegalArgumentException::class.java) {
          decodeParam(durationParam, bad)
        }.message!!.endsWith("is not a finite number of seconds"),
      )
    }
    for (bad in listOf(
      1e19,
      -1e19,
      java.math.BigInteger.TEN
        .pow(30),
    )) {
      assertTrue(
        assertThrows(IllegalArgumentException::class.java) {
          decodeParam(durationParam, bad)
        }.message!!.endsWith("seconds is outside the range of a Duration"),
        "$bad",
      )
    }
  }

  @Test
  @DisplayName("Should read an RFC 3339 string into an Instant and an OffsetDateTime, a string with no offset as UTC, and refuse another")
  fun shouldDecodeDateTimes() {
    assertEquals(Instant.parse("2026-12-01T08:00:00Z"), decodeParam(instantParam, "2026-12-01T08:00:00Z"))
    assertEquals(Instant.parse("2026-12-01T06:00:00Z"), decodeParam(instantParam, "2026-12-01T08:00:00+02:00"))
    assertEquals(Instant.parse("2026-12-01T08:00:00Z"), decodeParam(instantParam, "2026-12-01T08:00:00"))
    assertEquals(OffsetDateTime.parse("2026-12-01T08:00:00+02:00"), decodeParam(offsetParam, "2026-12-01T08:00:00+02:00"))
    assertEquals(OffsetDateTime.parse("2026-12-01T08:00:00Z"), decodeParam(offsetParam, "2026-12-01T08:00:00"))
    assertEquals(
      "'yesterday' is not an RFC 3339 date-time",
      assertThrows(IllegalArgumentException::class.java) {
        decodeParam(instantParam, "yesterday")
      }.message,
    )
  }

  @Test
  @DisplayName("Should refuse, at run time too, a class whose fields share a Python name or have a name that is no identifier")
  fun shouldRefuseBadClasses() {
    assertEquals(
      "@Param fields 'first' and 'second' of ${DuplicateNames::class.java.name} both take the Python name 'first'",
      assertThrows(IllegalArgumentException::class.java) { OperatorSpec.of(DuplicateNames::class.java) }.message,
    )
    assertEquals(
      "@Param field 'first' of ${BadPythonName::class.java.name} has the Python name 'bad name', which is not a Python identifier",
      assertThrows(IllegalArgumentException::class.java) { OperatorSpec.of(BadPythonName::class.java) }.message,
    )
    assertEquals(
      "@Param field 'hidden' of ${PrivateField::class.java.name} must be public, non-static and non-final",
      assertThrows(IllegalArgumentException::class.java) { OperatorSpec.of(PrivateField::class.java) }.message,
    )
    assertEquals(
      "${NotAnOperator::class.java.name} must implement org.apache.airflow.sdk.provider.Operator",
      assertThrows(IllegalArgumentException::class.java) { OperatorSpec.of(NotAnOperator::class.java) }.message,
    )
  }

  @Test
  @DisplayName("Should list the parameters of a superclass before those of the class, and name a field in snake_case")
  fun shouldListSuperclassFieldsFirst() {
    val spec = OperatorSpec.of(OperatorFixtures.DerivedOperator::class.java)

    assertEquals(listOf("base_argument", "own_argument"), spec.params.map { it.pythonName })
    assertEquals(
      listOf("job_name", "http_server", "a1_b", "x"),
      listOf("jobName", "HTTPServer", "a1B", "x").map {
        OperatorNames.snakeCase(it)
      },
    )
  }
}
