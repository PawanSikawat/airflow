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

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.airflow.sdk.internal.TimetableImpl
import org.apache.airflow.sdk.schedule.Schedules
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.io.File
import java.time.Duration
import java.time.OffsetDateTime
import java.time.ZoneOffset

/**
 * Every builder is checked against the snapshot of the parameters Airflow's built-in classes take, which core generates and
 * the SDK vendors, so a parameter that Airflow adds or renames fails here instead of in a Dag.
 */
class TimetableCoverageTest {
  private val snapshot: JsonNode = ObjectMapper().readTree(File("schema/timetable-params.json"))

  /** Parameters of a class that no builder sends, and why. */
  private val notSent = mapOf("airflow.timetables.events.EventsTimetable" to setOf("presorted"))

  /** Every form the timetable builders can write, with every option set at least once. */
  private fun forms(): List<Map<*, *>> {
    val utc = OffsetDateTime.of(2030, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC)
    val timetables =
      listOf(
        Schedules.cron("@daily", "UTC") { it.interval(Duration.ofHours(1)).runImmediately(true) },
        Schedules.cronDataInterval("@daily", "UTC"),
        Schedules.multipleCron(listOf("@daily"), "UTC") { it.interval(Duration.ofHours(1)).runImmediately(Duration.ofHours(1)) },
        Schedules.cronPartition("@daily", "UTC") { it.runOffset(1).runImmediately(true).keyFormat("%Y") },
        Schedules.delta(Duration.ofHours(1), Duration.ofMinutes(1)),
        Schedules.deltaDataInterval(Duration.ofHours(1)),
        Schedules.events(listOf(utc)) { it.restrictToEvents(true).description("d") },
        Schedules.once(),
        Schedules.continuous(),
        Schedules.partitionedAtRuntime(),
      )
    return timetables.mapNotNull { (it as TimetableImpl).wire as Map<*, *>? }
  }

  @Test
  @DisplayName("each form names a class of the snapshot, takes only its parameters and sends the ones it requires")
  fun formsMatchTheSnapshot() {
    forms().forEach { form ->
      val path = form["__type"] as String
      val params = snapshot.path(path).path("params")
      assertTrue(params.isArray, "$path is not in the snapshot")
      val names = params.map { it.path("name").asText() }
      val sent = (form["__kwargs"] as Map<*, *>).keys
      assertTrue(names.containsAll(sent), "$path sends ${sent - names.toSet()}, which it does not take")
      val required = params.filter { it.path("required").asBoolean() }.map { it.path("name").asText() }
      assertTrue(sent.containsAll(required), "$path does not send ${required - sent}")
    }
  }

  @Test
  @DisplayName("every parameter of a class the builders write is sent by some builder")
  fun everyParameterIsSent() {
    val sentBy =
      forms().groupBy { it["__type"] as String }.mapValues { (_, forms) ->
        forms.flatMap { (it["__kwargs"] as Map<*, *>).keys }.toSet()
      }

    sentBy.forEach { (path, sent) ->
      val names =
        snapshot
          .path(path)
          .path("params")
          .map { it.path("name").asText() }
          .toSet() - notSent[path].orEmpty()
      assertEquals(names, sent, path)
    }
  }
}
