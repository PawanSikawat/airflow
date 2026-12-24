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
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.io.File

/** The manifest says what the SDK can do, so it is checked against what the SDK has. */
class AssetCapabilitiesTest {
  private val manifest: JsonNode = YAMLMapper().readTree(File("../capabilities.yaml"))
  private val capabilities = manifest.path("capabilities")

  private fun supported(key: String): Boolean = capabilities.path(key).path("supported").asBoolean()

  @Test
  @DisplayName("the capabilities that authoring and parsing make true are declared, with the release that has them")
  fun declared() {
    listOf("timetable", "asset-definition", "asset-scheduling").forEach { key ->
      assertTrue(supported(key), key)
      assertEquals("3.5.0", capabilities.path(key).path("since").asText(), key)
      assertEquals("1.1.0", capabilities.path(key).path("sdk_version").asText(), key)
    }
  }

  @Test
  @DisplayName("the runtime reports outlets and events and has the state store, so those capabilities are declared")
  fun declaredByTheRuntime() {
    listOf("asset-event-emit", "asset-event-read", "asset-state-store").forEach { key ->
      assertTrue(supported(key), key)
      assertEquals("3.5.0", capabilities.path(key).path("since").asText(), key)
      assertEquals("1.1.0", capabilities.path(key).path("sdk_version").asText(), key)
    }
    val inletsAndOutlets = capabilities.path("asset-inlets-outlets").path("dag-definition")
    assertTrue(inletsAndOutlets.path("supported").asBoolean())
    assertEquals("3.5.0", inletsAndOutlets.path("since").asText())
    assertEquals("1.1.0", inletsAndOutlets.path("sdk_version").asText())
  }

  @Test
  @DisplayName("the capability that a task handler has not been run with is not declared")
  fun notDeclared() {
    assertEquals(
      false,
      capabilities
        .path("asset-inlets-outlets")
        .path("stub-task-handler")
        .path("supported")
        .asBoolean(),
    )
  }

  @Test
  @DisplayName("the declared schema version is not older than the one that adds the task assets to the run context")
  fun schemaVersion() {
    assertTrue(manifest.path("supervisor_schema_version").asText() >= "2027-02-28", manifest.path("supervisor_schema_version").asText())
  }

  @Test
  @DisplayName("each declared capability has the API it names")
  fun theApiExists() {
    listOf(
      "org.apache.airflow.sdk.Asset",
      "org.apache.airflow.sdk.AssetAlias",
      "org.apache.airflow.sdk.AssetRef",
      "org.apache.airflow.sdk.AssetWatcher",
      "org.apache.airflow.sdk.schedule.Schedules",
      "org.apache.airflow.sdk.schedule.Mappers",
      "org.apache.airflow.sdk.python.Python",
    ).forEach { Class.forName(it) }
    val schedules =
      Class
        .forName("org.apache.airflow.sdk.schedule.Schedules")
        .methods
        .map { it.name }
        .toSet()
    assertTrue(schedules.containsAll(setOf("cron", "assetOrTime", "assetAndTime", "partitionedAsset", "asset")), schedules.toString())
    val python =
      Class
        .forName("org.apache.airflow.sdk.python.Python")
        .methods
        .map { it.name }
        .toSet()
    assertTrue(python.containsAll(setOf("timetableRef", "partitionMapperRef", "triggerRef")), python.toString())
    assertTrue(Class.forName("org.apache.airflow.sdk.Context").methods.any { it.name == "outletEvents" })
    assertTrue(Class.forName("org.apache.airflow.sdk.Context").methods.any { it.name == "triggeringAssetEvents" })
    assertTrue(Class.forName("org.apache.airflow.sdk.Client").methods.any { it.name == "inletEvents" })
    assertTrue(Class.forName("org.apache.airflow.sdk.Client").methods.any { it.name == "assetStateStore" })
  }
}
