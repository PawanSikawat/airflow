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
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.io.File

/**
 * The vendored snapshot of built-in timetable and partition mapper parameters is what every builder is
 * tested against, so it has to be there, be readable, and match airflow-core's copy.
 */
class TimetableParamsSnapshotTest {
  private val vendored = File("schema/timetable-params.json")
  private val monorepo = File("../../airflow-core/src/airflow/serialization/lang_sdk_timetable_params.json")

  private fun snapshot(): JsonNode = ObjectMapper().readTree(vendored)

  @Test
  @DisplayName("the vendored snapshot lists every built-in class with its parameters")
  fun listsEveryClass() {
    val tree = snapshot()
    assertEquals(37, tree.size())
    tree.fields().forEach { (path, entry) ->
      assertTrue(path.startsWith("airflow."), path)
      assertTrue(entry.path("params").isArray, path)
      entry.path("params").forEach { param ->
        assertTrue(param.path("name").isTextual, path)
        assertTrue(param.path("kind").asText() in setOf("positional", "keyword", "varargs"), path)
        assertTrue(param.path("required").isBoolean, path)
      }
    }
  }

  @Test
  @DisplayName("the vendored snapshot equals airflow-core's copy when the monorepo is present")
  fun matchesTheMonorepoCopy() {
    if (!monorepo.exists()) return
    assertArrayEquals(monorepo.readBytes(), vendored.readBytes())
  }
}
