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

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.airflow.sdk.execution.comm.RenderTemplateFields
import org.apache.airflow.sdk.execution.comm.RenderedTemplateFieldsResult
import org.apache.airflow.sdk.execution.comm.TIProviderOperator
import org.apache.airflow.sdk.execution.comm.TaskParam
import org.apache.airflow.sdk.execution.comm.TaskStatesResult
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

/**
 * A schema object that holds only `additionalProperties` is a map. Generated as an empty class, it dropped every entry it was
 * given without a word, so each of these models is read and written back, and must keep what it held.
 */
class GeneratedModelsTest {
  private val mapper = ObjectMapper()

  private fun roundTrip(
    type: Class<*>,
    body: Map<String, Any?>,
  ): Any? = mapper.convertValue(mapper.convertValue(body, type), Map::class.java)

  @Test
  @DisplayName("Should keep the task states of a TaskStatesResult")
  fun shouldKeepTaskStates() {
    val body = mapOf("type" to "TaskStatesResult", "task_states" to mapOf("run" to mapOf("task" to "success")))

    assertEquals(body, roundTrip(TaskStatesResult::class.java, body))
  }

  @Test
  @DisplayName("Should keep the JSON schema of a TaskParam")
  fun shouldKeepTheJsonSchemaOfATaskParam() {
    val body = mapOf("value" to 1, "json_schema" to mapOf("type" to "integer", "minimum" to 0))

    val kept = roundTrip(TaskParam::class.java, body) as Map<*, *>

    assertEquals(mapOf("type" to "integer", "minimum" to 0), kept["json_schema"])
  }

  @Test
  @DisplayName("Should keep the downstream task ids of a provider operator")
  fun shouldKeepTheDownstreamTaskIds() {
    val body =
      mapOf(
        "classpath" to "ops.Op",
        "kwargs" to listOf<Any>(),
        "downstream_task_ids" to mapOf("a" to listOf("b", "c"), "b" to listOf<String>()),
      )

    assertEquals(body, roundTrip(TIProviderOperator::class.java, body))
  }

  @Test
  @DisplayName("Should keep the values of the render request and its reply")
  fun shouldKeepTheRenderedValues() {
    val values = mapOf("bash_command" to "echo {{ ds }}", "items" to listOf("a", 1L), "none" to null)

    for ((type, name) in listOf(
      RenderTemplateFields::class.java to "RenderTemplateFields",
      RenderedTemplateFieldsResult::class.java to "RenderedTemplateFieldsResult",
    )) {
      val kept = roundTrip(type, mapOf("type" to name, "values" to values)) as Map<*, *>
      // Compared as text: Jackson reads a small integer back as an Int.
      val entries = (kept["values"] as Map<*, *>).filterValues { it != null }
      assertEquals("{bash_command=echo {{ ds }}, items=[a, 1]}", entries.toString(), name)
    }
  }
}
