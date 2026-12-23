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
import com.fasterxml.jackson.databind.SerializationFeature
import org.apache.airflow.sdk.Bundle
import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.OperatorFixtures
import org.apache.airflow.sdk.internal.OperatorBuilder
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.io.File
import java.time.Duration
import java.time.Instant

/**
 * Writes the Dag of operator tasks that core's own tests load, `java_operator.json`, so that Airflow's loading of what the
 * SDK writes is checked in core, not only here. After a change to how an operator task is serialized, run this test from
 * `java-sdk/sdk` with `AIRFLOW_WRITE_FIXTURES=1` and commit the new file. Without it, the test fails when the file differs. The test skips when the core tree is not beside the SDK.
 */
internal class OperatorFixtureTest {
  private val mapper = ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT).enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)

  private fun fixtureDirectory(): File? =
    generateSequence(File("").absoluteFile) { it.parentFile }
      .map { File(it, "airflow-core/tests/unit/dag_processing/lang_sdk_fixtures") }
      .firstOrNull { it.isDirectory }

  @Test
  @DisplayName("Should write a Dag with operator tasks for core's tests to load")
  fun shouldWriteTheOperatorDag() {
    val dag = DagDef("java_operator").config("queue", "java")
    val produce = dag.task("produce", OperatorBuilder.of<String>(OperatorFixtures.MinimalOperator::class.java, "MinimalOperator").build())
    dag.task(
      "echo",
      OperatorBuilder
        .of<String>(OperatorFixtures.EchoOperator::class.java, "EchoOperator")
        .resultOf("text", produce)
        .literal("wait", Duration.ofMillis(1500))
        .literal("since", Instant.parse("2026-12-01T08:00:00Z"))
        .literal("labels", mapOf("a" to "{{ ds }}"))
        .build(),
    )
    dag.task("plain", OperatorBuilder.of<String>(OperatorFixtures.MinimalOperator::class.java, "MinimalOperator").build()).after(produce)
    Bundle().register(dag)
    val document = mapOf("__version" to 3, "dag" to serializeDag(dag, "/bundles/app/operators.jar", "operators.jar"))
    val text = mapper.writeValueAsString(mapOf("java_operator" to document)) + "\n"

    val directory = fixtureDirectory()
    org.junit.jupiter.api.Assumptions
      .assumeTrue(directory != null, "the core tree is not beside the SDK")
    val file = File(directory, "java_operator.json")
    // Rewrite the file only when asked to, so that drift fails the test instead of being written over.
    if (System.getenv("AIRFLOW_WRITE_FIXTURES") == "1") file.writeText(text)
    assertEquals(text, file.readText(), "java_operator.json is out of date; rewrite it with AIRFLOW_WRITE_FIXTURES=1")
  }
}
