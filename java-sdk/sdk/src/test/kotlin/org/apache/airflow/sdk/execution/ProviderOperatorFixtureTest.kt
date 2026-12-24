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
import org.apache.airflow.sdk.OperatorTask
import org.apache.airflow.sdk.internal.OperatorBuilder
import org.apache.airflow.sdk.internal.PythonParam
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.io.File
import java.time.Duration

/**
 * Writes the Dag with operators that Python implements, once from a binding and once from `useOperator`, which core's
 * tests load as `java_provider_operator.json`: `test_dagbag.py` checks that Airflow loads it and that a Python worker
 * builds the operators from the arguments it sends. After a change to how such a task is serialized, run this test
 * from `java-sdk/sdk` with `AIRFLOW_WRITE_FIXTURES=1` and commit the new file. Without it, the test fails when the
 * file differs. The test skips when the core tree is not beside the SDK.
 */
internal class ProviderOperatorFixtureTest {
  private val mapper = ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT).enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)

  private fun fixtureDirectory(): File? =
    generateSequence(File("").absoluteFile) { it.parentFile }
      .map { File(it, "airflow-core/tests/unit/dag_processing/lang_sdk_fixtures") }
      .firstOrNull { it.isDirectory }

  /** The binding of BashOperator that a generated binding would be. */
  private fun bash(): OperatorBuilder<Any?> =
    OperatorBuilder.python(
      "airflow.providers.standard.operators.bash",
      "BashOperator",
      "BashOperator",
      listOf(
        PythonParam("bashCommand", "bash_command", String::class.java, true, true),
        PythonParam("env", "env", Map::class.java, false, true),
        PythonParam("appendEnv", "append_env", java.lang.Boolean::class.java, false, false),
        PythonParam("cwd", "cwd", String::class.java, false, false),
      ),
    )

  @Test
  @DisplayName("Should write a Dag with operators that Python implements for core's tests to load")
  fun shouldWriteTheProviderOperatorDag() {
    val dag = DagDef("java_provider_operator").config("queue", "java")
    val produce = dag.task("produce", OperatorBuilder.of<String>(OperatorFixtures.MinimalOperator::class.java, "MinimalOperator").build())
    dag
      .task(
        "bound",
        bash()
          .resultOf("bashCommand", produce)
          .literal("env", mapOf("STAGE" to "{{ ds }}"))
          .literal("appendEnv", true)
          .build(),
      ).config("retries", 1)
      .config("execution_timeout", Duration.ofSeconds(90))
    dag
      .task(
        "shell",
        OperatorTask.useOperator(
          "airflow.providers.standard.operators.bash.BashOperator",
          mapOf("append_env" to true, "bash_command" to "echo {{ ds }}", "cwd" to "/tmp"),
        ),
      ).after(produce)
    Bundle().register(dag)
    val document = mapOf("__version" to 3, "dag" to serializeDag(dag, "/bundles/app/providers.jar", "providers.jar"))
    val text = mapper.writeValueAsString(mapOf("java_provider_operator" to document)) + "\n"

    val directory = fixtureDirectory()
    org.junit.jupiter.api.Assumptions
      .assumeTrue(directory != null, "the core tree is not beside the SDK")
    val file = File(directory, "java_provider_operator.json")
    // Rewrite the file only when asked to, so that drift fails the test instead of being written over.
    if (System.getenv("AIRFLOW_WRITE_FIXTURES") == "1") file.writeText(text)
    assertEquals(text, file.readText(), "java_provider_operator.json is out of date; rewrite it with AIRFLOW_WRITE_FIXTURES=1")
  }
}
