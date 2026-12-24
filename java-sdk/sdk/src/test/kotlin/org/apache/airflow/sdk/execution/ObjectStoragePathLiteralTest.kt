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

import org.apache.airflow.sdk.Arg
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.MappedInput
import org.apache.airflow.sdk.ObjectStoragePath
import org.apache.airflow.sdk.SourceNode
import org.apache.airflow.sdk.Task
import org.apache.airflow.sdk.TaskDef
import org.apache.airflow.sdk.internal.Refs
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

private class PathNoopTask : Task {
  override fun execute(
    context: Context,
    client: Client,
  ) = Unit
}

/** An ObjectStoragePath given to a task as a literal, which travels in the Dag as the envelope Airflow reads. */
internal class ObjectStoragePathLiteralTest {
  private val primary = ObjectStoragePath.of("s3://c@b/a", null, mapOf("n" to 1))
  private val local = ObjectStoragePath.of("/tmp/y")

  private fun envelope(
    path: String,
    connId: String?,
    kwargs: Map<String, Any?>,
  ) = mapOf(
    "__classname__" to "airflow.sdk.io.path.ObjectStoragePath",
    "__version__" to 1,
    "__data__" to mapOf("path" to path, "conn_id" to connId, "kwargs" to kwargs),
  )

  @Suppress("UNCHECKED_CAST")
  private fun bindings(literals: List<Any?>): List<Map<String, Any?>> {
    val dag = DagDef("d")
    Refs.record(dag, listOf("t"), emptyList()) {
      Refs.call<Unit>(
        "",
        TaskDef("t", PathNoopTask::class.java),
        literals.indices.map { "p$it" },
        *literals.map { Arg.lit(it) }.toTypedArray(),
      )
    }
    val tasks = serializeDag(dag, "", ".")["tasks"] as List<Map<String, Any?>>
    return (tasks.single()["__var"] as Map<String, Any?>)["_arg_bindings"] as List<Map<String, Any?>>
  }

  @Test
  @DisplayName("a path literal is bound as the envelope, with its connection and its storage options")
  fun literal() {
    assertEquals(
      listOf(
        mapOf("name" to "p0", "kind" to "literal", "value" to envelope("s3://c@b/a", "c", mapOf("n" to 1))),
        mapOf("name" to "p1", "kind" to "literal", "value" to envelope("/tmp/y", null, emptyMap())),
      ),
      bindings(listOf(primary, local)),
    )
  }

  @Test
  @DisplayName("a path in a list or a map literal is bound as the envelope, at any depth")
  fun nestedLiteral() {
    val bound = bindings(listOf(listOf(primary, mapOf("z" to local, "a" to listOf(primary)))))

    assertEquals(
      listOf(
        mapOf(
          "name" to "p0",
          "kind" to "literal",
          "value" to
            listOf(
              envelope("s3://c@b/a", "c", mapOf("n" to 1)),
              mapOf("a" to listOf(envelope("s3://c@b/a", "c", mapOf("n" to 1))), "z" to envelope("/tmp/y", null, emptyMap())),
            ),
        ),
      ),
      bound,
    )
  }

  @Test
  @DisplayName("a path in a mapped task's partial argument or expanded items is written as the envelope too")
  fun mappedLiterals() {
    val dag = DagDef("d")
    Refs.record(dag, listOf("measure"), emptyList()) {
      Refs.callMapped<Any>(
        "",
        TaskDef("measure", PathNoopTask::class.java),
        listOf("base", "path"),
        listOf(MappedInput.Value(primary), MappedInput.Expand(SourceNode.Items(listOf(local)))),
      )
    }

    val json =
      com.fasterxml.jackson.databind
        .ObjectMapper()
        .writeValueAsString(serializeDag(dag, "", "."))

    assertEquals(2, Regex("airflow.sdk.io.path.ObjectStoragePath").findAll(json).count())
  }
}
