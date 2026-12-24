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

import org.apache.airflow.sdk.execution.serializeDag
import org.apache.airflow.sdk.internal.Refs
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

private class AssetNoopTask : Task {
  override fun execute(
    context: Context,
    client: Client,
  ) = Unit
}

private class AssetCondition1 : ConditionTask {
  override fun decide(
    context: Context,
    client: Client,
  ) = true
}

private class AssetSwitch1 : SwitchTask {
  override fun choose(
    context: Context,
    client: Client,
  ): Class<out Task> = AssetNoopTask::class.java
}

/** `inlets` and `outlets` on every handle that takes task-level methods. */
internal class AssetHandlesTest {
  private val orders = Asset("orders", "s3://lake/orders")
  private val customers = AssetRef.byName("customers")
  private val exports = AssetAlias("daily_exports", "sales")

  private fun ordersForm() =
    mapOf(
      "__type" to "asset",
      "__var" to mapOf("extra" to emptyMap<String, Any?>(), "group" to "asset", "name" to "orders", "uri" to "s3://lake/orders"),
    )

  private val customersForm = mapOf("__type" to "asset_ref", "__var" to mapOf("name" to "customers"))
  private val exportsForm = mapOf("__type" to "asset_alias", "__var" to mapOf("group" to "sales", "name" to "daily_exports"))

  @Suppress("UNCHECKED_CAST")
  private fun task(
    dag: DagDef,
    id: String,
  ) = ((serializeDag(dag, "", ".")["tasks"] as List<Map<String, Any?>>).map { it["__var"] as Map<String, Any?> }).first {
    it["task_id"] ==
      id
  }

  @Test
  @DisplayName("a task lists its inlets and outlets, in order, with each call adding to the last")
  fun taskRef() {
    val dag = DagDef("d")
    dag
      .task<Any?>("t", AssetNoopTask::class.java)
      .inlets(orders, customers)
      .outlets(exports)
      .inlets(exports)
      .outlets(orders)

    val written = task(dag, "t")

    assertEquals(listOf(ordersForm(), customersForm, exportsForm), written["inlets"])
    assertEquals(listOf(exportsForm, ordersForm()), written["outlets"])
  }

  @Test
  @DisplayName("a TaskDef lists them with its own methods")
  fun taskDef() {
    val dag = DagDef("d")
    dag.addTask(
      TaskDef("t", AssetNoopTask::class.java)
        .inlets(orders)
        .outlets(exports)
        .inlets(customers),
    )

    val written = task(dag, "t")

    assertEquals(listOf(ordersForm(), customersForm), written["inlets"])
    assertEquals(listOf(exportsForm), written["outlets"])
  }

  @Test
  @DisplayName("a task that lists none writes neither key")
  fun absent() {
    val dag = DagDef("d")
    dag.task<Any?>("t", AssetNoopTask::class.java).inlets()

    val written = task(dag, "t")

    assertEquals(false, written.containsKey("inlets"))
    assertEquals(false, written.containsKey("outlets"))
  }

  @Test
  @DisplayName("a condition and a switch list them on the task that decides")
  fun conditionAndSwitch() {
    val dag = DagDef("d")
    dag.If("c", AssetCondition1::class.java).inlets(orders).outlets(customers)
    dag.Switch("s", AssetSwitch1::class.java).inlets(customers).outlets(exports)

    assertEquals(listOf(ordersForm()), task(dag, "c")["inlets"])
    assertEquals(listOf(customersForm), task(dag, "c")["outlets"])
    assertEquals(listOf(customersForm), task(dag, "s")["inlets"])
    assertEquals(listOf(exportsForm), task(dag, "s")["outlets"])
  }

  @Test
  @DisplayName("a task in a group and a loop's body task list them as any task does")
  fun groupAndLoop() {
    val dag = DagDef("d")
    dag.taskGroup("g").task<Any?>("in_group", AssetNoopTask::class.java).outlets(orders)
    LoopTaskRef.of(dag.task<Any?>("in_loop", AssetNoopTask::class.java)).inlets(customers)

    assertEquals(listOf(ordersForm()), task(dag, "g.in_group")["outlets"])
    assertEquals(listOf(customersForm), task(dag, "in_loop")["inlets"])
  }

  @Test
  @DisplayName("a task a wiring view returns lists them, as it does inside depends()")
  fun wiringView() {
    val dag = DagDef("d")
    Refs.record(dag, listOf("t"), emptyList()) {
      Refs.node<Any>("", TaskDef("t", AssetNoopTask::class.java)).inlets(orders).outlets(exports)
    }

    assertEquals(listOf(ordersForm()), task(dag, "t")["inlets"])
    assertEquals(listOf(exportsForm), task(dag, "t")["outlets"])
  }

  @Test
  @DisplayName("a mapped task writes them under partial_kwargs, where Airflow reads them")
  fun mapped() {
    val dag = DagDef("d")
    Refs.record(dag, listOf("files", "m"), emptyList()) {
      val files = Refs.node<Any>("", TaskDef("files", AssetNoopTask::class.java)).def
      val def = TaskDef("m", AssetNoopTask::class.java)
      MappedTaskRef<Any>(def).inlets(orders).outlets(exports)
      Refs.callMapped<Any>("", def, listOf("path"), listOf(MappedInput.Expand(SourceNode.Of(files))))
    }

    val written = task(dag, "m")
    val partial = written["partial_kwargs"] as Map<*, *>

    assertEquals(false, written.containsKey("inlets"))
    assertEquals(listOf(ordersForm()), partial["inlets"])
    assertEquals(listOf(exportsForm), partial["outlets"])
  }
}
