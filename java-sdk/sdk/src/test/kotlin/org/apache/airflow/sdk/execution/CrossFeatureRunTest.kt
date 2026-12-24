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

import org.apache.airflow.sdk.Asset
import org.apache.airflow.sdk.Callback
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.TaskDef
import org.apache.airflow.sdk.TriggerDagRun
import org.apache.airflow.sdk.execution.comm.SucceedTask
import org.apache.airflow.sdk.internal.ValueTask
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.time.OffsetDateTime

/** A task that leaves the thread interrupted when it returns, as one that catches an InterruptedException and restores the flag does. */
class InterruptingValueTask : ValueTask {
  override fun call(
    context: Context,
    client: Client,
  ): Any? {
    Thread.currentThread().interrupt()
    return 5
  }
}

/** A supervisor whose push fails as the real client's does while the thread's interrupt flag is set. */
private class FlagCheckingSupervisor(
  base: org.apache.airflow.sdk.execution.Client = AssetSupervisor(),
) : org.apache.airflow.sdk.execution.Client by base {
  val pushed = mutableListOf<Pair<String, Any?>>()

  override fun setXCom(
    key: String,
    value: Any?,
    dagId: String,
    taskId: String,
    runId: String,
    mapIndex: Int,
  ) {
    if (Thread.currentThread().isInterrupted) throw InterruptedException("the interrupt flag was set at the push")
    pushed += key to value
  }

  override fun triggerDagRun(
    dagId: String,
    runId: String,
    logicalDate: OffsetDateTime?,
    runAfter: OffsetDateTime?,
    conf: Map<String, Any?>?,
    resetDagRun: Boolean,
    note: String?,
  ) = false
}

/** Interactions of the features of one task run: the callbacks and the lifecycle with triggers, assets and the thread's flag. */
class CrossFeatureRunTest {
  private val orders = Asset("orders", "s3://lake/orders")
  private val outletWire = taskAssetsWire(outlets = listOf(wireProfile("Asset", "orders", "s3://lake/orders")))

  @AfterEach
  fun clearFlag() {
    Thread.interrupted()
  }

  @Test
  @DisplayName("a callback of a task that triggers a Dag run reaches the asset state store of its outlet, as one of any other task does")
  fun triggerTaskCallbackSeesTheTaskAssets() {
    var outcome: String? = null
    val assets = AssetSupervisor()
    val task =
      TaskDef("t", TriggerDagRun("down"))
        .also { it.outlets += orders }
        .onSuccessCallback(
          Callback { _, client ->
            outcome = runCatching { client.assetStateStore(orders).get("k") }.fold({ "read" }, { it.message })
          },
        )
    val details = assetDetails("t", outletWire)
    val client = Client(details, FlagCheckingSupervisor(assets))
    val bundle = dagBundle { addTask(task) }

    val result = TaskRunner.runTask(bundle, details, client)
    TaskRunner.runResultCallbacks(bundle, details, client, result)

    assertInstanceOf(SucceedTask::class.java, result)
    assertEquals("read", outcome)
    assertEquals(listOf("GetAssetStateStore:name:orders:k"), assets.calls.filter { it.contains("AssetStateStore") })
  }

  @Test
  @DisplayName("an interrupt flag that execute leaves set does not fail the push of the result, and is cleared")
  fun leftOverInterruptFlagDoesNotFailThePush() {
    val supervisor = FlagCheckingSupervisor()
    val details = assetDetails("t", null)
    val client = Client(details, supervisor)
    val bundle = dagBundle { addTask(TaskDef("t", InterruptingValueTask::class.java)) }

    val result = TaskRunner.runTask(bundle, details, client)

    assertInstanceOf(SucceedTask::class.java, result)
    assertEquals(listOf("return_value" to 5), supervisor.pushed)
    assertTrue(!Thread.currentThread().isInterrupted, "the flag was cleared")
  }
}
