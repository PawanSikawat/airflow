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

import org.apache.airflow.sdk.AirflowSkipException
import org.apache.airflow.sdk.Asset
import org.apache.airflow.sdk.AssetLike
import org.apache.airflow.sdk.Bundle
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.LoopDecision
import org.apache.airflow.sdk.LoopTransport
import org.apache.airflow.sdk.NoopTask
import org.apache.airflow.sdk.UntilTask
import org.apache.airflow.sdk.execution.comm.DagRun
import org.apache.airflow.sdk.execution.comm.LoopContext
import org.apache.airflow.sdk.execution.comm.LoopDecisionPayload
import org.apache.airflow.sdk.execution.comm.RetryTask
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.comm.SucceedTask
import org.apache.airflow.sdk.execution.comm.TIRunContext
import org.apache.airflow.sdk.execution.comm.TaskInstance
import org.apache.airflow.sdk.execution.comm.TaskState
import org.junit.jupiter.api.Assertions
import org.junit.jupiter.api.Test
import java.time.OffsetDateTime
import java.util.UUID

class StopWithReason : UntilTask {
  override fun check(
    context: Context,
    client: Client,
  ) = LoopDecision(true, "error 1e-07")
}

class ContinueWithReason : UntilTask {
  override fun check(
    context: Context,
    client: Client,
  ) = LoopDecision(false, "error 0.5")
}

class FailingUntil : UntilTask {
  override fun check(
    context: Context,
    client: Client,
  ): LoopDecision = throw IllegalStateException("model unavailable")
}

class NulReason : UntilTask {
  override fun check(
    context: Context,
    client: Client,
  ) = LoopDecision(true, "a\u0000b")
}

class LoneSurrogateReason : UntilTask {
  override fun check(
    context: Context,
    client: Client,
  ) = LoopDecision(true, "a\uD800b")
}

/** A gate that records an event for its outlet and never stops. */
class OutletTouchingGate : UntilTask {
  override fun check(
    context: Context,
    client: Client,
  ): LoopDecision {
    context.outletEvents(Asset("orders", "s3://lake/orders")).setExtra(mapOf("gate" to true))
    return LoopDecision(false)
  }
}

class EmptyReason : UntilTask {
  override fun check(
    context: Context,
    client: Client,
  ) = LoopDecision(true, "")
}

/** A gate written in Java can return null although [UntilTask.check] declares a LoopDecision. */
class NullDecision : UntilTask {
  override fun check(
    context: Context,
    client: Client,
  ): LoopDecision = nothing()

  @Suppress("UNCHECKED_CAST")
  private fun <T> nothing(): T = null as T
}

class SkippingUntil : UntilTask {
  override fun check(
    context: Context,
    client: Client,
  ): LoopDecision = throw AirflowSkipException("nothing to decide")
}

class LoopGateTest {
  /** A loop whose gate is [gate], or a counting one when [gate] is null, and the gate's task ID. */
  private fun bundle(
    gate: Class<out UntilTask>?,
    outlets: List<AssetLike>,
  ): Pair<Bundle, String> {
    val dag = DagDef("loop_dag")
    val refine = dag.loop("refine", 3)
    refine.task<Void>("evaluate", NoopTask::class.java)
    val gateId =
      gate?.let {
        refine
          .until("check", it)
          .outlets(*outlets.toTypedArray())
          .def.id
      } ?: "refine.__loop_gate"
    return Bundle(listOf(dag)) to gateId
  }

  private fun run(
    gate: Class<out UntilTask>?,
    index: Int?,
    shouldRetry: Boolean = false,
    outlets: List<AssetLike> = emptyList(),
  ): Any {
    val (bundle, gateId) = bundle(gate, outlets)
    val details =
      StartupDetails().also {
        it.startDate = OffsetDateTime.parse("2026-12-01T00:00:00Z")
        it.ti =
          TaskInstance().also { ti ->
            ti.id = UUID.randomUUID()
            ti.dagId = "loop_dag"
            ti.runId = "run1"
            ti.taskId = gateId
            ti.tryNumber = 1
          }
        it.tiContext =
          TIRunContext().also { context ->
            context.dagRun =
              DagRun().also { run ->
                run.dagId = "loop_dag"
                run.runId = "run1"
              }
            context.shouldRetry = shouldRetry
            if (outlets.isNotEmpty()) {
              context.taskAssets = taskAssetsWire(outlets = listOf(wireProfile("Asset", "orders", "s3://lake/orders")))
            }
            context.loop =
              index?.let { i ->
                LoopContext().also { loop ->
                  loop.index = i
                  loop.maxIterations = 3
                  loop.terminalTaskId = "refine.evaluate"
                }
              }
          }
      }
    val transport = if (outlets.isEmpty()) LoopTransport() else AssetSupervisor(LoopTransport())
    return runTask(bundle, details, Client(details, transport))
  }

  private fun decision(
    stop: Boolean,
    reason: String? = null,
  ) = LoopDecisionPayload().also {
    it.stop = stop
    it.reason = reason
  }

  @Test
  fun `a counting gate continues until the last iteration`() {
    for ((index, stop) in listOf(2 to false, 3 to true)) {
      val result = run(null, index)
      Assertions.assertInstanceOf(SucceedTask::class.java, result)
      Assertions.assertEquals(decision(stop), (result as SucceedTask).loopDecision, "iteration $index")
    }
  }

  @Test
  fun `a gate sends the decision of its until task`() {
    val result = run(StopWithReason::class.java, 1)
    Assertions.assertInstanceOf(SucceedTask::class.java, result)
    Assertions.assertEquals(decision(true, "error 1e-07"), (result as SucceedTask).loopDecision)
  }

  @Test
  fun `a gate that succeeds reports its outlets and outlet events with its decision, and one that fails reports none`() {
    val orders = Asset("orders", "s3://lake/orders")

    for (index in 1..2) {
      val result = run(OutletTouchingGate::class.java, index, outlets = listOf(orders)) as SucceedTask
      Assertions.assertEquals(decision(false), result.loopDecision)
      Assertions.assertEquals(listOf("orders"), result.outlets.map { it.name })
      Assertions.assertEquals(
        listOf(
          mapOf(
            "dest_asset_key" to mapOf("name" to "orders", "uri" to "s3://lake/orders"),
            "extra" to mapOf("gate" to true),
          ),
        ),
        result.events,
      )
    }

    // A gate that continues at the last iteration fails, and a failed task reports nothing.
    val failed = run(OutletTouchingGate::class.java, 3, outlets = listOf(orders))
    Assertions.assertEquals(TaskState.State.FAILED, (failed as TaskState).state)
  }

  @Test
  fun `a gate sends an empty reason as no reason`() {
    val result = run(EmptyReason::class.java, 1)
    Assertions.assertInstanceOf(SucceedTask::class.java, result)
    Assertions.assertEquals(decision(true), (result as SucceedTask).loopDecision)
  }

  @Test
  fun `a gate fails without a retry when it can decide nothing valid`() {
    val cases =
      listOf(
        Triple(ContinueWithReason::class.java, 3, decision(false, "error 0.5")),
        Triple(StopWithReason::class.java, null, null),
        Triple(NullDecision::class.java, 1, null),
        Triple(NulReason::class.java, 1, null),
        Triple(LoneSurrogateReason::class.java, 1, null),
      )
    val errors =
      listOf(
        "Loop condition remained false at max_iterations=3: error 0.5",
        "Task is the gate of a task loop, but Airflow ran it with no loop context; the Dag version it ran against does not declare the loop",
        "The gate of a task loop returned no LoopDecision",
        "The reason of a loop decision cannot hold a NUL character or a lone surrogate",
        "The reason of a loop decision cannot hold a NUL character or a lone surrogate",
      )
    for ((case, error) in cases.zip(errors)) {
      val (gate, index, sent) = case
      val result = run(gate, index, shouldRetry = true)
      Assertions.assertInstanceOf(TaskState::class.java, result, "${gate.simpleName} at $index")
      Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
      Assertions.assertEquals(sent, result.loopDecision, "${gate.simpleName} at $index")
      Assertions.assertEquals(error, result.error, "${gate.simpleName} at $index")
    }
  }

  @Test
  fun `a gate whose until task throws retries`() {
    val result = run(FailingUntil::class.java, 1, shouldRetry = true)

    Assertions.assertInstanceOf(RetryTask::class.java, result)
    Assertions.assertNotNull((result as RetryTask).error)
  }

  @Test
  fun `a gate whose until task throws AirflowSkipException ends skipped, as a task does, whatever retries allow`() {
    for (shouldRetry in listOf(false, true)) {
      val result = run(SkippingUntil::class.java, 1, shouldRetry = shouldRetry)

      Assertions.assertInstanceOf(TaskState::class.java, result)
      Assertions.assertEquals(TaskState.State.SKIPPED, (result as TaskState).state)
      Assertions.assertNull(result.loopDecision)
    }
  }
}
