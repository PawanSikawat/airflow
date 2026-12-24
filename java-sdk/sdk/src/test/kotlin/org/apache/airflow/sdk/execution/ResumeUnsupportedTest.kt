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

import org.apache.airflow.sdk.Bundle
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.FakeXComTransport
import org.apache.airflow.sdk.LoopDecision
import org.apache.airflow.sdk.MappedInput
import org.apache.airflow.sdk.NoopTask
import org.apache.airflow.sdk.OperatorFixtures
import org.apache.airflow.sdk.SourceNode
import org.apache.airflow.sdk.StoppableTask
import org.apache.airflow.sdk.Task
import org.apache.airflow.sdk.TaskDef
import org.apache.airflow.sdk.TriggerDagRun
import org.apache.airflow.sdk.UntilTask
import org.apache.airflow.sdk.execution.comm.DagRun
import org.apache.airflow.sdk.execution.comm.RetryTask
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.comm.SucceedTask
import org.apache.airflow.sdk.execution.comm.TIRunContext
import org.apache.airflow.sdk.execution.comm.TaskInstance
import org.apache.airflow.sdk.execution.comm.TaskState
import org.apache.airflow.sdk.internal.OperatorBuilder
import org.apache.airflow.sdk.internal.Refs
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.time.OffsetDateTime
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger

/** What a task of [ResumeUnsupportedTest] did, so that a test can see that none of its code ran. */
internal object Ran {
  val constructed = AtomicInteger()
  val executed = AtomicInteger()

  fun reset() {
    constructed.set(0)
    executed.set(0)
  }
}

internal class CountedTask : Task {
  init {
    Ran.constructed.incrementAndGet()
  }

  override fun execute(
    context: Context,
    client: Client,
  ) {
    Ran.executed.incrementAndGet()
  }
}

internal class CountedStoppable : StoppableTask {
  init {
    Ran.constructed.incrementAndGet()
  }

  override fun execute(
    context: Context,
    client: Client,
  ) {
    Ran.executed.incrementAndGet()
  }

  override fun onKill(context: Context) = Unit
}

/** A class whose constructor throws, so that a test sees whether the runner built it. */
internal class ThrowingConstructor : Task {
  init {
    Ran.constructed.incrementAndGet()
    throw IllegalStateException("the constructor ran")
  }

  override fun execute(
    context: Context,
    client: Client,
  ) = Unit
}

internal class CountedGate : UntilTask {
  init {
    Ran.constructed.incrementAndGet()
  }

  override fun check(
    context: Context,
    client: Client,
  ): LoopDecision {
    Ran.executed.incrementAndGet()
    return LoopDecision(true)
  }
}

private const val DAG = "test_dag"

internal class ResumeUnsupportedTest {
  @BeforeEach
  fun reset() {
    Ran.reset()
    LogSender.messages.clear()
  }

  private fun details(
    taskId: String,
    nextMethod: Any?,
    nextKwargs: Map<String, Any?>? = null,
    shouldRetry: Boolean = false,
    mapIndex: Int? = null,
    bindings: List<Map<String, Any?>>? = null,
    dagId: String = DAG,
  ) = StartupDetails().also {
    it.startDate = OffsetDateTime.parse("2026-12-01T00:00:00Z")
    it.ti =
      TaskInstance().also { ti ->
        ti.id = UUID.randomUUID()
        ti.dagId = dagId
        ti.taskId = taskId
        ti.runId = "r"
        ti.tryNumber = 1
        ti.mapIndex = mapIndex
      }
    it.dagRelPath = "dags/test.jar"
    it.tiContext =
      TIRunContext().also { ctx ->
        ctx.dagRun =
          DagRun().also { run ->
            run.dagId = dagId
            run.runId = "r"
          }
        ctx.nextMethod = nextMethod
        ctx.nextKwargs = nextKwargs
        ctx.shouldRetry = shouldRetry
        ctx.argBindings = bindings
      }
  }

  /** The transport counts what the runner asks of Airflow: a request to resolve a mapped instance, a push. */
  private class Asked(
    val base: FakeXComTransport = FakeXComTransport(),
  ) : org.apache.airflow.sdk.execution.Client by base {
    val requests = mutableListOf<String>()

    override fun resolveArgBindings(document: Map<String, Any?>): ArgBindingsReply {
      requests += "resolve"
      return ArgBindingsReply.Resolved(emptyList())
    }

    override fun setXCom(
      key: String,
      value: Any?,
      dagId: String,
      taskId: String,
      runId: String,
      mapIndex: Int,
    ) {
      requests += "xcom"
    }

    override fun renderTemplateFields(values: Map<String, Any?>): Map<String, Any?> {
      requests += "render"
      return values
    }
  }

  private fun run(
    bundle: Bundle,
    details: StartupDetails,
  ): Pair<Any, Asked> {
    val transport = Asked()
    return TaskRunner.runTask(bundle, details, Client(details, transport)) to transport
  }

  private fun bundleOf(vararg tasks: TaskDef) = Bundle(listOf(DagDef(DAG).also { dag -> tasks.forEach { dag.addTask(it) } }))

  private fun logged(event: String) = LogSender.messages.filter { it.event == event }

  /** One kind of task, and how to run it with a `next_method`. */
  private class Kind(
    val name: String,
    val run: (ResumeUnsupportedTest, Any?, Map<String, Any?>?, Boolean) -> Pair<Any, Asked>,
  )

  private val kinds =
    listOf(
      Kind(
        "a task class",
      ) { t, next, kwargs, retry -> t.run(t.bundleOf(TaskDef("t", CountedTask::class.java)), t.details("t", next, kwargs, retry)) },
      Kind(
        "a stoppable task",
      ) { t, next, kwargs, retry -> t.run(t.bundleOf(TaskDef("t", CountedStoppable::class.java)), t.details("t", next, kwargs, retry)) },
      Kind("a task whose constructor throws") { t, next, kwargs, retry ->
        t.run(t.bundleOf(TaskDef("t", ThrowingConstructor::class.java)), t.details("t", next, kwargs, retry))
      },
      Kind("an operator") { t, next, kwargs, retry ->
        val def = TaskDef("t", OperatorBuilder.of<Any?>(OperatorFixtures.MinimalOperator::class.java, "Minimal").build())
        t.run(
          t.bundleOf(def),
          t.details("t", next, kwargs, retry).also {
            it.tiContext.providerOperator =
              mapOf("classpath" to "ops.Op", "kwargs" to emptyList<Any>(), "downstream_task_ids" to emptyMap<String, Any>())
          },
        )
      },
      Kind("a loop gate") { t, next, kwargs, retry ->
        val dag = DagDef("loop_dag")
        val loop = dag.loop("refine", 3)
        loop.task<Void>("evaluate", NoopTask::class.java)
        val gateId = loop.until("check", CountedGate::class.java).def.id
        t.run(Bundle(listOf(dag)), t.details(gateId, next, kwargs, retry, dagId = "loop_dag"))
      },
      Kind("a mapped instance") { t, next, kwargs, retry ->
        val dag = DagDef(DAG)
        Refs.record(dag, listOf("files", "measure"), emptyList()) {
          val producer = Refs.node<Any>("", TaskDef("files", CountedTask::class.java)).def
          Refs.callMapped<Any>(
            "",
            TaskDef("measure", CountedTask::class.java),
            listOf("path"),
            listOf(MappedInput.Expand(SourceNode.Of(producer))),
          )
        }
        val stored = listOf(mapOf("name" to "path", "kind" to "param"))
        t.run(Bundle(listOf(dag)), t.details("measure", next, kwargs, retry, mapIndex = 1, bindings = stored))
      },
    )

  private fun failed(
    result: Any,
    shouldRetry: Boolean,
  ) {
    if (shouldRetry) {
      assertInstanceOf(RetryTask::class.java, result)
      assertTrue((result as RetryTask).error.toString().isNotEmpty(), "a retry reports why")
    } else {
      assertEquals(TaskState.State.FAILED, (result as TaskState).state)
      assertTrue(result.error.toString().isNotEmpty(), "a failure reports why")
    }
  }

  // ---- no next_method: nothing changes ----

  @Test
  @DisplayName("Should run the task as before when next_method is unset or empty")
  fun noNextMethodRuns() {
    for (next in listOf(null, "")) {
      val (result, _) = run(bundleOf(TaskDef("t", CountedTask::class.java)), details("t", next))

      assertInstanceOf(SucceedTask::class.java, result, "next_method $next")
      assertEquals(1, Ran.executed.getAndSet(0), "next_method $next")
    }
  }

  @Test
  @DisplayName("Should run the task as before when next_method is not a string, as Airflow never sends")
  fun notAStringRuns() {
    val (result, _) = run(bundleOf(TaskDef("t", CountedTask::class.java)), details("t", 7))

    assertInstanceOf(SucceedTask::class.java, result)
  }

  // ---- every kind of task x every next_method x should_retry ----

  private val names =
    listOf(
      "execute_complete",
      "foo",
      "he said \"stop\", then é and 🚀",
      "x".repeat(1000),
    )

  @Test
  @DisplayName("Should fail every kind of task before any of its code runs, naming the method, and honour should_retry")
  fun unknownMethodFailsBeforeTheTaskRuns() {
    for (kind in kinds) {
      for (retry in listOf(false, true)) {
        for (name in names) {
          Ran.reset()
          LogSender.messages.clear()

          val (result, asked) = kind.run(this, name, null, retry)

          failed(result, retry)
          assertEquals("Task cannot resume with next_method \"$name\"", (result as? TaskState)?.error ?: (result as RetryTask).error)
          assertEquals(0, Ran.constructed.get(), "${kind.name}: constructed")
          assertEquals(0, Ran.executed.get(), "${kind.name} $name")
          assertEquals(emptyList<String>(), asked.requests, "${kind.name}: nothing is asked of Airflow")
          assertEquals(emptyList<String>(), stepsLogged(), "${kind.name}: no step ran")
          val line = logged("Task cannot resume a deferral").single()
          assertEquals(Level.ERROR, line.level)
          assertEquals(name, line.arguments["next_method"])
          assertEquals("Task cannot resume with next_method \"$name\"", line.arguments["error"])
        }
      }
    }
  }

  @Test
  @DisplayName("Should never construct the class of a task that Airflow resumed")
  fun theConstructorNeverRuns() {
    val (result, _) = run(bundleOf(TaskDef("t", ThrowingConstructor::class.java)), details("t", "execute_complete"))

    assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    assertEquals(0, Ran.constructed.get())
  }

  @Test
  @DisplayName("Should send no request to resolve the arguments of a mapped instance, and call none of its map callables")
  fun mappedInstanceIsRefusedBeforeItsArgumentsResolve() {
    val kind = kinds.single { it.name == "a mapped instance" }

    val (result, asked) = kind.run(this, "execute_complete", null, false)

    assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    assertEquals(emptyList<String>(), asked.requests)
  }

  // ---- a failed trigger ----

  @Test
  @DisplayName("Should fail with the trigger's error, and log its traceback, for __fail__")
  fun failedTrigger() {
    val cases =
      listOf<Pair<Map<String, Any?>?, Pair<String, List<String>?>>>(
        null to ("Unknown" to null),
        mapOf<String, Any?>() to ("Unknown" to null),
        mapOf<String, Any?>("error" to "the trigger timed out") to ("the trigger timed out" to null),
        mapOf<String, Any?>("traceback" to listOf("line 1", "line 2")) to ("Unknown" to listOf("line 1", "line 2")),
        mapOf<String, Any?>("error" to "boom", "traceback" to listOf("a", "b")) to ("boom" to listOf("a", "b")),
      )
    for ((kwargs, expected) in cases) {
      for (retry in listOf(false, true)) {
        LogSender.messages.clear()

        val (result, _) = run(bundleOf(TaskDef("t", CountedTask::class.java)), details("t", "__fail__", kwargs, retry))

        failed(result, retry)
        assertEquals(0, Ran.executed.get())
        assertEquals(expected.first, logged("Task cannot resume a deferral").single().arguments["error"], "$kwargs")
        assertEquals(
          expected.second?.let { listOf("Trigger failed:\n${it.joinToString("\n")}") } ?: emptyList<String>(),
          LogSender.messages.filter { it.event.startsWith("Trigger failed:") }.map { it.event },
          "$kwargs",
        )
      }
    }
  }

  // ---- a task that is a TriggerDagRun keeps its own resume ----

  @Test
  @DisplayName("Should leave the resume of a TriggerDagRun task as it was")
  fun triggerDagRunKeepsItsResume() {
    val trigger = TriggerDagRun("downstream")
    for (retry in listOf(false, true)) {
      for ((next, kwargs) in listOf<Pair<String, Map<String, Any?>?>>("foo" to null, "__fail__" to mapOf("error" to "boom"))) {
        val def = TaskDef("t", trigger)
        val details = details("t", next, kwargs, retry)
        val viaRunner = TaskRunner.runTask(bundleOf(def), details, Client(details, Asked()))
        val direct = TriggerRunner.run(trigger, details, Client(details, Asked()))

        failed(viaRunner, retry)
        assertEquals(direct.javaClass, viaRunner.javaClass)
        assertTrue(logged("Task cannot resume a deferral").isEmpty())
      }
    }
  }

  @Test
  @DisplayName("Should fail a task that was a TriggerDagRun when it deferred and is a function task now")
  fun aTriggerThatBecameATask() {
    // The task instance deferred under a build where "t" was a TriggerDagRun, and resumes into one where it is a task.
    val (result, _) = run(bundleOf(TaskDef("t", CountedTask::class.java)), details("t", "execute_complete", mapOf("event" to "anything")))

    assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    assertEquals(0, Ran.constructed.get())
  }

  private fun stepsLogged() = LogSender.messages.filter { it.event == "Operator step" }.map { it.arguments["step"] as String }
}
