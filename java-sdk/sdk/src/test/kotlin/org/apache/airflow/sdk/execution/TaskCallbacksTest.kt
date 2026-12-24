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

import io.ktor.network.sockets.InetSocketAddress
import io.ktor.utils.io.ByteChannel
import io.ktor.utils.io.readByteArray
import io.ktor.utils.io.writeByteArray
import kotlinx.coroutines.runBlocking
import org.apache.airflow.sdk.AirflowSkipException
import org.apache.airflow.sdk.Bundle
import org.apache.airflow.sdk.Callback
import org.apache.airflow.sdk.CallbackContext
import org.apache.airflow.sdk.CallbackSource
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.CoordinatorServer
import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.FakeXComTransport
import org.apache.airflow.sdk.OperatorFixtures
import org.apache.airflow.sdk.Task
import org.apache.airflow.sdk.TaskDef
import org.apache.airflow.sdk.TriggerDagRun
import org.apache.airflow.sdk.execution.comm.DeferTask
import org.apache.airflow.sdk.execution.comm.GetVariable
import org.apache.airflow.sdk.execution.comm.OKResponse
import org.apache.airflow.sdk.execution.comm.RescheduleTask
import org.apache.airflow.sdk.execution.comm.RetryTask
import org.apache.airflow.sdk.execution.comm.SetXCom
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.comm.SucceedTask
import org.apache.airflow.sdk.execution.comm.TaskStarted
import org.apache.airflow.sdk.execution.comm.TaskState
import org.apache.airflow.sdk.execution.comm.VariableResult
import org.apache.airflow.sdk.internal.OperatorBuilder
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.msgpack.core.MessagePack
import java.io.ByteArrayOutputStream
import java.util.Collections
import java.util.concurrent.TimeUnit
import kotlin.concurrent.thread
import org.apache.airflow.sdk.Client as SdkClient

/** What the tasks and callbacks of these tests did, in order, and the frames the supervisor read, among them. */
private val EVENTS: MutableList<String> = Collections.synchronizedList(mutableListOf())

/** The contexts that the callbacks of a run were given, by the callback's name. */
private val SEEN: MutableMap<String, CallbackContext> = Collections.synchronizedMap(linkedMapOf())

class CbOkTask : Task {
  override fun execute(
    context: Context,
    client: SdkClient,
  ) {
    EVENTS += "execute"
  }
}

class CbBoomTask : Task {
  override fun execute(
    context: Context,
    client: SdkClient,
  ): Unit = throw IllegalStateException("boom")
}

class CbSilentTask : Task {
  override fun execute(
    context: Context,
    client: SdkClient,
  ): Unit = throw IllegalStateException()
}

class CbSurrogateTask : Task {
  override fun execute(
    context: Context,
    client: SdkClient,
  ): Unit = throw IllegalStateException("bad \uD800 text")
}

class CbCauseTask : Task {
  override fun execute(
    context: Context,
    client: SdkClient,
  ): Unit = throw RuntimeException("outer", IllegalStateException("inner"))
}

class CbSkipTask : Task {
  override fun execute(
    context: Context,
    client: SdkClient,
  ): Unit = throw AirflowSkipException("not today")
}

/** A task that records whether the thread that runs its body is interrupted. */
class CbFlagTask : Task {
  override fun execute(
    context: Context,
    client: SdkClient,
  ) {
    EVENTS += "flag:${Thread.currentThread().isInterrupted}"
  }
}

private fun recording(name: String) =
  Callback { context, _ ->
    EVENTS += name
    SEEN[name] = context
  }

/** A task that has every callback type recording itself under its own name. */
private fun allCallbacks(task: Class<out Task>): TaskDef =
  TaskDef("t", task)
    .onExecuteCallback(recording("onExecute"))
    .onSuccessCallback(recording("onSuccess"))
    .onFailureCallback(recording("onFailure"))
    .onRetryCallback(recording("onRetry"))
    .onSkippedCallback(recording("onSkipped"))

private fun okReply(id: Int): ByteArray = Frame.encodeRequest(id, OKResponse()).flatMap { it.toByteArray().toList() }.toByteArray()

private fun nilReply(id: Int): ByteArray {
  val out = ByteArrayOutputStream()
  MessagePack.newDefaultPacker(out).use { packer ->
    packer.packArrayHeader(2)
    packer.packInt(id)
    packer.packNil()
  }
  return out.toByteArray()
}

private fun refusal(id: Int): ByteArray {
  val out = ByteArrayOutputStream()
  MessagePack.newDefaultPacker(out).use { packer ->
    packer.packArrayHeader(3)
    packer.packInt(id)
    packer.packNil()
    packer.packMapHeader(3)
    packer.packString("type").packString("ErrorResponse")
    packer.packString("error").packString("API_SERVER_ERROR")
    packer.packString("detail").packMapHeader(1)
    packer.packString("status_code").packInt(404)
  }
  return out.toByteArray()
}

private fun variableReply(id: Int): ByteArray =
  Frame
    .encodeRequest(
      id,
      VariableResult().also {
        it.key = "k"
        it.value = "v"
      },
    ).flatMap { it.toByteArray().toList() }
    .toByteArray()

/** What a supervisor saw of one run of the runtime. */
private class Trace(
  val frames: MutableList<Any?> = Collections.synchronizedList(mutableListOf()),
) {
  val names get() = frames.map { it?.javaClass?.simpleName }
}

@Timeout(value = 60, unit = TimeUnit.SECONDS)
class TaskCallbacksTest {
  @AfterEach
  fun clean() {
    EVENTS.clear()
    SEEN.clear()
    LogSender.messages.clear()
    Thread.interrupted()
  }

  /**
   * Runs the runtime of [bundle] for [details] through the server, with a thread that plays the supervisor: it sends
   * the start-up details, takes `TaskStarted` as [startedReply] says, acknowledges the state, and answers any other
   * request with [answer]. Every frame it reads goes in the trace and in [EVENTS] as `frame:<type>`.
   */
  private fun serve(
    bundle: Bundle,
    details: StartupDetails,
    startedReply: (Int) -> ByteArray = ::okReply,
    answer: (Int, Any?) -> ByteArray = { id, _ -> nilReply(id) },
  ): Trace {
    val toServer = ByteChannel(autoFlush = true)
    val fromServer = ByteChannel(autoFlush = true)
    val comm = CoordinatorComm(toServer, fromServer)
    val server = CoordinatorServer(InetSocketAddress("localhost", 0), InetSocketAddress("localhost", 0))
    val trace = Trace()
    val supervisor =
      thread(isDaemon = true) {
        runBlocking {
          fun frameBytes() = Frame.encodeRequest(2, details).flatMap { it.toByteArray().toList() }.toByteArray()
          toServer.writeByteArray(Frame.lengthPrefix(frameBytes().size.toUInt()))
          toServer.writeByteArray(frameBytes())
          try {
            while (true) {
              val prefix = fromServer.readByteArray(4)
              val frame = CoordinatorComm.decode(fromServer.readByteArray(Frame.parseLengthPrefix(prefix).toInt()))
              trace.frames += frame.body
              EVENTS += "frame:${frame.body?.javaClass?.simpleName}"
              val reply =
                when (frame.body) {
                  is TaskStarted -> startedReply(frame.id)
                  is SucceedTask, is TaskState, is RetryTask -> nilReply(frame.id)
                  else -> answer(frame.id, frame.body)
                }
              toServer.writeByteArray(Frame.lengthPrefix(reply.size.toUInt()))
              toServer.writeByteArray(reply)
            }
          } catch (e: Exception) {
            // The test closed the channels: the runtime is done.
          }
        }
      }
    try {
      runBlocking { server.dispatchTask(bundle, comm) }
    } finally {
      fromServer.close()
      toServer.close()
      supervisor.join(10_000)
      comm.close()
    }
    return trace
  }

  private fun bundleOf(vararg tasks: TaskDef) = Bundle(listOf(DagDef("test_dag").also { dag -> tasks.forEach { dag.addTask(it) } }))

  private fun run(
    task: TaskDef,
    shouldRetry: Boolean = false,
    startedReply: (Int) -> ByteArray = ::okReply,
    answer: (Int, Any?) -> ByteArray = { id, _ -> nilReply(id) },
  ): Trace = serve(bundleOf(task), operatorDetails(task.id, shouldRetry = shouldRetry), startedReply, answer)

  // The order of a run.

  @Test
  @DisplayName("Should send TaskStarted first, run onExecute before the task, and run onSuccess only after the state was sent")
  fun ordersASuccessfulRun() {
    val trace = run(allCallbacks(CbOkTask::class.java))
    assertEquals(listOf("frame:TaskStarted", "onExecute", "execute", "frame:SucceedTask", "onSuccess"), EVENTS.toList())
    assertEquals(listOf("TaskStarted", "SucceedTask"), trace.names)
  }

  @Test
  @DisplayName("Should run only the list of the state the task ended in, with the error of a failure and of a retry")
  fun runsOnlyTheListOfTheState() {
    fun ran(
      task: Class<out Task>,
      shouldRetry: Boolean = false,
    ): List<String> {
      EVENTS.clear()
      SEEN.clear()
      run(allCallbacks(task), shouldRetry)
      return EVENTS.filter { !it.startsWith("frame:") }
    }
    assertEquals(listOf("onExecute", "execute", "onSuccess"), ran(CbOkTask::class.java))
    assertEquals(listOf("onExecute", "onFailure"), ran(CbBoomTask::class.java))
    assertEquals("boom", SEEN["onFailure"]!!.error)
    assertEquals(listOf("onExecute", "onRetry"), ran(CbBoomTask::class.java, shouldRetry = true))
    assertEquals("boom", SEEN["onRetry"]!!.error)
    assertEquals(listOf("onExecute", "onSkipped"), ran(CbSkipTask::class.java))
    assertNull(SEEN["onSkipped"]!!.error)
  }

  @Test
  @DisplayName("Should give a callback the task's own context: the task instance with its Dag run, and no Dag run, reason or deadline")
  fun contextOfATaskCallback() {
    run(allCallbacks(CbOkTask::class.java))
    val context = SEEN["onSuccess"]!!
    assertEquals(CallbackSource.TASK, context.source)
    assertEquals(listOf("test_dag", "t", 1), listOf(context.ti!!.dagRun!!.dagId, context.ti!!.taskId, context.ti!!.tryNumber))
    assertNull(context.dagRun)
    assertNull(context.error)
    assertNull(context.reason)
    assertNull(context.deadline)
    assertEquals(SEEN["onExecute"]!!.ti!!.taskId, context.ti!!.taskId)
  }

  @Test
  @DisplayName("Should report the error of a failure as its message, its class name when it has none, and with lone surrogates replaced")
  fun errorTextOfAFailure() {
    fun errorOf(task: Class<out Task>): String? {
      SEEN.clear()
      run(allCallbacks(task))
      return SEEN["onFailure"]!!.error
    }
    assertEquals("boom", errorOf(CbBoomTask::class.java))
    assertEquals("java.lang.IllegalStateException", errorOf(CbSilentTask::class.java))
    assertEquals("bad � text", errorOf(CbSurrogateTask::class.java))
    assertEquals("outer", errorOf(CbCauseTask::class.java))
  }

  @Test
  @DisplayName("Should not fail the task when onExecute throws, and run the next onExecute function")
  fun survivesAFailingOnExecute() {
    val task =
      TaskDef("t", CbOkTask::class.java)
        .onExecuteCallback(Callback { _, _ -> throw IllegalStateException("onExecute broke") }, recording("second"))
        .onSuccessCallback(recording("onSuccess"))
    val trace = run(task)
    assertEquals(listOf("TaskStarted", "SucceedTask"), trace.names)
    assertEquals(listOf("frame:TaskStarted", "second", "execute", "frame:SucceedTask", "onSuccess"), EVENTS.toList())
    assertEquals("Failed to run task callback", LogSender.messages.single { it.arguments["callback"] == "on_execute_callback" }.event)
  }

  @Test
  @DisplayName("Should run the later callbacks and keep the state when an after-result callback throws, and log it")
  fun survivesAFailingAfterResultCallback() {
    val task =
      TaskDef("t", CbOkTask::class.java).onSuccessCallback(
        Callback { _, _ -> throw IllegalStateException("callback broke") },
        recording("second"),
      )
    val trace = run(task)
    assertEquals(listOf("TaskStarted", "SucceedTask"), trace.names)
    assertEquals(listOf("frame:TaskStarted", "execute", "frame:SucceedTask", "second"), EVENTS.toList())
    val failed =
      LogSender.messages.single {
        it.event == "Failed to run task callback" && it.arguments["callback"] == "on_success_callback"
      }
    assertTrue((failed.arguments["trace"] as String).contains("callback broke"))
  }

  @Test
  @DisplayName("Should let an after-result callback use the task's own client after the state was sent")
  fun usesTheTaskClientAfterTheState() {
    var value: Any? = null
    val task =
      TaskDef("t", CbOkTask::class.java).onSuccessCallback(
        Callback { _, client ->
          value = client.getVariable("k")
          client.setXCom("after", "pushed")
        },
      )
    val trace = run(task, answer = { id, body -> if (body is GetVariable) variableReply(id) else nilReply(id) })
    assertEquals("v", value)
    assertEquals(listOf("TaskStarted", "SucceedTask", "GetVariable", "SetXCom"), trace.names)
    val push = trace.frames.last() as SetXCom
    assertEquals(listOf("after", "test_dag", "t"), listOf(push.key, push.dagId, push.taskId))
  }

  @Test
  @DisplayName("Should clear the interrupt flag that an after-result callback leaves, so the JVM does not fail after the state")
  fun clearsAnInterruptLeftBehind() {
    val task = TaskDef("t", CbOkTask::class.java).onSuccessCallback(Callback { _, _ -> Thread.currentThread().interrupt() })
    run(task)
    assertTrue(!Thread.currentThread().isInterrupted, "the flag is cleared")
    assertEquals(1, LogSender.messages.count { it.event.startsWith("Cleared the interrupt flag that a task callback") })
  }

  @Test
  @DisplayName("Should run the task body without the interrupt flag that an onExecute function left, and log it")
  fun clearsAnInterruptOfOnExecute() {
    val task = TaskDef("t", CbFlagTask::class.java).onExecuteCallback(Callback { _, _ -> Thread.currentThread().interrupt() })
    val trace = run(task)
    assertEquals(listOf("TaskStarted", "SucceedTask"), trace.names)
    assertEquals(listOf("frame:TaskStarted", "flag:false", "frame:SucceedTask"), EVENTS.toList())
    assertEquals(
      "on_execute_callback",
      LogSender.messages.single { it.event == "Cleared the interrupt flag that a task callback left on its thread" }.arguments["callback"],
    )
  }

  @Test
  @DisplayName("Should log and not throw when the task callbacks cannot be set up, so the state that was sent stands")
  fun survivesASetupFailure() {
    val bundle = bundleOf(allCallbacks(CbOkTask::class.java))
    val details = operatorDetails("t").also { it.startDate = null }
    TaskRunner.runResultCallbacks(bundle, details, SdkClient(details, HostFake()), TaskResult.failed("x"))
    assertEquals(emptyList<String>(), EVENTS.toList())
    val logged = LogSender.messages.single { it.event == "Failed to run the task callbacks" }
    assertTrue((logged.arguments["trace"] as String).contains("StartupDetails has no start_date"))
  }

  @Test
  @DisplayName("Should run nothing and send no TaskStarted for a task the bundle does not have")
  fun removedTaskRunsNothing() {
    val bundle = bundleOf(allCallbacks(CbOkTask::class.java))
    val trace = serve(bundle, operatorDetails("missing"))
    assertEquals(listOf("TaskState"), trace.names)
    assertEquals(TaskState.State.REMOVED, (trace.frames.single() as TaskState).state)
    assertEquals(listOf("frame:TaskState"), EVENTS.toList())
  }

  @Test
  @DisplayName("Should send no TaskStarted and run no callback for a task handler of a Python Dag")
  fun taskHandlerSendsNothingExtra() {
    val bundle = Bundle()
    bundle.taskHandlers["test_dag"] =
      DagDef("test_dag").addTask(TaskDef("t", CbOkTask::class.java).onSuccessCallback(recording("onSuccess")))
    val trace = serve(bundle, operatorDetails("t"))
    assertEquals(listOf("SucceedTask"), trace.names)
    assertEquals(listOf("execute", "frame:SucceedTask"), EVENTS.toList())
  }

  @Test
  @DisplayName("Should run the task when the supervisor refuses TaskStarted, and log it once at info")
  fun runsWhenTaskStartedIsRefused() {
    val trace = run(allCallbacks(CbOkTask::class.java), startedReply = ::refusal)
    assertEquals(listOf("TaskStarted", "SucceedTask"), trace.names)
    assertEquals(listOf("frame:TaskStarted", "onExecute", "execute", "frame:SucceedTask", "onSuccess"), EVENTS.toList())
    val refused = LogSender.messages.filter { it.event == "Supervisor did not take TaskStarted" }
    assertEquals(1, refused.size)
    assertEquals("INFO", refused.single().level.name)
  }

  // The state that each result runs.

  @Test
  @DisplayName("Should run nothing after a removed, deferred or rescheduled state")
  fun statesWithoutCallbacks() {
    val task = allCallbacks(CbOkTask::class.java)
    val bundle = bundleOf(task)
    val details = operatorDetails("t")
    val client = SdkClient(details, HostFake())
    for (result in listOf<Any>(TaskState().also { it.state = TaskState.State.REMOVED }, DeferTask(), RescheduleTask())) {
      TaskRunner.runResultCallbacks(bundle, details, client, result)
    }
    assertEquals(emptyList<String>(), EVENTS.toList())
    TaskRunner.runResultCallbacks(bundle, details, client, TaskResult.failed("x"))
    TaskRunner.runResultCallbacks(bundle, details, client, TaskResult.retry("y"))
    assertEquals(listOf("onFailure", "onRetry"), EVENTS.toList())
    assertEquals(listOf("x", "y"), listOf(SEEN["onFailure"]!!.error, SEEN["onRetry"]!!.error))
  }

  @Test
  @DisplayName("Should run onExecute before a TriggerDagRun task acts, and again when it resumes after a deferral")
  fun onExecuteRunsForATriggerTaskAndItsResume() {
    fun run(configure: (StartupDetails) -> Unit = {}): Any {
      EVENTS.clear()
      val task =
        TaskDef(
          "trigger",
          TriggerDagRun("downstream").config("wait_for_completion", true),
        ).onExecuteCallback(recording("onExecute"))
      val details = operatorDetails("trigger").also(configure)
      return TaskRunner.runTask(bundleOf(task), details, SdkClient(details, FakeXComTransport()))
    }
    // The first start triggers the run, which this fake supervisor does not serve: the task fails after onExecute ran.
    assertInstanceOf(TaskState::class.java, run())
    assertEquals(listOf("onExecute"), EVENTS.toList())
    val event = listOf("unused", mapOf("run_ids" to listOf("r1"), "r1" to "success"))
    val resumed =
      run {
        it.tiContext.nextMethod = "execute_complete"
        it.tiContext.nextKwargs = mapOf("event" to event)
      }
    assertInstanceOf(SucceedTask::class.java, resumed)
    assertEquals(listOf("onExecute"), EVENTS.toList())
  }

  @Test
  @DisplayName("Should log the onExecute step only for a task with a function, between preExecute and execute")
  fun onExecuteStepIsLoggedOnlyWhenItRuns() {
    fun steps(def: TaskDef): List<String> {
      OperatorFixtures.reset()
      LogSender.messages.clear()
      val details = operatorDetails(def.id)
      TaskRunner.runTask(bundleOf(def), details, SdkClient(details, OperatorTransport()))
      return stepsLogged()
    }
    val operator = { OperatorBuilder.of<Any?>(OperatorFixtures.Scripted::class.java, "Scripted").build() }
    assertEquals(
      listOf("resolve", "construct", "preExecute", "execute", "postExecute", "push"),
      steps(TaskDef("t", operator())),
    )
    assertEquals(
      listOf("resolve", "construct", "preExecute", "onExecute", "execute", "postExecute", "push"),
      steps(TaskDef("t", operator()).onExecuteCallback(recording("onExecute"))),
    )
    assertEquals(
      listOf("resolve", "construct", "onExecute", "execute"),
      steps(TaskDef("t", CbOkTask::class.java).onExecuteCallback(recording("x"))),
    )
  }
}

/** A supervisor that serves nothing: the callbacks above never call it. */
private class HostFake(
  base: FakeXComTransport = FakeXComTransport(),
) : org.apache.airflow.sdk.execution.Client by base
