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
import org.apache.airflow.sdk.Callback
import org.apache.airflow.sdk.CallbackContext
import org.apache.airflow.sdk.CallbackFixtures
import org.apache.airflow.sdk.CallbackSource
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.DeadlineAlert
import org.apache.airflow.sdk.FakeXComTransport
import org.apache.airflow.sdk.Task
import org.apache.airflow.sdk.TaskDef
import org.apache.airflow.sdk.deadline.Deadlines
import org.apache.airflow.sdk.execution.comm.ConnectionResult
import org.apache.airflow.sdk.execution.comm.DagCallbackStartupDetails
import org.apache.airflow.sdk.execution.comm.DeadlineCallbackStartupDetails
import org.apache.airflow.sdk.execution.comm.TaskCallbackStartupDetails
import org.apache.airflow.sdk.execution.comm.VariableResult
import org.apache.airflow.sdk.python.Python
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import java.time.Duration
import java.time.OffsetDateTime
import java.util.UUID
import java.util.concurrent.TimeUnit
import org.apache.airflow.sdk.Client as SdkClient

class CallbackTestTask : Task {
  override fun execute(
    context: Context,
    client: SdkClient,
  ) = Unit
}

/** What the supervisor hosting a callback serves: reads of Variables, Connections and XComs. Other calls are recorded. */
private class HostClient(
  val base: FakeXComTransport = FakeXComTransport(mapOf("up" to "from-up")),
) : Client by base {
  val calls = mutableListOf<String>()

  override fun getVariable(key: String): VariableResult? {
    calls += "getVariable:$key"
    return VariableResult().also {
      it.key = key
      it.value = "v-$key"
    }
  }

  override fun getConnection(id: String): ConnectionResult {
    calls += "getConnection:$id"
    return ConnectionResult().also {
      it.connId = id
      it.connType = "http"
    }
  }

  override fun getXCom(
    key: String,
    dagId: String,
    taskId: String,
    runId: String,
    mapIndex: Int?,
    includePriorDates: Boolean,
  ): org.apache.airflow.sdk.execution.comm.XComResult {
    calls += "getXCom:$key:$dagId:$taskId:$runId:$mapIndex"
    return base.getXCom(key, dagId, taskId, runId, mapIndex, includePriorDates)
  }

  override fun setVariable(
    key: String,
    value: String,
    description: String?,
  ) {
    calls += "setVariable"
  }

  override fun deleteVariable(key: String) {
    calls += "deleteVariable"
  }

  override fun setXCom(
    key: String,
    value: Any?,
    dagId: String,
    taskId: String,
    runId: String,
    mapIndex: Int,
  ) {
    calls += "setXCom"
  }

  override fun setTaskStateStore(
    tiId: UUID,
    key: String,
    value: Any,
    expiresAt: OffsetDateTime?,
  ) {
    calls += "setTaskStateStore"
  }

  override fun getTaskStateStore(
    tiId: UUID,
    key: String,
  ): org.apache.airflow.sdk.execution.comm.TaskStateStoreResult? {
    calls += "getTaskStateStore"
    return null
  }

  override fun deleteTaskStateStore(
    tiId: UUID,
    key: String,
  ) {
    calls += "deleteTaskStateStore"
  }

  override fun clearTaskStateStore(tiId: UUID) {
    calls += "clearTaskStateStore"
  }
}

private const val RUN = "scheduled__2026-03-31T00:00:00+00:00"
private val FIRST_TIME = "2026-03-31T00:00:00Z"

private fun dagRunMap(
  dagId: String = "d",
  runId: String = RUN,
): Map<String, Any?> =
  mapOf(
    "dag_id" to dagId,
    "run_id" to runId,
    "logical_date" to FIRST_TIME,
    "run_after" to FIRST_TIME,
    "run_type" to "scheduled",
    "state" to "running",
    "conf" to mapOf("k" to "v"),
    "clear_number" to 2,
    "note" to "a note",
  )

private fun base(type: String): MutableMap<String, Any?> =
  linkedMapOf(
    "type" to type,
    "dag_rel_path" to "d.py",
    "bundle_info" to mapOf("name" to "b", "version" to "1"),
    "start_date" to FIRST_TIME,
    "dag_id" to "d",
    "run_id" to RUN,
    "sentry_integration" to "",
  )

/** The wire form of a task callback request, as the supervisor sends it. */
private fun taskRequest(
  state: String? = "failed",
  error: String? = "boom",
  tiContext: Map<String, Any?>? =
    mapOf("dag_run" to dagRunMap(), "max_tries" to 3, "start_date" to "2026-03-31T02:00:05+02:00", "expanded_ti_count" to 4),
  taskId: String = "t",
  dagId: String = "d",
  mapIndex: Int? = -1,
  tryNumber: Int? = 2,
  id: String? = "0194c5e5-4d4a-7000-8000-000000000001",
): Map<String, Any?> =
  base("TaskCallbackStartupDetails").also {
    it["ti"] =
      linkedMapOf<String, Any?>(
        "id" to id,
        "task_id" to taskId,
        "dag_id" to dagId,
        "run_id" to RUN,
        "try_number" to tryNumber,
        "dag_version_id" to "0194c5e5-4d4a-7000-8000-000000000002",
        "map_index" to mapIndex,
      )
    if (tiContext != null) it["ti_context"] = tiContext
    if (state != null) it["state"] = state
    if (error != null) it["error"] = error
  }

private fun dagRequest(
  state: String? = "failed",
  dagRun: Map<String, Any?>? = dagRunMap(),
  reason: String? = "task_failure",
  dagId: String = "d",
): Map<String, Any?> =
  base("DagCallbackStartupDetails").also {
    it["dag_id"] = dagId
    if (dagRun != null) it["dag_run"] = dagRun
    if (state != null) it["state"] = state
    if (reason != null) it["reason"] = reason
  }

private fun deadlineRequest(
  path: String = "org.example.Reports.escalate",
  dagId: String = "d",
  dagRun: Map<String, Any?>? = dagRunMap(),
): Map<String, Any?> =
  base("DeadlineCallbackStartupDetails").also {
    it["dag_id"] = dagId
    it["path"] = path
    if (dagRun != null) it["dag_run"] = dagRun
    it["deadline"] = mapOf("id" to "0194c5e5-4d4a-7000-8000-000000000003", "deadline_time" to "2026-03-31T01:00:00+02:00")
  }

/** What the supervisor sends, read the way the server reads a frame. */
private fun decode(request: Map<String, Any?>): Any = Frame.decodeBody(RawFrame(0, request, null))!!

private fun logged(event: String) = LogSender.messages.filter { it.event == event }

@Timeout(value = 60, unit = TimeUnit.SECONDS)
class CallbackRunnerTest {
  @AfterEach
  fun clean() {
    LogSender.messages.clear()
    // A test of an interrupt leaves the flag on this thread.
    Thread.interrupted()
  }

  private fun task(vararg callbacks: Pair<String, Callback>): TaskDef =
    TaskDef("t", CallbackTestTask::class.java).also { def ->
      callbacks.forEach { (type, callback) ->
        when (type) {
          "failure" -> def.onFailureCallback(callback)
          "retry" -> def.onRetryCallback(callback)
          else -> error(type)
        }
      }
    }

  private fun run(
    bundle: Bundle,
    request: Map<String, Any?>,
    host: HostClient = HostClient(),
  ): HostClient {
    LogSender.messages.clear()
    runCallbacks(bundle, decode(request), host)
    return host
  }

  private fun failure(
    bundle: Bundle,
    request: Map<String, Any?>,
  ): String? {
    LogSender.messages.clear()
    return assertThrows(CallbackRunFailed::class.java) { runCallbacks(bundle, decode(request), HostClient()) }.message
  }

  private fun taskBundle(vararg callbacks: Pair<String, Callback>) = Bundle(listOf(DagDef("d").addTask(task(*callbacks))))

  // Decoding: the three requests, as the supervisor's frame has them.

  @Test
  @DisplayName("Should decode the three callback requests with the generated decoder")
  fun decodesTheThreeRequests() {
    val task = decode(taskRequest(state = "up_for_retry"))
    assertInstanceOf(TaskCallbackStartupDetails::class.java, task)
    assertEquals(TaskCallbackStartupDetails.State.UP_FOR_RETRY, (task as TaskCallbackStartupDetails).state)
    assertEquals("boom", task.error)
    assertTrue(task.tiContext is Map<*, *>)
    val dag = decode(dagRequest(state = "success"))
    assertInstanceOf(DagCallbackStartupDetails::class.java, dag)
    assertEquals(DagCallbackStartupDetails.State.SUCCESS, (dag as DagCallbackStartupDetails).state)
    val deadline = decode(deadlineRequest())
    assertInstanceOf(DeadlineCallbackStartupDetails::class.java, deadline)
    assertEquals("org.example.Reports.escalate", (deadline as DeadlineCallbackStartupDetails).path)
    assertEquals(UUID.fromString("0194c5e5-4d4a-7000-8000-000000000003"), deadline.deadline.id)
  }

  // Which functions run, in what order, and what a failure does.

  @Test
  @DisplayName("Should run the retry functions of a task for a retry and the failure ones for a failure, and none else")
  fun selectsTheListOfATask() {
    val ran = mutableListOf<String>()
    val bundle = taskBundle("failure" to Callback { _, _ -> ran += "failure" }, "retry" to Callback { _, _ -> ran += "retry" })
    run(bundle, taskRequest(state = "failed"))
    run(bundle, taskRequest(state = "up_for_retry"))
    assertEquals(listOf("failure", "retry"), ran)
  }

  @Test
  @DisplayName("Should run the success functions of a Dag for success and the failure ones for failure")
  fun selectsTheListOfADag() {
    val ran = mutableListOf<String>()
    val dag =
      DagDef("d")
        .onSuccessCallback(Callback { _, _ -> ran += "success" })
        .onFailureCallback(Callback { _, _ -> ran += "failure" })
    run(Bundle(listOf(dag)), dagRequest(state = "success"))
    run(Bundle(listOf(dag)), dagRequest(state = "failed"))
    assertEquals(listOf("success", "failure"), ran)
  }

  @Test
  @DisplayName("Should run the functions in the order they were added, across calls")
  fun keepsOrder() {
    val ran = mutableListOf<Int>()
    val dag =
      DagDef("d")
        .onFailureCallback(Callback { _, _ -> ran += 1 }, Callback { _, _ -> ran += 2 })
        .onFailureCallback(Callback { _, _ -> ran += 3 })
    run(Bundle(listOf(dag)), dagRequest())
    assertEquals(listOf(1, 2, 3), ran)
  }

  @Test
  @DisplayName("Should run the later functions after one throws, then fail the run, and log the failed one by name")
  fun runsTheRestAfterAFailure() {
    val ran = mutableListOf<String>()
    val dag =
      DagDef("d").onFailureCallback(
        Callback { _, _ -> ran += "page" },
        Callback { _, _ -> throw IllegalStateException("cannot notify") },
        Callback { _, _ -> ran += "notifyTeam" },
      )
    val message = failure(Bundle(listOf(dag)), dagRequest())
    assertEquals(listOf("page", "notifyTeam"), ran)
    assertEquals("1 of 3 callback functions did not complete", message)
    val failed = logged("Callback failed").single()
    assertEquals("dag", failed.arguments["source"])
    assertTrue((failed.arguments["name"] as String).contains("CallbackRunnerTest"), failed.arguments["name"].toString())
    assertTrue((failed.arguments["trace"] as String).contains("cannot notify"))
    assertEquals(1, logged("Callbacks finished").single().arguments["failed"])
  }

  @Test
  @DisplayName("Should treat a throwable that is not an exception as a failed function and run the rest")
  fun survivesAnError() {
    val ran = mutableListOf<String>()
    val dag =
      DagDef("d").onFailureCallback(
        Callback { _, _ -> throw AssertionError("not an exception") },
        Callback { _, _ -> ran += "after" },
      )
    assertEquals("1 of 2 callback functions did not complete", failure(Bundle(listOf(dag)), dagRequest()))
    assertEquals(listOf("after"), ran)
  }

  @Test
  @DisplayName("Should stop at an interrupt, not start the rest, and keep the thread interrupted")
  fun stopsAtAnInterrupt() {
    val ran = mutableListOf<String>()
    val dag =
      DagDef("d").onFailureCallback(
        Callback { _, _ -> ran += "first" },
        Callback { _, _ -> throw InterruptedException("stop") },
        Callback { _, _ -> ran += "third" },
      )
    assertEquals("2 of 3 callback functions did not complete", failure(Bundle(listOf(dag)), dagRequest()))
    assertEquals(listOf("first"), ran)
    assertEquals(1, logged("Callbacks stopped by an interrupt").single().arguments["not_started"])
    assertTrue(Thread.currentThread().isInterrupted)
  }

  @Test
  @DisplayName("Should succeed with an info line when there is no function to run, including when only a Python reference is declared")
  fun nothingToRun() {
    val bundle =
      Bundle(listOf(DagDef("d").addTask(task()).onFailureCallback(Python.callbackRef("my_plugin.alerts.page", emptyMap<String, Any?>()))))
    run(bundle, dagRequest())
    assertEquals(1, logged("No callback function to run").size)
    run(bundle, taskRequest())
    assertEquals(1, logged("No callback function to run").size)
    run(bundle, taskRequest(state = "up_for_retry"))
    assertEquals(0, logged("Callback failed").size)
  }

  // What is not in the bundle.

  @Test
  @DisplayName("Should fail a request for a Dag, a task or a deadline function the bundle does not have, with the reason")
  fun refusesWhatTheBundleLacks() {
    val bundle = taskBundle("failure" to Callback { _, _ -> })
    assertEquals("Dag 'other' is not registered in this bundle", failure(bundle, dagRequest(dagId = "other")))
    assertEquals("Task 'x' is not a task of Dag 'd' in this bundle", failure(bundle, taskRequest(taskId = "x")))
    assertEquals("Task 't' is not a task of Dag 'other' in this bundle", failure(bundle, taskRequest(dagId = "other")))
    assertEquals(
      "Dag 'd' has no deadline alert that calls a function named 'org.example.Reports.escalate'",
      failure(bundle, deadlineRequest()),
    )
    assertEquals("Dag 'other' is not registered in this bundle", failure(bundle, deadlineRequest(dagId = "other")))
    assertEquals(
      listOf("Cannot run the callbacks"),
      LogSender.messages.map { it.event }.filter { it.startsWith("Cannot") },
    )
  }

  @Test
  @DisplayName("Should fail a request for a task of a Dag the Python file owns, which has no callbacks")
  fun refusesATaskHandler() {
    val bundle = Bundle()
    bundle.taskHandlers["d"] = DagDef("d").addTask(task("failure" to Callback { _, _ -> error("must not run") }))
    assertEquals("Task 't' is not a task of Dag 'd' in this bundle", failure(bundle, taskRequest()))
    assertEquals("Dag 'd' is not registered in this bundle", failure(bundle, dagRequest()))
  }

  @Test
  @DisplayName("Should fail a request whose state the request type does not take")
  fun refusesAMissingState() {
    val bundle = taskBundle("failure" to Callback { _, _ -> })
    assertEquals("A task callback runs for a failed or retried task, not 'null'", failure(bundle, taskRequest(state = null)))
    assertEquals(
      "A Dag callback runs for a Dag run that succeeded or failed, not 'null'",
      failure(Bundle(listOf(DagDef("d"))), dagRequest(state = null)),
    )
  }

  @Test
  @DisplayName("Should fail with the field when a request lacks what it needs")
  fun refusesAnIncompleteRequest() {
    val bundle = taskBundle("failure" to Callback { _, _ -> })
    assertEquals("decoding TaskCallbackStartupDetails: ti.task_id: missing or empty", failure(bundle, taskRequest(taskId = "")))
    assertEquals("decoding TaskCallbackStartupDetails: ti.dag_id: missing or empty", failure(bundle, taskRequest(dagId = "")))
    assertEquals("decoding TaskCallbackStartupDetails: ti.id: missing or empty", failure(bundle, taskRequest(id = null)))
    assertEquals("decoding TaskCallbackStartupDetails: ti.try_number: 0 is not 1 or more", failure(bundle, taskRequest(tryNumber = 0)))
    assertEquals(
      "decoding DagCallbackStartupDetails: dag_id: missing or empty",
      failure(bundle, dagRequest(dagId = "")),
    )
    assertEquals(
      "decoding DeadlineCallbackStartupDetails: path: missing or empty",
      failure(bundle, deadlineRequest(path = "")),
    )
    assertEquals(
      "decoding DeadlineCallbackStartupDetails: dag_run: missing or empty",
      failure(bundle, deadlineRequest(dagRun = null)),
    )
  }

  @Test
  @DisplayName("Should log a request it cannot decode with the line of every other refusal")
  fun logsADecodeFailure() {
    val bundle = taskBundle("failure" to Callback { _, _ -> })
    val reason = failure(bundle, dagRequest(dagId = ""))
    val line = logged("Cannot run the callbacks").single()
    assertEquals(reason, line.arguments["reason"])
  }

  @Test
  @DisplayName("Should succeed when a function returns with the interrupt flag set, clear the flag and log it")
  fun clearsAnInterruptAFunctionLeft() {
    val ran = mutableListOf<String>()
    val dag =
      DagDef("d")
        .addTask(task())
        .onFailureCallback(Callback { _, _ -> Thread.currentThread().interrupt() }, Callback { _, _ -> ran += "second" })
    run(Bundle(listOf(dag)), dagRequest())
    assertEquals(listOf("second"), ran)
    assertTrue(!Thread.currentThread().isInterrupted, "the flag is cleared")
    assertEquals(1, logged("Cleared the interrupt flag that a callback left on its thread").size)
    val taskDag = DagDef("d").addTask(task("failure" to Callback { _, _ -> Thread.currentThread().interrupt() }))
    run(Bundle(listOf(taskDag)), taskRequest())
    assertTrue(!Thread.currentThread().isInterrupted, "the flag is cleared")
    assertEquals(1, logged("Cleared the interrupt flag that a callback left on its thread").size)
  }

  // The context each kind gets.

  @Test
  @DisplayName("Should give a task callback the task instance of the request, its Dag run, the error and nothing else")
  fun contextOfAnInterruptedTask() {
    var seen: CallbackContext? = null
    val bundle = taskBundle("failure" to Callback { c, _ -> seen = c })
    run(bundle, taskRequest(mapIndex = 5))
    val context = seen!!
    assertEquals(CallbackSource.TASK, context.source)
    assertEquals("boom", context.error)
    assertNull(context.reason)
    assertNull(context.dagRun)
    assertNull(context.deadline)
    val ti = context.ti!!
    assertEquals(listOf("d", RUN, "t", 5, 2), listOf(ti.dagId, ti.runId, ti.taskId, ti.mapIndex, ti.tryNumber))
    assertEquals(3, ti.maxTries)
    assertEquals(OffsetDateTime.parse("2026-03-31T00:00:05Z"), ti.startDate)
    assertEquals(4, ti.expandedTiCount)
    val run = ti.dagRun!!
    assertEquals(listOf("d", RUN, mapOf("k" to "v"), 2, "a note"), listOf(run.dagId, run.runId, run.conf, run.clearNumber, run.note))
    assertEquals(OffsetDateTime.parse(FIRST_TIME), run.logicalDate)
  }

  @Test
  @DisplayName("Should give a task callback no Dag run, no start date and no error when the request has no run context and no error")
  fun contextOfATaskWithoutRunContext() {
    var seen: CallbackContext? = null
    val bundle = taskBundle("failure" to Callback { c, _ -> seen = c })
    run(bundle, taskRequest(tiContext = null, error = null))
    val ti = seen!!.ti!!
    assertNull(ti.dagRun)
    assertNull(ti.startDate)
    assertEquals(0, ti.maxTries)
    assertNull(ti.expandedTiCount)
    assertNull(seen!!.error)
  }

  @Test
  @DisplayName("Should keep a task instance's map index, and no map index when the request has none")
  fun contextOfAMappedTask() {
    val indexes = mutableListOf<Int?>()
    val bundle = taskBundle("failure" to Callback { c, _ -> indexes += c.ti!!.mapIndex })
    run(bundle, taskRequest(mapIndex = 0))
    run(bundle, taskRequest(mapIndex = null))
    run(bundle, taskRequest(mapIndex = -1))
    assertEquals(listOf<Int?>(0, null, -1), indexes)
  }

  @Test
  @DisplayName("Should give a Dag callback the Dag run and the reason of the request, with no task instance")
  fun contextOfADag() {
    var seen: CallbackContext? = null
    val dag = DagDef("d").onFailureCallback(Callback { c, _ -> seen = c })
    run(Bundle(listOf(dag)), dagRequest(reason = "all_tasks_deadlocked"))
    val context = seen!!
    assertEquals(CallbackSource.DAG, context.source)
    assertNull(context.ti)
    assertNull(context.error)
    assertNull(context.deadline)
    assertEquals("all_tasks_deadlocked", context.reason)
    assertEquals(listOf("d", RUN), listOf(context.dagRun!!.dagId, context.dagRun!!.runId))
  }

  @Test
  @DisplayName("Should give a Dag callback no Dag run and no reason when the request has none")
  fun contextOfADagWithoutRun() {
    var seen: CallbackContext? = null
    val dag = DagDef("d").onSuccessCallback(Callback { c, _ -> seen = c })
    run(Bundle(listOf(dag)), dagRequest(state = "success", dagRun = null, reason = null))
    assertNull(seen!!.dagRun)
    assertNull(seen!!.reason)
  }

  @Test
  @DisplayName("Should run the function of a deadline alert that the path names, with the Dag run and the missed deadline")
  fun contextOfADeadline() {
    CallbackFixtures.recorded = null
    val dag = DagDef("d")
    dag.deadlines += DeadlineAlert(Deadlines.dagRunLogicalDate(), Duration.ofHours(1), CallbackFixtures.recording())
    val path = dag.deadlines[0].functionPath(0)
    assertEquals("org.apache.airflow.sdk.CallbackFixtures.record", path)
    run(Bundle(listOf(dag)), deadlineRequest(path = path))
    val context = CallbackFixtures.recorded!!
    assertEquals(CallbackSource.DEADLINE, context.source)
    assertNull(context.ti)
    assertNull(context.error)
    assertNull(context.reason)
    assertEquals(RUN, context.dagRun!!.runId)
    assertEquals("0194c5e5-4d4a-7000-8000-000000000003", context.deadline!!.id)
    assertEquals(OffsetDateTime.parse("2026-03-30T23:00:00Z"), context.deadline!!.deadlineTime)
  }

  // What the callback's client does.

  @Test
  @DisplayName("Should serve reads of Variables, Connections and XComs, with the Dag run of the request as the default")
  fun servesReads() {
    val dag =
      DagDef("d").onFailureCallback(
        Callback { _, client ->
          assertEquals("v-k", client.getVariable("k"))
          assertEquals("http", client.getConnection("c").type)
          assertEquals("from-up", client.getXCom(taskId = "up"))
          assertEquals("from-up", client.getXCom("other", "x", "up", "run-2", 3, true))
        },
      )
    val host = run(Bundle(listOf(dag)), dagRequest())
    assertEquals(
      listOf(
        "getVariable:k",
        "getConnection:c",
        "getXCom:return_value:d:up:$RUN:null",
        "getXCom:other:x:up:run-2:3",
      ),
      host.calls,
    )
  }

  @Test
  @DisplayName("Should take the Dag run of a task callback's XCom reads from the task instance of the request")
  fun readsXComOfTheTaskRun() {
    val bundle = taskBundle("failure" to Callback { _, client -> client.getXCom(taskId = "up") })
    val host = run(bundle, taskRequest())
    assertEquals(listOf("getXCom:return_value:d:up:$RUN:null"), host.calls)
  }

  @Test
  @DisplayName("Should refuse every call the hosting supervisor does not serve, with the exact text, and send nothing")
  fun refusesWritesAndTaskScopedCalls() {
    val texts = mutableListOf<String?>()

    fun attempt(block: () -> Unit) {
      try {
        block()
        texts += "no exception"
      } catch (e: IllegalStateException) {
        texts += e.message
      }
    }
    val dag =
      DagDef("d").onFailureCallback(
        Callback { _, client ->
          attempt { client.setVariable("k", "v") }
          attempt { client.deleteVariable("k") }
          attempt { client.setXCom(value = 1) }
          attempt { client.getXComSequence(String::class.java, taskId = "up") }
          attempt { client.taskStateStore.get("k") }
          attempt { client.taskStateStore.set("k", "v") }
          attempt { client.taskStateStore.delete("k") }
          attempt { client.taskStateStore.clear() }
          attempt { client.getPreviousSuccessfulDagRun() }
          attempt { client.updateDagRunNote("n") }
          attempt { client.setRenderedMapIndex("label") }
        },
      )
    val host = run(Bundle(listOf(dag)), dagRequest())
    val unavailable =
      " is not available in a callback that runs outside a task's own run, because the supervisor that hosts it " +
        "serves reads of Variables, Connections and XComs only"
    assertEquals(
      listOf(
        "setVariable$unavailable",
        "deleteVariable$unavailable",
        "setXCom$unavailable",
        "getXComSequence$unavailable",
        "taskStateStore.get$unavailable",
        "taskStateStore.set$unavailable",
        "taskStateStore.delete$unavailable",
        "taskStateStore.clear$unavailable",
        "getPreviousSuccessfulDagRun is not available in a callback: it has no task instance",
        "updateDagRunNote is not available in a callback: it has no task instance",
        "setRenderedMapIndex is not available in a callback: it has no task instance",
      ),
      texts,
    )
    assertEquals(emptyList<String>(), host.calls)
  }

  @Test
  @DisplayName("Should refuse the task assets of a client with no task instance")
  fun refusesAssets() {
    val texts = mutableListOf<String?>()
    val dag =
      DagDef("d").onFailureCallback(
        Callback { _, client ->
          val asset =
            org.apache.airflow.sdk
              .Asset("orders", "s3://lake/orders")
          texts += assertThrows(IllegalStateException::class.java) { client.inletEvents(asset) }.message
          texts += assertThrows(IllegalStateException::class.java) { client.assetStateStore(asset) }.message
        },
      )
    run(Bundle(listOf(dag)), dagRequest())
    assertEquals(
      listOf(
        "inletEvents is not available in a callback: it has no task instance",
        "assetStateStore is not available in a callback: it has no task instance",
      ),
      texts,
    )
  }
}
