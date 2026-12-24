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

import io.ktor.network.sockets.InetSocketAddress
import io.ktor.utils.io.ByteChannel
import io.ktor.utils.io.exhausted
import io.ktor.utils.io.readByteArray
import io.ktor.utils.io.writeByteArray
import kotlinx.coroutines.runBlocking
import org.apache.airflow.sdk.execution.CallbackRunFailed
import org.apache.airflow.sdk.execution.CallbackTestTask
import org.apache.airflow.sdk.execution.CoordinatorComm
import org.apache.airflow.sdk.execution.Frame
import org.apache.airflow.sdk.execution.LogSender
import org.apache.airflow.sdk.execution.RawFrame
import org.apache.airflow.sdk.execution.comm.GetVariable
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.msgpack.core.MessagePack
import java.io.ByteArrayOutputStream
import java.util.concurrent.TimeUnit
import kotlin.concurrent.thread

private const val CALLBACK_RUN = "scheduled__2026-03-31T00:00:00+00:00"

private fun requestBase(type: String): MutableMap<String, Any?> =
  linkedMapOf(
    "type" to type,
    "dag_rel_path" to "d.py",
    "bundle_info" to mapOf("name" to "b", "version" to "1"),
    "start_date" to "2026-03-31T00:00:00Z",
    "dag_id" to "d",
    "run_id" to CALLBACK_RUN,
    "sentry_integration" to "",
  )

private val DAG_RUN =
  mapOf("dag_id" to "d", "run_id" to CALLBACK_RUN, "run_after" to "2026-03-31T00:00:00Z", "state" to "running", "run_type" to "scheduled")

private val TASK_REQUEST =
  requestBase("TaskCallbackStartupDetails").also {
    it["ti"] =
      mapOf(
        "id" to "0194c5e5-4d4a-7000-8000-000000000001",
        "task_id" to "t",
        "dag_id" to "d",
        "run_id" to CALLBACK_RUN,
        "try_number" to 1,
        "dag_version_id" to "0194c5e5-4d4a-7000-8000-000000000002",
      )
    it["ti_context"] = mapOf("dag_run" to DAG_RUN)
    it["state"] = "failed"
    it["error"] = "boom"
  }

private val DAG_REQUEST =
  requestBase("DagCallbackStartupDetails").also {
    it["dag_run"] = DAG_RUN
    it["state"] = "failed"
    it["reason"] = "task_failure"
  }

private val DEADLINE_REQUEST =
  requestBase("DeadlineCallbackStartupDetails").also {
    it["dag_run"] = DAG_RUN
    it["path"] = "org.apache.airflow.sdk.CallbackFixtures.record"
    it["deadline"] = mapOf("id" to "0194c5e5-4d4a-7000-8000-000000000003", "deadline_time" to "2026-03-31T01:00:00Z")
  }

/** Callback requests: the server reads one, runs the functions, sends no result, and returns or fails. */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class CallbackServerTest {
  @AfterEach
  fun clean() {
    LogSender.messages.clear()
  }

  private fun frameOf(request: Map<String, Any?>): ByteArray {
    val body = Frame.decodeBody(RawFrame(0, request, null))!!
    return Frame.encodeRequest(2, body).flatMap { it.toByteArray().toList() }.toByteArray()
  }

  private fun variableResultFrame(id: Int): ByteArray {
    val out = ByteArrayOutputStream()
    MessagePack.newDefaultPacker(out).use { packer ->
      packer.packArrayHeader(2)
      packer.packInt(id)
      packer.packMapHeader(3)
      packer.packString("type").packString("VariableResult")
      packer.packString("key").packString("k")
      packer.packString("value").packString("served")
    }
    return out.toByteArray()
  }

  /**
   * Serves [bundle] one [request] the way the supervisor's host does: it sends the request, answers each read the
   * runtime makes, and reports what the runtime sent. Returns the requests the runtime made, in order.
   */
  private fun serve(
    bundle: Bundle,
    request: Map<String, Any?>,
    answers: Int = 0,
  ): List<Any?> {
    val toServer = ByteChannel(autoFlush = true)
    val fromServer = ByteChannel(autoFlush = true)
    val comm = CoordinatorComm(toServer, fromServer)
    val server = CoordinatorServer(InetSocketAddress("localhost", 0), InetSocketAddress("localhost", 0))
    val seen = mutableListOf<Any?>()
    val supervisor =
      thread(isDaemon = true) {
        runBlocking {
          toServer.writeByteArray(Frame.lengthPrefix(frameOf(request).size.toUInt()))
          toServer.writeByteArray(frameOf(request))
          repeat(answers) {
            val prefix = fromServer.readByteArray(4)
            val frame = CoordinatorComm.decode(fromServer.readByteArray(Frame.parseLengthPrefix(prefix).toInt()))
            seen += frame.body
            val reply = variableResultFrame(frame.id)
            toServer.writeByteArray(Frame.lengthPrefix(reply.size.toUInt()))
            toServer.writeByteArray(reply)
          }
        }
      }
    try {
      runBlocking { server.dispatchTask(bundle, comm) }
    } finally {
      supervisor.join()
      comm.close()
    }
    // The runtime writes nothing after its last read: an unread byte would be a result frame.
    fromServer.close()
    assertTrue(runBlocking { fromServer.exhausted() }, "the runtime sent a frame the supervisor did not ask for")
    return seen
  }

  @Test
  @DisplayName("Should run a task callback request, answer its read through the comm, and send no result frame")
  fun servesATaskRequest() {
    var value: Any? = null
    val read = Callback { c, client -> value = client.getVariable("k") to c.error }
    val bundle = Bundle(listOf(DagDef("d").addTask(TaskDef("t", CallbackTestTask::class.java).onFailureCallback(read))))
    val seen = serve(bundle, TASK_REQUEST, answers = 1)
    assertEquals("served" to "boom", value)
    assertEquals("k", (seen.single() as GetVariable).key)
  }

  @Test
  @DisplayName("Should run a Dag callback request and a deadline request, and send nothing")
  fun servesADagAndADeadlineRequest() {
    val ran = mutableListOf<String>()
    CallbackFixtures.recorded = null
    val dag = DagDef("d").onFailureCallback(Callback { c, _ -> ran += c.reason!! })
    dag.deadlines +=
      DeadlineAlert(
        org.apache.airflow.sdk.deadline.Deadlines
          .dagRunLogicalDate(),
        java.time.Duration.ofHours(1),
        CallbackFixtures.recording(),
      )
    serve(Bundle(listOf(dag)), DAG_REQUEST)
    serve(Bundle(listOf(dag)), DEADLINE_REQUEST)
    assertEquals(listOf("task_failure"), ran)
    assertEquals(CallbackSource.DEADLINE, CallbackFixtures.recorded!!.source)
  }

  @Test
  @DisplayName("Should end the run with CallbackRunFailed when a function fails or the Dag is missing, for the exit code")
  fun failsTheRun() {
    val ran = mutableListOf<String>()
    val dag = DagDef("d").onFailureCallback(Callback { _, _ -> throw IllegalStateException("no") }, Callback { _, _ -> ran += "second" })
    assertEquals(
      "1 of 2 callback functions did not complete",
      assertThrows(CallbackRunFailed::class.java) { serve(Bundle(listOf(dag)), DAG_REQUEST) }.message,
    )
    assertEquals(listOf("second"), ran)
    assertEquals(
      "Dag 'd' is not registered in this bundle",
      assertThrows(CallbackRunFailed::class.java) { serve(Bundle(), DAG_REQUEST) }.message,
    )
  }
}
