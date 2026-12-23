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
import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.FakeXComTransport
import org.apache.airflow.sdk.TaskDef
import org.apache.airflow.sdk.execution.comm.BundleInfo
import org.apache.airflow.sdk.execution.comm.DagRun
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.comm.TIRunContext
import org.apache.airflow.sdk.execution.comm.TaskInstance
import java.time.OffsetDateTime
import java.util.UUID

/** A failure the runner must not retry, for a test operator to throw. */
internal class NonRetryableForTest(
  message: String,
) : NonRetryableException(message)

/** Records what a run pushes and skips, and serves the results of upstream tasks. */
internal class OperatorTransport(
  xcoms: Map<String, Any?> = emptyMap(),
  private val base: FakeXComTransport = FakeXComTransport(xcoms),
) : Client by base {
  val xComs = mutableListOf<Pair<String, Any?>>()
  val events = mutableListOf<String>()

  /** What each render request carried. */
  val renders = mutableListOf<Map<String, Any?>>()

  /** What Airflow answers to a render request: the values as they are, unless a test says otherwise. */
  var render: (Map<String, Any?>) -> Map<String, Any?> = { it }

  override fun renderTemplateFields(values: Map<String, Any?>): Map<String, Any?> {
    renders += values
    events += "render"
    return render(values)
  }

  /** Called when a run reads an upstream result, renders, or pushes, so a test can stop the run at that step. */
  var beforeRead: () -> Unit = {}
  var beforePush: () -> Unit = {}

  override fun getXCom(
    key: String,
    dagId: String,
    taskId: String,
    runId: String,
    mapIndex: Int?,
    includePriorDates: Boolean,
  ) = beforeRead().let { base.getXCom(key, dagId, taskId, runId, mapIndex, includePriorDates) }

  override fun setXCom(
    key: String,
    value: Any?,
    dagId: String,
    taskId: String,
    runId: String,
    mapIndex: Int,
  ) {
    beforePush()
    xComs += key to value
    events += "xcom:$key"
  }
}

/** Startup details of [taskId] in Dag `test_dag`, whose run context carries [kwargs] as `provider_operator`, unless it is null. */
internal fun operatorDetails(
  taskId: String,
  kwargs: List<Map<String, Any?>>? = emptyList(),
  shouldRetry: Boolean = false,
): StartupDetails =
  StartupDetails().also {
    it.ti =
      TaskInstance().also { o ->
        o.id = UUID.randomUUID()
        o.taskId = taskId
        o.dagId = "test_dag"
        o.runId = "manual__2026-03-31T00:00:00+00:00"
        o.tryNumber = 1
        o.dagVersionId = UUID.randomUUID()
      }
    it.dagRelPath = "/dev/null"
    it.bundleInfo =
      BundleInfo().also { info ->
        info.name = "bundle"
        info.version = "1"
      }
    it.startDate = OffsetDateTime.parse("2026-03-31T00:00:00Z")
    it.tiContext =
      TIRunContext().apply {
        dagRun =
          DagRun().apply {
            dagId = "test_dag"
            runId = "manual__2026-03-31T00:00:00+00:00"
          }
        this.shouldRetry = shouldRetry
        if (kwargs != null) {
          providerOperator = mapOf("classpath" to "ops.Op", "kwargs" to kwargs, "downstream_task_ids" to emptyMap<String, Any>())
        }
      }
    it.sentryIntegration = ""
  }

internal fun literalBinding(
  name: String,
  value: Any?,
  schema: Map<String, String>? = null,
): Map<String, Any?> =
  linkedMapOf<String, Any?>("name" to name, "kind" to "literal", "value" to value).also {
    if (schema != null) it["value_schema"] = schema
  }

internal fun xcomBinding(
  name: String,
  taskId: String,
): Map<String, Any?> = mapOf("name" to name, "kind" to "xcom", "task_id" to taskId)

internal fun bundleOf(vararg tasks: TaskDef): Bundle = Bundle(listOf(DagDef("test_dag").also { dag -> tasks.forEach { dag.addTask(it) } }))

/** The steps the last run logged, in order. */
internal fun stepsLogged(): List<String> = LogSender.messages.filter { it.event == "Operator step" }.map { it.arguments["step"] as String }
