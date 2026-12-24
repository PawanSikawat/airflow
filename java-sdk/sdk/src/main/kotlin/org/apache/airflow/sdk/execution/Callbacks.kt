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
import org.apache.airflow.sdk.CallbackScope
import org.apache.airflow.sdk.CallbackSource
import org.apache.airflow.sdk.CallbackType
import org.apache.airflow.sdk.DeadlineInfo
import org.apache.airflow.sdk.TaskInstance
import org.apache.airflow.sdk.execution.comm.DagCallbackStartupDetails
import org.apache.airflow.sdk.execution.comm.DeadlineCallbackStartupDetails
import org.apache.airflow.sdk.execution.comm.TIRunContext
import org.apache.airflow.sdk.execution.comm.TaskCallbackStartupDetails
import org.apache.airflow.sdk.serializedLambda
import org.apache.airflow.sdk.toDagRun
import org.apache.airflow.sdk.toDateTime
import java.time.ZoneOffset
import org.apache.airflow.sdk.Client as SdkClient
import org.apache.airflow.sdk.execution.comm.DagRun as CommDagRun

/**
 * A run of callbacks that did not end well: a callback function failed, or what the request names is not in this
 * bundle. The server lets it end the JVM with a failure, which is how the supervisor that hosts the runtime learns of
 * it, since it reads only the exit code.
 */
internal class CallbackRunFailed(
  message: String,
) : RuntimeException(message)

/**
 * What a function of this SDK is called in a log: the method a method reference or a lambda names, as
 * `package.Class.method`, or the class of any other callback.
 */
internal fun callbackName(callback: Callback): String {
  val lambda = serializedLambda(callback) ?: return callback.javaClass.name
  return "${lambda.implClass.replace('/', '.')}.${lambda.implMethodName}"
}

/**
 * Runs the functions of this SDK that a request from Airflow asks for, outside a task's own run: the failure or retry
 * callbacks of a task Airflow ended, the callbacks of a Dag run that ended, or the callback of a deadline alert.
 * Airflow runs the Python callbacks of the same request apart, in the Dag processor, so the functions of the request
 * are the ones this SDK declares.
 *
 * The functions run one after another on the calling thread, and one that throws is logged and does not stop the
 * rest, as Python logs a callback that raises and runs the next. The run fails when any did, or when the Dag, the task
 * or the function is not in [bundle]. No lock of the SDK is held while a function runs.
 *
 * @throws CallbackRunFailed as above.
 */
internal fun runCallbacks(
  bundle: Bundle,
  request: Any,
  impl: Client,
) = CallbackRunner.run(bundle, request, impl)

/**
 * Runs [functions], the callbacks of [type] of a task's own run, one after another with [context] and [client]. A
 * function that throws is logged with its name and the stack, and the next one runs: nothing here fails the task, as
 * Python's `_run_task_state_change_callbacks` logs `Failed to run task callback` and goes on. No lock of the SDK is
 * held while a function runs.
 */
internal fun runTaskFunctions(
  functions: List<Callback>,
  type: CallbackType,
  context: CallbackContext,
  client: SdkClient,
) {
  for (function in functions) {
    try {
      function.call(context, client)
      // A function that returned may leave the thread interrupted, which would fail the steps of the task that follow.
      if (Thread.interrupted()) {
        CallbackRunner.logger.info(
          "Cleared the interrupt flag that a task callback left on its thread",
          mapOf("callback" to type.key, "name" to callbackName(function)),
        )
      }
    } catch (e: Throwable) {
      CallbackRunner.logger.error(
        "Failed to run task callback",
        mapOf("callback" to type.key, "name" to callbackName(function), "error" to e, "trace" to e.stackTraceToString()),
      )
    }
  }
}

internal object CallbackRunner {
  val logger = Logger(CallbackRunner::class)

  fun run(
    bundle: Bundle,
    request: Any,
    impl: Client,
  ) {
    val (source, functions, context, scope) =
      when (request) {
        is TaskCallbackStartupDetails -> taskRun(bundle, request)
        is DagCallbackStartupDetails -> dagRun(bundle, request)
        is DeadlineCallbackStartupDetails -> deadlineRun(bundle, request)
        else -> throw IllegalArgumentException("Not a callback request: ${request.javaClass.name}")
      }
    execute(source, functions, context, SdkClient(scope, impl))
  }

  /** What one request runs: its source, the functions in order, their context, and the run they read from. */
  private data class Plan(
    val source: CallbackSource,
    val functions: List<Callback>,
    val context: CallbackContext,
    val scope: CallbackScope,
  )

  private fun refuse(reason: String): Nothing {
    logger.error("Cannot run the callbacks", mapOf("reason" to reason))
    throw CallbackRunFailed(reason)
  }

  private fun missing(
    message: String,
    field: String,
  ): Nothing = refuse("decoding $message: $field: missing or empty")

  private fun require(
    message: String,
    field: String,
    value: String?,
  ) {
    if (value.isNullOrEmpty()) missing(message, field)
  }

  /** Reads [value], which the decoder left a map, as [type]; a map of another shape fails the run. */
  private fun <T> read(
    message: String,
    field: String,
    value: Any?,
    type: Class<T>,
  ): T? =
    value?.let {
      try {
        Frame.convert(it, type)
      } catch (e: IllegalArgumentException) {
        refuse("decoding $message: $field: ${e.message}")
      }
    }

  private fun taskRun(
    bundle: Bundle,
    request: TaskCallbackStartupDetails,
  ): Plan {
    val name = "TaskCallbackStartupDetails"
    val ti = request.ti ?: missing(name, "ti")
    if (ti.id == null) missing(name, "ti.id")
    require(name, "ti.dag_id", ti.dagId)
    require(name, "ti.task_id", ti.taskId)
    require(name, "ti.run_id", ti.runId)
    val tryNumber = ti.tryNumber ?: 0
    if (tryNumber < 1) refuse("decoding $name: ti.try_number: $tryNumber is not 1 or more")
    val type =
      when (request.state) {
        TaskCallbackStartupDetails.State.UP_FOR_RETRY -> CallbackType.ON_RETRY
        TaskCallbackStartupDetails.State.FAILED -> CallbackType.ON_FAILURE
        else -> refuse("A task callback runs for a failed or retried task, not '${request.state?.value()}'")
      }
    val context = read(name, "ti_context", request.tiContext, TIRunContext::class.java)
    val task =
      bundle.dags[ti.dagId]?.tasks?.get(ti.taskId)
        ?: refuse("Task '${ti.taskId}' is not a task of Dag '${ti.dagId}' in this bundle")
    val instance =
      TaskInstance(ti.dagId, ti.runId, ti.taskId, ti.mapIndex, tryNumber).also {
        it.dagRun = (context?.dagRun as CommDagRun?)?.toDagRun()
        it.maxTries = context?.maxTries ?: 0
        it.startDate = context?.startDate.toDateTime()?.withOffsetSameInstant(ZoneOffset.UTC)
        it.expandedTiCount = context?.expandedTiCount
      }
    return Plan(
      CallbackSource.TASK,
      task.callbackLists.functions(type),
      CallbackContext(CallbackSource.TASK, instance, null, request.error as? String, null, null),
      CallbackScope(ti.dagId, ti.runId),
    )
  }

  private fun dagRun(
    bundle: Bundle,
    request: DagCallbackStartupDetails,
  ): Plan {
    val name = "DagCallbackStartupDetails"
    require(name, "dag_id", request.dagId)
    require(name, "run_id", request.runId)
    val type =
      when (request.state) {
        DagCallbackStartupDetails.State.SUCCESS -> CallbackType.ON_SUCCESS
        DagCallbackStartupDetails.State.FAILED -> CallbackType.ON_FAILURE
        else -> refuse("A Dag callback runs for a Dag run that succeeded or failed, not '${request.state?.value()}'")
      }
    val dagRun = read(name, "dag_run", request.dagRun, CommDagRun::class.java)?.toDagRun()
    val dag = bundle.dags[request.dagId] ?: refuse("Dag '${request.dagId}' is not registered in this bundle")
    return Plan(
      CallbackSource.DAG,
      dag.callbackLists.functions(type),
      CallbackContext(CallbackSource.DAG, null, dagRun, null, request.reason as? String, null),
      CallbackScope(request.dagId, request.runId),
    )
  }

  private fun deadlineRun(
    bundle: Bundle,
    request: DeadlineCallbackStartupDetails,
  ): Plan {
    val name = "DeadlineCallbackStartupDetails"
    require(name, "dag_id", request.dagId)
    require(name, "run_id", request.runId)
    require(name, "path", request.path)
    val info = request.deadline ?: missing(name, "deadline")
    if (info.id == null) missing(name, "deadline.id")
    val dagRun = (request.dagRun as CommDagRun?)?.toDagRun() ?: missing(name, "dag_run")
    val dag = bundle.dags[request.dagId] ?: refuse("Dag '${request.dagId}' is not registered in this bundle")
    val alert =
      dag.deadlines.withIndex().firstOrNull { (index, alert) ->
        alert.callback is Callback && runCatching { alert.functionPath(index) }.getOrNull() == request.path
      } ?: refuse("Dag '${request.dagId}' has no deadline alert that calls a function named '${request.path}'")
    val deadline = DeadlineInfo(info.id.toString(), info.deadlineTime)
    return Plan(
      CallbackSource.DEADLINE,
      listOf(alert.value.callback as Callback),
      CallbackContext(CallbackSource.DEADLINE, null, dagRun, null, null, deadline),
      CallbackScope(request.dagId, request.runId),
    )
  }

  /**
   * Runs [functions] in order with [context] and [client]. One that throws is logged with its name and the stack, and
   * the rest still run; an `InterruptedException` from one ends the run before the next. An interrupt flag that a
   * function leaves set when it returns is cleared and logged. The run then fails if any function failed or was not
   * started.
   */
  private fun execute(
    source: CallbackSource,
    functions: List<Callback>,
    context: CallbackContext,
    client: SdkClient,
  ) {
    if (functions.isEmpty()) {
      logger.info("No callback function to run", mapOf("source" to source.name.lowercase()))
      return
    }
    var failed = 0
    var notStarted = 0
    for ((index, function) in functions.withIndex()) {
      val name = callbackName(function)
      try {
        function.call(context, client)
        // A function that returned may have left the thread interrupted, which would fail the run it did not fail.
        if (Thread.interrupted()) {
          logger.info("Cleared the interrupt flag that a callback left on its thread", mapOf("name" to name))
        }
      } catch (e: Throwable) {
        failed++
        logger.error(
          "Callback failed",
          mapOf("name" to name, "source" to source.name.lowercase(), "error" to e, "trace" to e.stackTraceToString()),
        )
        if (e is InterruptedException) {
          Thread.currentThread().interrupt()
          notStarted = functions.size - index - 1
          if (notStarted > 0) logger.error("Callbacks stopped by an interrupt", mapOf("not_started" to notStarted))
          break
        }
      }
    }
    logger.info(
      "Callbacks finished",
      mapOf(
        "source" to source.name.lowercase(),
        "functions" to functions.size,
        "failed" to failed,
        "not_started" to notStarted,
      ),
    )
    if (failed > 0 || notStarted > 0) {
      throw CallbackRunFailed("${failed + notStarted} of ${functions.size} callback functions did not complete")
    }
  }
}
