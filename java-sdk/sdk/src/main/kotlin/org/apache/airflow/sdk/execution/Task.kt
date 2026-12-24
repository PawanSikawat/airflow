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
import org.apache.airflow.sdk.Bundle
import org.apache.airflow.sdk.CallbackContext
import org.apache.airflow.sdk.CallbackSource
import org.apache.airflow.sdk.CallbackType
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.Decision
import org.apache.airflow.sdk.FixedCountGate
import org.apache.airflow.sdk.LoopDecision
import org.apache.airflow.sdk.SKIPMIXIN_SKIPPED
import org.apache.airflow.sdk.SKIPMIXIN_XCOM_KEY
import org.apache.airflow.sdk.Task
import org.apache.airflow.sdk.TaskDef
import org.apache.airflow.sdk.UntilTask
import org.apache.airflow.sdk.execution.comm.ArgBindingsFailed
import org.apache.airflow.sdk.execution.comm.AssetProfile
import org.apache.airflow.sdk.execution.comm.LoopDecisionPayload
import org.apache.airflow.sdk.execution.comm.RescheduleTask
import org.apache.airflow.sdk.execution.comm.RetryTask
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.comm.SucceedTask
import org.apache.airflow.sdk.execution.comm.TaskState
import org.apache.airflow.sdk.internal.MappedArgs
import org.apache.airflow.sdk.internal.OperatorSpec
import org.apache.airflow.sdk.internal.hasLoneSurrogate
import org.apache.airflow.sdk.internal.replaceLoneSurrogates
import org.apache.airflow.sdk.provider.BaseSensor
import org.apache.airflow.sdk.readLoop
import org.apache.airflow.sdk.readLoopContext
import org.apache.airflow.sdk.toDateTime
import java.lang.reflect.InvocationTargetException
import java.time.OffsetDateTime
import java.time.ZoneOffset

internal object TaskResult {
  fun success(
    endDate: OffsetDateTime = OffsetDateTime.now(),
    taskOutlets: List<AssetProfile> = emptyList(),
    outletEvents: List<Map<String, Any?>> = emptyList(),
    renderedMapIndex: String? = null,
  ) = SucceedTask().also {
    it.state = "success"
    it.endDate = endDate
    it.taskOutlets = taskOutlets
    it.outletEvents = outletEvents
    it.renderedMapIndex = renderedMapIndex
  }

  /** A retry that carries [error], the text of the failure. */
  fun retry(
    error: String,
    endDate: OffsetDateTime = OffsetDateTime.now(),
    renderedMapIndex: String? = null,
  ) = RetryTask().also {
    it.endDate = endDate
    it.renderedMapIndex = renderedMapIndex
    it.error = error.replaceLoneSurrogates()
  }

  /** The run of a sensor that is not done: Airflow runs the task again at [at], and the run ends here. */
  fun reschedule(
    at: OffsetDateTime,
    endDate: OffsetDateTime = OffsetDateTime.now(),
  ) = RescheduleTask().also {
    it.state = "up_for_reschedule"
    it.rescheduleDate = at.withOffsetSameInstant(ZoneOffset.UTC)
    it.endDate = endDate
  }

  fun of(
    state: TaskState.State,
    endDate: OffsetDateTime = OffsetDateTime.now(),
    renderedMapIndex: String? = null,
    error: String? = null,
  ) = TaskState().also {
    it.state = state
    it.endDate = endDate
    it.renderedMapIndex = renderedMapIndex
    it.error = error?.replaceLoneSurrogates()
  }

  /** A task that failed, with [error] as the text of the failure. */
  fun failed(error: String) = of(TaskState.State.FAILED, error = error)

  /**
   * How a failure ends: a retry when [shouldRetry], else a failed task. The supervisor keeps [error] and does not
   * send it to Airflow.
   */
  fun failure(
    shouldRetry: Boolean,
    error: String,
  ) = if (shouldRetry) retry(error) else failed(error)
}

/** The text a failure reports as its error: the message of the exception, or its class name when it has none. */
internal fun Throwable.errorText(): String = message?.takeIf { it.isNotEmpty() } ?: javaClass.name

/**
 * Records what a deciding task chose: the choice is written before the skip so that a cleared case is skipped again,
 * as SkipMixin does, and Airflow then skips every case that was not chosen. The choice itself is the task's return
 * value, which the runner pushes after this.
 */
private fun skipUnchosen(
  decision: Decision,
  client: Client,
) {
  if (decision.skipped.isNotEmpty()) {
    client.setXCom(SKIPMIXIN_XCOM_KEY, mapOf(SKIPMIXIN_SKIPPED to decision.skipped))
    client.impl.skipDownstreamTasks(decision.skipped)
  }
}

/**
 * Runs the gate of a task loop and returns the message that ends it, which carries
 * the gate's decision (ADR-0017 decision 5). It pushes no XCom: core creates the
 * next iteration in the transaction that accepts the decision.
 *
 * An exception from [UntilTask.check] reaches the caller, and fails the gate like
 * any other task. A gate that Airflow runs with no loop context, a `null`
 * decision, a reason that the supervisor cannot decode, and a decision to
 * continue at the last iteration fail it without a retry, as Python's `LoopMaxIterationsExceeded` does. The
 * supervisor masks the reason, in the task log and in the decision alike.
 */
private fun runLoopGate(
  request: StartupDetails,
  gate: UntilTask,
  context: Context,
  client: Client,
  assets: RunAssets,
): Any {
  val loop = readLoopContext(request)
  if (loop == null) {
    val message =
      "Task is the gate of a task loop, but Airflow ran it with no loop context; the Dag version it ran " +
        "against does not declare the loop"
    TaskRunner.logger.error(message, mapOf("ti" to request.ti))
    return TaskResult.failed(message)
  }
  // A gate written in Java can return null although check() declares a LoopDecision.
  val decision: LoopDecision? =
    if (gate is FixedCountGate) LoopDecision(loop.index >= loop.maxIterations) else gate.check(context, client)
  if (decision == null) {
    val message = "The gate of a task loop returned no LoopDecision"
    TaskRunner.logger.error(message, mapOf("ti" to request.ti))
    return TaskResult.failed(message)
  }
  // An empty reason is no reason, as Python's `result.reason or None` makes it.
  val reason = decision.reason?.takeIf { it.isNotEmpty() }
  reason?.let { reason ->
    // A NUL is refused by core, and a lone surrogate has no UTF-8 encoding and would be stored as `?`.
    if ('\u0000' in reason || reason.hasLoneSurrogate()) {
      val message = "The reason of a loop decision cannot hold a NUL character or a lone surrogate"
      TaskRunner.logger.error(message, mapOf("ti" to request.ti))
      return TaskResult.failed(message)
    }
  }
  val payload =
    LoopDecisionPayload().also {
      it.stop = decision.stop
      it.reason = reason
    }
  val suffix = reason?.let { ": $it" } ?: ""
  if (!decision.stop && loop.index >= loop.maxIterations) {
    val message = "Loop condition remained false at max_iterations=${loop.maxIterations}$suffix"
    TaskRunner.logger.error(message, mapOf("ti" to request.ti))
    return TaskResult.failed(message).also { it.loopDecision = payload }
  }
  TaskRunner.logger.info(
    "Loop iteration ${loop.index}: ${if (decision.stop) "stop" else "continue"}$suffix",
    mapOf("index" to loop.index, "max_iterations" to loop.maxIterations),
  )
  // As Python's `_handle_current_task_success`, the gate reports its outlets and events with its decision.
  return TaskResult.success().also {
    it.loopDecision = payload
    assets.attachTo(it)
  }
}

/**
 * Has Airflow resolve the arguments of a mapped instance of a Dag definition's task, which is what its parameters
 * then read. A task of a Python Dag with a stub handler is mapped in Python, and Airflow resolves its arguments
 * before it starts it, so nothing is sent for it, for a task that is not mapped, or for a task with no map index.
 */
internal fun resolveMappedArgs(
  taskDef: TaskDef,
  request: StartupDetails,
  client: Client,
) {
  val mapped = taskDef.mapped ?: return
  if ((request.ti.mapIndex ?: -1) < 0 || client.storedBindings.isEmpty()) return
  MappedArgs.resolve(taskDef, mapped, client)
}

/**
 * The steps of one task run, in the order the runner takes them. Each logs `Operator step` with its name, so that a
 * log shows how far a run got.
 */
internal object Steps {
  const val RESOLVE = "resolve"
  const val CONSTRUCT = "construct"
  const val RENDER = "render"
  const val ASSETS = "assets"
  const val PRE_EXECUTE = "preExecute"

  /** Logged only when the task has a function to run, so a task with no callbacks logs the steps it always did. */
  const val ON_EXECUTE = "onExecute"
  const val EXECUTE = "execute"
  const val DECIDE = "decide"
  const val POST_EXECUTE = "postExecute"
  const val PUSH = "push"
}

/**
 * Whether the task pushes its result: its `do_xcom_push` setting, which is on unless the Dag turned it off with
 * `config("do_xcom_push", false)`. A task handler of a Python Dag has no setting, so it always pushes.
 */
private val TaskDef.pushesReturnValue: Boolean get() = configValues["do_xcom_push"] != false

internal object TaskRunner {
  val logger = Logger(TaskRunner::class)

  private fun step(
    request: StartupDetails,
    name: String,
  ) = logger.info("Operator step", mapOf("task_id" to request.ti.taskId, "step" to name))

  internal fun runTask(
    bundle: Bundle,
    request: StartupDetails,
    client: Client,
    cancellation: Cancellation? = null,
    env: (String) -> String? = System::getenv,
  ): Any {
    val taskDef =
      bundle.taskDef(request.ti.dagId, request.ti.taskId)
        ?: return TaskResult.of(TaskState.State.REMOVED)
    taskDef.trigger?.let { trigger ->
      return try {
        val assets = RunAssets.of(request, declaredAssets(bundle, request, taskDef), client.impl)
        prepareAssets(assets, request)
        // The callbacks of the task read the assets through this client, as they do for any other task.
        client.runAssets = assets
        runOnExecute(request, taskDef, Context.from(request, taskDef, cancellation), client)
        TriggerRunner.run(trigger, request, client).also { (it as? SucceedTask)?.let(assets::attachTo) }
      } catch (e: Throwable) {
        logger.error(
          "Error triggering Dag run",
          mapOf("ti" to request.ti, "error" to e, "trace" to e.stackTraceToString()),
        )
        TaskResult.failure(request.tiContext.shouldRetry && e !is NonRetryableException, e.errorText())
      }
    }
    // Only a TriggerDagRun task defers, so no other task has a deferral to resume from. A next_method on one means Airflow
    // resumed a task instance that deferred under code that has changed, such as a bundle replaced while the task was
    // deferred. The task fails before any of its code runs, as ADR-0029 decides: this comes before the class is
    // constructed, which also comes before the arguments of a mapped instance are resolved. Airflow clears the next_method
    // for a retry, so a retry runs the task from the start.
    (request.tiContext?.nextMethod as? String)?.takeIf { it.isNotEmpty() }?.let { nextMethod ->
      val kwargs = request.tiContext?.nextKwargs as? Map<*, *> ?: emptyMap<Any?, Any?>()
      val error = TriggerRunner.resumeFailure(nextMethod, kwargs)
      logger.error("Task cannot resume a deferral", mapOf("task_id" to request.ti.taskId, "next_method" to nextMethod, "error" to error))
      return TaskResult.failure(request.tiContext?.shouldRetry == true, error)
    }
    step(request, Steps.RESOLVE)
    val operatorSpec = taskDef.operatorTask?.spec
    // A Python worker runs an operator that Python implements, so a task of one that reaches this runtime was routed
    // to the wrong coordinator. Retrying routes it the same way, and no class here can run it.
    taskDef.operatorTask?.takeIf { it.implementedInPython }?.let {
      val message =
        "Operator ${it.module}.${it.pythonClassName} is implemented in Python, so a Python worker has to run it; " +
          "do not route its queue to a Java coordinator"
      logger.error(message, mapOf("ti" to request.ti))
      return TaskResult.failure(shouldRetry = false, message)
    }
    val definition: Class<*> = operatorSpec?.operatorClass ?: taskDef.sensorClass ?: taskDef.definition
    val instance =
      try {
        definition.getDeclaredConstructor().newInstance()
      } catch (e: InvocationTargetException) {
        val cause = e.cause ?: e
        logger.error(
          "Task class constructor threw an exception",
          mapOf("ti" to request.ti, "taskClass" to definition.name, "error" to cause, "trace" to cause.stackTraceToString()),
        )
        // Retrying cannot help: instantiation fails the same way on every try.
        return TaskResult.failure(shouldRetry = false, cause.errorText())
      } catch (e: ReflectiveOperationException) {
        logger.error(
          "Cannot instantiate task class. A task class must be public, concrete, and declare a public no-argument constructor",
          mapOf("ti" to request.ti, "taskClass" to definition.name, "error" to e, "trace" to e.stackTraceToString()),
        )
        return TaskResult.failure(shouldRetry = false, "Cannot instantiate task class ${definition.name}: ${e.errorText()}")
      } catch (e: Throwable) {
        // A valid class can still fail to initialize (static initializer, linkage); a fresh JVM may succeed.
        logger.error(
          "Error initializing task class",
          mapOf("ti" to request.ti, "taskClass" to definition.name, "error" to e, "trace" to e.stackTraceToString()),
        )
        return TaskResult.failure(request.tiContext.shouldRetry, e.errorText())
      }
    return try {
      lifecycle(request, taskDef, declaredAssets(bundle, request, taskDef), instance, operatorSpec, client, cancellation, env)
    } catch (e: Throwable) {
      outcomeOf(request, e)
    }
  }

  /** The steps after the object exists: construct, the hooks, execute, decide and push. Any failure leaves through [outcomeOf]. */
  private fun lifecycle(
    request: StartupDetails,
    taskDef: TaskDef,
    declared: DeclaredAssets?,
    instance: Any,
    operatorSpec: OperatorSpec?,
    client: Client,
    cancellation: Cancellation?,
    env: (String) -> String?,
  ): Any {
    val operator: LifecycleOperator =
      when {
        operatorSpec != null -> OperatorRun(instance, operatorSpec)
        taskDef.sensorClass != null -> SensorOperator(instance as BaseSensor<*>)
        else -> TaskOperator(instance as Task)
      }
    step(request, Steps.CONSTRUCT)
    val context = Context.from(request, taskDef, cancellation)
    val assets = RunAssets.of(request, declared, client.impl)
    context.runAssets = assets
    client.runAssets = assets
    // Held before anything else runs, so that a stop during construct or render calls onKill too.
    operator.stopHook(client)?.let { cancellation?.hold(it, context) }
    context.sensorRun =
      SensorRun(
        rescheduleCount = request.tiContext?.taskRescheduleCount ?: 0,
        firstStart = request.tiContext?.firstTaskRescheduleStartDate.toDateTime(),
        fetchFirstStart = { client.impl.getTaskRescheduleStartDate(request.ti.id) },
        getenv = env,
      )
    context.loopReader = readLoop(request, client, gate = taskDef.loopGate != null)
    operator.construct(request, taskDef, context, client)
    renderTemplateFields(request, operator, client)
    prepareAssets(assets, request)
    if (operator.hasPreExecute) {
      step(request, Steps.PRE_EXECUTE)
      operator.preExecute(context, client)
      clearInterruptFlag(request, Steps.PRE_EXECUTE)
    }
    runOnExecute(request, taskDef, context, client)
    step(request, Steps.EXECUTE)
    if (taskDef.loopGate != null) return runLoopGate(request, instance as UntilTask, context, client, assets)
    val decider = taskDef.decider
    val result: Any?
    val pushes: Boolean
    if (decider == null) {
      result = operator.execute(context, client)
      pushes = operator.returnsValue
    } else {
      step(request, Steps.DECIDE)
      val decision = decider.decide(taskDef, instance as Task, context, client)
      skipUnchosen(decision, client)
      result = decision.value
      pushes = true
    }
    clearInterruptFlag(request, if (decider == null) Steps.EXECUTE else Steps.DECIDE)
    if (operator.hasPostExecute) {
      step(request, Steps.POST_EXECUTE)
      operator.postExecute(context, client, result)
      clearInterruptFlag(request, Steps.POST_EXECUTE)
    }
    if (pushes && !taskDef.pushesReturnValue) {
      logger.info("Not pushing the return value: do_xcom_push is false", mapOf("ti" to request.ti))
    } else if (pushes) {
      step(request, Steps.PUSH)
      client.setXCom(value = result)
    }
    return TaskResult.success().also(assets::attachTo)
  }

  /**
   * Clears the interrupt flag that the author's code of [step] left on this thread when it returned. A step that returned
   * did not fail, and the flag would make the next call of a [Client] throw an `InterruptedException`, so the steps that
   * follow, such as the push of the result, would fail a task that succeeded. A step that throws keeps the flag.
   */
  private fun clearInterruptFlag(
    request: StartupDetails,
    step: String,
  ) {
    if (Thread.interrupted()) {
      logger.info(
        "Cleared the interrupt flag that a task step left on its thread",
        mapOf("task_id" to request.ti.taskId, "step" to step),
      )
    }
  }

  /**
   * Runs the `on_execute_callback` functions of the task, after `pre_execute` and before `execute`, as Python's
   * `_run_pre_execute` does. A function that throws is logged and the next one runs, and the task is not failed. It
   * runs on every start, a resume after a deferral included, and the task's `execution_timeout` does not apply to it.
   */
  private fun runOnExecute(
    request: StartupDetails,
    taskDef: TaskDef,
    context: Context,
    client: Client,
  ) {
    val functions = taskDef.callbackLists.functions(CallbackType.ON_EXECUTE)
    if (functions.isEmpty()) return
    step(request, Steps.ON_EXECUTE)
    runTaskFunctions(functions, CallbackType.ON_EXECUTE, CallbackContext(CallbackSource.TASK, context.ti, null, null, null, null), client)
  }

  /**
   * Runs what the task declares for the state that [result] reports, after the runtime sent it: the success, retry,
   * failure or skipped functions, in the order they were added, with the task's own client and the error of a failure
   * or a retry. A state that has none, such as a removed or a deferred task, runs nothing. Nothing that happens here
   * changes the state that was sent or the exit code, so what goes wrong is logged.
   */
  internal fun runResultCallbacks(
    bundle: Bundle,
    request: StartupDetails,
    client: Client,
    result: Any,
  ) {
    try {
      val (type, error) = callbackTypeOf(result) ?: return
      // A task handler of a Python Dag has no callbacks of this SDK: its Dag is not in bundle.dags.
      val taskDef = bundle.dags[request.ti.dagId]?.tasks?.get(request.ti.taskId) ?: return
      val functions = taskDef.callbackLists.functions(type)
      if (functions.isEmpty()) return
      val context = Context.from(request, taskDef)
      runTaskFunctions(functions, type, CallbackContext(CallbackSource.TASK, context.ti, null, error, null, null), client)
    } catch (e: Throwable) {
      logger.error("Failed to run the task callbacks", mapOf("ti" to request.ti, "error" to e, "trace" to e.stackTraceToString()))
    } finally {
      // A function may leave the thread interrupted, which would make the server fail after the state was sent.
      if (Thread.interrupted()) logger.info("Cleared the interrupt flag that a task callback left on its thread")
    }
  }

  /** The type of callback that runs for the state [result] reports and the error it carries, or `null` for none. */
  private fun callbackTypeOf(result: Any): Pair<CallbackType, String?>? =
    when (result) {
      is SucceedTask -> CallbackType.ON_SUCCESS to null
      is RetryTask -> CallbackType.ON_RETRY to (result.error as? String)
      is TaskState ->
        when (result.state) {
          TaskState.State.FAILED -> CallbackType.ON_FAILURE to (result.error as? String)
          TaskState.State.SKIPPED -> CallbackType.ON_SKIPPED to null
          else -> null
        }
      else -> null
    }

  /**
   * What the task declares as its inlets and outlets and what its Dag schedules on, for a run whose context lacks
   * them. A task handler of a Python Dag declares none: Python's `@task.stub` does.
   */
  private fun declaredAssets(
    bundle: Bundle,
    request: StartupDetails,
    taskDef: TaskDef,
  ): DeclaredAssets? = bundle.dags[request.ti.dagId]?.let { DeclaredAssets(taskDef.inlets, taskDef.outlets, it.dagConfig["schedule"]) }

  /**
   * Looks up the inlet references of the task and has Airflow check that none of its assets is inactive, as Python's
   * `_prepare` does after it renders the templates. A task with no inlet and no outlet has nothing to check, and the
   * step is not logged for it.
   */
  private fun prepareAssets(
    assets: RunAssets,
    request: StartupDetails,
  ) {
    if (!assets.declares) return
    step(request, Steps.ASSETS)
    assets.prepare()
  }

  /**
   * Has Airflow render the template fields that the Dag passed as a literal, in one request, and sets each rendered value.
   * Nothing is sent when there is none. Rendering is outside `execute`, as in Python, where only `execute` is timed.
   */
  private fun renderTemplateFields(
    request: StartupDetails,
    operator: LifecycleOperator,
    client: Client,
  ) {
    val values = operator.templateValues()
    if (values.isEmpty()) return
    val names = values.keys.sorted()
    logger.info("Operator step", mapOf("task_id" to request.ti.taskId, "step" to Steps.RENDER, "fields" to names))
    val rendered = client.impl.renderTemplateFields(values)
    for (name in names) {
      check(name in rendered) { "the supervisor did not render the template field \"$name\"" }
      operator.setRendered(name, rendered[name])
    }
  }

  /** The single place every failure of a run leaves through, which says how the run ends. */
  private fun outcomeOf(
    request: StartupDetails,
    e: Throwable,
  ): Any =
    when (e) {
      is ArgBindingFailure ->
        when (e.outcome) {
          ArgBindingsFailed.Outcome.SKIP -> {
            logger.info(e.message ?: "Skipping task", mapOf("ti" to request.ti))
            TaskResult.of(TaskState.State.SKIPPED)
          }
          ArgBindingsFailed.Outcome.FAIL -> {
            val message = e.message?.takeIf { it.isNotEmpty() } ?: "Failed to resolve the task's arguments"
            logger.error(message, mapOf("ti" to request.ti))
            TaskResult.failure(request.tiContext.shouldRetry, message)
          }
          ArgBindingsFailed.Outcome.FAIL_WITHOUT_RETRY -> {
            val message = e.message?.takeIf { it.isNotEmpty() } ?: "Failed to resolve the task's arguments"
            logger.error(message, mapOf("ti" to request.ti))
            TaskResult.failure(shouldRetry = false, message)
          }
        }
      // Not a failure, so nothing is logged as one; Python's task runner logs the same line at info.
      is RescheduleException -> {
        logger.info(
          "Rescheduling task, marking task as UP_FOR_RESCHEDULE",
          mapOf("ti" to request.ti, "reschedule_date" to e.at),
        )
        TaskResult.reschedule(e.at)
      }
      is AirflowSkipException -> {
        // A skip is neither a failure nor a retry, and the task pushed nothing: the method threw before its result was pushed.
        logger.info(if (e.message.isNullOrEmpty()) "Skipping task" else "Skipping task: ${e.message}", mapOf("ti" to request.ti))
        TaskResult.of(TaskState.State.SKIPPED)
      }
      else -> {
        // Throwable includes CancellationException, which a task gets from a future that onKill cancelled.
        // The serve coroutine's own cancellation cannot reach this blocking call, so the exception comes
        // from the task.
        logger.error("Error executing task", mapOf("ti" to request.ti, "error" to e, "trace" to e.stackTraceToString()))
        TaskResult.failure(request.tiContext.shouldRetry && e !is NonRetryableException, e.errorText())
      }
    }
}

internal fun runTask(
  bundle: Bundle,
  request: StartupDetails,
  client: Client,
) = TaskRunner.runTask(bundle, request, client)
