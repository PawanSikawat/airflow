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

import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.StoppableTask
import org.apache.airflow.sdk.Task
import org.apache.airflow.sdk.TaskDef
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.internal.BoundSensor
import org.apache.airflow.sdk.internal.OperatorSpec
import org.apache.airflow.sdk.internal.ParamField
import org.apache.airflow.sdk.internal.ValueTask
import org.apache.airflow.sdk.internal.decodeParam
import org.apache.airflow.sdk.internal.overridesOperatorHook
import org.apache.airflow.sdk.provider.BaseSensor
import org.apache.airflow.sdk.provider.Operator

/**
 * What the runner drives for one task run, whatever the task is: a [Task] of any kind, or an [Operator]. The runner
 * takes the same steps for every one, and a step an operator has no hook for does nothing.
 */
internal interface LifecycleOperator {
  /** Reads what the run needs before it starts: the arguments of a mapped instance, or the fields of an operator. */
  fun construct(
    request: StartupDetails,
    taskDef: TaskDef,
    context: Context,
    client: Client,
  )

  /** The template fields to have Airflow render, by Python name, as the Dag recorded them: none for a task. */
  fun templateValues(): Map<String, Any?>

  /** Replaces a template field's value with the one Airflow rendered. */
  fun setRendered(
    name: String,
    rendered: Any?,
  )

  val hasPreExecute: Boolean

  fun preExecute(
    context: Context,
    client: Client,
  )

  fun execute(
    context: Context,
    client: Client,
  ): Any?

  val hasPostExecute: Boolean

  fun postExecute(
    context: Context,
    client: Client,
    result: Any?,
  )

  /** Whether [execute]'s result is the task's `return_value`. */
  val returnsValue: Boolean

  /**
   * What to call when Airflow asks the run to stop, or null when the object has no stop hook, so the JVM keeps handling
   * the stop signal itself.
   */
  fun stopHook(client: Client): ((Context) -> Unit)?
}

/**
 * Runs a [Task] as the runner's one kind of operator: the task's `execute`, or for a generated [ValueTask] its `call`,
 * which also gives the task's result. A task has no hooks.
 */
internal class TaskOperator(
  private val task: Task,
) : LifecycleOperator {
  /** A `void` method and a hand-written [Task] have no result, and a `null` result is one. */
  override val returnsValue: Boolean get() = task is ValueTask && task.returnsValue()
  override val hasPreExecute: Boolean get() = false
  override val hasPostExecute: Boolean get() = false

  override fun stopHook(client: Client): ((Context) -> Unit)? = (task as? StoppableTask)?.let { it::onKill }

  override fun templateValues(): Map<String, Any?> = emptyMap()

  override fun setRendered(
    name: String,
    rendered: Any?,
  ) = throw IllegalStateException("A task has no template field '$name'")

  override fun construct(
    request: StartupDetails,
    taskDef: TaskDef,
    context: Context,
    client: Client,
  ) = resolveMappedArgs(taskDef, request, client)

  override fun preExecute(
    context: Context,
    client: Client,
  ) = Unit

  override fun execute(
    context: Context,
    client: Client,
  ): Any? =
    if (task is ValueTask) {
      task.call(context, client)
    } else {
      task.execute(context, client)
      null
    }

  override fun postExecute(
    context: Context,
    client: Client,
    result: Any?,
  ) = Unit
}

/** The operator of a run, which declares a shape the Dag does not match, so a retry would fail the same way. */
internal class OperatorShapeException(
  message: String,
) : NonRetryableException(message)

/** Runs an [Operator]: its `@Airflow.Param` fields are set from the arguments the Dag recorded, then its methods are called. */
@Suppress("UNCHECKED_CAST")
internal class OperatorRun(
  operator: Any,
  private val spec: OperatorSpec,
) : LifecycleOperator {
  private val operator = operator as Operator<Any?>

  /** The templated arguments whose binding is a literal, which are what Airflow renders; a result of another task is not. */
  private val literals = linkedMapOf<String, Any?>()

  override val returnsValue: Boolean get() = spec.returnsValue
  override val hasPreExecute: Boolean get() = spec.hasPreExecute
  override val hasPostExecute: Boolean get() = spec.hasPostExecute

  override fun construct(
    request: StartupDetails,
    taskDef: TaskDef,
    context: Context,
    client: Client,
  ) {
    spec.mistypedHooks.forEach { signature ->
      TaskRunner.logger.warning(
        "Operator ${spec.operatorClass.name} has a method $signature, which does not override the optional method of " +
          "Operator with that name, so the runner does not call it",
        mapOf("ti" to request.ti),
      )
    }
    val provider =
      request.tiContext?.providerOperator as? Map<*, *>
        ?: throw OperatorShapeException(
          "the run context has no provider_operator; this operator needs an Airflow with Execution API 2027-02-28 or later",
        )
    val bindings = decodeArgBindings(provider["kwargs"])
    bindings.firstOrNull { spec.paramByPythonName(it.name) == null }?.let { unknown ->
      throw OperatorShapeException(
        "the call passed '${unknown.name}', which operator ${spec.operatorClass.simpleName} does not take; it takes " +
          spec.params.joinToString { "'${it.pythonName}'" },
      )
    }
    val byName = bindings.associateBy { it.name }
    for (param in spec.params) {
      val binding = byName[param.pythonName]
      if (binding == null) {
        if (param.required) {
          throw OperatorShapeException("required argument '${param.pythonName}' (${param.label}) was not passed to this task")
        }
        continue
      }
      set(param, client.resolveBinding(binding), literal = binding is ArgBinding.Literal)
      if (param.templated && binding is ArgBinding.Literal) literals[param.pythonName] = binding.value
    }
    fieldsSet = true
  }

  /**
   * Written after the fields are set, and read by the stop hook before it calls `onKill`, so that the signal thread sees the
   * fields the run thread set: a plain field write is not otherwise published to another thread.
   */
  @Volatile
  private var fieldsSet = false

  override fun stopHook(client: Client): ((Context) -> Unit)? =
    if (spec.hasOnKill) {
      { context ->
        // A read of the volatile makes every write before the last write of it visible here.
        if (fieldsSet) Unit
        operator.onKill(context, client)
      }
    } else {
      null
    }

  override fun templateValues(): Map<String, Any?> = literals

  override fun setRendered(
    name: String,
    rendered: Any?,
  ) {
    val param = spec.paramByPythonName(name) ?: error("operator ${spec.operatorClass.name} has no template field '$name'")
    try {
      param.javaField.set(operator, decodeParam(param, rendered))
    } catch (e: IllegalArgumentException) {
      throw IllegalArgumentException(
        "template field \"$name\" (${param.label}): cannot decode the rendered value into ${param.type.typeName}: ${e.message}",
        e,
      )
    } finally {
      fieldsSet = true
    }
  }

  /**
   * Sets a field from an argument. A literal that does not decode is the Dag's own mistake, so it is not retried, as Python's
   * `ProviderOperatorError` is not; the result of another task may differ on a retry, so that one is.
   */
  private fun set(
    param: ParamField,
    value: Any?,
    literal: Boolean,
  ) {
    try {
      param.javaField.set(operator, decodeParam(param, value))
    } catch (e: IllegalArgumentException) {
      val message = "argument '${param.pythonName}' (${param.label}): ${e.message}"
      throw if (literal) OperatorShapeException(message) else IllegalArgumentException(message, e)
    }
  }

  override fun preExecute(
    context: Context,
    client: Client,
  ) = operator.preExecute(context, client)

  override fun execute(
    context: Context,
    client: Client,
  ): Any? = operator.execute(context, client)

  override fun postExecute(
    context: Context,
    client: Client,
    result: Any?,
  ) = operator.postExecute(context, client, result)
}

/**
 * Runs a [BaseSensor]: the loop is its `execute`, and a value it is done with is its result. A sensor is a task with no
 * arguments of its own, and its optional methods are those of [Operator].
 *
 * The result is pushed unless it is `null`: `done(null)` is a sensor that is done with no value, which pushes nothing, as Python's
 * `PokeReturnValue` with no value does. Whether there is a value is only known once the loop ends, so [returnsValue] is read after
 * [execute], which is when the runner reads it.
 */
@Suppress("UNCHECKED_CAST")
internal class SensorOperator(
  sensor: BaseSensor<*>,
) : LifecycleOperator {
  private val sensor = sensor as BaseSensor<Any?>
  private var result: Any? = null

  override val returnsValue: Boolean get() = result != null
  override val hasPreExecute: Boolean = sensor.javaClass.overridesOperatorHook("preExecute", Context::class.java, Client::class.java)
  override val hasPostExecute: Boolean =
    sensor.javaClass.overridesOperatorHook("postExecute", Context::class.java, Client::class.java, Any::class.java)
  private val hasOnKill = sensor.javaClass.overridesOperatorHook("onKill", Context::class.java, Client::class.java)

  override fun construct(
    request: StartupDetails,
    taskDef: TaskDef,
    context: Context,
    client: Client,
  ) {
    // Before preExecute and outside the loop, so a failure here is not a poke failure that silentFail or neverFail would handle.
    (sensor as? BoundSensor)?.bind(context, client)
  }

  override fun templateValues(): Map<String, Any?> = emptyMap()

  override fun setRendered(
    name: String,
    rendered: Any?,
  ) = throw IllegalStateException("A sensor has no template field '$name'")

  override fun stopHook(client: Client): ((Context) -> Unit)? = if (hasOnKill) { context -> sensor.onKill(context, client) } else null

  override fun preExecute(
    context: Context,
    client: Client,
  ) = sensor.preExecute(context, client)

  override fun execute(
    context: Context,
    client: Client,
  ): Any? = sensor.execute(context, client).also { result = it }

  override fun postExecute(
    context: Context,
    client: Client,
    result: Any?,
  ) = sensor.postExecute(context, client, result)
}
