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

/**
 * A value a task can be given: the output of an upstream task, carried by the
 * [TaskRef] that task's registration returned, or an inline constant.
 *
 * A constant has to be wrapped because a bare `Double` cannot implement this
 * type: boxed types only, no primitives.
 *
 * @param T Type of the value.
 */
sealed class Arg<T> : MapInput<T>() {
  companion object {
    /**
     * Wraps an inline constant as a task argument, passed to the task as a
     * constant and creating no dependency edge.
     *
     * [Deps.lit] is the spelling an [Airflow.Deps] class uses; this is the same
     * call for code with no `Deps` in scope.
     *
     * @param value Constant to bind; may be null for a nullable parameter.
     */
    @JvmStatic
    @Suppress("UNCHECKED_CAST")
    fun <T> lit(value: T?): Arg<T> = LiteralArg(snapshot(value, "The value of lit(...)") as T?)
  }
}

internal class LiteralArg<T>(
  internal val value: T?,
) : Arg<T>()

/**
 * The output of a registered task, and the task's place in the flow.
 *
 * Passing this handle into another task's arguments feeds this task's return
 * value into that parameter and wires the data edge. [Deps.Flow.before] and
 * [Deps.Flow.after] wire an ordering-only edge instead, where nothing flows
 * but the sequence.
 *
 * @param T Return type of the task this handle refers to.
 */
open class TaskRef<T> internal constructor(
  internal val def: TaskDef,
) : Arg<T>(),
  Deps.Flow {
  override fun nodes(): List<TaskDef> = listOf(def)

  override fun before(vararg next: Deps.Flow): TaskRef<T> {
    super<Deps.Flow>.before(*next)
    return this
  }

  override fun after(vararg previous: Deps.Flow): TaskRef<T> {
    super<Deps.Flow>.after(*previous)
    return this
  }

  /**
   * Sets one task-level configuration value, so a task built through
   * [DagDef.task] is configured where it is created.
   *
   * See [TaskDef.config] for the keys, including `"on_failure_fail_dagrun"`, which only a teardown takes
   * as `true`, `"trigger_rule"`, which a teardown does not take, and the sensor keys that only a sensor takes.
   *
   * @param key Airflow task setting name.
   * @param value Value matching the key's schema type.
   * @return This handle, for chaining.
   * @throws IllegalArgumentException if the key is unknown, the value type
   *    does not match, or `"queue"` is blank. Also if the key is `"on_failure_fail_dagrun"`, the value
   *    is `true` and the task is not a teardown, or if the key is `"trigger_rule"` and the task is a
   *    teardown.
   */
  fun config(
    key: String,
    value: Any?,
  ): TaskRef<T> {
    def.config(key, value)
    return this
  }

  /**
   * Lists [assets] as inlets of the task, as Python's `inlets` does: what the task reads. They are sent with the task,
   * and the task reads the events of each with [Client.inletEvents]. Before the task runs, Airflow looks up the asset
   * of an inlet reference, which fails the task when it points at no asset, and checks that no inlet is inactive. A
   * later call adds to the earlier ones.
   *
   * @param assets Assets, aliases and references; a condition is not an inlet.
   * @return This handle, for chaining.
   * @throws IllegalArgumentException if an asset is `null`.
   */
  fun inlets(vararg assets: AssetLike): TaskRef<T> {
    def.addInlets(assets)
    return this
  }

  /**
   * Lists [assets] as outlets of the task, as Python's `outlets` does: what the task writes. Airflow shows an asset or
   * an alias as the Dag's dependencies, and a reference not at all. When the task succeeds, the runtime reports its
   * outlets and Airflow records an event for each asset among them; [Context.outletEvents] sets what the event
   * carries, and what an alias stands for. A later call adds to the earlier ones.
   *
   * @param assets Assets, aliases and references; a condition is not an outlet.
   * @return This handle, for chaining.
   * @throws IllegalArgumentException if an asset is `null`.
   */
  fun outlets(vararg assets: AssetLike): TaskRef<T> {
    def.addOutlets(assets)
    return this
  }

  /**
   * Adds [callbacks] for when the task starts, as Python's `on_execute_callback` does. Each call adds to the earlier
   * ones, so the callbacks are in the order of the calls.
   *
   * A [Callback] is a function of this SDK and a [PythonCallback] a Python function or class that Airflow runs. The
   * two are listed apart, and each keeps its order. A lambda is fine here.
   *
   * @param callbacks The callbacks to add.
   * @return This handle, for chaining.
   * @throws IllegalArgumentException if a callback is `null`, or a [PythonCallback] has an executor, which only the
   *    callback of a deadline alert takes.
   */
  fun onExecuteCallback(vararg callbacks: Callback?): TaskRef<T> {
    def.onExecuteCallback(*callbacks)
    return this
  }

  /**
   * As [onExecuteCallback] with [Callback]s, for Python callbacks built with
   * [org.apache.airflow.sdk.python.Python.callbackRef].
   */
  fun onExecuteCallback(vararg callbacks: PythonCallback?): TaskRef<T> {
    def.onExecuteCallback(*callbacks)
    return this
  }

  /**
   * Adds [callbacks] for when the task succeeds, as Python's `on_success_callback` does. Each call adds to the earlier
   * ones, so the callbacks are in the order of the calls.
   *
   * A [Callback] is a function of this SDK and a [PythonCallback] a Python function or class that Airflow runs. The
   * two are listed apart, and each keeps its order. A lambda is fine here.
   *
   * @param callbacks The callbacks to add.
   * @return This handle, for chaining.
   * @throws IllegalArgumentException if a callback is `null`, or a [PythonCallback] has an executor, which only the
   *    callback of a deadline alert takes.
   */
  fun onSuccessCallback(vararg callbacks: Callback?): TaskRef<T> {
    def.onSuccessCallback(*callbacks)
    return this
  }

  /**
   * As [onSuccessCallback] with [Callback]s, for Python callbacks built with
   * [org.apache.airflow.sdk.python.Python.callbackRef].
   */
  fun onSuccessCallback(vararg callbacks: PythonCallback?): TaskRef<T> {
    def.onSuccessCallback(*callbacks)
    return this
  }

  /**
   * Adds [callbacks] for when the task fails, as Python's `on_failure_callback` does. Each call adds to the earlier
   * ones, so the callbacks are in the order of the calls.
   *
   * A [Callback] is a function of this SDK and a [PythonCallback] a Python function or class that Airflow runs. The
   * two are listed apart, and each keeps its order. A lambda is fine here.
   *
   * @param callbacks The callbacks to add.
   * @return This handle, for chaining.
   * @throws IllegalArgumentException if a callback is `null`, or a [PythonCallback] has an executor, which only the
   *    callback of a deadline alert takes.
   */
  fun onFailureCallback(vararg callbacks: Callback?): TaskRef<T> {
    def.onFailureCallback(*callbacks)
    return this
  }

  /**
   * As [onFailureCallback] with [Callback]s, for Python callbacks built with
   * [org.apache.airflow.sdk.python.Python.callbackRef].
   */
  fun onFailureCallback(vararg callbacks: PythonCallback?): TaskRef<T> {
    def.onFailureCallback(*callbacks)
    return this
  }

  /**
   * Adds [callbacks] for when the task is retried, as Python's `on_retry_callback` does. Each call adds to the earlier
   * ones, so the callbacks are in the order of the calls.
   *
   * A [Callback] is a function of this SDK and a [PythonCallback] a Python function or class that Airflow runs. The
   * two are listed apart, and each keeps its order. A lambda is fine here.
   *
   * @param callbacks The callbacks to add.
   * @return This handle, for chaining.
   * @throws IllegalArgumentException if a callback is `null`, or a [PythonCallback] has an executor, which only the
   *    callback of a deadline alert takes.
   */
  fun onRetryCallback(vararg callbacks: Callback?): TaskRef<T> {
    def.onRetryCallback(*callbacks)
    return this
  }

  /**
   * As [onRetryCallback] with [Callback]s, for Python callbacks built with
   * [org.apache.airflow.sdk.python.Python.callbackRef].
   */
  fun onRetryCallback(vararg callbacks: PythonCallback?): TaskRef<T> {
    def.onRetryCallback(*callbacks)
    return this
  }

  /**
   * Adds [callbacks] for when the task is skipped, as Python's `on_skipped_callback` does. Each call adds to the
   * earlier ones, so the callbacks are in the order of the calls.
   *
   * A [Callback] is a function of this SDK and a [PythonCallback] a Python function or class that Airflow runs. The
   * two are listed apart, and each keeps its order. A lambda is fine here.
   *
   * @param callbacks The callbacks to add.
   * @return This handle, for chaining.
   * @throws IllegalArgumentException if a callback is `null`, or a [PythonCallback] has an executor, which only the
   *    callback of a deadline alert takes.
   */
  fun onSkippedCallback(vararg callbacks: Callback?): TaskRef<T> {
    def.onSkippedCallback(*callbacks)
    return this
  }

  /**
   * As [onSkippedCallback] with [Callback]s, for Python callbacks built with
   * [org.apache.airflow.sdk.python.Python.callbackRef].
   */
  fun onSkippedCallback(vararg callbacks: PythonCallback?): TaskRef<T> {
    def.onSkippedCallback(*callbacks)
    return this
  }
}

/**
 * The handle of a task in a task loop's body, which the generated wiring view of
 * an `@Airflow.Loop` class hands back. Passed to a task in the same loop, it
 * gives one iteration's result. Passed to a task outside the loop, whose
 * parameter is an [XComSequence], it gives every iteration's result.
 */
class LoopTaskRef<T> internal constructor(
  def: TaskDef,
) : TaskRef<T>(def) {
  companion object {
    /** The loop-body view of [ref]. Called by generated wiring code. */
    @JvmStatic
    fun <T> of(ref: TaskRef<T>): LoopTaskRef<T> = LoopTaskRef(ref.def)
  }
}
