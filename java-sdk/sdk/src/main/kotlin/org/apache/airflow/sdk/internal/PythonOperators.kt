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

package org.apache.airflow.sdk.internal

import org.apache.airflow.sdk.Arg
import org.apache.airflow.sdk.LiteralArg
import org.apache.airflow.sdk.MappedTaskRef
import org.apache.airflow.sdk.OperatorArg
import org.apache.airflow.sdk.OperatorTask
import org.apache.airflow.sdk.OperatorTaskImpl
import org.apache.airflow.sdk.TaskRef
import java.time.Duration
import java.time.Instant
import java.time.OffsetDateTime
import java.time.temporal.TemporalAccessor
import java.time.temporal.TemporalAmount
import java.util.Calendar
import java.util.Date
import java.util.IdentityHashMap

/**
 * What a Python worker does with the settings of a task that runs an operator that Python implements, from a binding
 * or from [OperatorTask.useOperator]. The worker builds the operator from its class and its arguments alone (task-sdk,
 * `execution_time/provider_operator.py`, `build_provider_operator`). The task runner then reads some task settings
 * from the operator object it built, which has none of the settings the Dag set, and Airflow reads others from the
 * serialized task. So every key of `SchemaFields.TASK` is in exactly one of the three sets, and a test fails for a key
 * that is in none or in two: a setting that a later change adds cannot be written and then ignored.
 *
 * Python's code is cited with the paths of `airflow-core` and `task-sdk`.
 */
internal object PythonOperatorSettings {
  /**
   * The settings that reach the worker. `execution_timeout` travels in `ti_context.execution_timeout`
   * (`api_fastapi/execution_api/routes/task_instances.py:444-447`), which the worker passes to the operator it builds
   * (`execution_time/task_runner.py`, `_build_provider_task`, and `provider_operator.py:184-185`).
   */
  val appliedByWorker: Set<String> = setOf("execution_timeout")

  /**
   * The settings that the scheduler or the API server read from the serialized task, so the worker never needs them.
   * Each is read as follows.
   * - `retries`, `retry_delay`, `retry_exponential_backoff`, `max_retry_delay`: `models/taskinstance.py:1453` takes
   *   `max_tries` from the serialized task; `api_fastapi/execution_api/routes/task_instances.py:397` answers
   *   `should_retry` from it; the delay is read on the server (`models/taskinstance.py:2373-2374`).
   * - `queue`, `pool`, `pool_slots`, `weight_rule` and `priority_weight`, `executor`:
   *   `TaskInstance.refresh_from_task`, `models/taskinstance.py:1706-1716`.
   * - `trigger_rule`: `ti_deps/deps/trigger_rule_dep.py:115` and `:207`.
   * - `depends_on_past`, `ignore_first_depends_on_past`, `wait_for_downstream`: `ti_deps/deps/prev_dagrun_dep.py:156`,
   *   `:202` and `:226`.
   * - `wait_for_past_depends_before_skipping`: nothing reads the task attribute.
   * `DepContext.wait_for_past_depends_before_skipping` (`ti_deps/dep_context.py:83`) is an argument that the call
   * sites of the scheduler pass, so the serialized task never needs it; the setting stays in this set because no
   * worker applies it either.
   * - `max_active_tis_per_dag`, `max_active_tis_per_dagrun`: `ti_deps/deps/task_concurrency_dep.py:33-46`.
   * - `start_date`, `end_date`: `models/dagrun.py:2226-2230` decide which tasks a run has.
   * - `on_failure_fail_dagrun`: `models/dagrun.py:1318` and `:1323`. It is a key of a teardown only, so it is not in
   *   `SchemaFields.TASK`.
   * - `owner` and `doc_md`: `api_fastapi/core_api/datamodels/tasks.py:60` and `:79`.
   */
  val appliedByAirflow: Set<String> =
    setOf(
      "retries",
      "retry_delay",
      "retry_exponential_backoff",
      "max_retry_delay",
      "queue",
      "pool",
      "pool_slots",
      "priority_weight",
      "weight_rule",
      "executor",
      "trigger_rule",
      "depends_on_past",
      "ignore_first_depends_on_past",
      "wait_for_downstream",
      "wait_for_past_depends_before_skipping",
      "max_active_tis_per_dag",
      "max_active_tis_per_dagrun",
      "start_date",
      "end_date",
      "owner",
      "doc_md",
    )

  /**
   * The settings that the worker would read from the operator it built, or from nowhere, so a Dag that set one would
   * see it ignored: the task refuses them. Python reads `do_xcom_push` at `execution_time/task_runner.py:1485` and
   * `:3544`, `map_index_template` at `:395-397`, and the email settings at `:3236`, `:3648` and `:3658`. The inlets,
   * the outlets and the callbacks are not keys: the task's own methods refuse them for the same reason. The callbacks
   * of a Dag are functions of this SDK or Python references that Airflow reads from the serialized task, and the
   * worker of an operator that Python implements runs the task callbacks of the operator it built, which has none.
   */
  val rejected: Set<String> = setOf("do_xcom_push", "map_index_template", "email_on_failure", "email_on_retry")

  /** Every key that has a class. */
  val all: Set<String> get() = appliedByWorker + appliedByAirflow + rejected
}

/**
 * @suppress
 *
 * One argument of a binding of a Python operator, which a generated binding gives
 * [OperatorBuilder.python]. Public so that generated code can call it; not user-facing API.
 *
 * @property javaName The name of the builder method that sets the argument.
 * @property pythonName The argument's name in Python.
 * @property type The class of the Java type that sets it, as the builder method's parameter declares it.
 * @property required Whether the binding's `build` refuses a task that did not set it.
 * @property templated Whether the operator renders it, so it can take another task's result.
 */
class PythonParam(
  val javaName: String,
  val pythonName: String,
  val type: Class<*>,
  val required: Boolean,
  val templated: Boolean,
)

/** What [OperatorTask.useOperator] does. */
internal object PythonOperators {
  private const val PREFIX = "OperatorTask.useOperator"

  /** The class path of an operator everyone knows, for a message to give as an example. */
  private const val EXAMPLE = "airflow.providers.standard.operators.bash.BashOperator"

  fun use(
    classpath: String,
    kwargs: Map<String, Any?>,
    isSensor: Boolean = false,
  ): OperatorTask<Any?> {
    require(classpath.isNotEmpty()) { "$PREFIX: classpath is empty" }
    require(!classpath.hasLoneSurrogate()) { "$PREFIX: classpath \"$classpath\" holds a lone surrogate, which has no UTF-8 encoding" }
    val dot = classpath.lastIndexOf('.')
    require(dot > 0 && dot < classpath.length - 1) {
      "$PREFIX: classpath \"$classpath\" must be a module and a class, such as \"$EXAMPLE\""
    }
    // A Java map can hold a null key, which Kotlin's type does not say.
    val names: List<String?> = kwargs.keys.toList<String?>().sortedWith { a, b -> compareCodePoints(a, b) }
    val args = linkedMapOf<String, OperatorArg>()
    for (name in names) {
      requireNotNull(name) { "$PREFIX: kwargs has a null argument name" }
      require(name.isNotEmpty()) { "$PREFIX: kwargs has an empty argument name" }
      require(!name.hasLoneSurrogate()) { "$PREFIX: argument name \"$name\" holds a lone surrogate, which has no UTF-8 encoding" }
      args[name] = argument(name, kwargs[name])
    }
    return OperatorTaskImpl<Any?>(null, classpath.substring(0, dot), classpath.substring(dot + 1), emptyList(), classpath, args, isSensor)
  }

  private fun argument(
    name: String,
    value: Any?,
  ): OperatorArg {
    when (value) {
      is MappedTaskRef<*> ->
        throw IllegalArgumentException(
          "$PREFIX: argument \"$name\" takes the result of task \"${value.def.id}\", which runs more than once",
        )
      is TaskRef<*> -> {
        require(!value.def.isMapped) {
          "$PREFIX: argument \"$name\" takes the result of task \"${value.def.id}\", which runs more than once"
        }
        return OperatorArg.Upstream(value)
      }
      is LiteralArg<*> -> return argument(name, value.value)
    }
    checkInside(name, value)
    return try {
      when (value) {
        is Duration -> durationLiteral(value)
        is Instant -> instantLiteral(value)
        is OffsetDateTime -> instantLiteral(value.toInstant())
        else -> OperatorArg.Literal(encodeOperatorArgument(value), null)
      }
    } catch (e: IllegalArgumentException) {
      throw IllegalArgumentException("$PREFIX: argument \"$name\": ${e.message}", e)
    }
  }

  /**
   * Refuses what cannot be written as a JSON value, before Jackson is asked: a task result in a map, a list, an array
   * or a set, which is no JSON; and a `java.time` value that is not the whole argument, or is not one of the three the
   * worker converts. The walk keeps its own list and a set of what it has seen, so a structure that holds itself ends
   * it.
   */
  private fun checkInside(
    name: String,
    whole: Any?,
  ) {
    val seen = IdentityHashMap<Any, Boolean>()
    val pending = ArrayDeque<Any?>()
    pending.addLast(whole)
    var isWhole = true
    while (pending.isNotEmpty()) {
      val node = pending.removeLast()
      val atTop = isWhole
      isWhole = false
      when {
        node == null -> Unit
        !atTop && node is Arg<*> ->
          throw IllegalArgumentException(
            "$PREFIX: argument \"$name\" holds a task result inside a value; a task result must be the whole argument",
          )
        node is Duration || node is Instant || node is OffsetDateTime -> if (!atTop) throw temporal(name, node)
        node is TemporalAccessor || node is TemporalAmount || node is Date || node is Calendar -> throw temporal(name, node)
        node is Map<*, *> && seen.put(node, true) == null -> {
          node.keys.forEach { pending.addLast(it) }
          node.values.forEach { pending.addLast(it) }
        }
        node is Iterable<*> && seen.put(node, true) == null -> node.forEach { pending.addLast(it) }
        node is Array<*> && seen.put(node, true) == null -> node.forEach { pending.addLast(it) }
      }
    }
  }

  private fun temporal(
    name: String,
    value: Any,
  ) = IllegalArgumentException(
    "$PREFIX: argument \"$name\" holds a ${value.javaClass.name}, which JSON has no form for; only a whole argument that is a " +
      "java.time.Duration, java.time.Instant or java.time.OffsetDateTime is converted",
  )

  private fun compareCodePoints(
    a: String?,
    b: String?,
  ): Int {
    if (a == null || b == null) {
      return if (a == b) {
        0
      } else if (a == null) {
        -1
      } else {
        1
      }
    }
    val left = a.codePoints().toArray()
    val right = b.codePoints().toArray()
    for (i in 0 until minOf(left.size, right.size)) if (left[i] != right[i]) return left[i].compareTo(right[i])
    return left.size.compareTo(right.size)
  }
}
