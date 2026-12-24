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

import org.apache.airflow.sdk.internal.OperatorSpec
import org.apache.airflow.sdk.internal.PythonOperators

/**
 * An operator with its arguments, as the build method of a generated binding returns it, for [DagDef.task] to add to a
 * Dag as a task:
 *
 * ```java
 * dag.task("submit", SubmitJobOperator.builder().jobName("nightly").build());
 * ```
 *
 * Nothing about the operator runs when the Dag is built. The task creates the operator and sets its arguments when it
 * runs, from the arguments the Dag recorded.
 *
 * An operator that Python implements, from a binding of a Python provider or from [useOperator], runs on a Python
 * worker instead: the worker builds it from its class and its arguments and applies no other setting of the task than
 * the ones Airflow itself reads. [DagDef.task] and the task's own methods refuse a setting that the worker would
 * ignore, such as `doXcomPush`, `outlets` or a callback, and the task does not take the Dag's queue, so set the queue
 * of a Python worker on the task, or leave it to `[operators] default_queue`.
 *
 * @param R What the operator returns.
 */
interface OperatorTask<out R> {
  companion object {
    /**
     * An operator that Python implements, by its class path, without a binding:
     *
     * ```java
     * dag.task("shell", OperatorTask.useOperator(
     *     "airflow.providers.standard.operators.bash.BashOperator",
     *     Map.of("bash_command", "echo {{ ds }}")));
     * ```
     *
     * A Python worker builds the operator from the class path and [kwargs], which take the Python names of the
     * arguments. Nothing checks the class path or the names: a wrong one fails the task when it starts, without a
     * retry. [kwargs] is copied when this is called, and its entries are written in the order of their names.
     *
     * A value is anything JSON holds, or a [java.time.Duration], an [java.time.Instant] or an
     * [java.time.OffsetDateTime] that is the whole argument, which are written as a number of seconds and as an RFC
     * 3339 UTC string, each with the schema that tells the worker to convert it back. A [TaskRef] that is the whole
     * argument is the result of that task, which becomes an upstream of this one; the worker takes a result only for a
     * template field of the operator, which Java cannot know, so it fails the task at start for another argument. The
     * task has no template fields of its own. A whole number that is a `double` is written as `1.0`, which Python
     * reads as a float. An [ObjectStoragePath] is refused at any depth: the worker converts only a date-time and a
     * duration, so the operator would get the dict that the path is written as. Pass the path as its text, with
     * `toString()`.
     *
     * A kwarg that is named like a setting of the operator, such as `do_xcom_push`, reaches the operator's constructor
     * and takes effect on the worker, which the checks of [DagDef.task] do not see.
     *
     * @param classpath The Python module and class, such as `airflow.providers.standard.operators.bash.BashOperator`.
     * @param kwargs The arguments by their Python names.
     * @return The task, whose result is what the operator returns.
     * @throws IllegalArgumentException if [classpath] is not a module and a class, or holds a lone surrogate; a name
     * is null, empty or holds a lone surrogate; or a value is not one of the above, is a [TaskRef] inside another
     * value, holds an [ObjectStoragePath], or is the result of a task that runs more than once.
     */
    @JvmStatic
    fun useOperator(
      classpath: String,
      kwargs: Map<String, @JvmSuppressWildcards Any?>,
    ): OperatorTask<Any?> = PythonOperators.use(classpath, kwargs, false)

    /**
     * A Python sensor, by its class path, without a binding. It is [useOperator] for a class that is a sensor: Airflow
     * cannot know that from the class path, and it holds a task that reschedules until its next poke only when the Dag
     * says the task is a sensor. The Dag then writes `_is_sensor` and nothing else of a sensor, as Python's own Dag
     * does for a Python-run binding. The worker reads the sensor's settings, such as `mode` and `poke_interval`, from
     * [kwargs], and every other rule of [useOperator] holds.
     *
     * ```java
     * dag.task("wait", OperatorTask.useSensor(
     *     "airflow.providers.standard.sensors.filesystem.FileSensor",
     *     Map.of("filepath", "/data/ready", "mode", "reschedule")));
     * ```
     *
     * @param classpath The Python module and class of the sensor.
     * @param kwargs The arguments by their Python names.
     * @return The task, whose result is what the sensor returns.
     * @throws IllegalArgumentException as [useOperator] does.
     */
    @JvmStatic
    fun useSensor(
      classpath: String,
      kwargs: Map<String, @JvmSuppressWildcards Any?>,
    ): OperatorTask<Any?> = PythonOperators.use(classpath, kwargs, true)
  }
}

/** What one argument of an operator is when the Dag is built. */
internal sealed class OperatorArg {
  /** A value, already encoded as JSON, with the `format` of its `value_schema` when JSON has no form for its type. */
  class Literal(
    val value: Any?,
    val schema: Map<String, String>?,
  ) : OperatorArg()

  /** The result of another task. */
  class Upstream(
    val task: TaskRef<*>,
  ) : OperatorArg()
}

/**
 * The [OperatorTask] a [org.apache.airflow.sdk.internal.OperatorBuilder] builds, or [useOperator] returns.
 *
 * @property spec What reflection found in the operator class, or null when Python implements the operator, so this
 *    runtime has no class for it.
 * @property module The Python module of the operator.
 * @property pythonClassName The Python class name of the operator.
 * @property templateFields The Python names of the arguments that Airflow renders.
 * @property args The arguments that were set, by Python name, in the order the operator declares them.
 * @property isSensor Whether the Python class is a sensor, which the Dag writes as `_is_sensor` so that Airflow holds the task
 *    until its reschedule date, as it does for a sensor of a Python Dag.
 */
internal class OperatorTaskImpl<out R>(
  val spec: OperatorSpec?,
  val module: String,
  val pythonClassName: String,
  val templateFields: List<String>,
  val bindingName: String,
  val args: Map<String, OperatorArg>,
  val isSensor: Boolean = false,
) : OperatorTask<R> {
  /** The operator task of a class that this SDK implements. */
  constructor(spec: OperatorSpec, bindingName: String, args: Map<String, OperatorArg>) :
    this(spec, spec.module, spec.pythonClassName, spec.templatedParams.map { it.pythonName }, bindingName, args)

  /** Whether a Python worker runs the operator, which no class of this SDK implements. */
  val implementedInPython: Boolean get() = spec == null

  /** The tasks whose results this operator takes, by the Python name of the argument that takes each. */
  val upstreams: Map<String, TaskRef<*>> =
    args.entries
      .mapNotNull { (name, arg) -> (arg as? OperatorArg.Upstream)?.let { name to it.task } }
      .toMap(linkedMapOf())
}
