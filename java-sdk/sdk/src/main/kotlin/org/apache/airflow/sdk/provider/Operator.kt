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

package org.apache.airflow.sdk.provider

import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import kotlin.Throws

/**
 * The Java form of Python's `BaseOperator`: a class that is one task's work, with the arguments of the Python operator
 * it stands for. Only [execute] is required; the other three methods do nothing unless the class overrides them.
 *
 * Airflow creates one object of the class for each task run, with its public no-argument constructor, so the methods
 * share the object's fields. The runner takes the steps in this order: it fills the `@Airflow.Param` fields, has Airflow
 * render the templated ones, calls [preExecute], [execute] and [postExecute], and pushes [execute]'s result as the
 * task's `return_value`.
 *
 * ```java
 * @ProviderOperator(module = "airflow.providers.example", name = "SubmitJobOperator")
 * public class SubmitJob implements Operator<String> {
 *   @Airflow.Param(required = true, templated = true)
 *   public String jobName;
 *
 *   @Override
 *   public String execute(Context context, Client client) throws Exception {
 *     return jobName;
 *   }
 * }
 * ```
 *
 * The annotation processor generates a binding for the class that a Dag builds an [org.apache.airflow.sdk.OperatorTask]
 * with, and [org.apache.airflow.sdk.DagDef.task] adds it to a Dag.
 *
 * A method that has the name of an optional method but another signature does not override it. The runner logs a
 * warning, once for each run, and calls the method that [Operator] has.
 *
 * The runner finds the optional methods a class overrides by reflection. A Kotlin class that delegates the interface
 * with `by` counts as overriding all three, because the compiler writes each method into the class.
 *
 * @param R What [execute] returns. `Void` says there is no result, and the task then pushes nothing. Any other type,
 *    `null` results included, is pushed.
 *
 * @see org.apache.airflow.sdk.StoppableTask
 */
interface Operator<R> {
  /**
   * Does the operator's work, after the arguments are set and rendered and [preExecute] has run.
   *
   * @param context Runtime context of the task run.
   * @param client Client for Airflow API calls scoped to this run.
   * @return The task's `return_value`, which downstream tasks receive.
   * @throws Exception on failure; the task fails, and its retries apply.
   */
  @Throws(Exception::class)
  fun execute(
    context: Context,
    client: Client,
  ): R

  /**
   * Runs after the templated arguments are rendered and before [execute]. A failure ends the run: nothing is executed
   * or pushed.
   */
  @Throws(Exception::class)
  fun preExecute(
    context: Context,
    client: Client,
  ) {
  }

  /**
   * Runs after [execute] and before the result is pushed, with the result. Python's `post_execute` gets no result, so
   * this is a difference. A failure ends the run: nothing is pushed.
   */
  @Throws(Exception::class)
  fun postExecute(
    context: Context,
    client: Client,
    result: R,
  ) {
  }

  /**
   * Called once when Airflow asks the task to stop, as [org.apache.airflow.sdk.StoppableTask.onKill] is, and with the same
   * rules: it runs on a thread of its own while [execute] keeps running, so what the two methods share must be safe to
   * use from two threads, and it can run before [execute] stored what it needs. The runner waits for it before it
   * reports. An operator that does not override this method does not catch the stop signal, and the JVM handles it.
   *
   * An [org.apache.airflow.sdk.ObjectStoragePath] transfer made with the context on the thread of this method is not
   * refused because Airflow asked the task to stop, so this method can clean up through a path.
   * [Context.isCancelled] still answers `true`.
   */
  @Throws(Exception::class)
  fun onKill(
    context: Context,
    client: Client,
  ) {
  }
}

/**
 * Names the Python class an [Operator] stands for, and makes the annotation processor generate its binding: a final
 * class named [name], in the package of the annotated class, whose `builder()` sets the arguments and whose `build()`
 * returns the [org.apache.airflow.sdk.OperatorTask] to give to [org.apache.airflow.sdk.DagDef.task].
 *
 * The annotated class is public and concrete, has a public no-argument constructor and implements [Operator]. [name] is
 * not its simple name, because the processor cannot generate a class that exists.
 *
 * @param module The Python module of the operator, such as `airflow.providers.example`.
 * @param name The Python class name, and the name of the generated binding.
 * @param description What the operator does. The SDK stores it and does not use it.
 * @param canSkipDownstream Whether the operator can skip the tasks after it. The SDK stores it and does not use it.
 */
@Retention(AnnotationRetention.RUNTIME)
@Target(AnnotationTarget.CLASS)
annotation class ProviderOperator(
  val module: String,
  val name: String,
  val description: String = "",
  val canSkipDownstream: Boolean = false,
)
