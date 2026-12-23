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
 * @param R What the operator returns.
 */
interface OperatorTask<out R>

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
 * The [OperatorTask] a [org.apache.airflow.sdk.internal.OperatorBuilder] builds.
 *
 * @property args The arguments that were set, by Python name, in the order the operator declares them.
 */
internal class OperatorTaskImpl<out R>(
  val spec: OperatorSpec,
  val bindingName: String,
  val args: Map<String, OperatorArg>,
) : OperatorTask<R> {
  /** The tasks whose results this operator takes, by the Python name of the argument that takes each. */
  val upstreams: Map<String, TaskRef<*>> =
    args.entries
      .mapNotNull { (name, arg) -> (arg as? OperatorArg.Upstream)?.let { name to it.task } }
      .toMap(linkedMapOf())
}
