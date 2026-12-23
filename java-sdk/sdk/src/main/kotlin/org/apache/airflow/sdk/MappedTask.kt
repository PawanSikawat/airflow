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

import java.lang.invoke.SerializedLambda

/**
 * What an expand argument of a mapped task reads, as the tree Airflow stores it as. Public types built on top
 * of it make a source; this is what the Dag records and writes.
 */
internal sealed class MapSource {
  /** The tasks this reads, each an upstream of the mapped task. */
  abstract val tasks: List<TaskDef>

  /** A task's return value: the list an unmapped task returned, or every instance of a mapped one. */
  class Of(
    val def: TaskDef,
  ) : MapSource() {
    override val tasks get() = listOf(def)
  }

  /** An inline list, or a dict whose items are expanded. It reads no task, and is never nested in another source. */
  class Items(
    val value: Any?,
  ) : MapSource() {
    override val tasks get() = emptyList<TaskDef>()
  }

  /** [source] with [functions] applied to each element, in order. A `map` of a `map` is one source with both. */
  class Mapped(
    val source: MapSource,
    val functions: List<MapFn<*, *>>,
  ) : MapSource() {
    override val tasks get() = source.tasks
  }

  /** The elements of [parts] taken together by index. [fill] pads a shorter part when [hasFill], `null` included. */
  class Zipped(
    val parts: List<MapSource>,
    val hasFill: Boolean = false,
    val fill: Any? = null,
  ) : MapSource() {
    override val tasks get() = parts.flatMap { it.tasks }
  }

  /** The elements of [parts], one after the other. */
  class Concatenated(
    val parts: List<MapSource>,
  ) : MapSource() {
    override val tasks get() = parts.flatMap { it.tasks }
  }
}

/** What a mapped task is given for one of its parameters. */
internal sealed class MappedInput {
  /** The same for every instance: an inline constant. */
  class Value(
    val value: Any?,
  ) : MappedInput()

  /** The same for every instance: the output of [def], or every instance of it when [def] is mapped. */
  class Task(
    val def: TaskDef,
  ) : MappedInput()

  /** One element of [source] for each instance. */
  class Expand(
    val source: MapSource,
  ) : MappedInput()
}

/** The parameters of a mapped task, in the order the task method declares them. */
internal class MappedSpec(
  val inputs: List<MappedInput>,
) {
  /** The tasks the parameters read, each an upstream of the mapped task. */
  fun upstreams(): List<TaskDef> =
    inputs.flatMap {
      when (it) {
        is MappedInput.Value -> emptyList()
        is MappedInput.Task -> listOf(it.def)
        is MappedInput.Expand -> it.source.tasks
      }
    }
}

/**
 * The name Airflow shows for a `map` callable: the method a lambda or method reference runs, such as
 * `java.lang.String::strip`, read from its [SerializedLambda]. A callable that does not expose one, such as an
 * instance of a named class, or a lambda in a module not opened to the SDK, is named by its class.
 *
 * The name is for display only: the runtime finds the callable in its own Dag, never through this string.
 */
internal fun callableName(function: MapFn<*, *>): String =
  try {
    val writeReplace = function.javaClass.getDeclaredMethod("writeReplace").apply { isAccessible = true }
    val lambda = writeReplace.invoke(function) as SerializedLambda
    "${lambda.implClass.replace('/', '.')}::${lambda.implMethodName}"
  } catch (e: ReflectiveOperationException) {
    function.javaClass.name
  } catch (e: RuntimeException) {
    function.javaClass.name
  }
