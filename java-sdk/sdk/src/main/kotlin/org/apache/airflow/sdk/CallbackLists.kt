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
 * The callback types of a Dag or a task, by the name Airflow gives each: the key of its flag and of `callback_defs`.
 */
internal enum class CallbackType(
  val key: String,
) {
  ON_EXECUTE("on_execute_callback"),
  ON_SUCCESS("on_success_callback"),
  ON_FAILURE("on_failure_callback"),
  ON_RETRY("on_retry_callback"),
  ON_SKIPPED("on_skipped_callback"),
}

/** One callback of a list: a function of this SDK, or a Python reference that Airflow runs. */
internal sealed interface CallbackEntry {
  class Function(
    val callback: Callback,
  ) : CallbackEntry

  class Reference(
    val callback: PythonCallback,
  ) : CallbackEntry
}

/**
 * The callbacks of one Dag or task, by type, in the order they were added. Python references and functions share the
 * list but are written apart: the flag of a type says that it has any, and `callback_defs` holds the references.
 *
 * @param owner How an error names whose callbacks these are, such as `Dag 'd'` or `task 't'`.
 */
internal class CallbackLists(
  private val owner: String,
) {
  private val lists = linkedMapOf<CallbackType, MutableList<CallbackEntry>>()

  /** Types that have at least one callback, in the order of [CallbackType]. */
  val types: List<CallbackType> get() = CallbackType.entries.filter { lists[it].orEmpty().isNotEmpty() }

  /** The functions of this SDK in the list of [type], in the order they were added. */
  fun functions(type: CallbackType): List<Callback> = lists[type].orEmpty().filterIsInstance<CallbackEntry.Function>().map { it.callback }

  fun references(type: CallbackType): List<PythonCallback> =
    lists[type].orEmpty().filterIsInstance<CallbackEntry.Reference>().map { it.callback }

  /**
   * Appends [callbacks] to the list of [type], all or none of them.
   *
   * @param method The method the author called, which an error names.
   * @throws IllegalArgumentException if a callback is `null`, or is a reference with an executor, which only the
   *    callback of a deadline alert takes.
   */
  fun add(
    type: CallbackType,
    method: String,
    callbacks: Array<out Any?>,
  ) {
    val entries =
      callbacks.mapIndexed { index, callback ->
        fun fail(reason: String): Nothing = throw IllegalArgumentException("$method of $owner: callbacks[$index] $reason")
        when (callback) {
          null -> fail("is null")
          is Callback -> CallbackEntry.Function(callback)
          is PythonCallback -> {
            if (callback.executor != null) {
              fail("is a Python.callbackRef with an executor, which only the callback of a deadline alert takes")
            }
            CallbackEntry.Reference(callback)
          }
          else -> fail("is a ${callback.javaClass.name}, which is not a Callback or a PythonCallback")
        }
      }
    lists.getOrPut(type) { mutableListOf() } += entries
  }
}
