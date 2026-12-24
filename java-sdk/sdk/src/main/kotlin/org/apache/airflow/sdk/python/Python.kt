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

package org.apache.airflow.sdk.python

import org.apache.airflow.sdk.DeadlineReference
import org.apache.airflow.sdk.PartitionMapper
import org.apache.airflow.sdk.PythonAsyncCallback
import org.apache.airflow.sdk.PythonCallback
import org.apache.airflow.sdk.Timetable
import org.apache.airflow.sdk.Trigger
import org.apache.airflow.sdk.internal.MapperImpl
import org.apache.airflow.sdk.internal.TimetableImpl
import org.apache.airflow.sdk.internal.TriggerImpl
import org.apache.airflow.sdk.internal.checkCallbackKwargs
import org.apache.airflow.sdk.internal.checkCallbackName
import org.apache.airflow.sdk.internal.checkCallbackPath
import org.apache.airflow.sdk.internal.checkImportPath
import org.apache.airflow.sdk.internal.encodeKwargs
import org.apache.airflow.sdk.internal.requireEncodable

/**
 * References to Python classes and functions, for what Airflow or a plugin provides and this SDK has no builder for: a
 * custom timetable or partition mapper, the trigger of an asset watcher, a callback, and a custom deadline reference.
 *
 * Airflow builds the Python object from the import path and the keyword arguments in the Dag processor, so the class has
 * to be importable there. Airflow accepts a built-in class, or one a plugin registers; any other path is an import error
 * for the Dag.
 *
 * The arguments take what a Python object can be rebuilt from: a `String`, a `Number` (a `Byte`, `Short`, `Int`, `Long`,
 * `Float`, `Double`, or a `BigInteger` that fits a `Long`, but not a `BigDecimal`), a `Boolean`, `null`, a `List`, a
 * `Map` with `String` keys, an `Instant`, an `OffsetDateTime`, a `Duration` and an [org.apache.airflow.sdk.AssetExpression].
 * A `String` or a map key that holds a lone surrogate, which has no UTF-8 encoding, is refused too. Anything else throws
 * `IllegalArgumentException` when the reference is built.
 */
object Python {
  private const val TIMETABLE_EXAMPLE = "my_plugin.timetables.Workday"

  /**
   * A timetable of a Python class, built by Airflow as `Class(**kwargs)`.
   *
   * @param path The import path of the class, such as `my_plugin.timetables.Workday`.
   * @param kwargs The keyword arguments of its constructor.
   * @throws IllegalArgumentException if [path] is not a dotted import path or [kwargs] holds a value Python cannot be
   *    given, such as a string with a lone surrogate, which has no UTF-8 encoding.
   */
  @JvmStatic
  fun timetableRef(
    path: String,
    kwargs: Map<String, *>,
  ): Timetable {
    checkImportPath("Python.timetableRef", path, TIMETABLE_EXAMPLE)
    val form = linkedMapOf("__type" to path, "__kwargs" to encodeKwargs("Python.timetableRef", kwargs))
    return TimetableImpl(form, "Python.timetableRef(\"$path\")")
  }

  /**
   * A partition mapper of a Python class, built by Airflow as `Class(**kwargs)`.
   *
   * @param path The import path of the class, such as `my_plugin.mappers.FiscalQuarter`.
   * @param kwargs The keyword arguments of its constructor.
   * @throws IllegalArgumentException if [path] is not a dotted import path or [kwargs] holds a value Python cannot be
   *    given, such as a string with a lone surrogate, which has no UTF-8 encoding.
   */
  @JvmStatic
  fun partitionMapperRef(
    path: String,
    kwargs: Map<String, *>,
  ): PartitionMapper {
    checkImportPath("Python.partitionMapperRef", path, "my_plugin.mappers.FiscalQuarter")
    val form = linkedMapOf("__type" to path, "__kwargs" to encodeKwargs("Python.partitionMapperRef", kwargs))
    return MapperImpl(form, "Python.partitionMapperRef(\"$path\")")
  }

  /**
   * A trigger of a Python class, for an [org.apache.airflow.sdk.AssetWatcher]. The class has to inherit `BaseEventTrigger`.
   *
   * @param path The import path of the class, such as `my_plugin.triggers.OrdersQueueTrigger`.
   * @param kwargs The keyword arguments of its constructor.
   * @throws IllegalArgumentException if [path] is not a dotted import path or [kwargs] holds a value Python cannot be
   *    given, such as a string with a lone surrogate, which has no UTF-8 encoding.
   */
  @JvmStatic
  fun triggerRef(
    path: String,
    kwargs: Map<String, *>,
  ): Trigger = trigger(path, kwargs, null)

  /**
   * A trigger of a Python class that runs on the triggerer queue [queue].
   *
   * @param queue The triggerer queue; an empty one is the default queue.
   * @throws IllegalArgumentException as [triggerRef] without a queue, and if [queue] holds a lone surrogate.
   */
  @JvmStatic
  fun triggerRef(
    path: String,
    kwargs: Map<String, *>,
    queue: String,
  ): Trigger = trigger(path, kwargs, queue.ifEmpty { null })

  private fun trigger(
    path: String,
    kwargs: Map<String, *>,
    queue: String?,
  ): Trigger {
    checkImportPath("Python.triggerRef", path, "my_plugin.triggers.OrdersQueueTrigger")
    queue?.let { requireEncodable("Python.triggerRef: queue", it) }
    return TriggerImpl(path, encodeKwargs("Python.triggerRef", kwargs), queue)
  }

  private const val CALLBACK_EXAMPLE = "my_plugin.alerts.notify"

  /**
   * A Python function or class that Airflow calls as a callback of a Dag or a task, with the keyword arguments and the
   * Python context that it gets. A notifier class such as `airflow.providers.smtp.notifications.smtp.SmtpNotifier` is
   * one. It runs in a Python process, and has to be importable there.
   *
   * @param path The import path, such as `my_plugin.alerts.notify`. Surrounding whitespace is dropped, and a single
   *    name is a path, as in Python.
   * @param kwargs The keyword arguments. They cannot use the name `context`, which Airflow passes the context in, as
   *    Python's `Callback` refuses it too.
   * @throws IllegalArgumentException if [path] is not a dotted path, or [kwargs] holds a value Python cannot be given,
   *    such as a string with a lone surrogate, which has no UTF-8 encoding.
   */
  @JvmStatic
  fun callbackRef(
    path: String?,
    kwargs: Map<String, *>?,
  ): PythonCallback = callback(path, kwargs, null)

  /**
   * A Python callback that runs on the executor [executor], which only the callback of a deadline alert takes.
   *
   * @param executor The name of the executor, which cannot be blank.
   * @throws IllegalArgumentException as [callbackRef] without an executor, and if [executor] is `null` or blank.
   */
  @JvmStatic
  fun callbackRef(
    path: String?,
    kwargs: Map<String, *>?,
    executor: String?,
  ): PythonCallback {
    requireNotNull(executor) { "Python.callbackRef: executor must not be null; use callbackRef(path, kwargs) for none" }
    return callback(path, kwargs, checkCallbackName("Python.callbackRef", "executor", executor))
  }

  private fun callback(
    path: String?,
    kwargs: Map<String, *>?,
    executor: String?,
  ): PythonCallback =
    PythonCallback(
      checkCallbackPath("Python.callbackRef", path, "a Python callback", CALLBACK_EXAMPLE),
      checkCallbackKwargs("Python.callbackRef", kwargs, reserveContext = true),
      executor,
    )

  /**
   * A Python function or class that Airflow calls in the triggerer as the callback of a deadline alert, which is the
   * only place that takes one. It has to be awaitable.
   *
   * @param path The import path, as [callbackRef] takes it.
   * @param kwargs The keyword arguments, as [callbackRef] takes them.
   * @throws IllegalArgumentException as [callbackRef].
   */
  @JvmStatic
  fun asyncCallbackRef(
    path: String?,
    kwargs: Map<String, *>?,
  ): PythonAsyncCallback = asyncCallback(path, kwargs, null)

  /**
   * An async Python callback that runs on the triggerer queue [queue].
   *
   * @param queue The name of the queue, which cannot be blank.
   * @throws IllegalArgumentException as [callbackRef], and if [queue] is `null` or blank.
   */
  @JvmStatic
  fun asyncCallbackRef(
    path: String?,
    kwargs: Map<String, *>?,
    queue: String?,
  ): PythonAsyncCallback {
    requireNotNull(queue) { "Python.asyncCallbackRef: queue must not be null; use asyncCallbackRef(path, kwargs) for none" }
    return asyncCallback(path, kwargs, checkCallbackName("Python.asyncCallbackRef", "queue", queue))
  }

  private fun asyncCallback(
    path: String?,
    kwargs: Map<String, *>?,
    queue: String?,
  ): PythonAsyncCallback =
    PythonAsyncCallback(
      checkCallbackPath("Python.asyncCallbackRef", path, "a Python callback", CALLBACK_EXAMPLE),
      checkCallbackKwargs("Python.asyncCallbackRef", kwargs, reserveContext = true),
      queue,
    )

  /**
   * A deadline reference of a Python class that a plugin registers in `deadline_references`, built by Airflow as
   * `Class(**kwargs)`. It is what a deadline alert counts its interval from.
   *
   * @param path The import path of the class, as [callbackRef] takes a path.
   * @param kwargs The keyword arguments of its constructor.
   * @throws IllegalArgumentException if [path] is not a dotted path or [kwargs] holds a value Python cannot be given.
   */
  @JvmStatic
  fun deadlineReferenceRef(
    path: String?,
    kwargs: Map<String, *>?,
  ): DeadlineReference =
    DeadlineReference(
      linkedMapOf(
        "kind" to "python",
        "path" to checkCallbackPath("Python.deadlineReferenceRef", path, "a Python deadline reference", "my_plugin.deadlines.Landed"),
        "kwargs" to checkCallbackKwargs("Python.deadlineReferenceRef", kwargs, reserveContext = false),
      ),
    )
}
