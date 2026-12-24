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

import org.apache.airflow.sdk.PartitionMapper
import org.apache.airflow.sdk.Timetable
import org.apache.airflow.sdk.Trigger
import org.apache.airflow.sdk.internal.MapperImpl
import org.apache.airflow.sdk.internal.TimetableImpl
import org.apache.airflow.sdk.internal.TriggerImpl
import org.apache.airflow.sdk.internal.checkImportPath
import org.apache.airflow.sdk.internal.encodeKwargs
import org.apache.airflow.sdk.internal.requireEncodable

/**
 * References to Python classes, for what Airflow or a plugin provides and this SDK has no builder for: a custom timetable
 * or partition mapper, and the trigger of an asset watcher.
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
}
