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
 * What one poke of a sensor found: it is done, with a value or without one, or it is not.
 *
 * ```java
 * return ready ? PokeResult.done(rowCount) : PokeResult.notDone();
 * ```
 *
 * A sensor that is done with a value pushes it as its `return_value`, as Python's `PokeReturnValue` does. `done(null)` is done
 * with no value, which pushes nothing, as a `PokeReturnValue` whose value is `None` does. Any other value is pushed, `0`, `false`,
 * `""` and an empty list included.
 *
 * @param T The type of the value the sensor is done with.
 */
class PokeResult<T> private constructor(
  /** Whether the poke found what the sensor waits for. */
  val isDone: Boolean,
  private val value: T?,
) {
  /** The value the sensor is done with, or `null` when it is not done or is done with no value. */
  fun value(): T? = value

  override fun equals(other: Any?): Boolean = other is PokeResult<*> && other.isDone == isDone && other.value == value

  override fun hashCode(): Int = 31 * isDone.hashCode() + (value?.hashCode() ?: 0)

  override fun toString(): String = if (isDone) "PokeResult.done($value)" else "PokeResult.notDone()"

  companion object {
    /** The sensor is done, with [value], or with no value when it is `null`. */
    @JvmStatic
    fun <T> done(value: T?): PokeResult<T> = PokeResult(true, value)

    /** The sensor is not done: the loop waits and pokes again, or reschedules the task. */
    @JvmStatic
    fun <T> notDone(): PokeResult<T> = PokeResult(false, null)
  }
}
