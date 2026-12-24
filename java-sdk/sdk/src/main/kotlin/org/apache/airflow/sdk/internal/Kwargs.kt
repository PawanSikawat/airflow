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

import org.apache.airflow.sdk.Asset
import org.apache.airflow.sdk.AssetAlias
import org.apache.airflow.sdk.AssetCondition
import org.apache.airflow.sdk.AssetExpression
import org.apache.airflow.sdk.AssetRef
import org.apache.airflow.sdk.PartitionMapper
import org.apache.airflow.sdk.Timetable
import org.apache.airflow.sdk.Trigger
import org.apache.airflow.sdk.formOf
import org.apache.airflow.sdk.unsupported
import java.math.BigInteger
import java.time.Duration
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.IdentityHashMap

/** A trigger built from the import path of a Python class and the arguments of its constructor. */
internal class TriggerImpl(
  private val classpath: String,
  private val kwargs: Map<String, Any?>,
  private val queue: String?,
) : Trigger {
  /** What the Dag processor's parse step reads: `classpath`, `kwargs` and, when set, `queue`. */
  fun form(): Map<String, Any?> =
    linkedMapOf<String, Any?>("classpath" to classpath, "kwargs" to kwargs).also { queue?.let { queue -> it["queue"] = queue } }
}

/**
 * A timetable, with what the SDK needs to check about it before Airflow builds it.
 *
 * @property wire What the Dag sends as `timetable`: a string, `null` or `{"__type", "__kwargs"}`.
 * @property canBeScheduled Whether the timetable ever creates a run by itself, as Python's `can_be_scheduled`.
 * @property activeRunsLimit The most runs the timetable lets be active at once, as `active_runs_limit`; null for no limit.
 * @property takesAssets Whether the timetable schedules on assets, which another one cannot be built around.
 * @property assets The condition an asset timetable schedules on, which the runtime reads the concrete assets of.
 * @property name How an error message names it.
 */
internal class TimetableImpl(
  val wire: Any?,
  val name: String,
  val canBeScheduled: Boolean = true,
  val activeRunsLimit: Int? = null,
  val takesAssets: Boolean = false,
  val isNone: Boolean = false,
  val assets: AssetExpression? = null,
) : Timetable

/** A partition mapper, a window or a wait policy, with what a rollup or a fan-out checks about it. */
internal class MapperImpl(
  val form: Map<String, Any?>,
  val name: String,
  val readsDates: Boolean? = null,
  val isRollup: Boolean = false,
) : PartitionMapper

private const val ACCEPTED =
  "pass a String, a Number, a Boolean, null, a List, a Map, an Instant, an OffsetDateTime, a Duration or an AssetExpression"

/**
 * Encodes the arguments of a Python reference as core ADR-0019 decision 6 lists them, so the Dag processor's parse step
 * rebuilds the Python values.
 *
 * Strings, booleans and `null` stay as they are, and so do numbers, with an integer kept an integer and a
 * `Float` or `Double` kept floating point. A number is a `Byte`, `Short`, `Int`, `Long`, `Float`, `Double` or a
 * `BigInteger` that fits a `Long`; any other, such as a `BigDecimal`, is refused rather than rounded to a `Double`. A `List` is written element by element, and a `Map` as
 * `{"__type": "dict", "__var": {...}}` with its keys in code point order. An [Instant] and an [OffsetDateTime] are
 * `{"__type": "datetime", "__var": <epoch seconds>}`, a [Duration] `{"__type": "timedelta", "__var": <seconds>}` and an
 * [AssetExpression] its form.
 *
 * @param method Names the call in an error, such as `Python.timetableRef`.
 * @throws IllegalArgumentException if a value is of another type, is not finite or does not fit, an asset has watchers,
 *    a map has a key that is not a String, or a collection holds itself.
 */
internal fun encodeKwargs(
  method: String,
  kwargs: Map<String, *>,
): Map<String, Any?> {
  val open = IdentityHashMap<Any, Boolean>()
  val encoded = LinkedHashMap<String, Any?>()
  kwargs.forEach { (key, value) ->
    requireEncodable("$method: kwargs has a key that", key)
    encoded[key] = encodeKwarg(method, "kwargs[\"$key\"]", value, open)
  }
  return sortedByCodePoint(encoded)
}

private fun encodeKwarg(
  method: String,
  label: String,
  value: Any?,
  open: IdentityHashMap<Any, Boolean>,
): Any? {
  fun fail(reason: String): Nothing = throw IllegalArgumentException("$method: $label $reason")
  return when (value) {
    null, is Boolean -> value
    is String -> {
      requireEncodable("$method: $label", value)
      value
    }
    is Byte, is Short, is Int, is Long -> value
    is Float -> finite(value.toDouble(), ::fail)
    is Double -> finite(value, ::fail)
    is BigInteger -> if (value.bitLength() < Long.SIZE_BITS) value.toLong() else fail("holds a number MessagePack cannot hold")
    is Number -> fail(refusedNumber("holds", value))
    is Instant -> datetime(value, ::fail)
    is OffsetDateTime -> datetime(value.toInstant(), ::fail)
    is Duration -> mapOf("__type" to "timedelta", "__var" to value.seconds + value.nano / 1e9)
    is Map<*, *> -> {
      if (open.put(value, true) != null) fail("refers back to itself, so it cannot be sent")
      val items = LinkedHashMap<String, Any?>()
      value.entries.forEach { (key, item) ->
        if (key !is String) fail("has a key of type ${key?.javaClass?.simpleName}; keys must be Strings")
        requireEncodable("$method: $label has a key that", key)
        items[key] = encodeKwarg(method, "$label[\"$key\"]", item, open)
      }
      open.remove(value)
      mapOf("__type" to "dict", "__var" to sortedByCodePoint(items))
    }
    is List<*> -> {
      if (open.put(value, true) != null) fail("refers back to itself, so it cannot be sent")
      val items = value.mapIndexed { index, item -> encodeKwarg(method, "$label[$index]", item, open) }
      open.remove(value)
      items
    }
    is AssetExpression -> {
      if (hasWatchers(value)) {
        fail("is an asset with watchers; declare watchers on the asset a Dag uses")
      }
      formOf(value)
    }
    else -> fail("holds ${value.javaClass.name}, which a Python reference cannot take; $ACCEPTED")
  }
}

private fun finite(
  number: Double,
  fail: (String) -> Nothing,
): Double {
  if (number.isNaN()) fail("holds NaN")
  if (number.isInfinite()) fail("holds an infinite number")
  return number
}

private fun datetime(
  instant: Instant,
  fail: (String) -> Nothing,
): Map<String, Any?> {
  val year = instant.atOffset(ZoneOffset.UTC).year
  if (year < 1 || year > 9999) fail("holds a date in the year $year, but Python takes the years 1 to 9999")
  return mapOf("__type" to "datetime", "__var" to instant.epochSecond + instant.nano / 1e9)
}

private fun hasWatchers(expression: AssetExpression): Boolean =
  when (expression) {
    is Asset -> expression.hasWatchers
    is AssetCondition -> expression.objects.any(::hasWatchers)
    is AssetRef, is AssetAlias -> false
    else -> throw unsupported(expression)
  }

/** Whether [path] looks like the import path of a Python class: names joined by dots, with at least one dot. */
internal fun checkImportPath(
  method: String,
  path: String,
  example: String,
) {
  require(Regex("[A-Za-z_][A-Za-z0-9_]*(\\.[A-Za-z_][A-Za-z0-9_]*)+").matches(path)) {
    "$method: path \"$path\" is not the import path of a Python class, such as \"$example\""
  }
}

/** A window of a rollup or a fan-out: its form, how an error names it, and whether it reads dates (`null` when unknown). */
internal class WindowImpl(
  val form: Map<String, Any?>,
  val name: String,
  val readsDates: Boolean,
) : org.apache.airflow.sdk.schedule.Window

/** A wait policy of a rollup: its form. */
internal class WaitPolicyImpl(
  val form: Map<String, Any?>,
) : org.apache.airflow.sdk.schedule.WaitPolicy
