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

import java.math.BigInteger

/** The largest number of characters of an asset name, URI or group, which Airflow's identifier check allows. */
internal const val MAX_IDENTIFIER_LENGTH = 1500

/** Whether Python's `str.isspace` is true for [char]: a space, a line or paragraph break, or a character Java does not count as white space, such as a no-break space. */
internal fun isPythonSpace(char: Char): Boolean = Character.isWhitespace(char) || Character.isSpaceChar(char) || char == '\u0085'

/**
 * [value] with the equalities of Python's `==` between JSON values: a boolean is 0 or 1, and an integer and a float of
 * the same value are one number, so `{"a": 1}` and `{"a": 1.0}` compare as Python compares them.
 */
internal fun pythonComparable(value: Any?): Any? =
  when (value) {
    is Boolean -> if (value) 1L else 0L
    is Byte, is Short, is Int -> (value as Number).toLong()
    is Float -> pythonComparable(value.toDouble())
    is Double -> if (value == Math.rint(value) && Math.abs(value) < Long.MAX_VALUE.toDouble()) value.toLong() else value
    is Map<*, *> -> value.mapValues { pythonComparable(it.value) }
    is List<*> -> value.map(::pythonComparable)
    else -> value
  }

/**
 * [value], which Airflow sent, as unmodifiable collections all the way down, in the order it came in, so a task that
 * is handed the same value twice cannot change what the second call sees.
 */
internal fun frozenJson(value: Any?): Any? =
  when (value) {
    is Map<*, *> -> {
      val copy = LinkedHashMap<Any?, Any?>()
      value.forEach { (key, item) -> copy[key] = frozenJson(item) }
      java.util.Collections.unmodifiableMap(copy)
    }
    is List<*> -> java.util.Collections.unmodifiableList(value.map(::frozenJson))
    else -> value
  }

/** Whether the string holds a surrogate that is not half of a pair, which has no UTF-8 encoding. */
internal fun String.hasLoneSurrogate(): Boolean =
  indices.any { i ->
    val c = this[i]
    (c.isHighSurrogate() && (i + 1 >= length || !this[i + 1].isLowSurrogate())) ||
      (c.isLowSurrogate() && (i == 0 || !this[i - 1].isHighSurrogate()))
  }

/** This string with each lone surrogate replaced by U+FFFD, which has a UTF-8 encoding where a lone one has none. */
internal fun String.replaceLoneSurrogates(): String {
  if (!hasLoneSurrogate()) return this
  val replaced = StringBuilder(length)
  var i = 0
  while (i < length) {
    val c = this[i]
    when {
      c.isHighSurrogate() && i + 1 < length && this[i + 1].isLowSurrogate() -> {
        replaced.append(c).append(this[i + 1])
        i++
      }
      c.isSurrogate() -> replaced.append('\uFFFD')
      else -> replaced.append(c)
    }
    i++
  }
  return replaced.toString()
}

/** Refuses a string with a lone surrogate, which MessagePack would write as `?`; [label] says where it is. */
internal fun requireEncodable(
  label: String,
  text: String,
) {
  require(!text.hasLoneSurrogate()) {
    "$label holds a lone surrogate, which has no UTF-8 encoding and would be stored as `?`"
  }
}

/** Orders strings by code point, as Python sorts them, which UTF-16 order does not for characters outside the BMP. */
internal fun compareByCodePoint(
  a: String,
  b: String,
): Int {
  val left = a.codePoints().toArray()
  val right = b.codePoints().toArray()
  for (i in 0 until minOf(left.size, right.size)) {
    if (left[i] != right[i]) return left[i].compareTo(right[i])
  }
  return left.size.compareTo(right.size)
}

/** [map] with its keys in code point order, so the bytes written do not depend on how the caller built it. */
internal fun <V> sortedByCodePoint(map: Map<String, V>): LinkedHashMap<String, V> {
  val result = LinkedHashMap<String, V>()
  map.keys.sortedWith(::compareByCodePoint).forEach { result[it] = map.getValue(it) }
  return result
}

/**
 * Copies a value an author gave for a JSON object, such as an asset's `extra`, into immutable collections, so the
 * caller cannot change it afterwards and every key is written in code point order.
 *
 * It takes what JSON holds: a String, a Boolean, null, a finite number, a List and a Map with String keys.
 * Integers stay integers and `Float` and `Double` stay floating point, so `2.0` does not become `2`. A number is a
 * `Byte`, `Short`, `Int`, `Long`, `Float`, `Double` or `BigInteger`; any other, such as a `BigDecimal`, is refused
 * rather than rounded to a `Double`, as Python refuses a `Decimal`.
 *
 * @param label Names [value] in an error, such as `extra`.
 * @throws IllegalArgumentException if [value] holds anything else, a number JSON cannot hold, or a collection that
 *    holds itself.
 */
internal fun copyJson(
  label: String,
  value: Any?,
): Any? = copyJson(label, value, java.util.IdentityHashMap())

private fun copyJson(
  label: String,
  value: Any?,
  open: java.util.IdentityHashMap<Any, Boolean>,
): Any? =
  when (value) {
    null, is Boolean -> value
    is String -> {
      requireEncodable(label, value)
      value
    }
    is Byte, is Short, is Int, is Long -> value
    is Float -> finite(label, value.toDouble())
    is Double -> finite(label, value)
    is BigInteger -> if (value.bitLength() < Long.SIZE_BITS) value.toLong() else throw tooBig(label)
    is Number -> throw IllegalArgumentException(refusedNumber("$label holds", value))
    is Map<*, *> -> {
      enter(label, value, open)
      val copy = LinkedHashMap<String, Any?>()
      value.entries.forEach { (key, item) ->
        require(key is String) { "$label has a key of type ${key?.javaClass?.simpleName}; keys must be Strings" }
        requireEncodable("$label has a key that", key)
        copy[key] = copyJson("$label[\"$key\"]", item, open)
      }
      open.remove(value)
      java.util.Collections.unmodifiableMap(sortedByCodePoint(copy))
    }
    is List<*> -> {
      enter(label, value, open)
      val copy = value.mapIndexed { index, item -> copyJson("$label[$index]", item, open) }
      open.remove(value)
      java.util.Collections.unmodifiableList(copy)
    }
    else -> throw IllegalArgumentException(
      "$label holds ${value.javaClass.name}, which JSON cannot hold; use a String, a Number, a Boolean, null, a List " +
        "or a Map with String keys",
    )
  }

private fun enter(
  label: String,
  value: Any,
  open: java.util.IdentityHashMap<Any, Boolean>,
) {
  require(open.put(value, true) == null) { "$label refers back to itself, so it cannot be sent" }
}

private fun finite(
  label: String,
  number: Double,
): Double {
  require(number.isFinite()) { "$label holds ${if (number.isNaN()) "NaN" else "an infinite number"}, which JSON cannot hold" }
  return number
}

/** The error for a [Number] that is none of the types a JSON value takes; [subject] says where it is. */
internal fun refusedNumber(
  subject: String,
  value: Number,
): String =
  "$subject a ${value.javaClass.name}, which JSON cannot hold exactly; use an Int, a Long, a Double or a BigInteger " +
    "that fits a Long, or a String to keep the digits"

private fun tooBig(label: String) = IllegalArgumentException("$label holds a number MessagePack cannot hold")
