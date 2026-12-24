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

/** What Python takes as the dotted path of a callback: names joined by dots, and a single name is a path too. */
private val CALLBACK_PATH = Regex("[A-Za-z_][A-Za-z0-9_]*(\\.[A-Za-z_][A-Za-z0-9_]*)*")

/**
 * The import path of a Python callback or deadline reference, checked as Python checks a string path: it is stripped,
 * and must be names joined by dots, where a single name passes. The stripped form is what is written.
 *
 * @param method Names the call in an error, such as `Python.callbackRef`.
 * @param what What the path names, such as `a Python callback`.
 * @param example A path that would pass.
 * @throws IllegalArgumentException if [path] is `null` or is not such a path.
 */
internal fun checkCallbackPath(
  method: String,
  path: String?,
  what: String,
  example: String,
): String {
  requireNotNull(path) { "$method: path must not be null" }
  val stripped = path.trim()
  require(CALLBACK_PATH.matches(stripped)) { "$method needs the import path of $what, such as \"$example\", not \"$path\"" }
  return stripped
}

/**
 * The keyword arguments of a Python callback, encoded as a Python reference's are. A callback takes the Airflow
 * context as `context`, so [reserveContext] refuses that name at the top level, as Python's `Callback` does; a nested
 * one is fine.
 *
 * @throws IllegalArgumentException if [kwargs] is `null`, has a key that is not a String, uses the reserved name, or
 *    holds a value [encodeKwargs] refuses.
 */
internal fun checkCallbackKwargs(
  method: String,
  kwargs: Map<String, *>?,
  reserveContext: Boolean,
): Map<String, Any?> {
  requireNotNull(kwargs) { "$method: kwargs must not be null" }
  (kwargs as Map<*, *>).keys.forEach { key ->
    require(key is String) { "$method: kwargs has a key of type ${key?.javaClass?.simpleName}; keys must be Strings" }
  }
  require(!(reserveContext && "context" in kwargs)) {
    "$method arguments cannot use the name \"context\", which Airflow passes the context in"
  }
  return encodeKwargs(method, kwargs)
}

/**
 * An optional string of a callback, such as its executor or queue: `null` for none, and not blank, as Python's
 * executor and queue are names.
 *
 * @param what Names the string in an error, such as `executor`.
 * @throws IllegalArgumentException if [value] is blank or holds a lone surrogate.
 */
internal fun checkCallbackName(
  method: String,
  what: String,
  value: String,
): String {
  require(value.isNotBlank()) { "$method $what must not be blank" }
  requireEncodable("$method: $what", value)
  return value
}
