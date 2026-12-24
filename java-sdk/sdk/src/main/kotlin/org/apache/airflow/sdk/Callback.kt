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

import java.time.OffsetDateTime

/** What a [Callback] is called for. */
enum class CallbackSource {
  /** A task's own callback: it runs for a task instance. */
  TASK,

  /** A Dag callback: it runs when a Dag run ends. */
  DAG,

  /** A deadline alert's callback: it runs when the Dag run misses its deadline. */
  DEADLINE,
}

/**
 * What a [Callback] is called about. Each field that does not apply to [source] is `null`.
 *
 * @property source What the callback is called for.
 * @property ti The task instance of a task callback, with its [DagRun] nested in it. Its `dagRun` and `startDate` are
 *    `null` when Airflow sends no run context, as for a task that ended in the triggerer.
 * @property dagRun The Dag run of a Dag callback or a deadline callback.
 * @property error The error text of a task's failure or retry callback.
 * @property reason Why the Dag run ended, for a Dag callback.
 * @property deadline The missed deadline, for a deadline callback.
 */
class CallbackContext internal constructor(
  @JvmField val source: CallbackSource,
  @JvmField val ti: TaskInstance?,
  @JvmField val dagRun: DagRun?,
  @JvmField val error: String?,
  @JvmField val reason: String?,
  @JvmField val deadline: DeadlineInfo?,
)

/**
 * A missed deadline.
 *
 * @property id The ID of the deadline.
 * @property deadlineTime When the deadline fell.
 */
class DeadlineInfo internal constructor(
  @JvmField val id: String,
  @JvmField val deadlineTime: OffsetDateTime,
)

/**
 * A Python function or class that runs as a callback, built by [org.apache.airflow.sdk.python.Python.callbackRef]. It
 * has no members of its own: Airflow imports the path and calls it with the keyword arguments.
 */
class PythonCallback internal constructor(
  internal val path: String,
  internal val kwargs: Map<String, Any?>,
  internal val executor: String?,
) {
  /** The form `callback_defs` and a deadline alert hold: the kind, the path, its arguments and the executor if set. */
  internal fun form(): Map<String, Any?> {
    val form = linkedMapOf<String, Any?>("kind" to "python_sync", "path" to path, "kwargs" to kwargs)
    executor?.let { form["executor"] = it }
    return form
  }
}

/**
 * A Python function or class that runs as the callback of a deadline alert in the triggerer, built by
 * [org.apache.airflow.sdk.python.Python.asyncCallbackRef]. Only [DeadlineAlert] takes one.
 */
class PythonAsyncCallback internal constructor(
  internal val path: String,
  internal val kwargs: Map<String, Any?>,
  internal val queue: String?,
) {
  /** The form a deadline alert holds: the kind, the import path, its arguments and the queue if set. */
  internal fun form(): Map<String, Any?> {
    val form = linkedMapOf<String, Any?>("kind" to "python_async", "path" to path, "kwargs" to kwargs)
    queue?.let { form["queue"] = it }
    return form
  }
}
