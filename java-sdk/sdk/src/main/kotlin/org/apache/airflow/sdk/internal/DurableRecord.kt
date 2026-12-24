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

import org.apache.airflow.sdk.TaskStateStore
import org.apache.airflow.sdk.execution.Logger
import java.math.BigDecimal
import java.time.Duration
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter

/**
 * The task state key of the durable execution record, which Airflow reads to show what each try of the task did with its
 * job. It is the record that Python's `ResumableJobMixin` writes, so the banner on the task logs page shows a Java task as
 * it shows a Python one.
 */
internal const val DURABLE_RECORD_KEY = "__airflow_durable__"

/** What a try did with its job, as the record names it. */
internal enum class DurableDecision(
  val wire: String,
) {
  SUBMITTED("submitted"),
  RESUBMITTED("resubmitted"),
  RECONNECTED("reconnected"),
  ALREADY_SUCCEEDED("already_succeeded"),
  RESUMED("resumed"),
}

/** The states a record entry has, besides null. */
internal object RecordStatus {
  const val RUNNING = "running"
  const val SUCCESS = "success"
  const val FAILED = "failed"
}

/** The ID of the job a try replaced or resumed, as JSON. It is a class so that an ID that encodes to 0 or "" is still one. */
internal class Previous(
  val id: Any?,
)

/**
 * Writes the entry of one try to the durable execution record. The record only feeds the UI, so a failure to write it
 * is logged and never fails the task.
 *
 * A record that cannot be read is not rewritten: writing only this try over it would erase the tries before it, and the
 * `submitted_at` that a later try's `saved_seconds` is computed from, as one failed read of a transient error would.
 * Python skips the write in that case too.
 *
 * Every ID is the JSON that it was stored as, so no author code runs here.
 */
internal class DurableRecord(
  private val store: TaskStateStore,
  private val tryNumber: Int,
  private val now: () -> Instant,
  private val logger: Logger,
) {
  fun write(
    decision: DurableDecision,
    id: Any?,
    status: String?,
    previous: Previous?,
  ) {
    try {
      writeEntry(decision, id, status, previous)
    } catch (e: Exception) {
      logger.warning("Could not record durable execution history", mapOf("error" to e))
    }
  }

  private fun writeEntry(
    decision: DurableDecision,
    id: Any?,
    status: String?,
    previous: Previous?,
  ) {
    // A read that fails ends the write here, through write's catch.
    val tries = withoutTry(triesOf(store.get(DURABLE_RECORD_KEY)), tryNumber)
    val moment = now()
    var submittedAt: String? = null
    var savedSeconds: Double? = null
    when (decision) {
      DurableDecision.SUBMITTED, DurableDecision.RESUBMITTED -> submittedAt = TIME_FORMAT.format(moment)
      else ->
        submittedAtOf(tries, id)?.let { at ->
          submittedAt = at
          if (decision == DurableDecision.RECONNECTED && status == RecordStatus.SUCCESS) {
            savedSeconds = runCatching { secondsBetween(OffsetDateTime.parse(at).toInstant(), moment) }.getOrNull()
          }
        }
    }
    val entry =
      linkedMapOf<String, Any?>(
        "try_number" to tryNumber,
        "decision" to decision.wire,
        "external_id" to id,
        "status" to status,
        "submitted_at" to submittedAt,
        "saved_seconds" to savedSeconds,
      )
    // An ID of 0 or "" is an ID, so it is kept: only no previous is no previous.
    if (previous != null) entry["previous_external_id"] = previous.id
    store.set(DURABLE_RECORD_KEY, mapOf("tries" to tries + entry))
  }

  private companion object {
    val TIME_FORMAT: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC)

    fun secondsBetween(
      from: Instant,
      to: Instant,
    ): Double = Duration.between(from, to).let { it.seconds + it.nano / 1e9 }
  }
}

/** The entries of a stored record that are objects. A record of any other shape has none, and is written over. */
private fun triesOf(stored: Any?): List<Map<String, Any?>> {
  val list = (stored as? Map<*, *>)?.get("tries") as? List<*> ?: return emptyList()
  return list.filterIsInstance<Map<*, *>>().map { entry -> entry.entries.associate { (k, v) -> k.toString() to v } }
}

/** [tries] without the entries of [tryNumber], which the store may hand back as any number type. */
private fun withoutTry(
  tries: List<Map<String, Any?>>,
  tryNumber: Int,
): List<Map<String, Any?>> = tries.filterNot { numberOf(it["try_number"])?.compareTo(BigDecimal(tryNumber)) == 0 }

/** The `submitted_at` of the latest entry for the same ID that has one. */
private fun submittedAtOf(
  tries: List<Map<String, Any?>>,
  id: Any?,
): String? =
  tries
    .asReversed()
    .firstOrNull { entry -> (entry["submitted_at"] as? String).isNullOrEmpty().not() && sameJson(entry["external_id"], id) }
    ?.get("submitted_at") as String?

private fun numberOf(value: Any?): BigDecimal? =
  when (value) {
    is BigDecimal -> value
    is java.math.BigInteger -> BigDecimal(value)
    is Double -> if (value.isFinite()) BigDecimal(value) else null
    is Float -> if (value.isFinite()) BigDecimal(value.toDouble()) else null
    is Number -> BigDecimal(value.toLong())
    else -> null
  }

/**
 * Whether two JSON values are equal as Python's `==` compares what it decoded: an object compares by its entries, and the
 * numbers 1 and 1.0 are equal. The values are what the encoder wrote and what the store read back, so they are maps,
 * lists, strings, booleans, numbers and null.
 */
internal fun sameJson(
  a: Any?,
  b: Any?,
): Boolean {
  val x = numberOf(a)
  val y = numberOf(b)
  return when {
    x != null || y != null -> x != null && y != null && x.compareTo(y) == 0
    a is Map<*, *> -> b is Map<*, *> && a.size == b.size && a.all { (k, v) -> b.containsKey(k) && sameJson(v, b[k]) }
    a is List<*> -> b is List<*> && a.size == b.size && a.indices.all { sameJson(a[it], b[it]) }
    else -> a == b
  }
}
