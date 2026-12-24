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

import org.apache.airflow.sdk.execution.Cancellation
import org.apache.airflow.sdk.execution.Frame
import org.apache.airflow.sdk.execution.Level
import org.apache.airflow.sdk.execution.LogSender
import org.apache.airflow.sdk.execution.comm.TIRunContext
import org.apache.airflow.sdk.execution.comm.TaskStateStoreResult
import org.apache.airflow.sdk.execution.packAny
import org.apache.airflow.sdk.execution.unpackAny
import org.apache.airflow.sdk.internal.ResumableEngine
import org.msgpack.core.MessagePack
import java.time.Duration
import java.time.Instant
import java.time.OffsetDateTime
import java.util.UUID

/** One call that reached the task state store, as the supervisor would see it. */
internal class StoreCall(
  val op: String,
  val key: String,
  val value: Any?,
  val expiresAt: OffsetDateTime?,
)

/**
 * An in-memory task state store behind the runtime's client interface. A value goes through the wire encoding on the way
 * in and out, so a test reads back what the supervisor would hand a runtime: a `Long` for an integer, a `Double` for a
 * float. Hooks run before a call, so a test can fail it, or abandon the try there by throwing [Crash].
 */
internal class MemoryStateTransport(
  private val base: FakeXComTransport = FakeXComTransport(),
) : org.apache.airflow.sdk.execution.Client by base {
  val values = linkedMapOf<String, Any>()
  val calls = mutableListOf<StoreCall>()
  var beforeGet: (String) -> Unit = {}
  var beforeSet: (String, Any) -> Unit = { _, _ -> }

  fun sets(key: String? = null): List<StoreCall> = calls.filter { it.op == "set" && (key == null || it.key == key) }

  fun gets(key: String? = null): List<StoreCall> = calls.filter { it.op == "get" && (key == null || it.key == key) }

  override fun getTaskStateStore(
    tiId: UUID,
    key: String,
  ): TaskStateStoreResult? {
    calls += StoreCall("get", key, null, null)
    beforeGet(key)
    return values[key]?.let { v -> TaskStateStoreResult().also { it.value = v } }
  }

  override fun setTaskStateStore(
    tiId: UUID,
    key: String,
    value: Any,
    expiresAt: OffsetDateTime?,
  ) {
    calls += StoreCall("set", key, value, expiresAt)
    beforeSet(key, value)
    values[key] = overTheWire(value)
  }

  override fun deleteTaskStateStore(
    tiId: UUID,
    key: String,
  ) {
    values.remove(key)
  }

  override fun clearTaskStateStore(tiId: UUID) = values.clear()
}

private fun overTheWire(value: Any): Any {
  val packer = MessagePack.newDefaultBufferPacker()
  packer.packAny(Frame.encodeStateValue(value))
  return MessagePack.newDefaultUnpacker(packer.toByteArray()).use { it.unpackAny() }!!
}

/** The process dies here: an [Error] is not caught by the helper, as a kill is not. */
internal class Crash : Error("the process was killed")

/** A failure that a test injects, so that it can tell it from any other. */
internal class Injected(
  message: String,
) : Exception(message)

/**
 * A job on an imaginary external system that counts what is done to it. [ids] gives the ID of the n-th job (1-based).
 * [statuses] scripts the answers of `getJobStatus`: a `String` is the status, a [Throwable] is thrown; when it is empty
 * [statusOf] answers. A job is `running` or `done` or anything else, which is failed.
 */
internal open class FakeJob<I : Any>(
  val ids: (Int) -> I,
) : ResumableJob<I, String> {
  val created = mutableListOf<I>()
  val polled = mutableListOf<I>()
  val results = mutableListOf<I>()
  val statusReads = mutableListOf<I>()
  val statuses = ArrayDeque<Any>()
  var statusOf: (I) -> String = { "failed" }
  var beforeCreate: () -> Unit = {}
  var afterCreate: (I) -> Unit = {}
  var onPoll: (I) -> Unit = {}
  var onResult: (I) -> Unit = {}

  override fun submitJob(): I {
    beforeCreate()
    val id = ids(created.size + 1)
    created += id
    afterCreate(id)
    return id
  }

  override fun getJobStatus(id: I): String {
    statusReads += id
    return when (val next = statuses.removeFirstOrNull()) {
      null -> statusOf(id)
      is Throwable -> throw next
      else -> next as String
    }
  }

  override fun isJobActive(status: String) = status == "running" || status == "both"

  override fun isJobSucceeded(status: String) = status == "done" || status == "both"

  override fun pollUntilComplete(id: I) {
    polled += id
    onPoll(id)
  }

  override fun getJobResult(id: I): String {
    results += id
    onResult(id)
    return "result of $id"
  }
}

/** A [FakeJob] that resumes. [resume] answers `resumeFailedJob`; a [Throwable] it returns is thrown. */
internal class ResumingFakeJob<I : Any>(
  ids: (Int) -> I,
) : FakeJob<I>(ids) {
  val resumes = mutableListOf<Pair<I, String>>()
  var resume: (I, String) -> Any? = { id, _ -> id }

  @Suppress("UNCHECKED_CAST")
  override fun resumeFailedJob(
    id: I,
    status: String,
  ): I? {
    resumes += id to status
    val answer = resume(id, status)
    if (answer is Throwable) throw answer
    return answer as I?
  }
}

internal const val STATE_RETENTION_ENV = "AIRFLOW__STATE_STORE__DEFAULT_RETENTION_DAYS"

/** A client over a [MemoryStateTransport], a clock a test moves, and the waits the helper made. */
internal class Rig(
  val retentionDays: String? = "30",
) {
  val transport = MemoryStateTransport()
  val client =
    Client(
      startupDetails(null).also { it.ti.id = UUID.randomUUID() },
      transport,
      env = { if (it == STATE_RETENTION_ENV) retentionDays else null },
    )
  var clock: Instant = Instant.parse("2026-12-01T09:30:15.123456Z")
  val sleeps = mutableListOf<Duration>()

  /** Runs one try. A test that wants a retry calls it again on the same rig with the next [tryNumber]. */
  fun <I : Any, R> run(
    job: ResumableJob<I, R>,
    idType: Class<I>,
    options: ResumableOptions = ResumableOptions.builder().build(),
    tryNumber: Int = 1,
    stopped: Boolean = false,
  ): R =
    ResumableEngine(
      client = client,
      job = job,
      idType = idType,
      options = options,
      tryNumber = tryNumber,
      now = { clock },
      sleep = {
        sleeps += it
        clock = clock.plus(it)
      },
      stopRequested = { stopped },
    ).run()
}

internal fun options(configure: ResumableOptions.Builder.() -> Unit = {}): ResumableOptions =
  ResumableOptions.builder().apply(configure).build()

/** The log lines of the helper since the last [clearLog]. */
internal fun helperLog() = LogSender.messages.filter { it.logger == ResumableJobs::class.java.typeName }

internal fun clearLog() = LogSender.messages.clear()

internal fun helperEvents(level: Level? = null) = helperLog().filter { level == null || it.level == level }.map { it.event }

/** The context of a running task that was given [cancellation], as the runtime makes it. */
internal fun contextWith(cancellation: Cancellation): Context =
  Context.from(
    startupDetails(null).also {
      it.tiContext =
        TIRunContext().apply {
          dagRun =
            org.apache.airflow.sdk.execution.comm
              .DagRun()
              .apply {
                dagId = "d"
                runId = "r"
              }
        }
    },
    cancellation = cancellation,
  )
