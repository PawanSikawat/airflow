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
import org.apache.airflow.sdk.execution.Level
import org.apache.airflow.sdk.execution.withSignalRecorder
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import sun.misc.Signal
import java.time.Duration
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.concurrent.CancellationException

class ResumableJobsTest {
  private val key = "remote_job_id"

  @BeforeEach
  fun quiet() = clearLog()

  private fun jobs() = FakeJob { "job-$it" }

  // ---- first try ----

  @Test
  @DisplayName("Should submit, store the ID with the default retention, wait and return the result on the first try")
  fun firstTry() {
    val rig = Rig()
    val job = jobs()

    val result = rig.run(job, String::class.java)

    assertEquals("result of job-1", result)
    assertEquals(listOf("job-1"), job.created)
    assertEquals(listOf("job-1"), job.polled)
    assertEquals(listOf("job-1"), job.results)
    assertEquals(emptyList<String>(), job.statusReads)
    assertEquals(
      listOf("get" to key, "set" to key),
      rig.transport.calls
        .filter { it.key == key }
        .map { it.op to it.key },
    )
    val set = rig.transport.sets(key).single()
    assertEquals("job-1", set.value)
    val expiry = set.expiresAt!!
    assertTrue(
      expiry.isAfter(OffsetDateTime.now(ZoneOffset.UTC).plusDays(29)) && expiry.isBefore(OffsetDateTime.now(ZoneOffset.UTC).plusDays(31)),
    )
    assertEquals(emptyList<String>(), helperEvents())
  }

  @Test
  @DisplayName("Should store the ID under the key the options name")
  fun customKey() {
    val rig = Rig()

    rig.run(jobs(), String::class.java, options { externalIdKey("spark_app_id") })

    assertEquals("job-1", rig.transport.values["spark_app_id"])
    assertEquals(null, rig.transport.values[key])
  }

  @Test
  @DisplayName("Should use the retention of the environment for the stored ID, as any state is")
  fun retentionFollowsTheEnvironment() {
    val rig = Rig(retentionDays = "7")

    rig.run(jobs(), String::class.java)

    val expiry =
      rig.transport
        .sets(key)
        .single()
        .expiresAt!!
    assertTrue(
      expiry.isAfter(OffsetDateTime.now(ZoneOffset.UTC).plusDays(6)) && expiry.isBefore(OffsetDateTime.now(ZoneOffset.UTC).plusDays(8)),
    )
  }

  // ---- the retry matrix without a resume ----

  /** What a retry did, for a whole-result comparison. */
  private data class Outcome(
    val result: String?,
    val created: List<String>,
    val polled: List<String>,
    val results: List<String>,
    val statusReads: List<String>,
    val storedId: Any?,
    val events: List<String>,
  )

  private fun retryWith(
    stored: Any?,
    status: String?,
    configure: ResumableOptions.Builder.() -> Unit = {},
  ): Outcome {
    val rig = Rig()
    stored?.let { rig.transport.values[key] = it }
    val job = jobs()
    if (status != null) job.statusOf = { status }
    val result = rig.run(job, String::class.java, options(configure), tryNumber = 2)
    return Outcome(result, job.created, job.polled, job.results, job.statusReads, rig.transport.values[key], helperEvents())
  }

  @Test
  @DisplayName("Should reconnect to a stored job that is active, and wait for it without submitting")
  fun reconnect() {
    assertEquals(
      // The second status read is the one that records how the wait ended.
      Outcome(
        "result of old",
        emptyList(),
        listOf("old"),
        listOf("old"),
        listOf("old", "old"),
        "old",
        listOf("Reconnecting to existing job"),
      ),
      retryWith("old", "running"),
    )
  }

  @Test
  @DisplayName("Should return the result of a stored job that succeeded without waiting for it")
  fun alreadySucceeded() {
    assertEquals(
      Outcome(
        "result of old",
        emptyList(),
        emptyList(),
        listOf("old"),
        listOf("old"),
        "old",
        listOf("Job already completed successfully, skipping resubmission"),
      ),
      retryWith("old", "done"),
    )
  }

  @Test
  @DisplayName("Should prefer active to succeeded when a status is both")
  fun activeBeatsSucceeded() {
    val outcome = retryWith("old", "both")

    assertEquals(listOf("old"), outcome.polled)
    assertEquals(listOf("Reconnecting to existing job"), outcome.events)
  }

  @Test
  @DisplayName("Should submit a new job when the stored one failed and there is no resume")
  fun failedWithoutResumer() {
    assertEquals(
      Outcome(
        "result of job-1",
        listOf("job-1"),
        listOf("job-1"),
        listOf("job-1"),
        listOf("old"),
        "job-1",
        listOf("Prior job in terminal state, resubmitting fresh"),
      ),
      retryWith("old", "failed"),
    )
  }

  @Test
  @DisplayName("Should treat an unknown or empty status as failed")
  fun unknownStatusIsFailed() {
    for (status in listOf("", "no such status", "RUNNING")) {
      clearLog()
      val outcome = retryWith("old", status)
      assertEquals(listOf("job-1"), outcome.created, status)
      assertEquals(listOf("Prior job in terminal state, resubmitting fresh"), outcome.events, status)
    }
  }

  @Test
  @DisplayName("Should submit with the stored ID untouched when the key is absent")
  fun absentKey() {
    val outcome = retryWith(null, null)

    assertEquals(listOf("job-1"), outcome.created)
    assertEquals(emptyList<String>(), outcome.statusReads)
    assertEquals("job-1", outcome.storedId)
  }

  @Test
  @DisplayName("Should submit a new job on every try, and touch no state, when it is not durable")
  fun notDurable() {
    val rig = Rig()
    rig.transport.values[key] = "old"
    val job = jobs()
    job.statusOf = { "running" }

    val first = rig.run(job, String::class.java, options { durable(false) })
    val retry = rig.run(job, String::class.java, options { durable(false) }, tryNumber = 2)

    assertEquals("result of job-1", first)
    assertEquals("result of job-2", retry)
    assertEquals(emptyList<StoreCall>(), rig.transport.calls)
    assertEquals(emptyList<String>(), job.statusReads)
    assertEquals(emptyList<String>(), helperEvents())
  }

  @Test
  @DisplayName("Should fail the try with the status error, and submit and write nothing, when the status cannot be read")
  fun statusErrorFailsTheTry() {
    val rig = Rig()
    rig.transport.values[key] = "old"
    val job = jobs()
    val error = Injected("status unavailable")
    job.statuses += error

    val raised = assertThrows(Injected::class.java) { rig.run(job, String::class.java, tryNumber = 2) }

    assertEquals(error, raised)
    assertEquals(emptyList<String>(), job.created)
    assertEquals(emptyList<StoreCall>(), rig.transport.sets())
  }

  @Test
  @DisplayName("Should fail the try with the store's error, and read no status and submit nothing, when the ID cannot be read")
  fun readErrorFailsTheTry() {
    val rig = Rig()
    val error = ApiError("the supervisor is gone")
    rig.transport.beforeGet = { throw error }
    val job = jobs()

    val raised = assertThrows(ApiError::class.java) { rig.run(job, String::class.java, tryNumber = 2) }

    assertEquals(error, raised)
    assertEquals(emptyList<String>(), job.statusReads + job.created)
  }

  @Test
  @DisplayName("Should fail with the decode error, and submit nothing, when the stored value is not the ID type")
  fun undecodableStoredId() {
    val rig = Rig()
    rig.transport.values[key] = "not a number"
    val job = FakeJob { it }

    val raised = assertThrows(IllegalArgumentException::class.java) { rig.run(job, Int::class.javaObjectType, tryNumber = 2) }

    assertTrue(raised.message!!.contains("not a number"), raised.message)
    assertEquals(emptyList<Int>(), job.created + job.statusReads)
  }

  // ---- errors of the job and the store on the first try ----

  @Test
  @DisplayName("Should return the job's own exception from submit, and store nothing")
  fun submitFails() {
    val rig = Rig()
    val job = jobs()
    val error = Injected("quota")
    job.beforeCreate = { throw error }

    assertEquals(error, assertThrows(Injected::class.java) { rig.run(job, String::class.java) })
    assertEquals(emptyList<StoreCall>(), rig.transport.sets())
  }

  @Test
  @DisplayName("Should return the job's own exception from the poll and from the result")
  fun pollAndResultFail() {
    val poll = Injected("poll")
    val result = Injected("result")
    val viaPoll = jobs().also { it.onPoll = { throw poll } }
    val viaResult = jobs().also { it.onResult = { throw result } }

    assertEquals(poll, assertThrows(Injected::class.java) { Rig().run(viaPoll, String::class.java) })
    assertEquals(result, assertThrows(Injected::class.java) { Rig().run(viaResult, String::class.java) })
  }

  // ---- crash points ----

  @Test
  @DisplayName("P0: Should start one job in all when the process dies before the job was submitted")
  fun crashBeforeSubmit() {
    val rig = Rig()
    val job = jobs()
    job.beforeCreate = { throw Crash() }
    assertThrows(Crash::class.java) { rig.run(job, String::class.java) }
    job.beforeCreate = {}

    val result = rig.run(job, String::class.java, tryNumber = 2)

    assertEquals("result of job-1", result)
    assertEquals(listOf("job-1"), job.created)
  }

  @Test
  @DisplayName("P0: Should replace an earlier failed ID when the process dies before the job was submitted")
  fun crashBeforeSubmitWithAnEarlierTerminalId() {
    val rig = Rig()
    rig.transport.values[key] = "earlier"
    val job = jobs()
    job.beforeCreate = { throw Crash() }
    assertThrows(Crash::class.java) { rig.run(job, String::class.java, tryNumber = 2) }
    job.beforeCreate = {}

    rig.run(job, String::class.java, tryNumber = 3)

    assertEquals(listOf("job-1"), job.created)
    assertEquals("job-1", rig.transport.values[key])
  }

  @Test
  @DisplayName("P1: Should start the job twice, the documented gap, when the process dies before its ID was stored")
  fun crashBeforeTheIdIsStored() {
    val rig = Rig()
    val job = jobs()
    rig.transport.beforeSet = { _, _ -> throw Crash() }
    assertThrows(Crash::class.java) { rig.run(job, String::class.java) }
    rig.transport.beforeSet = { _, _ -> }

    val result = rig.run(job, String::class.java, tryNumber = 2)

    assertEquals(listOf("job-1", "job-2"), job.created)
    assertEquals(listOf("job-2"), job.polled)
    assertEquals("result of job-2", result)
    assertEquals("job-2", rig.transport.values[key])
  }

  @Test
  @DisplayName("P1: Should start the job twice, with an earlier failed ID in the store, when the process dies before the new ID was stored")
  fun crashBeforeTheIdIsStoredOverAnEarlierId() {
    val rig = Rig()
    rig.transport.values[key] = "earlier"
    val job = jobs()
    rig.transport.beforeSet = { _, _ -> throw Crash() }
    assertThrows(Crash::class.java) { rig.run(job, String::class.java, tryNumber = 2) }
    rig.transport.beforeSet = { _, _ -> }

    rig.run(job, String::class.java, tryNumber = 3)

    assertEquals(listOf("job-1", "job-2"), job.created)
  }

  @Test
  @DisplayName("P1: Should fail the try with the store's error, and log the ID, when the ID cannot be stored")
  fun storeFailsAfterSubmit() {
    val rig = Rig()
    val job = jobs()
    val error = ApiError("write refused")
    rig.transport.beforeSet = { _, _ -> throw error }

    assertEquals(error, assertThrows(ApiError::class.java) { rig.run(job, String::class.java) })

    assertEquals(emptyList<String>(), job.polled)
    val logged = helperLog().single { it.level == Level.ERROR }
    assertEquals("Job submitted but its ID could not be stored; a retry cannot reconnect to it", logged.event)
    assertEquals(mapOf("external_id_key" to key, "external_id" to "job-1", "error" to error), logged.arguments)
  }

  @Test
  @DisplayName("P3: Should reconnect, then return the result, for a job whose poll was abandoned")
  fun crashInPoll() {
    val rig = Rig()
    val job = jobs()
    job.onPoll = { throw Crash() }
    assertThrows(Crash::class.java) { rig.run(job, String::class.java) }
    job.onPoll = {}
    job.statusOf = { "running" }

    val result = rig.run(job, String::class.java, tryNumber = 2)

    assertEquals("result of job-1", result)
    assertEquals(listOf("job-1"), job.created)
    assertEquals(listOf("job-1", "job-1"), job.polled)
  }

  @Test
  @DisplayName("P4: Should take the result of a job that finished, without polling, when the process died before the result")
  fun crashInResult() {
    val rig = Rig()
    val job = jobs()
    job.onResult = { throw Crash() }
    assertThrows(Crash::class.java) { rig.run(job, String::class.java) }
    job.onResult = {}
    job.statusOf = { "done" }

    val result = rig.run(job, String::class.java, tryNumber = 2)

    assertEquals("result of job-1", result)
    assertEquals(listOf("job-1"), job.polled)
    assertEquals(listOf("job-1"), job.created)
  }

  @Test
  @DisplayName("P6: Should submit a new job on every retry, and store nothing, when it is not durable")
  fun notDurableCrashSubmitsAgain() {
    val rig = Rig()
    val job = jobs()
    val notDurable = options { durable(false) }
    job.onPoll = { throw Crash() }
    assertThrows(Crash::class.java) { rig.run(job, String::class.java, notDurable) }
    job.onPoll = {}

    rig.run(job, String::class.java, notDurable, tryNumber = 2)

    assertEquals(listOf("job-1", "job-2"), job.created)
    assertEquals(emptyList<StoreCall>(), rig.transport.calls)
  }

  // ---- ID types ----

  private fun <I : Any> roundTrip(
    type: Class<I>,
    id: I,
    wire: Any,
  ) {
    val rig = Rig()
    val first = FakeJob { id }
    rig.run(first, type)
    assertEquals(wire, rig.transport.values[key], "the stored value of $id")

    val active = FakeJob { id }.also { it.statusOf = { "running" } }
    rig.run(active, type, tryNumber = 2)
    val done = FakeJob { id }.also { it.statusOf = { "done" } }
    rig.run(done, type, tryNumber = 3)

    for (seen in active.polled + active.statusReads + done.results + done.statusReads) {
      assertEquals(id, seen)
      assertEquals(type.kotlin.javaObjectType, seen.javaClass.let { if (type.isInstance(seen)) type.kotlin.javaObjectType else it })
    }
    assertEquals(listOf(id), active.polled)
    assertEquals(listOf(id), done.results)
  }

  data class Spark(
    val appId: String = "",
    val attempt: Int = 0,
  )

  class Holder(
    @JvmField var ids: List<String> = emptyList(),
  ) {
    override fun equals(other: Any?) = other is Holder && other.ids == ids

    override fun hashCode() = ids.hashCode()
  }

  @Test
  @DisplayName("Should round-trip an ID of each type as the type it was")
  fun idTypes() {
    roundTrip(String::class.java, "jr_8f3a", "jr_8f3a")
    roundTrip(String::class.java, "", "")
    roundTrip(Int::class.javaObjectType, 7, 7L)
    roundTrip(Long::class.javaObjectType, 9_007_199_254_740_993L, 9_007_199_254_740_993L)
    roundTrip(Double::class.javaObjectType, 1.5, 1.5)
    roundTrip(Boolean::class.javaObjectType, false, false)
    roundTrip(Spark::class.java, Spark("app-1", 2), mapOf("appId" to "app-1", "attempt" to 2L))
    roundTrip(Holder::class.java, Holder(listOf("a", "b")), mapOf("ids" to listOf("a", "b")))
    @Suppress("UNCHECKED_CAST")
    roundTrip(Map::class.java as Class<Map<String, Any>>, mapOf("run" to "r1", "n" to 1L), mapOf("run" to "r1", "n" to 1L))
    val at = OffsetDateTime.parse("2026-12-01T09:30:15Z")
    roundTrip(OffsetDateTime::class.java, at, "2026-12-01T09:30:15Z")
  }

  @Test
  @DisplayName("Should decode a primitive int idType, as the box")
  fun primitiveIdType() {
    @Suppress("UNCHECKED_CAST")
    roundTrip(Int::class.javaPrimitiveType as Class<Int>, 5, 5L)
  }

  @Test
  @DisplayName("Should read an ID of 0 and an empty string as IDs, not as absent")
  fun falsyIdsAreIds() {
    val rig = Rig()
    rig.transport.values[key] = 0L
    val job = FakeJob { 0 }.also { it.statusOf = { "running" } }

    rig.run(job, Int::class.javaObjectType, tryNumber = 2)

    assertEquals(emptyList<Int>(), job.created)
    assertEquals(listOf(0), job.polled)
  }

  @Test
  @DisplayName("Should fail the try after the job started, and say what the job returned, when a durable job returns a null ID")
  fun nullIdFailsAtTheStore() {
    val rig = Rig()
    val job = ResumableJobFixtures.NullId()

    val raised = assertThrows(IllegalStateException::class.java) { rig.run(job, String::class.java) }

    assertEquals("submitJob returned a job ID that is null or encodes to null; return the ID of the job it started", raised.message)
    assertEquals(listOf("submit"), job.calls)
    assertEquals(
      listOf("Job submitted but its ID could not be stored; a retry cannot reconnect to it"),
      helperEvents(Level.ERROR),
    )
    assertEquals(emptyMap<String, Any>(), rig.transport.values)
  }

  @Test
  @DisplayName("Should accept a null ID when it is not durable, and pass it to the poll and the result")
  fun nullIdNotDurable() {
    val rig = Rig()
    val job = ResumableJobFixtures.NullId()

    rig.run(job, String::class.java, options { durable(false) })

    assertEquals(listOf("submit", "poll null", "result null"), job.calls)
    assertEquals(emptyList<StoreCall>(), rig.transport.calls)
  }

  @Test
  @DisplayName("Should run a job that a Java class writes with six methods, through both overloads")
  fun sixMethodJobFromJava() {
    val rig = Rig()
    val job = ResumableJobFixtures.SixMethods()

    ResumableJobFixtures.runBoth(taskContext(), rig.client, job)

    // The second call names another key, so it finds no job of the first.
    assertEquals(listOf("submit", "poll job-1", "result job-1", "submit", "poll job-1", "result job-1"), job.calls)
    assertEquals("job-1", rig.transport.values["remote_job_id"])
    assertEquals("job-1", rig.transport.values["other_key"])
  }

  @Test
  @DisplayName("Should fail with the encoder's message, and log the ID, for an ID it cannot encode")
  fun unencodableId() {
    val rig = Rig()
    val job = FakeJob { ByteArray(0) }

    val raised = assertThrows(IllegalArgumentException::class.java) { rig.run(job, ByteArray::class.java) }

    assertTrue(raised.message!!.contains("byte arrays"), raised.message)
    assertEquals(1, job.created.size)
    assertEquals(emptyList<ByteArray>(), job.polled)
    assertEquals(1, helperEvents(Level.ERROR).size)
  }

  // ---- a task that was told to stop ----

  @Test
  @DisplayName("Should start no job, durable or not, when Airflow asked the task to stop before the helper began")
  fun stoppedTaskSubmitsNothing() {
    for (durable in listOf(true, false)) {
      val rig = Rig()
      val job = jobs()

      val raised =
        assertThrows(CancellationException::class.java) { rig.run(job, String::class.java, options { durable(durable) }, stopped = true) }

      assertEquals("Airflow asked the task to stop", raised.message)
      assertEquals(emptyList<String>(), job.created, "durable $durable")
      assertEquals(emptyList<StoreCall>(), rig.transport.calls, "durable $durable")
    }
  }

  @Test
  @DisplayName("Should treat a task that cannot see a stop request as not stopped")
  fun aContextThatCannotSeeAStopRequest() {
    val rig = Rig()
    val job = jobs()

    // A context built by hand has no cancellation, so isCancelled is false and the public entry point runs the job.
    val result = ResumableJobs.execute(taskContext(), rig.client, job, String::class.java)

    assertEquals("result of job-1", result)
    assertFalse(helperEvents().isNotEmpty())
  }

  @Test
  @DisplayName("Should start no job when the context of a task that sees stop requests holds a stop request")
  fun heldCancellationThatWasRequestedStopsThePublicEntryPoint() =
    withSignalRecorder("TERM") { _ ->
      val rig = Rig()
      val job = jobs()

      Cancellation().use { cancellation ->
        val context = contextWith(cancellation)
        cancellation.hold({}, context)
        Signal.raise(Signal("TERM"))
        val deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos()
        while (!context.isCancelled() && System.nanoTime() < deadline) Thread.sleep(2)
        assertTrue(context.isCancelled(), "the stop request reached the context")

        val raised = assertThrows(CancellationException::class.java) { ResumableJobs.execute(context, rig.client, job, String::class.java) }

        assertEquals("Airflow asked the task to stop", raised.message)
        cancellation.finish()
      }
      assertEquals(emptyList<String>(), job.created)
      assertEquals(emptyList<StoreCall>(), rig.transport.calls)
    }

  @Test
  @DisplayName("Should run the job when the context of a task that sees stop requests holds none")
  fun heldCancellationThatWasNotRequestedRunsTheJob() =
    withSignalRecorder("TERM") { _ ->
      val rig = Rig()
      val job = jobs()

      Cancellation().use { cancellation ->
        val context = contextWith(cancellation)
        cancellation.hold({}, context)

        val result = ResumableJobs.execute(context, rig.client, job, String::class.java)

        assertEquals("result of job-1", result)
        cancellation.finish()
      }
      assertEquals(listOf("job-1"), job.created)
    }

  @Test
  @DisplayName("Should run the job when the context has a Cancellation that holds nothing, and so cannot see a stop request")
  fun cancellationThatHoldsNothingIsNotAStop() {
    val rig = Rig()
    val job = jobs()

    Cancellation().use { cancellation ->
      val context = contextWith(cancellation)
      // isCancelled throws on such a context, and the helper reads that as not stopped.
      assertThrows(IllegalStateException::class.java) { context.isCancelled() }

      val result = ResumableJobs.execute(context, rig.client, job, String::class.java)

      assertEquals("result of job-1", result)
    }
    assertEquals(listOf("job-1"), job.created)
  }

  @Test
  @DisplayName("Should use the try number of the context")
  fun entryPointReadsTheTryNumber() {
    val rig = Rig()
    val job = jobs()
    val context = taskContext()

    ResumableJobs.execute(context, rig.client, job, String::class.java, options { externalIdKey("k") })

    assertEquals("job-1", rig.transport.values["k"])
    assertNotNull(context.ti)
    assertInstanceOf(String::class.java, rig.transport.values["k"])
    assertEquals(Duration.ofSeconds(10), options().resumeStatusCheckInterval())
  }
}
