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

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.airflow.sdk.execution.Level
import org.apache.airflow.sdk.internal.sameJson
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.math.BigInteger
import java.time.Instant
import java.util.concurrent.CancellationException

private const val RECORD = "__airflow_durable__"
private const val ID_KEY = "remote_job_id"
private const val COULD_NOT_RECORD = "Could not record durable execution history"

/** The entries of the record in the store, which is what Airflow's endpoint reads. */
@Suppress("UNCHECKED_CAST")
private fun Rig.tries(): List<Map<String, Any?>> = ((transport.values[RECORD] as Map<String, Any?>)["tries"] as List<Map<String, Any?>>)

private fun Rig.seedRecord(vararg entries: Any?) {
  transport.values[RECORD] = mapOf("tries" to entries.toList())
}

private fun entry(
  tryNumber: Any?,
  decision: String,
  id: Any?,
  submittedAt: String?,
  status: String? = null,
  savedSeconds: Any? = null,
): Map<String, Any?> =
  mapOf(
    // The store reads an integer back as a Long.
    "try_number" to ((tryNumber as? Int)?.toLong() ?: tryNumber),
    "decision" to decision,
    "external_id" to id,
    "status" to status,
    "submitted_at" to submittedAt,
    "saved_seconds" to savedSeconds,
  )

class DurableRecordTest {
  @BeforeEach
  fun quiet() = clearLog()

  /** A job whose status is whatever [current] says, and which finishes when polled unless [onPoll] says otherwise. */
  private class StatusJob<I : Any>(
    var current: String,
    ids: (Int) -> I,
  ) : FakeJob<I>(ids) {
    init {
      statusOf = { current }
    }
  }

  private fun jobs(status: String = "running") = StatusJob(status) { "job-$it" }

  private fun at(
    rig: Rig,
    instant: String,
  ) {
    rig.clock = Instant.parse(instant)
  }

  // ---- what each decision writes ----

  @Test
  @DisplayName("Should write a submitted entry with the keys Airflow requires, a null status and the submit time in milliseconds")
  fun firstTry() {
    val rig = Rig()
    at(rig, "2026-12-01T09:30:15.123456Z")

    rig.run(jobs(), String::class.java)

    assertEquals(
      listOf(entry(1, "submitted", "job-1", "2026-12-01T09:30:15.123Z")),
      rig.tries(),
    )
    assertEquals(setOf("tries"), (rig.transport.values[RECORD] as Map<*, *>).keys)
  }

  @Test
  @DisplayName("Should write the record with the default retention and the same key every time")
  fun recordRetention() {
    val rig = Rig()

    rig.run(jobs(), String::class.java)

    val set = rig.transport.sets(RECORD).single()
    assertTrue(set.expiresAt != null)
    assertEquals(
      listOf("get", "set"),
      rig.transport.calls
        .filter { it.key == RECORD }
        .map { it.op },
    )
  }

  @Test
  @DisplayName("Should write a resubmitted entry that names the job it replaced, when the stored job failed")
  fun resubmitted() {
    val rig = Rig()
    rig.transport.values[ID_KEY] = "old"
    at(rig, "2026-12-01T09:45:00.000Z")

    rig.run(jobs("failed"), String::class.java, tryNumber = 2)

    assertEquals(
      listOf(entry(2, "resubmitted", "job-1", "2026-12-01T09:45:00.000Z") + ("previous_external_id" to "old")),
      rig.tries(),
    )
  }

  @Test
  @DisplayName("Should write a reconnected entry that is running, then success, as one entry for the try")
  fun reconnectedRunsThenSucceeds() {
    val rig = Rig()
    rig.transport.values[ID_KEY] = "job-9"
    rig.seedRecord(entry(1, "submitted", "job-9", "2026-12-01T09:30:00.000Z"))
    val job = jobs("running")
    val seenWhilePolling = mutableListOf<Any?>()
    job.onPoll = {
      seenWhilePolling += rig.tries().last()["status"]
      job.current = "done"
    }
    at(rig, "2026-12-01T09:50:00.000Z")

    rig.run(job, String::class.java, tryNumber = 2)

    assertEquals(listOf<Any?>("running"), seenWhilePolling)
    assertEquals(
      listOf(
        entry(1, "submitted", "job-9", "2026-12-01T09:30:00.000Z"),
        entry(2, "reconnected", "job-9", "2026-12-01T09:30:00.000Z", status = "success", savedSeconds = 1200.0),
      ),
      rig.tries(),
    )
  }

  @Test
  @DisplayName("Should write an already_succeeded entry with a success status and no saved time")
  fun alreadySucceeded() {
    val rig = Rig()
    rig.transport.values[ID_KEY] = "job-9"
    rig.seedRecord(entry(1, "submitted", "job-9", "2026-12-01T09:30:00.000Z"))

    rig.run(jobs("done"), String::class.java, tryNumber = 2)

    assertEquals(
      entry(2, "already_succeeded", "job-9", "2026-12-01T09:30:00.000Z", status = "success"),
      rig.tries().last(),
    )
  }

  @Test
  @DisplayName("Should write the types Airflow reads: an integer try, a float saved time, strings and nulls")
  fun jsonTypesOfAnEntry() {
    val rig = Rig()
    rig.transport.values[ID_KEY] = "job-9"
    rig.seedRecord(entry(1, "submitted", "job-9", "2026-12-01T09:30:00.000Z"))
    val job = jobs("running").also { it.onPoll = { _ -> it.current = "done" } }
    at(rig, "2026-12-01T09:31:00.000Z")

    rig.run(job, String::class.java, tryNumber = 2)

    val written = rig.tries().last()
    assertEquals(setOf("try_number", "decision", "external_id", "status", "submitted_at", "saved_seconds"), written.keys)
    assertInstanceOf(Long::class.javaObjectType, written["try_number"])
    assertInstanceOf(String::class.java, written["decision"])
    assertInstanceOf(String::class.java, written["status"])
    assertInstanceOf(String::class.java, written["submitted_at"])
    assertInstanceOf(Double::class.javaObjectType, written["saved_seconds"])
  }

  // ---- the fixture that core's own tests read ----

  private val fixture: Map<String, Any?> =
    ObjectMapper().readValue(
      DurableRecordTest::class.java.getResource("/durable-record.json"),
      Map::class.java,
    ) as Map<String, Any?>

  @Suppress("UNCHECKED_CAST")
  private val fixtureTries = fixture["tries"] as List<Map<String, Any?>>

  @Test
  @DisplayName("Should write the keys of the fixture, which are those core's endpoint requires and allows")
  fun keysAreThoseOfTheFixture() {
    assertEquals(listOf("try_number", "decision", "external_id", "status", "submitted_at", "saved_seconds"), fixture["required_keys"])
    assertEquals(listOf("previous_external_id"), fixture["optional_keys"])
    for (tried in fixtureTries) assertTrue(tried.keys.containsAll(fixture["required_keys"] as List<*>))
  }

  /** The try that writes the fixture entry at an index, and the entry. Json numbers read as Long or Double. */
  private fun scenario(index: Int): Map<String, Any?> {
    val rig = Rig()
    val objectId = mapOf("jobRunId" to "jr_9c1d", "region" to "eu-west-1")
    when (index) {
      0 -> {
        at(rig, "2026-12-01T09:30:15.123Z")
        rig.run(FakeJob { "jr_8f3a" }, String::class.java)
      }
      1 -> {
        rig.transport.values[ID_KEY] = "jr_8f3a"
        at(rig, "2026-12-01T09:45:00.000Z")
        // The stored ID is a string and the new one an object, so the ID type is Object.
        rig.run(FakeJob<Any> { objectId }, Any::class.java, tryNumber = 2)
      }
      2 -> {
        rig.transport.values[ID_KEY] = "jr_9c1d"
        rig.seedRecord(entry(2, "resubmitted", "jr_9c1d", "2026-12-01T09:45:00.000Z"))
        at(rig, "2026-12-01T09:50:00.000Z")
        val job = StatusJob("running") { "jr_9c1d" }
        job.onPoll = { throw Injected("the poll was cut short") }
        assertThrows(Injected::class.java) { rig.run(job, String::class.java, tryNumber = 3) }
      }
      3 -> {
        rig.transport.values[ID_KEY] = "jr_9c1d"
        rig.seedRecord(entry(2, "resubmitted", "jr_9c1d", "2026-12-01T09:45:00.000Z"))
        at(rig, "2026-12-01T10:05:00.000Z")
        val job = StatusJob("running") { "jr_9c1d" }
        job.onPoll = { job.current = "done" }
        rig.run(job, String::class.java, tryNumber = 3)
      }
      4 -> {
        rig.transport.values[ID_KEY] = "jr_9c1d"
        val job = StatusJob("running") { "jr_9c1d" }
        job.onPoll = {
          job.current = "failed"
          throw Injected("the job failed")
        }
        assertThrows(Injected::class.java) { rig.run(job, String::class.java, tryNumber = 2) }
      }
      5 -> {
        rig.transport.values[ID_KEY] = 0L
        rig.run(StatusJob("done") { 0 }, Int::class.javaObjectType, tryNumber = 2)
      }
      6 -> {
        rig.transport.values[ID_KEY] = 0L
        val job = ResumingFakeJob<Any> { 7 }
        job.statusOf = { "failed" }
        job.resume = { _, _ -> 7 }
        rig.run(job, Any::class.java, tryNumber = 2)
      }
      else -> error("no scenario for $index")
    }
    return rig.tries().last()
  }

  @Test
  @DisplayName("Should write the entries of the fixture, but for the submit time of the clock")
  fun entriesEqualThoseOfTheFixture() {
    for (index in fixtureTries.indices) {
      val expected = fixtureTries[index].toMutableMap()
      val actual = scenario(index).toMutableMap()
      // The fixture's numbers come from a JSON reader, as Long or Double, as the wire gives them.
      assertEquals(normalize(expected), normalize(actual), "fixture entry $index (${expected["decision"]})")
    }
  }

  private fun normalize(value: Any?): Any? =
    when (value) {
      is Map<*, *> -> value.entries.associate { (k, v) -> k as String to normalize(v) }
      is List<*> -> value.map(::normalize)
      // 1200 and 1200.0 are one JSON number.
      is Number -> java.math.BigDecimal(value.toString()).stripTrailingZeros()
      else -> value
    }

  // ---- one entry per try, in order ----

  @Test
  @DisplayName("Should keep one entry per try, replace the entry of the current try, and put the current try last")
  fun oneEntryPerTry() {
    val rig = Rig()
    rig.transport.values[ID_KEY] = "job-9"
    rig.seedRecord(
      entry(2, "reconnected", "job-9", null, status = "running"),
      entry(1, "submitted", "job-9", "2026-12-01T09:30:00.000Z"),
    )

    rig.run(jobs("running").also { j -> j.onPoll = { j.current = "done" } }, String::class.java, tryNumber = 2)

    assertEquals(listOf(1L, 2L), rig.tries().map { it["try_number"] })
    assertEquals(listOf("submitted", "reconnected"), rig.tries().map { it["decision"] })
    assertEquals("success", rig.tries().last()["status"])
  }

  @Test
  @DisplayName("Should read a stored try number of any numeric type as the same try")
  fun tryNumberOfAnyNumericType() {
    for (number in listOf<Any>(2, 2L, 2.0, BigInteger.TWO)) {
      val rig = Rig()
      rig.transport.values[ID_KEY] = "job-9"
      rig.seedRecord(entry(number, "reconnected", "job-9", null, status = "running"))

      rig.run(jobs("running"), String::class.java, tryNumber = 2)

      assertEquals(1, rig.tries().size, "the entry of try 2 was replaced: ${number.javaClass}")
    }
  }

  // ---- submitted_at and saved_seconds ----

  @Test
  @DisplayName("Should carry submitted_at to a later entry for an equal ID, whatever the ID's type and number form")
  fun submittedAtIsCarriedByAnEqualId() {
    val cases: List<Triple<Any, Any, Class<*>>> =
      listOf(
        Triple("job-1", "job-1", String::class.java),
        Triple(1L, 1.0, Double::class.javaObjectType),
        Triple(0L, 0L, Long::class.javaObjectType),
        Triple("", "", String::class.java),
        Triple(mapOf("a" to 1L, "b" to listOf("x")), mapOf("b" to listOf("x"), "a" to 1.0), Map::class.java),
      )
    for ((stored, id, type) in cases) {
      val rig = Rig()
      rig.transport.values[ID_KEY] = stored
      rig.seedRecord(entry(1, "submitted", stored, "2026-12-01T08:00:00.000Z"))
      @Suppress("UNCHECKED_CAST")
      val job = StatusJob("running") { id } as FakeJob<Any>

      @Suppress("UNCHECKED_CAST")
      rig.run(job, type as Class<Any>, tryNumber = 2)

      assertEquals("2026-12-01T08:00:00.000Z", rig.tries().last()["submitted_at"], "stored $stored")
    }
  }

  @Test
  @DisplayName("Should not carry submitted_at from an entry for another ID, and skip an earlier entry with no submit time")
  fun submittedAtIsNotCarriedWrongly() {
    val rig = Rig()
    rig.transport.values[ID_KEY] = "job-9"
    rig.seedRecord(
      entry(1, "submitted", "job-9", "2026-12-01T08:00:00.000Z"),
      entry(2, "reconnected", "job-9", ""),
      entry(3, "submitted", "other", "2026-12-01T09:00:00.000Z"),
    )

    rig.run(jobs("running"), String::class.java, tryNumber = 4)

    assertEquals("2026-12-01T08:00:00.000Z", rig.tries().last()["submitted_at"])
  }

  @Test
  @DisplayName("Should take the submit time of the latest earlier entry for an equal ID")
  fun latestEntryWins() {
    val rig = Rig()
    rig.transport.values[ID_KEY] = "job-9"
    rig.seedRecord(
      entry(1, "submitted", "job-9", "2026-12-01T08:00:00.000Z"),
      entry(2, "resubmitted", "job-9", "2026-12-01T09:00:00.000Z"),
    )

    rig.run(jobs("running"), String::class.java, tryNumber = 3)

    assertEquals("2026-12-01T09:00:00.000Z", rig.tries().last()["submitted_at"])
  }

  @Test
  @DisplayName("Should write a null submit time, and no saved time, for an ID the record has never seen")
  fun unknownIdHasNoSubmitTime() {
    val rig = Rig()
    rig.transport.values[ID_KEY] = "job-9"

    rig.run(jobs("running").also { j -> j.onPoll = { j.current = "done" } }, String::class.java, tryNumber = 2)

    val written = rig.tries().single()
    assertNull(written["submitted_at"])
    assertNull(written["saved_seconds"])
    assertEquals("success", written["status"])
  }

  @Test
  @DisplayName("Should write saved_seconds only for a reconnect that succeeded")
  fun savedSecondsOnlyForAFinishedReconnect() {
    val seeded = entry(1, "submitted", "job-9", "2026-12-01T09:00:00.000Z")
    val cases =
      listOf(
        Triple("a reconnect whose job finished", "running", 600.0),
        Triple("a reconnect still running", "running", null),
        Triple("already_succeeded", "done", null),
      )
    for ((name, first, saved) in cases) {
      val rig = Rig()
      rig.transport.values[ID_KEY] = "job-9"
      rig.seedRecord(seeded)
      at(rig, "2026-12-01T09:10:00.000Z")
      val job = jobs(first)
      if (name.contains("finished")) job.onPoll = { job.current = "done" }

      rig.run(job, String::class.java, tryNumber = 2)

      assertEquals(saved, rig.tries().last()["saved_seconds"], name)
    }
  }

  @Test
  @DisplayName("Should compute saved_seconds from a submit time that Python wrote, in microseconds and +00:00")
  fun readsAnEntryOfPython() {
    val rig = Rig()
    rig.transport.values[ID_KEY] = "job-9"
    rig.seedRecord(entry(1, "submitted", "job-9", "2026-12-01T09:00:00.500000+00:00"))
    at(rig, "2026-12-01T09:20:00.500Z")
    val job = jobs("running").also { j -> j.onPoll = { j.current = "done" } }

    rig.run(job, String::class.java, tryNumber = 2)

    assertEquals(1200.0, rig.tries().last()["saved_seconds"])
  }

  @Test
  @DisplayName("Should write a saved time of null, not an error, when the stored submit time cannot be read")
  fun unparseableSubmitTime() {
    val rig = Rig()
    rig.transport.values[ID_KEY] = "job-9"
    rig.seedRecord(entry(1, "submitted", "job-9", "last tuesday"))

    rig.run(jobs("running").also { j -> j.onPoll = { j.current = "done" } }, String::class.java, tryNumber = 2)

    assertNull(rig.tries().last()["saved_seconds"])
    assertEquals("last tuesday", rig.tries().last()["submitted_at"])
    assertEquals(emptyList<String>(), helperEvents(Level.WARNING))
  }

  @Test
  @DisplayName("Should write the submit time in UTC milliseconds, whatever the clock's fraction")
  fun submitTimeFormat() {
    for (clock in listOf("2026-12-01T09:30:15Z", "2026-12-01T09:30:15.100Z", "2026-12-01T09:30:15.999999Z")) {
      val rig = Rig()
      at(rig, clock)

      rig.run(jobs(), String::class.java)

      assertTrue(Regex("""^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$""").matches(rig.tries().single()["submitted_at"] as String), clock)
    }
  }

  @Test
  @DisplayName("Should keep an ID of 0 or an empty string as the previous ID, not drop it")
  fun previousIdOfZeroAndEmptyIsKept() {
    for ((stored, id, type) in listOf(Triple<Any, Any, Class<*>>(0L, 5, Int::class.javaObjectType), Triple("", "x", String::class.java))) {
      val rig = Rig()
      rig.transport.values[ID_KEY] = stored
      @Suppress("UNCHECKED_CAST")
      val job = StatusJob("failed") { id } as FakeJob<Any>

      @Suppress("UNCHECKED_CAST")
      rig.run(job, type as Class<Any>, tryNumber = 2)

      assertTrue(rig.tries().single().containsKey("previous_external_id"), "stored $stored")
      assertEquals(stored, rig.tries().single()["previous_external_id"])
    }
  }

  // ---- a stored record of another shape ----

  @Test
  @DisplayName("Should rewrite a stored record of another shape without error, keeping the entries that are objects")
  fun rewritesAStoredRecordOfAnotherShape() {
    val good = entry(1, "submitted", "job-9", "2026-12-01T08:00:00.000Z")
    val cases: List<Pair<Any?, Int>> =
      listOf(
        "just text" to 0,
        listOf("a", "b") to 0,
        mapOf("other" to 1L) to 0,
        mapOf("tries" to "x") to 0,
        mapOf("tries" to listOf(good), "extra" to true) to 1,
        mapOf("tries" to listOf("x", 3L, good)) to 1,
        mapOf("tries" to listOf(mapOf("decision" to "submitted"), good)) to 2,
      )
    for ((stored, kept) in cases) {
      clearLog()
      val rig = Rig()
      rig.transport.values[ID_KEY] = "job-9"
      rig.transport.values[RECORD] = stored!!

      rig.run(jobs("running"), String::class.java, tryNumber = 2)

      assertEquals(kept + 1, rig.tries().size, "stored $stored")
      assertEquals(2L, rig.tries().last()["try_number"], "stored $stored")
      assertEquals(emptyList<String>(), helperEvents(Level.WARNING), "stored $stored")
      assertEquals(setOf("tries"), (rig.transport.values[RECORD] as Map<*, *>).keys)
    }
  }

  // ---- the record never fails the task ----

  @Test
  @DisplayName("Should not write the record, and keep the history, when the record cannot be read")
  fun readErrorSkipsTheWrite() {
    val rig = Rig()
    rig.transport.values[ID_KEY] = "job-9"
    rig.seedRecord(entry(1, "submitted", "job-9", "2026-12-01T08:00:00.000Z"))
    val before = rig.transport.values[RECORD]
    val boom = ApiError("store unavailable")
    rig.transport.beforeGet = { if (it == RECORD) throw boom }
    val job = jobs("running")
    job.onPoll = { job.current = "done" }

    val result = rig.run(job, String::class.java, tryNumber = 2)

    assertEquals("result of job-9", result)
    assertEquals(before, rig.transport.values[RECORD])
    assertEquals(emptyList<StoreCall>(), rig.transport.sets(RECORD))
    val warned = helperLog().filter { it.event == COULD_NOT_RECORD }
    assertEquals(2, warned.size, "the reconnect and its outcome")
    assertEquals(Level.WARNING, warned[0].level)
    assertTrue(warned[0].arguments["error"].toString().contains("store unavailable"))
  }

  @Test
  @DisplayName("Should write the record from empty when it is not found")
  fun notFoundIsEmpty() {
    val rig = Rig()
    rig.transport.values[ID_KEY] = "job-9"

    rig.run(jobs("running"), String::class.java, tryNumber = 2)

    assertEquals(1, rig.tries().size)
    assertEquals(emptyList<String>(), helperEvents(Level.WARNING))
  }

  @Test
  @DisplayName("Should log a warning and return the result unchanged when the record cannot be written")
  fun writeErrorIsLogged() {
    val rig = Rig()
    rig.transport.beforeSet = { key, _ -> if (key == RECORD) throw ApiError("store unavailable") }

    val result = rig.run(jobs(), String::class.java)

    assertEquals("result of job-1", result)
    val warned = helperLog().filter { it.event == COULD_NOT_RECORD }
    assertEquals(1, warned.size)
    assertTrue(
      warned
        .single()
        .arguments["error"]
        .toString()
        .contains("store unavailable"),
    )
    assertEquals("job-1", rig.transport.values[ID_KEY])
  }

  // ---- how a poll ends, by path ----

  @Test
  @DisplayName("Should record failed when a reconnected job's poll threw and the job ended, and running when it is still active")
  fun reconnectPollFailure() {
    for ((status, expected) in listOf("failed" to "failed", "running" to "running")) {
      val rig = Rig()
      rig.transport.values[ID_KEY] = "job-9"
      val job = StatusJob("running") { "job-9" }
      job.onPoll = {
        job.current = status
        throw Injected("poll failed")
      }

      assertThrows(Injected::class.java) { rig.run(job, String::class.java, tryNumber = 2) }

      assertEquals(expected, rig.tries().single()["status"], "job read $status")
    }
  }

  @Test
  @DisplayName("Should rethrow an interrupt or a cancellation of the poll without reading the status, and leave the entry running")
  fun reconnectPollInterruptedOrCancelled() {
    for (error in listOf<Throwable>(InterruptedException("stop"), CancellationException("stop"))) {
      val rig = Rig()
      rig.transport.values[ID_KEY] = "job-9"
      val job = StatusJob("running") { "job-9" }
      job.onPoll = {
        job.current = "failed"
        throw error
      }

      val raised = assertThrows(error.javaClass) { rig.run(job, String::class.java, tryNumber = 2) }

      assertSame(error, raised)
      // Only the read that chose the path was made: a read after the poll could record failed for a stopped task.
      assertEquals(listOf("job-9"), job.statusReads, error.javaClass.simpleName)
      assertEquals("running", rig.tries().single()["status"], error.javaClass.simpleName)
    }
  }

  @Test
  @DisplayName("Should not touch the entry of a reconnected job whose poll threw, when the job's status shows it succeeded")
  fun reconnectPollFailureWithASucceededJob() {
    val rig = Rig()
    rig.transport.values[ID_KEY] = "job-9"
    val job = StatusJob("running") { "job-9" }
    job.onPoll = {
      job.current = "done"
      throw Injected("poll failed")
    }

    assertThrows(Injected::class.java) { rig.run(job, String::class.java, tryNumber = 2) }

    assertEquals("running", rig.tries().single()["status"])
  }

  @Test
  @DisplayName("Should record nothing about a poll on the first-try path: the entry stays submitted with a null status")
  fun firstTryPollFailureRecordsNothing() {
    val rig = Rig()
    val job = StatusJob("failed") { "job-1" }
    job.onPoll = { throw Injected("the job failed") }

    assertThrows(Injected::class.java) { rig.run(job, String::class.java) }

    assertEquals(entry(1, "submitted", "job-1", "2026-12-01T09:30:15.123Z"), rig.tries().single())
    assertEquals(emptyList<String>(), job.statusReads)
  }

  @Test
  @DisplayName("Should leave the entry running, and warn, when the status cannot be read after a poll")
  fun statusReadFailsAfterThePoll() {
    val rig = Rig()
    rig.transport.values[ID_KEY] = "job-9"
    val job = StatusJob("running") { "job-9" }
    job.onPoll = { job.statuses += Injected("status unavailable") }

    val result = rig.run(job, String::class.java, tryNumber = 2)

    assertEquals("result of job-9", result)
    assertEquals("running", rig.tries().single()["status"])
    assertEquals(listOf("Could not read job status for durable execution history"), helperEvents(Level.WARNING))
  }

  @Test
  @DisplayName("Should leave the entry running when the poll returned and the job still reads active")
  fun pollReturnedWhileActive() {
    val rig = Rig()
    rig.transport.values[ID_KEY] = "job-9"

    rig.run(jobs("running"), String::class.java, tryNumber = 2)

    // The job still reads running, so the helper has no evidence that it finished.
    assertEquals("running", rig.tries().single()["status"])
  }

  // ---- crash points of the record ----

  @Test
  @DisplayName("P2: Should reconnect with a null submit time and saved time when the process died before the record was written")
  fun crashBeforeTheRecord() {
    val rig = Rig()
    val job = jobs("running")
    rig.transport.beforeSet = { key, _ -> if (key == RECORD) throw Crash() }
    assertThrows(Crash::class.java) { rig.run(job, String::class.java) }
    rig.transport.beforeSet = { _, _ -> }
    assertEquals("job-1", rig.transport.values[ID_KEY])
    assertNull(rig.transport.values[RECORD])
    job.onPoll = { job.current = "done" }

    rig.run(job, String::class.java, tryNumber = 2)

    val written = rig.tries().single()
    assertEquals("reconnected", written["decision"])
    assertNull(written["submitted_at"])
    assertNull(written["saved_seconds"])
  }

  @Test
  @DisplayName("Should share one record, one entry per try, between two jobs of one task that use two keys")
  fun twoKeysShareOneRecord() {
    val rig = Rig()

    rig.run(jobs(), String::class.java, options { externalIdKey("first") })
    rig.run(FakeJob { "second-$it" }, String::class.java, options { externalIdKey("second") })

    assertEquals(listOf("second-1"), rig.tries().map { it["external_id"] })
    assertEquals("job-1", rig.transport.values["first"])
    assertEquals("second-1", rig.transport.values["second"])
  }

  @Test
  @DisplayName("Should log a warning for any exception that the record write throws, not only the store's own")
  fun anyExceptionOfTheRecordIsLogged() {
    val rig = Rig()
    rig.transport.beforeSet = { key, _ -> if (key == RECORD) throw IllegalArgumentException("cannot be sent") }

    assertEquals("result of job-1", rig.run(jobs(), String::class.java))

    assertEquals(1, helperLog().count { it.event == COULD_NOT_RECORD })
  }

  @Test
  @DisplayName("Should hand the store the JSON of an ID, never the object, so no author code runs while the record is written")
  fun theRecordHoldsTheJsonOfTheId() {
    val stored = ResumableJobsTest.Spark("app-1", 2)
    for (first in listOf("done", "running")) {
      val rig = Rig()
      rig.transport.values[ID_KEY] = mapOf("appId" to "app-1", "attempt" to 2L)
      val job = StatusJob(first) { stored }
      job.onPoll = { job.current = "done" }

      rig.run(job, ResumableJobsTest.Spark::class.java, tryNumber = 2)

      val sent = rig.transport.sets(RECORD)
      assertTrue(sent.isNotEmpty())
      for (call in sent) {
        @Suppress("UNCHECKED_CAST")
        val tries = (call.value as Map<String, Any?>)["tries"] as List<Map<String, Any?>>
        assertEquals(mapOf("appId" to "app-1", "attempt" to 2L), tries.last()["external_id"], first)
      }
    }
  }

  @Test
  @DisplayName("Should compare JSON as Python compares what it decoded")
  fun sameJsonComparison() {
    assertTrue(sameJson(java.math.BigDecimal("1.0"), 1L))
    assertTrue(sameJson(1L, 1.0))
    assertTrue(sameJson(mapOf("a" to 1L, "b" to null), mapOf("b" to null, "a" to 1.0)))
    assertTrue(sameJson(listOf("x", listOf(2L)), listOf("x", listOf(2.0))))
    assertTrue(sameJson(null, null))
    assertTrue(!sameJson(1L, "1"))
    assertTrue(!sameJson(1L, 2L))
    assertTrue(!sameJson(true, 1L))
    assertTrue(!sameJson(mapOf("a" to 1L), mapOf("a" to 1L, "b" to 2L)))
    assertTrue(!sameJson(listOf(1L), listOf(1L, 2L)))
    assertTrue(!sameJson(listOf(1L, 2L), listOf(2L, 1L)))
    assertTrue(!sameJson(null, 0L))
    assertTrue(!sameJson("", null))
  }

  @Test
  @DisplayName("Should write no record, and read nothing, when the job is not durable")
  fun notDurableWritesNoRecord() {
    val rig = Rig()

    rig.run(jobs(), String::class.java, options { durable(false) })

    assertEquals(emptyMap<String, Any>(), rig.transport.values)
    assertEquals(emptyList<StoreCall>(), rig.transport.calls)
  }
}
