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

import com.fasterxml.jackson.databind.node.NullNode
import org.apache.airflow.sdk.execution.Level
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.time.Duration
import java.util.concurrent.CancellationException

private const val KEY = "remote_job_id"
private const val RECORD_KEY = "__airflow_durable__"

class ResumableResumeTest {
  @BeforeEach
  fun quiet() = clearLog()

  private val ten = Duration.ofSeconds(10)

  /** A job whose stored ID, "old", has failed, and which resumes as [resume] says. */
  private class Case(
    val resume: (String, String) -> Any? = { id, _ -> id },
    val ids: (Int) -> String = { "job-$it" },
  ) {
    val rig = Rig()
    val job = ResumingFakeJob(ids)
    var status = "failed"

    init {
      rig.transport.values[KEY] = "old"
      job.statusOf = { status }
      job.resume = resume
    }

    /** What the next try does, as try 2 unless a test says otherwise. */
    fun retry(
      options: ResumableOptions = options(),
      tryNumber: Int = 2,
    ): String = rig.run(job, String::class.java, options, tryNumber)

    @Suppress("UNCHECKED_CAST")
    fun tries(): List<Map<String, Any?>> =
      (rig.transport.values[RECORD_KEY] as Map<String, Any?>).let {
        it["tries"] as List<Map<String, Any?>>
      }

    fun storedId() = rig.transport.values[KEY]
  }

  // ---- the answers of a resume ----

  @Test
  @DisplayName("Should wait for the stored job, write no ID, and record resumed without a previous ID, when it resumes under the same ID")
  fun sameId() {
    val case = Case()

    val result = case.retry()

    assertEquals("result of old", result)
    assertEquals(listOf("old" to "failed"), case.job.resumes)
    assertEquals(emptyList<String>(), case.job.created)
    assertEquals(listOf("old"), case.job.polled)
    assertEquals(emptyList<StoreCall>(), case.rig.transport.sets(KEY))
    assertEquals("old", case.storedId())
    val entry = case.tries().single()
    assertEquals("resumed", entry["decision"])
    assertEquals("success", entry["status"])
    assertEquals("old", entry["external_id"])
    assertTrue(!entry.containsKey("previous_external_id"))
    val resuming = helperLog().single { it.event == "Resuming failed job from where it stopped" }
    assertEquals(Level.INFO, resuming.level)
    assertEquals(mapOf("external_id_key" to KEY, "external_id" to "old", "resumed_id" to "old", "status" to "failed"), resuming.arguments)
    assertEquals(emptyList<String>(), helperEvents(Level.WARNING))
  }

  @Test
  @DisplayName("Should store a new ID before it waits for it, and keep the old one as the previous ID")
  fun newId() {
    val order = mutableListOf<String>()
    val case = Case(resume = { _, _ -> "new" })
    case.rig.transport.beforeSet = { key, value -> if (key == KEY) order += "set $value" }
    case.job.onPoll = { order += "poll $it" }

    val result = case.retry()

    assertEquals("result of new", result)
    assertEquals(listOf("set new", "poll new"), order)
    assertEquals("new", case.storedId())
    assertEquals(emptyList<String>(), case.job.created)
    val entry = case.tries().single()
    assertEquals(
      listOf("resumed", "success", "new", "old"),
      listOf(entry["decision"], entry["status"], entry["external_id"], entry["previous_external_id"]),
    )
    assertTrue(
      case.rig.transport
        .sets(KEY)
        .single()
        .expiresAt != null,
    )
  }

  @Test
  @DisplayName("Should submit a new job, and say the prior job is terminal, when the resume returns null")
  fun resumeDeclines() {
    val case = Case(resume = { _, _ -> null })

    val result = case.retry()

    assertEquals("result of job-1", result)
    assertEquals(listOf("job-1"), case.job.created)
    assertEquals(listOf("resubmitted"), case.tries().map { it["decision"] })
    assertEquals("old", case.tries().single()["previous_external_id"])
    assertEquals(listOf("Prior job in terminal state, resubmitting fresh"), helperEvents(Level.WARNING))
  }

  @Test
  @DisplayName("Should not ask a job that is active or succeeded to resume")
  fun notAskedWhenActiveOrSucceeded() {
    for (status in listOf("running", "done", "both")) {
      val case = Case()
      case.status = status

      case.retry()

      assertEquals(emptyList<Pair<String, String>>(), case.job.resumes, status)
    }
  }

  @Test
  @DisplayName("Should ask with the status for any other status, including an empty and an unknown one")
  fun askedForAnyOtherStatus() {
    for (status in listOf("failed", "", "cancelled", "DONE")) {
      val case = Case()
      case.status = status

      case.retry()

      assertEquals(listOf("old" to status), case.job.resumes, status)
    }
  }

  @Test
  @DisplayName("Should not ask the job to resume, and submit a new one, when resumeOnRetry is off")
  fun noResumeOnRetry() {
    val case = Case()

    case.retry(options { resumeOnRetry(false) })

    assertEquals(emptyList<Pair<String, String>>(), case.job.resumes)
    assertEquals(listOf("job-1"), case.job.created)
    assertEquals(listOf("Prior job in terminal state, resubmitting fresh"), helperEvents(Level.WARNING))
  }

  @Test
  @DisplayName("Should submit a new job when the job does not override resumeFailedJob, because the default returns null")
  fun defaultResumeSubmits() {
    val rig = Rig()
    rig.transport.values[KEY] = "old"
    val job = FakeJob { "job-$it" }

    rig.run(job, String::class.java, tryNumber = 2)

    assertEquals(listOf("job-1"), job.created)
    assertEquals(
      "resubmitted",
      (rig.transport.values[RECORD_KEY] as Map<*, *>).let { (it["tries"] as List<Map<*, *>>).single()["decision"] },
    )
  }

  @Test
  @DisplayName("Should ask a resume only on a durable run")
  fun notDurableDoesNotResume() {
    val case = Case()

    case.retry(options { durable(false) })

    assertEquals(emptyList<Pair<String, String>>(), case.job.resumes)
    assertEquals(listOf("job-1"), case.job.created)
  }

  @Test
  @DisplayName("Should treat a new ID that encodes like the stored one as the same job")
  fun equalIdIsTheSameJob() {
    val rig = Rig()
    rig.transport.values[KEY] = 5L
    val job = ResumingFakeJob<Number> { it }
    job.statusOf = { "failed" }
    job.resume = { _, _ -> 5 }

    rig.run(job, Number::class.java, tryNumber = 2)

    assertEquals(emptyList<StoreCall>(), rig.transport.sets(KEY))
    assertEquals(listOf<Number>(5), job.polled)
  }

  // ---- a resume that threw ----

  private fun raising(error: Throwable = Injected("resume failed")) = Case(resume = { _, _ -> error })

  @Test
  @DisplayName("Should wait for the stored job, as resumed, when the resume threw but a status read shows it active")
  fun raisedButActive() {
    for (after in listOf("running", "done")) {
      clearLog()
      val case = raising()
      case.job.statuses += "failed" // the decision
      case.job.statuses += after // the first re-check
      // After the poll the job reads as it did at the re-check, so a job that still runs leaves the entry running.
      case.job.onPoll = { case.status = after }

      val result = case.retry()

      assertEquals("result of old", result, after)
      assertEquals(emptyList<String>(), case.job.created, after)
      assertEquals(listOf("old"), case.job.polled, after)
      assertEquals(emptyList<Duration>(), case.rig.sleeps, "no wait before the first read")
      assertEquals(
        listOf(
          "Resume of failed job raised, checking whether it started anyway",
          "Resume raised but the job resumed anyway, watching it instead of submitting a new one",
        ),
        helperEvents(Level.WARNING),
        after,
      )
      assertEquals("resumed", case.tries().single()["decision"])
      assertEquals(if (after == "running") "running" else "success", case.tries().single()["status"], after)
      assertTrue(!case.tries().single().containsKey("previous_external_id"))
    }
  }

  @Test
  @DisplayName("Should wait ten seconds between the reads, none before the first and none after the last, then resubmit")
  fun raisedAndStillFailed() {
    val case = raising()

    val result = case.retry()

    assertEquals("result of job-1", result)
    assertEquals(listOf(ten, ten), case.rig.sleeps)
    // The decision, three re-checks, and the poll's record of the new job do not read: it is a submit path.
    assertEquals(4, case.job.statusReads.size)
    assertEquals(listOf("job-1"), case.job.created)
    assertEquals(
      listOf(
        "Resume of failed job raised, checking whether it started anyway",
        "Job still failed after its resume raised, resubmitting fresh",
        "Prior job in terminal state, resubmitting fresh",
      ),
      helperEvents(Level.WARNING),
    )
    assertEquals(listOf("resubmitted"), case.tries().map { it["decision"] })
  }

  @Test
  @DisplayName("Should fail the try with the resume's own exception, and submit nothing, when a status cannot be read after a raise")
  fun raisedAndTheStatusCannotBeRead() {
    for (failingRead in listOf(1, 2)) {
      clearLog()
      val resumeError = Injected("resume failed")
      val case = raising(resumeError)
      case.job.statuses += "failed" // the decision
      repeat(failingRead - 1) { case.job.statuses += "failed" }
      case.job.statuses += Injected("status unavailable")

      val raised = assertThrows(Injected::class.java) { case.retry() }

      assertSame(resumeError, raised, "read $failingRead")
      assertEquals(listOf("status unavailable"), raised.suppressed.map { it.message })
      assertEquals(emptyList<String>(), case.job.created)
      assertEquals(List(failingRead - 1) { ten }, case.rig.sleeps, "read $failingRead")
      assertEquals(listOf("Could not read job status after its resume raised, failing this try"), helperEvents(Level.ERROR))
      assertNull(case.rig.transport.values[RECORD_KEY])
    }
  }

  @Test
  @DisplayName(
    "Should read no status and resubmit a job that may have been resumed, when resumeStatusChecks is 0 or less, the documented duplicate",
  )
  fun noChecksResubmitsAJobThatMayHaveResumed() {
    for (checks in listOf(0, -1)) {
      val case = raising()

      val result = case.retry(options { resumeStatusChecks(checks) })

      assertEquals("result of job-1", result)
      assertEquals(1, case.job.statusReads.size, "only the decision read, checks $checks")
      assertEquals(emptyList<Duration>(), case.rig.sleeps)
      assertEquals(listOf("job-1"), case.job.created, "a second job, though the first resume may have gone through")
    }
  }

  @Test
  @DisplayName("Should read as many times, as far apart, as the options say")
  fun checksAndIntervalOfTheOptions() {
    val case = raising()
    val configured =
      options {
        resumeStatusChecks(5)
        resumeStatusCheckInterval(Duration.ofMillis(250))
      }

    case.retry(configured)

    assertEquals(6, case.job.statusReads.size)
    assertEquals(List(4) { Duration.ofMillis(250) }, case.rig.sleeps)
  }

  @Test
  @DisplayName("Should accept an interval of zero and one check")
  fun zeroIntervalAndOneCheck() {
    val case = raising()

    case.retry(
      options {
        resumeStatusChecks(1)
        resumeStatusCheckInterval(Duration.ZERO)
      },
    )

    assertEquals(2, case.job.statusReads.size)
    assertEquals(emptyList<Duration>(), case.rig.sleeps)
  }

  @Test
  @DisplayName("Should end the try with an interrupt of the wait between reads")
  fun interruptedWait() {
    val rig = Rig()
    rig.transport.values[KEY] = "old"
    val job = ResumingFakeJob { "job-$it" }
    job.resume = { _, _ -> Injected("resume failed") }
    val interrupted = InterruptedException("stopped while waiting")
    val engine =
      org.apache.airflow.sdk.internal.ResumableEngine(
        client = rig.client,
        job = job,
        idType = String::class.java,
        options = options(),
        tryNumber = 2,
        sleep = { throw interrupted },
      )

    assertSame(interrupted, assertThrows(InterruptedException::class.java) { engine.run() })
    assertEquals(emptyList<String>(), job.created)
  }

  @Test
  @DisplayName("Should not read the status again when the resume itself was interrupted or cancelled")
  fun interruptedResumeIsNotChecked() {
    for (error in listOf<Throwable>(InterruptedException("stop"), CancellationException("stop"))) {
      val case = raising(error)

      assertSame(error, assertThrows(error.javaClass) { case.retry() })

      assertEquals(1, case.job.statusReads.size, "only the decision read")
      assertEquals(emptyList<String>(), case.job.created)
    }
  }

  // ---- crash points of a resume ----

  @Test
  @DisplayName("P5: Should use the new ID, with the old one only as the previous ID, when the process died after the new ID was stored")
  fun crashAfterTheNewIdIsStored() {
    val case = Case(resume = { _, _ -> "new" })
    case.job.onPoll = { throw Crash() }
    assertThrows(Crash::class.java) { case.retry() }
    case.job.onPoll = {}
    case.status = "running"
    case.job.resume = { _, _ -> error("a job that is active is not resumed") }

    val result = case.retry(tryNumber = 3)

    assertEquals("result of new", result)
    assertEquals("new", case.storedId())
    assertEquals(listOf("new", "new"), case.job.polled)
    assertEquals(listOf("resumed", "reconnected"), case.tries().map { it["decision"] })
    assertEquals(listOf("new", "new"), case.tries().map { it["external_id"] })
    assertEquals(listOf("old", null), case.tries().map { it["previous_external_id"] })
  }

  /** A fake engine that starts a job under a new ID for each resume, the way a service with a resume endpoint does. */
  private class Engine {
    val startedByResume = mutableListOf<String>()
    val resume: (String, String) -> Any? = { _, _ -> "resumed-${startedByResume.size + 1}".also { startedByResume += it } }
  }

  @Test
  @DisplayName("P5a: Should resume again, and start a second job under a new ID, when the process died before the new ID was stored")
  fun crashBeforeTheNewIdIsStored() {
    val engine = Engine()
    val case = Case(resume = engine.resume)
    case.rig.transport.beforeSet = { key, _ -> if (key == KEY) throw Crash() }
    assertThrows(Crash::class.java) { case.retry() }
    case.rig.transport.beforeSet = { _, _ -> }

    val result = case.retry(tryNumber = 3)

    // The documented gap: the first resume's job is orphaned, and the retry's resume made another.
    assertEquals(listOf("resumed-1", "resumed-2"), engine.startedByResume)
    assertEquals("result of resumed-2", result)
    assertEquals("resumed-2", case.storedId())
    assertEquals(listOf("resumed-2"), case.job.polled)
  }

  @Test
  @DisplayName("P5b: Should fail the try with the store's error, and log the new ID, when it cannot be stored; the retry resumes again")
  fun storeFailsAfterAResumeUnderANewId() {
    val engine = Engine()
    val case = Case(resume = engine.resume)
    val error = ApiError("write refused")
    case.rig.transport.beforeSet = { key, _ -> if (key == KEY) throw error }

    assertSame(error, assertThrows(ApiError::class.java) { case.retry() })

    assertEquals(emptyList<String>(), case.job.polled)
    val logged = helperLog().single { it.level == Level.ERROR }
    assertEquals("Job resumed under a new ID but it could not be stored; a retry cannot reconnect to it", logged.event)
    assertEquals(mapOf("external_id_key" to KEY, "external_id" to "resumed-1", "error" to error), logged.arguments)
    case.rig.transport.beforeSet = { _, _ -> }

    case.retry(tryNumber = 3)

    assertEquals(listOf("resumed-1", "resumed-2"), engine.startedByResume)
  }

  @Test
  @DisplayName("Should start no second job when a resume under the same ID is abandoned and tried again")
  fun sameIdHasNoWindow() {
    val case = Case()
    case.job.onPoll = { throw Crash() }
    assertThrows(Crash::class.java) { case.retry() }
    case.job.onPoll = {}

    case.retry(tryNumber = 3)

    assertEquals(emptyList<String>(), case.job.created)
    assertEquals(listOf("old", "old"), case.job.polled)
  }

  // ---- the record of a resumed job ----

  @Test
  @DisplayName("Should carry the submit time of an earlier entry for the resumed ID")
  fun resumedEntryCarriesTheSubmitTime() {
    val case = Case(resume = { _, _ -> "new" })
    case.rig.transport.values[RECORD_KEY] =
      mapOf(
        "tries" to
          listOf(
            mapOf(
              "try_number" to 1L,
              "decision" to "submitted",
              "external_id" to "new",
              "status" to null,
              "submitted_at" to "2026-12-01T08:00:00.000Z",
              "saved_seconds" to null,
            ),
          ),
      )

    case.retry()

    assertEquals("2026-12-01T08:00:00.000Z", case.tries().last()["submitted_at"])
    assertNull(case.tries().last()["saved_seconds"], "saved_seconds is for a reconnect only")
  }

  @Test
  @DisplayName("Should record a resumed job whose poll failed as failed, with its previous ID")
  fun resumedPollFails() {
    val case = Case(resume = { _, _ -> "new" })
    case.job.onPoll = { throw Injected("failed again") }

    assertThrows(Injected::class.java) { case.retry() }

    val entry = case.tries().single()
    assertEquals(
      listOf("resumed", "failed", "new", "old"),
      listOf(entry["decision"], entry["status"], entry["external_id"], entry["previous_external_id"]),
    )
  }

  @Test
  @DisplayName("Should keep the ID the resume returned when the job changes it afterwards")
  fun theReturnedIdIsKept() {
    val holder = ResumableJobsTest.Holder(listOf("returned"))
    val rig = Rig()
    rig.transport.values[KEY] = mapOf("ids" to listOf("old"))
    val job = ResumingFakeJob<ResumableJobsTest.Holder> { ResumableJobsTest.Holder(listOf("job-$it")) }
    job.statusOf = { "failed" }
    job.resume = { _, _ -> holder }
    job.onPoll = { it.ids = listOf("mutated while polling") }

    rig.run(job, ResumableJobsTest.Holder::class.java, tryNumber = 2)

    assertEquals(mapOf("ids" to listOf("returned")), rig.transport.values[KEY])
    @Suppress("UNCHECKED_CAST")
    val entry = ((rig.transport.values[RECORD_KEY] as Map<String, Any?>)["tries"] as List<Map<String, Any?>>).single()
    assertEquals(mapOf("ids" to listOf("returned")), entry["external_id"])
    assertEquals(mapOf("ids" to listOf("old")), entry["previous_external_id"])
  }

  @Test
  @DisplayName("Should fail the try, after the job started, when a resume returns an ID that cannot be encoded")
  fun unencodableResumedId() {
    val rig = Rig()
    rig.transport.values[KEY] = "old"
    val job = ResumingFakeJob<Any> { "job-$it" }
    job.statusOf = { "failed" }
    job.resume = { _, _ -> ByteArray(0) }

    assertThrows(IllegalArgumentException::class.java) { rig.run(job, Any::class.java, tryNumber = 2) }

    assertEquals(emptyList<Any>(), job.polled)
    assertEquals(
      listOf("Job resumed under a new ID but it could not be stored; a retry cannot reconnect to it"),
      helperEvents(Level.ERROR),
    )
  }

  @Test
  @DisplayName("Should fail the try, after the job started, and say what the resume returned, when its ID encodes to null")
  fun nullEncodingResumedId() {
    val rig = Rig()
    rig.transport.values[KEY] = "old"
    val job = ResumingFakeJob<Any> { "job-$it" }
    job.statusOf = { "failed" }
    job.resume = { _, _ -> NullNode.instance }

    val raised = assertThrows(IllegalStateException::class.java) { rig.run(job, Any::class.java, tryNumber = 2) }

    assertEquals("resumeFailedJob returned a job ID that encodes to null; return null to submit a new job instead", raised.message)
    assertEquals(emptyList<Any>(), job.polled)
    assertEquals("old", rig.transport.values[KEY])
    assertEquals(
      listOf("Job resumed under a new ID but it could not be stored; a retry cannot reconnect to it"),
      helperEvents(Level.ERROR),
    )
  }
}
