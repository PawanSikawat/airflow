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

import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.ResumableJob
import org.apache.airflow.sdk.ResumableOptions
import org.apache.airflow.sdk.execution.Frame
import org.apache.airflow.sdk.execution.Logger
import java.time.Duration
import java.time.Instant
import java.util.concurrent.CancellationException

/**
 * One run of [org.apache.airflow.sdk.ResumableJobs.execute], with the clock, the wait and the stop test as arguments so
 * that a test runs it with none of them real.
 */
internal class ResumableEngine<I : Any, R>(
  private val client: Client,
  private val job: ResumableJob<I, R>,
  private val idType: Class<I>,
  private val options: ResumableOptions,
  private val tryNumber: Int,
  private val logger: Logger = Logger(org.apache.airflow.sdk.ResumableJobs::class),
  private val now: () -> Instant = Instant::now,
  private val sleep: (Duration) -> Unit = { Thread.sleep(it.toMillis()) },
  private val stopRequested: () -> Boolean = { false },
) {
  private val store = client.taskStateStore
  private val key = options.externalIdKey()
  private val record = DurableRecord(store, tryNumber, now, logger)

  fun run(): R {
    // A task that was stopped before it began starts no job: the durable path would go on to submit one.
    if (stopRequested()) throw CancellationException("Airflow asked the task to stop")
    return if (options.durable()) runDurable() else runNotDurable()
  }

  /** Submits a job and waits for it. Nothing is read or written. */
  private fun runNotDurable(): R = wait(job.submitJob())

  /** Finds the job of an earlier try, or submits one. */
  private fun runDurable(): R {
    // A read that fails, or a value that is not an ID, fails the try: a guess could start a second job.
    val raw = store.get(key) ?: return submit()
    @Suppress("UNCHECKED_CAST")
    return retry(ArgValues.decode(raw, idType) as I, raw)
  }

  /**
   * Decides what to do with the job of an earlier try, [stored], whose JSON is [raw]. Active comes before succeeded, as in
   * Python.
   */
  private fun retry(
    stored: I,
    raw: Any,
  ): R {
    val status = job.getJobStatus(stored)
    if (job.isJobActive(status)) {
      logger.info("Reconnecting to existing job", attributes(raw, status))
      record.write(DurableDecision.RECONNECTED, raw, RecordStatus.RUNNING, null)
      return watch(DurableDecision.RECONNECTED, stored, raw, null)
    }
    if (job.isJobSucceeded(status)) {
      logger.info("Job already completed successfully, skipping resubmission", attributes(raw, status))
      record.write(DurableDecision.ALREADY_SUCCEEDED, raw, RecordStatus.SUCCESS, null)
      return job.getJobResult(stored)
    }
    if (options.resumeOnRetry()) {
      resumeStoredJob(stored, raw, status)?.let { return watch(DurableDecision.RESUMED, it.id, it.json, it.previous) }
    }
    logger.warning("Prior job in terminal state, resubmitting fresh", attributes(raw, status))
    return submit(Previous(raw))
  }

  /** The job that a resume returned for a failed one, and the failed job it replaces unless it kept the ID. */
  private class ResumedJob<I>(
    val id: I,
    val json: Any?,
    val previous: Previous?,
  )

  /**
   * Asks the job to resume the failed job [stored], whose JSON is [raw], and returns the job to wait for, or null to submit
   * a new one. A resume that returned a new ID has the ID stored before it is waited for, so that a retry finds it.
   *
   * A resume that threw may have gone through, so [resumedDespiteError] looks. An interrupt or a cancellation is not such
   * a throw: Python's timeout is not an error that its `_resume_failed_job_safely` catches, so nothing is asked again.
   */
  private fun resumeStoredJob(
    stored: I,
    raw: Any,
    status: String,
  ): ResumedJob<I>? {
    val id: I
    try {
      id = job.resumeFailedJob(stored, status) ?: return null
    } catch (e: InterruptedException) {
      throw e
    } catch (e: CancellationException) {
      throw e
    } catch (e: Exception) {
      logger.warning(
        "Resume of failed job raised, checking whether it started anyway",
        attributes(raw, null) + ("error" to e),
      )
      if (!resumedDespiteError(stored, raw, e)) return null
      record.write(DurableDecision.RESUMED, raw, RecordStatus.RUNNING, null)
      return ResumedJob(stored, raw, null)
    }
    logger.info(
      "Resuming failed job from where it stopped",
      attributes(raw, status) + mapOf("resumed_id" to (describe(id) ?: "null")),
    )
    // The ID that the job returned is the one stored and recorded, whatever the job does to it afterwards.
    val encoded = runCatching { Frame.encodeStateValue(id) }.getOrNull()
    var json = raw
    var previous: Previous? = null
    if (encoded == null || !sameJson(encoded, raw)) {
      json =
        store(
          id,
          "Job resumed under a new ID but it could not be stored; a retry cannot reconnect to it",
          "resumeFailedJob returned a job ID that encodes to null; return null to submit a new job instead",
        )!!
      previous = Previous(raw)
    }
    record.write(DurableDecision.RESUMED, json, RecordStatus.RUNNING, previous)
    return ResumedJob(id, json, previous)
  }

  /**
   * Reads the status of the stored job after its resume threw, and says whether it is active or succeeded: the resume went
   * through, and its reply was lost. It throws [resumeError] when the status cannot be read, because guessing could start a
   * second job.
   */
  private fun resumedDespiteError(
    stored: I,
    raw: Any,
    resumeError: Exception,
  ): Boolean {
    for (check in 0 until options.resumeStatusChecks()) {
      // The engine can take a few seconds to show an accepted resume as active.
      if (check > 0) sleep(options.resumeStatusCheckInterval())
      val status =
        try {
          job.getJobStatus(stored)
        } catch (e: InterruptedException) {
          throw e
        } catch (e: Exception) {
          logger.error(
            "Could not read job status after its resume raised, failing this try",
            attributes(raw, null) + ("error" to e),
          )
          resumeError.addSuppressed(e)
          throw resumeError
        }
      if (job.isJobActive(status) || job.isJobSucceeded(status)) {
        logger.warning(
          "Resume raised but the job resumed anyway, watching it instead of submitting a new one",
          attributes(raw, status),
        )
        return true
      }
    }
    logger.warning("Job still failed after its resume raised, resubmitting fresh", attributes(raw, null))
    return false
  }

  /** Starts a job, stores its ID, records the try and waits for the job. [replaced] is the failed job that it replaces. */
  private fun submit(replaced: Previous? = null): R {
    val id = job.submitJob()
    val encoded =
      store(
        id,
        "Job submitted but its ID could not be stored; a retry cannot reconnect to it",
        "submitJob returned a job ID that is null or encodes to null; return the ID of the job it started",
      )
    record.write(if (replaced == null) DurableDecision.SUBMITTED else DurableDecision.RESUBMITTED, encoded, null, replaced)
    return wait(id)
  }

  /**
   * Stores [id] under the key, with no retention, which is the deployment's default one as in Python, and returns its JSON.
   * The value is encoded once, as it is sent, so the ID is stored and recorded as it was when the job returned it. An ID
   * that is null or encodes to null is the job's mistake: nothing is stored, and the try fails with [nullMessage] after
   * the job started.
   */
  private fun store(
    id: I?,
    failure: String,
    nullMessage: String,
  ): Any? {
    var encoded: Any? = null
    try {
      encoded = Frame.encodeStateValue(id) ?: throw IllegalStateException(nullMessage)
      store.set(key, encoded)
      return encoded
    } catch (e: Exception) {
      logger.error(failure, attributes(encoded ?: describe(id), null) + ("error" to e))
      throw e
    }
  }

  /**
   * Waits for a job that an earlier try submitted, and records how the wait ended. A poll that throws is recorded as
   * failed only when the job is neither active nor succeeded. An interrupt or a cancellation of the poll is rethrown at
   * once, as Python does for its timeout: the job did not fail, and the job's status is not read. Java has no test
   * for a stop that holds for every kind of task, so unlike Go it does not skip the record when the task was told to
   * stop: a stop that ended the job through onKill records failed, which is true.
   */
  private fun watch(
    decision: DurableDecision,
    id: I,
    json: Any?,
    previous: Previous?,
  ): R {
    try {
      job.pollUntilComplete(id)
    } catch (e: InterruptedException) {
      // An interrupt or a cancellation is not a failure of the job, and no author code runs after it.
      throw e
    } catch (e: CancellationException) {
      throw e
    } catch (e: Exception) {
      statusForRecord(id)?.let { status ->
        if (!job.isJobActive(status) && !job.isJobSucceeded(status)) record.write(decision, json, RecordStatus.FAILED, previous)
      }
      throw e
    }
    // The job is no longer active when the poll returned, so the entry that said running says success.
    statusForRecord(id)?.let { status -> if (!job.isJobActive(status)) record.write(decision, json, RecordStatus.SUCCESS, previous) }
    return job.getJobResult(id)
  }

  /** The status of [id] for the record. It only feeds the UI, so a status that cannot be read is logged, and the entry stays. */
  private fun statusForRecord(id: I): String? =
    try {
      job.getJobStatus(id)
    } catch (e: Exception) {
      logger.warning("Could not read job status for durable execution history", attributes(describe(id), null) + ("error" to e))
      null
    }

  private fun wait(id: I): R {
    job.pollUntilComplete(id)
    return job.getJobResult(id)
  }

  /** The attributes of the log line of a decision, for the job whose JSON is [json]. */
  private fun attributes(
    json: Any?,
    status: String?,
  ): Map<String, Any> =
    buildMap {
      put("external_id_key", key)
      json?.let { put("external_id", it) }
      status?.let { put("status", it) }
    }

  /** The JSON form of [id], or its text when it has none, for a log line that must not fail. */
  private fun describe(id: I?): Any? =
    try {
      Frame.encodeStateValue(id)
    } catch (_: Exception) {
      runCatching { id.toString() }.getOrNull()
    }
}
