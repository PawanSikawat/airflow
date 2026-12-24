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
    return retry(ArgValues.decode(raw, idType) as I)
  }

  /** Decides what to do with the job of an earlier try. Active comes before succeeded, as in Python. */
  private fun retry(stored: I): R {
    val status = job.getJobStatus(stored)
    if (job.isJobActive(status)) {
      logger.info("Reconnecting to existing job", attributes(stored, status))
      return wait(stored)
    }
    if (job.isJobSucceeded(status)) {
      logger.info("Job already completed successfully, skipping resubmission", attributes(stored, status))
      return job.getJobResult(stored)
    }
    logger.warning("Prior job in terminal state, resubmitting fresh", attributes(stored, status))
    return submit()
  }

  /** Starts a job, stores its ID and waits for the job. */
  private fun submit(): R {
    val id = job.submitJob()
    store(
      id,
      "Job submitted but its ID could not be stored; a retry cannot reconnect to it",
      "submitJob returned a job ID that is null or encodes to null; return the ID of the job it started",
    )
    return wait(id)
  }

  /**
   * Stores [id] under the key, with no retention, which is the deployment's default one as in Python. An ID that is null or
   * encodes to null is the job's mistake: nothing is stored, and the try fails with [nullMessage] after the job started.
   */
  private fun store(
    id: I?,
    failure: String,
    nullMessage: String,
  ) {
    try {
      // The value is encoded as it is sent, so the ID is stored as it was when the job returned it.
      store.set(key, Frame.encodeStateValue(id) ?: throw IllegalStateException(nullMessage))
    } catch (e: Exception) {
      logger.error(failure, attributes(id, null) + ("error" to e))
      throw e
    }
  }

  private fun wait(id: I): R {
    job.pollUntilComplete(id)
    return job.getJobResult(id)
  }

  /** The attributes of the log line of a decision. */
  private fun attributes(
    id: I?,
    status: String?,
  ): Map<String, Any> =
    buildMap {
      put("external_id_key", key)
      describe(id)?.let { put("external_id", it) }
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
