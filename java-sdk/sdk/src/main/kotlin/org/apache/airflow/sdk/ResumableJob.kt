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

/**
 * A job that a task starts in an external system, and that a retry of the task can find again, as Python's
 * `ResumableJobMixin` does. [ResumableJobs.execute] runs it.
 *
 * The ID is any value that encodes to JSON as a task state value does, and not to `null`: a string, a number, a map, a
 * list, or an object that Jackson writes. It is stored as that JSON, and a retry decodes it into the `idType` that
 * [ResumableJobs.execute] is given, so a `String` or a record comes back as the same type. A `Long` is not narrowed to
 * an `Integer` unless `idType` says so.
 *
 * A job is used by one task at a time and need not be safe for concurrent use. It has no context argument, as the ADR
 * decides: a job that needs the [Context] or the [Client] holds the ones it was built with.
 *
 * @param I The type of the job's ID.
 * @param R The type of the job's result.
 */
interface ResumableJob<I : Any, R> {
  /**
   * Starts the job and returns its ID. Return an ID only when the external system has accepted the job.
   *
   * @throws Exception if the job could not be started.
   */
  @Throws(Exception::class)
  fun submitJob(): I

  /**
   * Returns the status that the external system reports for the job [id].
   *
   * @throws Exception if the status could not be read.
   */
  @Throws(Exception::class)
  fun getJobStatus(id: I): String

  /** Whether [status] is one of a job that is still running, which a retry reconnects to. */
  fun isJobActive(status: String): Boolean

  /** Whether [status] is one of a job that has finished successfully, which a retry does not run again. */
  fun isJobSucceeded(status: String): Boolean

  /**
   * Returns when the job [id] succeeds, and throws when it fails.
   *
   * It has no context argument. A task that wants this call to stop waiting when Airflow asks the task to stop reads
   * [Context.isCancelled] or [Context.awaitCancellation] from the context it holds, and only a task that can see a stop
   * request can: see [Context.isCancelled].
   *
   * @throws Exception if the job failed, or the wait could not go on.
   */
  @Throws(Exception::class)
  fun pollUntilComplete(id: I)

  /**
   * Returns the result of the job [id], which has finished. It may be called without a [pollUntilComplete] in the same
   * process: a retry that finds the job already succeeded calls it alone.
   *
   * @throws Exception if the result could not be read.
   */
  @Throws(Exception::class)
  fun getJobResult(id: I): R

  /**
   * Resumes the failed job [id], whose status is [status], and returns the ID to wait for, which is [id] when the engine
   * resumed the job under it. It returns `null` to submit a new job instead, and the default does. A retry calls it when the
   * stored job is neither active nor succeeded, unless [ResumableOptions.resumeOnRetry] is off.
   *
   * An exception means the resume may have gone through. The helper then reads the status of [id] up to
   * [ResumableOptions.resumeStatusChecks] times, [ResumableOptions.resumeStatusCheckInterval] apart: a job that is active
   * or succeeded is waited for, and one that still reads failed is replaced by a new job. When the status cannot be read,
   * the try fails with the exception thrown here, because a guess could start a second job.
   *
   * A job that resumes under a new ID can be started twice: when the worker dies after the engine started the new job
   * and before the helper stored its ID, the retry finds the old failed ID and asks again. An engine that resumes under a
   * new ID must handle a lost reply itself. A resume under the same ID has no such window, so it is the safe form.
   *
   * @throws Exception if the resume failed.
   */
  @Throws(Exception::class)
  fun resumeFailedJob(
    id: I,
    status: String,
  ): I? = null
}
