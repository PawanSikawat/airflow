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

import org.apache.airflow.sdk.internal.ResumableEngine
import java.util.concurrent.CancellationException

/**
 * Runs a [ResumableJob] so that a retry of the task finds the job again instead of starting a second one, as Python's
 * `ResumableJobMixin.execute_resumable` does.
 */
object ResumableJobs {
  /** [execute] with the default [ResumableOptions]. */
  @JvmStatic
  @Throws(Exception::class)
  fun <I : Any, R> execute(
    context: Context,
    client: Client,
    job: ResumableJob<I, R>,
    idType: Class<I>,
  ): R = execute(context, client, job, idType, ResumableOptions.builder().build())

  /**
   * Runs [job] and returns the result of [ResumableJob.getJobResult].
   *
   * On the first try it submits the job, stores its ID in the task state store under [ResumableOptions.externalIdKey],
   * waits for the job and returns its result. On a retry it reads the stored ID and asks the job for its status:
   *
   * - a job that is active is reconnected to: the helper waits for it;
   * - a job that has succeeded is not waited for: the helper returns its result;
   * - any other status means the job failed: the helper asks [ResumableJob.resumeFailedJob] to resume it, unless
   *   [ResumableOptions.resumeOnRetry] is off, and submits a new job when that returns `null`, as the default does.
   *
   * A worker that dies after the external system accepted the job and before the ID is stored leaves a job that no retry
   * finds, so the retry submits a second one. This is also the case in Python.
   *
   * The stored ID is decoded into [idType], as a task argument is, so a failure to decode it throws what that decode
   * throws, which is an [IllegalArgumentException] of Jackson's. Whatever the job or the task state store throws is
   * thrown as it is.
   *
   * A task that was told to stop before the helper began starts no job: it throws a [CancellationException]. A task that
   * cannot see a stop request, see [Context.isCancelled], is not stopped here.
   *
   * @param context The context of the running task, whose stop requests the helper reads before it starts, and whose
   *   try number the durable execution record uses.
   * @param client The client of the running task, whose task state store holds the ID.
   * @param job The job to run.
   * @param idType The class that the stored ID is decoded into. For an ID of a primitive type pass the box, for example
   *   `Integer.class`.
   * @param options How to run the job.
   * @return What [ResumableJob.getJobResult] returned.
   * @throws CancellationException if Airflow asked the task to stop before the helper began.
   * @throws Exception whatever the job throws, and the errors of the task state store.
   */
  @JvmStatic
  @Throws(Exception::class)
  fun <I : Any, R> execute(
    context: Context,
    client: Client,
    job: ResumableJob<I, R>,
    idType: Class<I>,
    options: ResumableOptions,
  ): R =
    ResumableEngine(
      client = client,
      job = job,
      idType = idType,
      options = options,
      tryNumber = context.ti.tryNumber,
      stopRequested = { context.stopRequested() },
    ).run()
}

/** Whether Airflow asked the task to stop. A task that cannot see a stop request reads as not stopped. */
private fun Context.stopRequested(): Boolean =
  try {
    isCancelled()
  } catch (_: IllegalStateException) {
    false
  }
