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

import java.time.Duration

/**
 * How [ResumableJobs.execute] runs a job. Build one with [builder]; the defaults are those of Python's
 * `ResumableJobMixin`.
 */
class ResumableOptions private constructor(
  private val key: String,
  private val durable: Boolean,
  private val resumeOnRetry: Boolean,
  private val checks: Int,
  private val interval: Duration,
) {
  /**
   * The task state key that holds the ID of the job. The default is `remote_job_id`. A task that runs
   * [ResumableJobs.execute] for more than one job needs a key for each.
   *
   * The ID is stored without a retention, so it expires as any task state does, after `[state_store]
   * default_retention_days`, 30 by default.
   */
  fun externalIdKey(): String = key

  /**
   * Whether a retry finds the job again. The default is `true`. When it is `false` every try submits a new job, and the
   * helper stores no ID, reads nothing from the task state store and writes no durable execution record.
   */
  fun durable(): Boolean = durable

  /**
   * Whether a retry that finds the stored job failed asks [ResumableJob.resumeFailedJob] to resume it. The default is
   * `true`. When it is `false` the retry submits a new job.
   */
  fun resumeOnRetry(): Boolean = resumeOnRetry

  /**
   * How many times the helper reads the status of a failed job whose [ResumableJob.resumeFailedJob] threw, to see whether
   * the resume went through anyway. The default is 3. With 0 or less it reads none, and a resume that went through is
   * submitted again as a new job.
   */
  fun resumeStatusChecks(): Int = checks

  /**
   * How long the helper waits between the status reads of [resumeStatusChecks]. The default is 10 seconds. The engine of a
   * resume can take a few seconds to show the resumed job as active. The wait does not end when the task is stopped, as
   * Python's does not, so it adds at most one interval per read to the time a stopped task takes to end.
   */
  fun resumeStatusCheckInterval(): Duration = interval

  companion object {
    /** A builder with the defaults. */
    @JvmStatic
    fun builder(): Builder = Builder()
  }

  /** Builds a [ResumableOptions]. Each call to [build] makes a new, independent object. */
  class Builder internal constructor() {
    private var key = DEFAULT_EXTERNAL_ID_KEY
    private var durable = true
    private var resumeOnRetry = true
    private var checks = 3
    private var interval: Duration = Duration.ofSeconds(10)

    /** Sets [ResumableOptions.externalIdKey]. */
    fun externalIdKey(key: String): Builder = apply { this.key = key }

    /** Sets [ResumableOptions.durable]. */
    fun durable(durable: Boolean): Builder = apply { this.durable = durable }

    /** Sets [ResumableOptions.resumeOnRetry]. */
    fun resumeOnRetry(resumeOnRetry: Boolean): Builder = apply { this.resumeOnRetry = resumeOnRetry }

    /** Sets [ResumableOptions.resumeStatusChecks]. */
    fun resumeStatusChecks(checks: Int): Builder = apply { this.checks = checks }

    /** Sets [ResumableOptions.resumeStatusCheckInterval]. */
    fun resumeStatusCheckInterval(interval: Duration): Builder = apply { this.interval = interval }

    /** Builds the options. */
    fun build(): ResumableOptions = ResumableOptions(key, durable, resumeOnRetry, checks, interval)
  }
}

private const val DEFAULT_EXTERNAL_ID_KEY = "remote_job_id"
