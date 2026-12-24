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

package org.apache.airflow.e2e.nativedag;

import static org.apache.airflow.e2e.NativeBundleBuilder.QUEUE;

import java.util.Map;
import org.apache.airflow.e2e.nativedag.MockJobs.KillAt;
import org.apache.airflow.sdk.*;

/**
 * Resumable jobs, declared with annotations. Each task runs a job on the mock job server through {@code
 * ResumableJobs.execute}, and the first try of most kills its own process with SIGKILL, so the retry has to find, resume or
 * replace the job that the first try started. The input of each job carries the Dag run's id, so a test counts the jobs of
 * one run.
 */
@Airflow.Dag(
    id = "java_native_resumable_e2e",
    catchup = false,
    queue = QUEUE,
    tags = {"java-sdk", "native", "e2e", "resumable"})
public class ResumableDag {
  private static final String KEY = "job_id";

  private static ResumableOptions keyed() {
    return ResumableOptions.builder().externalIdKey(KEY).build();
  }

  private static Map<String, Object> run(
      Context context, Client client, ResumableJob<String, Map<String, Object>> job, ResumableOptions options)
      throws Exception {
    return ResumableJobs.execute(context, client, job, String.class, options);
  }

  /** The job is killed in its poll, so the retry finds it active. */
  @Airflow.Task(id = "job_reconnect", retries = 1, retryDelay = "PT1S")
  public Map<String, Object> jobReconnect(Context context, Client client) throws Exception {
    return run(context, client, new MockJobs.Job(context, client, "reconnect", KillAt.POLL, 1), keyed());
  }

  /** The job is polled to the end and the process is killed reading its result, so the retry finds it succeeded. */
  @Airflow.Task(id = "job_already_succeeded", retries = 1, retryDelay = "PT1S")
  public Map<String, Object> jobAlreadySucceeded(Context context, Client client) throws Exception {
    return run(
        context, client, new MockJobs.Job(context, client, "already-succeeded", KillAt.RESULT, 1), keyed());
  }

  /** The server fails the job once. The first try fails, and the retry resumes the job. */
  @Airflow.Task(id = "job_resume", retries = 1, retryDelay = "PT1S")
  public Map<String, Object> jobResume(Context context, Client client) throws Exception {
    return run(context, client, new MockJobs.ResumingJob(context, client, "fail-once resume"), keyed());
  }

  /** The same, with no resumer: the retry replaces the job. */
  @Airflow.Task(id = "job_resubmit", retries = 1, retryDelay = "PT1S")
  public Map<String, Object> jobResubmit(Context context, Client client) throws Exception {
    return run(context, client, new MockJobs.Job(context, client, "fail-once resubmit"), keyed());
  }

  /** Not durable: nothing is stored, and nothing is recorded. */
  @Airflow.Task(id = "job_not_durable", retries = 1, retryDelay = "PT1S")
  public Map<String, Object> jobNotDurable(Context context, Client client) throws Exception {
    return run(
        context,
        client,
        new MockJobs.Job(context, client, "not-durable"),
        ResumableOptions.builder().durable(false).build());
  }

  /**
   * The process is killed after the server accepted the job and before the ID is stored: the retry cannot find the job, and
   * submits another. The gap of the helper, pinned.
   */
  @Airflow.Task(id = "job_lost_id", retries = 1, retryDelay = "PT1S")
  public Map<String, Object> jobLostId(Context context, Client client) throws Exception {
    return run(context, client, new MockJobs.Job(context, client, "lost-id", KillAt.SUBMIT, 1), keyed());
  }

  /**
   * The job is resumed under a new ID, and the process is killed after the server accepted the resume and before the ID is
   * stored: the retry resumes it again. The second gap, pinned.
   */
  @Airflow.Task(id = "job_resume_lost_id", retries = 2, retryDelay = "PT1S")
  public Map<String, Object> jobResumeLostId(Context context, Client client) throws Exception {
    return run(
        context,
        client,
        new MockJobs.ResumingJob(context, client, "fail-once resume-as-new", KillAt.RESUME, 2),
        keyed());
  }

  /** The tasks do not depend on each other: each is a scenario of its own. */
  @Airflow.Deps
  static class Wiring implements ResumableDagDeps {
    void depends() {
      jobReconnect();
      jobAlreadySucceeded();
      jobResume();
      jobResubmit();
      jobNotDurable();
      jobLostId();
      jobResumeLostId();
    }
  }
}
