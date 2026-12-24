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

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.airflow.e2e.nativedag.MockJobs.KillAt;
import org.apache.airflow.sdk.*;

/**
 * The tasks of {@link ResumableDag}, written as classes that implement {@code Task} and declared on a {@code DagDef}, to run
 * the helper from the interface style too. Each pushes the job's result as its return value.
 */
public class ResumableInterfaceDag {
  public static final String DAG_ID = "java_native_resumable_interface_e2e";

  /** A task that runs one job. */
  abstract static class JobTask implements Task {
    abstract ResumableJob<String, Map<String, Object>> job(Context context, Client client);

    ResumableOptions options() {
      return ResumableOptions.builder().externalIdKey("job_id").build();
    }

    @Override
    public void execute(Context context, Client client) throws Exception {
      Map<String, Object> result =
          ResumableJobs.execute(context, client, job(context, client), String.class, options());
      client.setXCom(result);
    }
  }

  public static class JobReconnect extends JobTask {
    ResumableJob<String, Map<String, Object>> job(Context context, Client client) {
      return new MockJobs.Job(context, client, "reconnect", KillAt.POLL, 1);
    }
  }

  public static class JobAlreadySucceeded extends JobTask {
    ResumableJob<String, Map<String, Object>> job(Context context, Client client) {
      return new MockJobs.Job(context, client, "already-succeeded", KillAt.RESULT, 1);
    }
  }

  public static class JobResume extends JobTask {
    ResumableJob<String, Map<String, Object>> job(Context context, Client client) {
      return new MockJobs.ResumingJob(context, client, "fail-once resume");
    }
  }

  public static class JobResubmit extends JobTask {
    ResumableJob<String, Map<String, Object>> job(Context context, Client client) {
      return new MockJobs.Job(context, client, "fail-once resubmit");
    }
  }

  public static class JobNotDurable extends JobTask {
    ResumableJob<String, Map<String, Object>> job(Context context, Client client) {
      return new MockJobs.Job(context, client, "not-durable");
    }

    @Override
    ResumableOptions options() {
      return ResumableOptions.builder().durable(false).build();
    }
  }

  public static class JobLostId extends JobTask {
    ResumableJob<String, Map<String, Object>> job(Context context, Client client) {
      return new MockJobs.Job(context, client, "lost-id", KillAt.SUBMIT, 1);
    }
  }

  public static class JobResumeLostId extends JobTask {
    ResumableJob<String, Map<String, Object>> job(Context context, Client client) {
      return new MockJobs.ResumingJob(context, client, "fail-once resume-as-new", KillAt.RESUME, 2);
    }
  }

  public static DagDef build() {
    var dag =
        new DagDef(DAG_ID)
            .config("description", "Resumable jobs of the Airflow E2E tests, declared as Task classes")
            .config("catchup", false)
            .config("tags", List.of("java-sdk", "native", "e2e", "resumable"))
            .config("queue", QUEUE);
    var delay = Duration.ofSeconds(1);
    dag.<Void>task("job_reconnect", JobReconnect.class).config("retries", 1).config("retry_delay", delay);
    dag.<Void>task("job_already_succeeded", JobAlreadySucceeded.class)
        .config("retries", 1)
        .config("retry_delay", delay);
    dag.<Void>task("job_resume", JobResume.class).config("retries", 1).config("retry_delay", delay);
    dag.<Void>task("job_resubmit", JobResubmit.class).config("retries", 1).config("retry_delay", delay);
    dag.<Void>task("job_not_durable", JobNotDurable.class).config("retries", 1).config("retry_delay", delay);
    dag.<Void>task("job_lost_id", JobLostId.class).config("retries", 1).config("retry_delay", delay);
    dag.<Void>task("job_resume_lost_id", JobResumeLostId.class)
        .config("retries", 2)
        .config("retry_delay", delay);
    return dag;
  }
}
