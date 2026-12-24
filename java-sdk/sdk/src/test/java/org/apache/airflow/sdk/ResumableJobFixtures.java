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

package org.apache.airflow.sdk;

import java.util.ArrayList;
import java.util.List;

/**
 * Resumable jobs written the way a Java author writes them, to show that the signatures of the ADR work from Java: an
 * implementation with six methods, which needs the default {@code resumeFailedJob}, and the two overloads of {@code
 * ResumableJobs.execute}.
 */
public final class ResumableJobFixtures {
  private ResumableJobFixtures() {}

  /** Implements exactly the six abstract methods of the ADR's example, and not {@code resumeFailedJob}. */
  public static class SixMethods implements ResumableJob<String, Void> {
    public final List<String> calls = new ArrayList<>();

    @Override
    public String submitJob() {
      calls.add("submit");
      return "job-1";
    }

    @Override
    public String getJobStatus(String id) {
      calls.add("status " + id);
      return "FAILED";
    }

    @Override
    public boolean isJobActive(String status) {
      return status.equals("RUNNING");
    }

    @Override
    public boolean isJobSucceeded(String status) {
      return status.equals("DONE");
    }

    @Override
    public void pollUntilComplete(String id) {
      calls.add("poll " + id);
    }

    @Override
    public Void getJobResult(String id) {
      calls.add("result " + id);
      return null;
    }
  }

  /** A job that returns no ID, which Java allows although the type says it cannot. */
  public static class NullId implements ResumableJob<String, Void> {
    public final List<String> calls = new ArrayList<>();

    @Override
    public String submitJob() {
      calls.add("submit");
      return null;
    }

    @Override
    public String getJobStatus(String id) {
      return "RUNNING";
    }

    @Override
    public boolean isJobActive(String status) {
      return true;
    }

    @Override
    public boolean isJobSucceeded(String status) {
      return false;
    }

    @Override
    public void pollUntilComplete(String id) {
      calls.add("poll " + id);
    }

    @Override
    public Void getJobResult(String id) {
      calls.add("result " + id);
      return null;
    }
  }

  /** Calls both overloads, as a task method does. */
  public static void runBoth(Context context, Client client, SixMethods job) throws Exception {
    ResumableJobs.execute(context, client, job, String.class);
    ResumableJobs.execute(
        context,
        client,
        job,
        String.class,
        ResumableOptions.builder().externalIdKey("other_key").durable(true).build());
  }
}
