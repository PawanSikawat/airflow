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

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.airflow.sdk.Client;
import org.apache.airflow.sdk.Context;
import org.apache.airflow.sdk.ResumableJob;

/**
 * Jobs of the resumable job e2e tests. They run a background job on the mock job server of the e2e stack, which fails the
 * first job of an input that starts with {@code fail-once} and can resume a job under a new ID, and a task that runs one
 * through {@code ResumableJobs.execute} finds the job again after its process is killed.
 */
public final class MockJobs {
  private MockJobs() {}

  /** The service of the mock job server in the e2e compose stack. */
  static final String DEFAULT_SERVER_URL = "http://mock-job-server:8787";

  /** The environment variable that holds the URL of the mock job server, when it is not the service. */
  static final String SERVER_URL_VARIABLE = "MOCK_JOB_SERVER_URL";

  private static final Duration POLL_INTERVAL = Duration.ofMillis(300);

  /** Where a job kills its own process, on the try it is asked to. */
  public enum KillAt {
    NEVER,
    /** After the server accepted the job, before {@code submitJob} returns its ID. */
    SUBMIT,
    /** At the start of {@code pollUntilComplete}, before the job is read. */
    POLL,
    /** In {@code getJobResult}, after the job completed. */
    RESULT,
    /** After the server accepted the resume, before {@code resumeFailedJob} returns. */
    RESUME
  }

  /** The Variable that a job sets just before it kills its process, so that a test can tell that the kill happened. */
  public static String deathKey(String runId, String taskId) {
    return "java_resumable_death_" + runId + "_" + taskId;
  }

  /**
   * A job on the mock job server. It has no resumer, so a retry that finds the job failed submits a new one. A job holds
   * the context and the client it was built with, because the interface has no argument for them.
   */
  public static class Job implements ResumableJob<String, Map<String, Object>> {
    private static final System.Logger LOG = System.getLogger(Job.class.getName());
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    final Context context;
    final Client client;
    final String input;
    final KillAt killAt;
    final int killTry;

    public Job(Context context, Client client, String prompt, KillAt killAt, int killTry) {
      this.context = context;
      this.client = client;
      // The run's id makes the input unique, so that a test counts the jobs of one run.
      this.input = prompt + " " + context.dagRun.runId;
      this.killAt = killAt;
      this.killTry = killTry;
    }

    public Job(Context context, Client client, String prompt) {
      this(context, client, prompt, KillAt.NEVER, 0);
    }

    private static String baseUrl() {
      String url = System.getenv(SERVER_URL_VARIABLE);
      return url == null || url.isEmpty() ? DEFAULT_SERVER_URL : url;
    }

    /** Sends a request and returns the body of the answer, which is the JSON of a job. */
    String call(String method, String path, String body) throws IOException, InterruptedException {
      HttpRequest.BodyPublisher publisher =
          body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body);
      HttpRequest request =
          HttpRequest.newBuilder(URI.create(baseUrl() + path))
              .timeout(Duration.ofSeconds(30))
              .header("Content-Type", "application/json")
              .method(method, publisher)
              .build();
      HttpResponse<String> response = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
      if (response.statusCode() != 200) {
        throw new IOException(method + " " + path + " answered " + response.statusCode() + ": " + response.body());
      }
      return response.body();
    }

    /** The string value of a key of the flat JSON that the server answers, or null when the key is absent. */
    static String field(String json, String key) {
      Matcher matcher = Pattern.compile("\"" + key + "\":\"((?:[^\"\\\\]|\\\\.)*)\"").matcher(json);
      return matcher.find() ? matcher.group(1) : null;
    }

    /** Kills the process when this is the try and the place the job was told to. Returns when it is not. */
    void dieHere(KillAt where) throws Exception {
      int tryNumber = context.ti.tryNumber;
      if (killAt != where || tryNumber != killTry) {
        return;
      }
      String note = "try " + tryNumber + " killed in " + where.name().toLowerCase();
      LOG.log(System.Logger.Level.WARNING, "Killing this process in " + where.name().toLowerCase());
      // The Variable is a round trip after the log line, which makes it likely, not certain, that the line reached Airflow
      // first. The test asserts the line, so a line that was lost fails it.
      client.setVariable(deathKey(context.dagRun.runId, context.ti.taskId), note, "");
      // destroyForcibly() refuses the current process, so the kill is the shell's. An image without a kill binary ends the
      // JVM with the exit code that SIGKILL gives, without its shutdown hooks.
      try {
        new ProcessBuilder("kill", "-9", String.valueOf(ProcessHandle.current().pid())).start();
      } catch (IOException e) {
        Runtime.getRuntime().halt(137);
      }
      // The signal is asynchronous. Nothing runs past this, except when it did not arrive.
      Thread.sleep(Duration.ofMinutes(1).toMillis());
      throw new IllegalStateException("the process was not killed");
    }

    @Override
    public String submitJob() throws Exception {
      String created = call("POST", "/v1/responses", "{\"input\":\"" + input + "\"}");
      dieHere(KillAt.SUBMIT);
      return field(created, "id");
    }

    @Override
    public String getJobStatus(String id) throws Exception {
      return field(call("GET", "/v1/responses/" + id, null), "status");
    }

    @Override
    public boolean isJobActive(String status) {
      return status.equals("queued") || status.equals("in_progress");
    }

    @Override
    public boolean isJobSucceeded(String status) {
      return status.equals("completed");
    }

    @Override
    public void pollUntilComplete(String id) throws Exception {
      // The server moves a job on with each read and completes it 600 ms after the first, so a job is killed before it is
      // read, or the retry would find it already complete.
      dieHere(KillAt.POLL);
      while (true) {
        String status = getJobStatus(id);
        if (status.equals("completed")) {
          return;
        }
        if (status.equals("failed")) {
          throw new IllegalStateException("LLM job " + id + " failed");
        }
        Thread.sleep(POLL_INTERVAL.toMillis());
      }
    }

    @Override
    public Map<String, Object> getJobResult(String id) throws Exception {
      String job = call("GET", "/v1/responses/" + id, null);
      String status = field(job, "status");
      if (!"completed".equals(status)) {
        throw new IllegalStateException("LLM job " + id + " is " + status + ", not completed");
      }
      dieHere(KillAt.RESULT);
      Map<String, Object> result = new LinkedHashMap<>();
      result.put("id", id);
      result.put("text", field(job, "output_text"));
      return result;
    }
  }

  /**
   * A {@link Job} that also resumes: the server resumes the failed job, which keeps its ID, or takes a new one for an input
   * that contains {@code resume-as-new}.
   */
  public static class ResumingJob extends Job {
    public ResumingJob(Context context, Client client, String prompt, KillAt killAt, int killTry) {
      super(context, client, prompt, killAt, killTry);
    }

    public ResumingJob(Context context, Client client, String prompt) {
      super(context, client, prompt);
    }

    @Override
    public String resumeFailedJob(String id, String status) throws Exception {
      String resumed = call("POST", "/v1/responses/" + id + "/resume", null);
      dieHere(KillAt.RESUME);
      return field(resumed, "id");
    }
  }
}
