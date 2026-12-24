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

package org.apache.airflow.example.nativedag;

import static java.lang.System.Logger.Level.INFO;

import org.apache.airflow.sdk.*;

// Callbacks on a Dag and on a task. "load" fails on its first try, so it retries and then
// succeeds, and each callback logs what it was called for. The callbacks of the task run in the
// task's own JVM and log into the task's log: "starting" before the task's code, "retrying" with
// the error of the failed try, and "loaded" after the state is sent. The callbacks of the Dag run
// in the Dag processor when the Dag run ends, so they log there: "notifyTeam" runs for a run that
// succeeds and "page" for one that fails. A callback that throws is logged and never changes how
// the task or the Dag run ended.
@Airflow.Dag(
    id = "java_native_callbacks_example",
    description = "Callbacks on a Dag and on a task, with the error of a retry",
    queue = "java",
    tags = {"example", "java-sdk"})
public class CallbacksExample {
  private static final System.Logger log = System.getLogger(CallbacksExample.class.getName());

  @Airflow.Task(id = "load", retries = 1, retryDelay = "PT2S")
  public void load(Context context, Client client) {
    if (context.ti.tryNumber == 1) {
      throw new IllegalStateException("the first try fails");
    }
  }

  // A callback takes a CallbackContext and a Client. A callback of the task's own run gets the
  // task's own Client; the Client of a callback of the Dag run reads Variables, Connections and
  // XComs only.
  @Airflow.OnExecuteCallback(task = "load")
  public void starting(CallbackContext context, Client client) {
    log.log(INFO, "try {0} of {1} is starting", context.ti.tryNumber, context.ti.taskId);
  }

  @Airflow.OnRetryCallback(task = "load")
  public void retrying(CallbackContext context, Client client) {
    log.log(INFO, "{0} will retry after: {1}", context.ti.taskId, context.error);
  }

  @Airflow.OnSuccessCallback(task = "load")
  public void loaded(CallbackContext context, Client client) {
    log.log(INFO, "{0} succeeded on try {1}", context.ti.taskId, context.ti.tryNumber);
  }

  // No task: a callback of the Dag run, which has to be in the class that declares the Dag.
  @Airflow.OnSuccessCallback
  public void notifyTeam(CallbackContext context, Client client) {
    log.log(INFO, "run {0} succeeded", context.dagRun.runId);
  }

  @Airflow.OnFailureCallback
  public void page(CallbackContext context, Client client) {
    log.log(INFO, "run {0} failed: {1}", context.dagRun.runId, context.reason);
  }

  // One task, so there are no edges to declare, but the task is still called to register it.
  @Airflow.Deps
  static class Wiring implements CallbacksExampleDeps {
    void depends() {
      load();
    }
  }
}
