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

// The task context. "load_since_last_run" reads where it runs from context.ti and context.dagRun,
// loads only what is new since the previous successful run, and leaves a note on the Dag run, which
// shows in the Airflow UI.
@Airflow.Dag(
    id = "java_native_task_context_example",
    description = "The task context, the previous successful Dag run and the Dag run note",
    queue = "java",
    tags = {"example", "java-sdk"})
public class TaskContextExample {
  private static final System.Logger log = System.getLogger(TaskContextExample.class.getName());

  @Airflow.Task(id = "load_since_last_run")
  public void loadSinceLastRun(Context context, Client client) {
    var dagRun = context.dagRun;
    log.log(
        INFO,
        "Try {0} of {1} of {2}, run {3}, started {4}",
        context.ti.tryNumber,
        context.ti.getMaxTries() + 1,
        context.ti.taskId,
        dagRun.runId,
        context.ti.getStartDate());

    // null for a first run, for a run without a logical date, and when no earlier run succeeded.
    var previous = client.getPreviousSuccessfulDagRun();
    if (previous == null || previous.dataIntervalEnd == null) {
      log.log(INFO, "No earlier data interval: loading everything");
      client.updateDagRunNote("loaded everything");
    } else {
      log.log(INFO, "Loading what is new since {0}", previous.dataIntervalEnd);
      client.updateDagRunNote("loaded since " + previous.dataIntervalEnd);
    }
  }

  // One task, so there are no edges to declare, but the task is still called to register it.
  @Airflow.Deps
  static class Wiring implements TaskContextExampleDeps {
    void depends() {
      loadSinceLastRun();
    }
  }
}
