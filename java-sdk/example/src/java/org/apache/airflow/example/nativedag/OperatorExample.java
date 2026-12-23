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

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.airflow.sdk.*;
import org.apache.airflow.sdk.provider.Operator;
import org.apache.airflow.sdk.provider.ProviderOperator;

// An operator: a class with the shape of Python's BaseOperator. The processor generates the binding
// RunJobOperator from it, and run_job builds a task from the binding. Airflow renders "jobName" before
// preExecute, so the Jinja in it is already a date when execute reads it.
@Airflow.Dag(
    id = "java_native_operator_example",
    description = "An operator with a templated argument, hooks and onKill",
    queue = "java",
    tags = {"example", "java-sdk"})
public class OperatorExample {
  private static final System.Logger log = System.getLogger(OperatorExample.class.getName());

  @ProviderOperator(
      module = "airflow.providers.example.operators.jobs",
      name = "RunJobOperator",
      description = "Runs a job and waits for it")
  public static class RunJob implements Operator<String> {
    @Airflow.Param(required = true, templated = true)
    public String jobName;

    @Airflow.Param public Duration pollInterval = Duration.ofMillis(200);

    // onKill runs on a thread of its own while execute runs, and can run before execute started
    // anything, so what the two share is an atomic.
    private final AtomicBoolean stopRequested = new AtomicBoolean();

    @Override
    public void preExecute(Context context, Client client) {
      log.log(INFO, "Starting job {0}", jobName);
    }

    @Override
    public String execute(Context context, Client client) throws Exception {
      for (int poll = 0; poll < 3; poll++) {
        if (stopRequested.get()) {
          throw new IllegalStateException("Airflow asked the job to stop");
        }
        Thread.sleep(pollInterval.toMillis());
      }
      return "finished " + jobName;
    }

    @Override
    public void postExecute(Context context, Client client, String result) {
      log.log(INFO, "Job result: {0}", result);
    }

    @Override
    public void onKill(Context context, Client client) {
      stopRequested.set(true);
    }
  }

  // The method runs when the Dag is built, and hands back what to run. Airflow reads the arguments
  // from the Dag, not from this method.
  @Airflow.Task(id = "run_job", retries = 1)
  public OperatorTask<String> runJob() {
    return RunJobOperator.builder().jobName("report for {{ ds }}").build();
  }

  @Airflow.Task(id = "announce")
  public void announce(String result) {
    log.log(INFO, "Announcing: {0}", result);
  }

  @Airflow.Deps
  static class Wiring implements OperatorExampleDeps {
    void depends() {
      announce(runJob());
    }
  }
}
