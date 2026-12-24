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
import java.util.List;
import java.util.Map;
import org.apache.airflow.sdk.*;

// A Dag that runs an operator of an Airflow provider on a Python worker. OperatorTask.useOperator names the Python
// class and gives its arguments by their Python names; the worker builds the operator from them, so the provider must
// be installed there. The Dag's queue routes to the Java coordinator, so the operator takes no queue from the Dag: it
// runs on the default queue, or the one set on the task.
public class ProvidersExample {
  private static final System.Logger log = System.getLogger(ProvidersExample.class.getName());
  private static final String BASH = "airflow.providers.standard.operators.bash.BashOperator";

  public static class MakeCommand implements Task {
    @Override
    public void execute(Context context, Client client) {
      client.setXCom("echo made-by-java");
    }
  }

  // A Java task takes the result of the Python operator as it takes the result of any task.
  public static class DescribeOutput implements Task {
    @Override
    public void execute(Context context, Client client) {
      log.log(INFO, "The operator printed {0}", client.getXCom("shell"));
    }
  }

  public static DagDef build() {
    var dag =
        new DagDef("java_native_providers_example")
            .config("description", "An operator of an Airflow provider, run by a Python worker")
            .config("queue", "java")
            .config("tags", List.of("example", "java-sdk"));

    var command = dag.task("make_command", MakeCommand.class);
    // bash_command is a template field of BashOperator, so it takes the result of a task. A Duration argument
    // reaches the operator as a timedelta, and the settings that Airflow reads from the task apply as for any task.
    var shell =
        dag.task(
                "shell",
                OperatorTask.useOperator(
                    BASH,
                    Map.of("bash_command", command, "execution_timeout", Duration.ofMinutes(2))))
            .config("retries", 1);
    dag.task("describe_output", DescribeOutput.class).after(shell);
    return dag;
  }
}
