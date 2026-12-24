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
import org.apache.airflow.sdk.*;
import org.apache.airflow.sdk.internal.OperatorBuilder;
import org.apache.airflow.sdk.internal.PythonParam;

/**
 * Native Java Dags that run the operators of Airflow providers and read a connection with a hook, for a test to
 * compare with what the tasks log and push. {@code java_native_providers_e2e} adds a {@code BashOperator} by its class
 * path and as a binding, taking the result of a Java task, and a Java task that reads the result. {@code
 * java_native_providers_errors_e2e} holds the tasks that fail: an operator that Airflow retries, two that run past an
 * {@code execution_timeout}, three that the Python worker cannot build, and one routed to the Java coordinator by
 * mistake. {@code java_native_hooks_e2e} reads a connection with a {@link Hook}.
 *
 * <p>Each Dag's queue routes to the Java coordinator, so the operators that Python implements keep the queue of their
 * own, and a Python worker runs them.
 */
public class ProviderDags {
  private static final String BASH = "airflow.providers.standard.operators.bash.BashOperator";

  /** Returns the command a Python operator runs. */
  public static class MakeCommand implements Task {
    @Override
    public void execute(Context context, Client client) {
      client.setXCom("echo made-by-java");
    }
  }

  /** Reads what a Python operator pushed. */
  public static class DescribeOutput implements Task {
    @Override
    public void execute(Context context, Client client) {
      client.setXCom("Java read \"" + client.getXCom("shell") + "\"");
    }
  }

  /** The binding of {@code BashOperator} that a generated binding would be. */
  private static OperatorBuilder<Object> bash() {
    return OperatorBuilder.python(
        "airflow.providers.standard.operators.bash",
        "BashOperator",
        "BashOperator",
        List.of(
            new PythonParam("bashCommand", "bash_command", String.class, true, true),
            new PythonParam("env", "env", Map.class, false, true),
            new PythonParam("appendEnv", "append_env", Boolean.class, false, false)));
  }

  static DagDef providersDag() {
    var dag = new DagDef("java_native_providers_e2e").config("queue", QUEUE);
    var command = dag.task("makeCommand", MakeCommand.class);
    var shell =
        dag.task(
            "shell", OperatorTask.useOperator(BASH, Map.of("bash_command", command, "append_env", true)));
    dag.task("describeOutput", DescribeOutput.class).after(shell);
    dag.task(
        "bound",
        bash()
            .literal("bashCommand", "echo \"{{ ds }} $STAGE\"")
            .literal("env", Map.of("STAGE", "prod"))
            .literal("appendEnv", true)
            .build());
    return dag;
  }

  static DagDef errorsDag() {
    var dag = new DagDef("java_native_providers_errors_e2e").config("queue", QUEUE);
    var command = dag.task("makeCommand", MakeCommand.class);
    dag.task("fails", bash().literal("bashCommand", "exit 3").build())
        .config("retries", 1)
        .config("retry_delay", Duration.ofSeconds(1));
    dag.task("times_out", bash().literal("bashCommand", "sleep 60").build())
        .config("execution_timeout", Duration.ofSeconds(3));
    // The timeout is an argument, which a Python worker reads as a timedelta, so it stops the operator.
    dag.task(
            "kwarg_times_out",
            OperatorTask.useOperator(
                BASH, Map.of("bash_command", "sleep 60", "execution_timeout", Duration.ofSeconds(3))));
    dag.task(
            "result_for_a_plain_argument",
            OperatorTask.useOperator(BASH, Map.of("bash_command", "true", "output_encoding", command)))
        .config("retries", 1);
    dag.task("unknown_class", OperatorTask.useOperator("java_native.providers.NoSuchOperator", Map.of()))
        .config("retries", 1);
    dag.task("unknown_argument", OperatorTask.useOperator(BASH, Map.of("no_such_argument", 1)))
        .config("retries", 1);
    // Routed to the Java coordinator on purpose, which has no class for the operator.
    dag.task("misrouted", OperatorTask.useOperator(BASH, Map.of("bash_command", "true")))
        .config("queue", QUEUE)
        .config("retries", 1);
    return dag;
  }

  /** A hook that returns what it read of the connection, without the password. */
  public static class WarehouseHook extends Hook<String> {
    public WarehouseHook(Client client, String connId) {
      super(client, connId, java.util.Set.of("e2e"));
    }

    @Override
    public String getConn() {
      var connection = getConnection();
      return connection.type + "://" + connection.login + "@" + connection.host + ":" + connection.port;
    }

    public Connection read() {
      return getConnection();
    }
  }

  /**
   * Reads the connection through two hooks and says whether they agree. Each call returns a copy, so whether a hook
   * reads once is not visible here; the SDK's unit tests count the reads.
   */
  public static class ReadConnection implements Task {
    @Override
    public void execute(Context context, Client client) throws Exception {
      var hook = new WarehouseHook(client, "java_e2e_warehouse");
      var other = new WarehouseHook(client, "java_e2e_warehouse");
      client.setXCom(
          Map.of(
              "conn", hook.getConn(),
              "types", List.copyOf(hook.getConnTypes()),
              "other_hook_agrees", hook.read().equals(other.read())));
    }
  }

  /** Reads a connection that does not exist, and reports what the client threw. */
  public static class ReadMissingConnection implements Task {
    @Override
    public void execute(Context context, Client client) {
      try {
        new WarehouseHook(client, "java_e2e_missing").getConn();
        client.setXCom("read a connection that does not exist");
      } catch (ApiError e) {
        client.setXCom("ApiError");
      }
    }
  }

  static DagDef hooksDag() {
    var dag = new DagDef("java_native_hooks_e2e").config("queue", QUEUE);
    dag.task("read", ReadConnection.class);
    dag.task("read_missing", ReadMissingConnection.class);
    return dag;
  }

  public static List<DagDef> build() {
    return List.of(providersDag(), errorsDag(), hooksDag());
  }
}
