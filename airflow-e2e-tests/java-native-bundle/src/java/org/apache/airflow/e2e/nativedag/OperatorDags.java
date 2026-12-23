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

import static java.lang.System.Logger.Level.INFO;
import static org.apache.airflow.e2e.NativeBundleBuilder.QUEUE;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import org.apache.airflow.sdk.*;
import org.apache.airflow.sdk.provider.Operator;
import org.apache.airflow.sdk.provider.ProviderOperator;

/**
 * Native Java Dags that run operators, for a test to compare with the steps they log and the results they push:
 * {@code java_native_operators_e2e} (every kind of argument, both hooks, no result, {@code do_xcom_push} false),
 * {@code java_native_operators_errors_e2e} (a template that does not render, a {@code preExecute} that fails once, a
 * {@code postExecute} that fails), {@code java_native_operators_timeout_e2e} (an operator that runs past its
 * {@code execution_timeout}) and {@code java_native_operators_stop_e2e} (an operator whose task instance is marked failed
 * while it runs).
 */
public class OperatorDags {
  private static final System.Logger log = System.getLogger(OperatorDags.class.getName());

  /** Pushes a value that holds a template the operator must not render. */
  public static class ProduceText implements Task {
    @Override
    public void execute(Context context, Client client) {
      client.setXCom("from produce: {{ ds }}");
    }
  }

  /** Reads what the operator pushed. */
  public static class DescribeEcho implements Task {
    @Override
    public void execute(Context context, Client client) {
      var echoed = (java.util.Map<?, ?>) client.getXCom("echo");
      client.setXCom("echoed \"" + echoed.get("message") + "\"");
    }
  }

  /** An operator with an argument of each kind and both hooks. It reports what it saw. */
  @ProviderOperator(module = "ops.echo", name = "EchoOperator")
  public static class Echo implements Operator<java.util.Map<String, Object>> {
    @Airflow.Param(required = true, templated = true)
    public String message;

    @Airflow.Param(templated = true)
    public List<String> items;

    @Airflow.Param(templated = true)
    public int count;

    @Airflow.Param(templated = true)
    public String upstream;

    @Airflow.Param public Duration pause = Duration.ZERO;
    @Airflow.Param public String note = "initial";

    private final List<String> steps = new ArrayList<>();

    @Override
    public void preExecute(Context context, Client client) {
      steps.add("preExecute");
    }

    /** Runs after execute, before the push, and gets the result: the report below is already built by then. */
    @Override
    public void postExecute(Context context, Client client, java.util.Map<String, Object> result) {
      log.log(INFO, "Echo postExecute saw steps={0}", result.get("steps"));
    }

    @Override
    public java.util.Map<String, Object> execute(Context context, Client client) {
      steps.add("execute");
      var report = new LinkedHashMap<String, Object>();
      report.put("message", message);
      report.put("items", items);
      report.put("count", count);
      report.put("upstream", upstream);
      report.put("wait_seconds", pause.toMillis() / 1000.0);
      report.put("note", note);
      report.put("steps", new ArrayList<>(steps));
      return report;
    }
  }

  /** Has no result, so it pushes nothing. */
  @ProviderOperator(module = "ops.silent", name = "SilentOperator")
  public static class Silent implements Operator<Void> {
    @Airflow.Param(templated = true)
    public String message;

    @Override
    public Void execute(Context context, Client client) {
      log.log(INFO, "Silent says {0}", message);
      return null;
    }
  }

  /** Fails the first try in {@code preExecute}, and renders its template again on the second. */
  @ProviderOperator(module = "ops.flaky", name = "FlakyPreOperator")
  public static class FlakyPre implements Operator<java.util.Map<String, Object>> {
    @Airflow.Param(templated = true)
    public String message;

    @Override
    public void preExecute(Context context, Client client) {
      if (context.ti.tryNumber == 1) {
        throw new IllegalStateException("preExecute fails the first try");
      }
    }

    @Override
    public java.util.Map<String, Object> execute(Context context, Client client) {
      var result = new LinkedHashMap<String, Object>();
      result.put("message", message);
      result.put("try_number", context.ti.tryNumber);
      return result;
    }
  }

  /** Fails in {@code postExecute}, so the result it returned is not pushed. */
  @ProviderOperator(module = "ops.badpost", name = "BadPostOperator")
  public static class BadPost implements Operator<String> {
    @Override
    public String execute(Context context, Client client) {
      return "never pushed";
    }

    @Override
    public void postExecute(Context context, Client client, String result) {
      throw new IllegalStateException("postExecute fails");
    }
  }

  /** Runs until it is asked to stop, and logs what {@code onKill} saw. */
  @ProviderOperator(module = "ops.waiter", name = "WaiterOperator")
  public static class Waiter implements Operator<String> {
    @Override
    public String execute(Context context, Client client) throws Exception {
      // isCancelled is safe to read from this thread while onKill runs on another.
      for (int i = 0; i < 3000 && !context.isCancelled(); i++) {
        Thread.sleep(200);
      }
      throw new IllegalStateException("the waiter was asked to stop");
    }

    @Override
    public void onKill(Context context, Client client) {
      log.log(INFO, "OnKill saw isCancelled={0}", context.isCancelled());
    }
  }

  static DagDef echoDag() {
    var dag = new DagDef("java_native_operators_e2e").config("queue", QUEUE);
    TaskRef<String> produce = dag.task("produce", ProduceText.class);
    var echo =
        dag.task(
            "echo",
            EchoOperator.builder()
                .message("run on {{ ds }}")
                .items(List.of("{{ ds }}", "plain"))
                .count(3)
                .upstream(produce)
                .pause(Duration.ofMillis(1500))
                .note("a note")
                .build());
    var describe = dag.task("describeEcho", DescribeEcho.class);
    echo.before(describe);
    dag.task("silent", SilentOperator.builder().message("{{ ds }}").build());
    dag.task("echo_no_push", EchoOperator.builder().message("quiet").build())
        .config("do_xcom_push", false);
    return dag;
  }

  static DagDef errorsDag() {
    var dag = new DagDef("java_native_operators_errors_e2e").config("queue", QUEUE);
    dag.task("bad_template", SilentOperator.builder().message("{{ nope.missing }}").build());
    dag.task("flaky_pre", FlakyPreOperator.builder().message("{{ ds }}").build())
        .config("retries", 1)
        .config("retry_delay", Duration.ofSeconds(1));
    dag.task("bad_post", BadPostOperator.builder().build());
    return dag;
  }

  static DagDef timeoutDag() {
    var dag = new DagDef("java_native_operators_timeout_e2e").config("queue", QUEUE);
    dag.task("waiter", WaiterOperator.builder().build())
        .config("execution_timeout", Duration.ofSeconds(5));
    return dag;
  }

  static DagDef stopDag() {
    var dag = new DagDef("java_native_operators_stop_e2e").config("queue", QUEUE);
    dag.task("waiter", WaiterOperator.builder().build());
    return dag;
  }

  public static List<DagDef> build() {
    return List.of(echoDag(), errorsDag(), timeoutDag(), stopDag());
  }
}
