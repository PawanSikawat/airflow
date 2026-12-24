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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.HashMap;
import java.util.Map;
import org.apache.airflow.sdk.deadline.Deadlines;
import org.apache.airflow.sdk.python.Python;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** The Java spellings of Callback, DeadlineAlert and the Python callback builders, as the ADR's example writes them. */
class CallbackJavaTest {
  private static final String PREFIX = "org.apache.airflow.sdk.CallbackFixtures";

  private static String message(Runnable call) {
    return assertThrows(IllegalArgumentException.class, call::run).getMessage();
  }

  private static String path(Callback callback) {
    return DeadlineAlertKt.sdkFunctionPath(callback, "deadline alert 'sla'");
  }

  private static String refused(Callback callback) {
    return message(() -> path(callback));
  }

  @Test
  @DisplayName("a static method reference is named by its class and method")
  void staticReference() {
    assertEquals(PREFIX + ".escalate", path(CallbackFixtures::escalate));
  }

  @Test
  @DisplayName("a method of a nested class is named by its binary name")
  void nestedClass() {
    assertEquals(PREFIX + "$Alerts.escalate", path(CallbackFixtures.Alerts::escalate));
  }

  @Test
  @DisplayName("an inherited static method is named by the class that declares it")
  void inherited() {
    assertEquals(PREFIX + "$Base.inherited", path(CallbackFixtures.Sub::inherited));
  }

  @Test
  @DisplayName("a lambda, with or without a captured value, is refused with the way out")
  void lambda() {
    String expected =
        "The callback of deadline alert 'sla' is a lambda, so the runtime cannot find it by name. "
            + "Pass a static method reference, such as Reports::escalate";
    assertEquals(expected, refused(CallbackFixtures.lambda()));
    assertEquals(expected, refused(CallbackFixtures.capturingLambda("x")));
  }

  @Test
  @DisplayName("a method reference bound to an object is refused")
  void bound() {
    assertEquals(
        "The callback of deadline alert 'sla' is a method reference bound to an object (obj::escalate). "
            + "Pass a static method reference, such as Reports::escalate",
        refused(CallbackFixtures.bound()));
  }

  @Test
  @DisplayName("a reference to an instance method with no object is refused as not static")
  void unbound() {
    assertEquals(
        "The callback of deadline alert 'sla' is not a static method reference "
            + "(java.lang.Object::equals). Pass a static method reference, such as Reports::escalate",
        refused(CallbackFixtures.unbound()));
  }

  @Test
  @DisplayName("an anonymous class has no method name to read")
  void anonymous() {
    assertEquals(
        "The callback of deadline alert 'sla' is not a lambda or a method reference, so its method name cannot be read "
            + "(an anonymous class, or a Kotlin function reference on a Kotlin interface, has none). "
            + "Pass a static method reference, such as Reports::escalate",
        refused(CallbackFixtures.anonymous()));
  }

  @Test
  @DisplayName("a method with an overload is refused, whichever of the two is named")
  void overloaded() {
    String expected =
        "The callback of deadline alert 'sla' names "
            + PREFIX
            + ".over, which has an overload. "
            + "The runtime finds the function by its name, so give each method its own name";
    assertEquals(expected, refused(CallbackFixtures::over));
  }

  @Test
  @DisplayName(
      "a static method with a dollar sign in its name is refused as the runtime cannot find it")
  void dollarName() {
    assertEquals(
        "The callback of deadline alert 'sla' is the compiler-generated function 'dollar$name', which the runtime "
            + "cannot find by name. Pass a static Java method reference such as Reports::escalate",
        refused(CallbackFixtures::dollar$name));
  }

  @Test
  @DisplayName("the callbacks of the ADR's example are built from Java")
  void adrExample() {
    DeadlineAlert[] alerts = {
      new DeadlineAlert(
          "sla", Deadlines.dagRunQueuedAt(), Duration.ofHours(1), CallbackFixtures::escalate),
      new DeadlineAlert(
          Deadlines.dagRunLogicalDate(),
          Duration.ofHours(2),
          Python.callbackRef("my_plugin.alerts.page", Map.of(), "CeleryExecutor")),
      new DeadlineAlert(
          Deadlines.fixedDatetime(OffsetDateTime.parse("2026-12-31T00:00:00+01:00")),
          Duration.ZERO,
          Python.asyncCallbackRef("my_plugin.alerts.slack", Map.of("channel", "#ops"), "default")),
      new DeadlineAlert(
          "slow",
          Deadlines.averageRuntime(10, 3),
          Duration.ofMinutes(10),
          CallbackFixtures::escalate),
      new DeadlineAlert(
          "batch",
          Python.deadlineReferenceRef(
              "my_plugin.deadlines.UpstreamBatchLanded", Map.of("batch", "eu")),
          Duration.ofMinutes(30),
          CallbackFixtures::escalate),
    };

    assertEquals(5, alerts.length);
  }

  @Test
  @DisplayName("a null argument of an alert is refused with its name")
  void nullArguments() {
    Callback callback = CallbackFixtures::escalate;
    DeadlineReference reference = Deadlines.dagRunQueuedAt();

    assertEquals(
        "DeadlineAlert reference must not be null",
        message(() -> new DeadlineAlert(null, Duration.ZERO, callback)));
    assertEquals(
        "DeadlineAlert interval must not be null",
        message(() -> new DeadlineAlert(reference, null, callback)));
    assertEquals(
        "DeadlineAlert callback must not be null",
        message(() -> new DeadlineAlert(reference, Duration.ZERO, (Callback) null)));
    assertEquals(
        "DeadlineAlert callback must not be null",
        message(() -> new DeadlineAlert(reference, Duration.ZERO, (PythonCallback) null)));
    assertEquals(
        "DeadlineAlert callback must not be null",
        message(() -> new DeadlineAlert(reference, Duration.ZERO, (PythonAsyncCallback) null)));
    assertEquals(
        "DeadlineAlert name must not be null; use the constructor without a name",
        message(() -> new DeadlineAlert((String) null, reference, Duration.ZERO, callback)));
  }

  @Test
  @DisplayName(
      "a null path, arguments, executor or queue of a Python callback is refused with its name")
  void nullPythonArguments() {
    assertEquals(
        "Python.callbackRef: path must not be null",
        message(() -> Python.callbackRef(null, Map.of())));
    assertEquals(
        "Python.callbackRef: kwargs must not be null",
        message(() -> Python.callbackRef("a.b", null)));
    assertEquals(
        "Python.callbackRef: executor must not be null; use callbackRef(path, kwargs) for none",
        message(() -> Python.callbackRef("a.b", Map.of(), null)));
    assertEquals(
        "Python.asyncCallbackRef: queue must not be null; use asyncCallbackRef(path, kwargs) for none",
        message(() -> Python.asyncCallbackRef("a.b", Map.of(), null)));
    assertEquals(
        "Python.deadlineReferenceRef: path must not be null",
        message(() -> Python.deadlineReferenceRef(null, Map.of())));
    assertEquals(
        "Deadlines.fixedDatetime: at must not be null",
        message(() -> Deadlines.fixedDatetime(null)));
  }

  @Test
  @DisplayName("a raw map with a key that is not a String is refused, not stored")
  @SuppressWarnings({"unchecked", "rawtypes"})
  void nonStringKey() {
    Map raw = new HashMap();
    raw.put(1, "x");

    assertEquals(
        "Python.callbackRef: kwargs has a key of type Integer; keys must be Strings",
        message(() -> Python.callbackRef("a.b", raw)));
  }

  public static class Load implements Task {
    @Override
    public void execute(Context context, Client client) {}
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> taskOf(Map<String, Object> dag, String taskId) {
    for (Map<String, Object> task : (java.util.List<Map<String, Object>>) dag.get("tasks")) {
      Map<String, Object> variables = (Map<String, Object>) task.get("__var");
      if (taskId.equals(variables.get("task_id"))) {
        return variables;
      }
    }
    throw new AssertionError("no task " + taskId);
  }

  @Test
  @DisplayName(
      "the ADR's example Dag, with Python callbacks on its alerts, is declared and written from Java")
  void declaredFromJava() {
    DagDef dag =
        new DagDef("daily_report")
            .onSuccessCallback(CallbackFixtures::escalate)
            .onSuccessCallback(
                Python.callbackRef("my_plugin.alerts.notify", Map.of("channel", "#ops")))
            .onFailureCallback(CallbackFixtures::escalate)
            .deadline(
                new DeadlineAlert(
                    "sla",
                    Deadlines.dagRunQueuedAt(),
                    Duration.ofHours(1),
                    Python.callbackRef("my_plugin.alerts.page", Map.of(), "CeleryExecutor")),
                new DeadlineAlert(
                    Deadlines.fixedDatetime(OffsetDateTime.parse("2026-12-31T00:00:00+01:00")),
                    Duration.ZERO,
                    Python.asyncCallbackRef(
                        "my_plugin.alerts.slack", Map.of("channel", "#ops"), "default")));
    dag.task("load", Load.class)
        .onExecuteCallback((context, client) -> System.out.println("starting"))
        .onFailureCallback(CallbackFixtures::escalate)
        .onFailureCallback(
            Python.callbackRef("my_plugin.alerts.mail", Map.of("to", "oncall@example.com")))
        .onRetryCallback(CallbackFixtures::escalate)
        .onSkippedCallback((context, client) -> System.out.println("skipped"));

    Map<String, Object> written =
        org.apache.airflow.sdk.execution.SerdeKt.serializeDag(dag, "", ".");
    Map<String, Object> load = taskOf(written, "load");

    assertEquals(true, written.get("has_on_success_callback"));
    assertEquals(true, written.get("has_on_failure_callback"));
    assertEquals(2, ((java.util.List<?>) written.get("deadline")).size());
    assertEquals(
        Map.of(
            "on_failure_callback",
            java.util.List.of(
                Map.of(
                    "kind",
                    "python_sync",
                    "path",
                    "my_plugin.alerts.mail",
                    "kwargs",
                    Map.of("to", "oncall@example.com")))),
        load.get("callback_defs"));
    assertEquals(true, load.get("has_on_execute_callback"));
    assertEquals(true, load.get("has_on_retry_callback"));
    assertEquals(true, load.get("has_on_skipped_callback"));
  }

  @Test
  @DisplayName(
      "a deadline alert with a static method reference is refused from Java too, with the way out")
  void functionAlertFromJava() {
    DagDef dag = new DagDef("d");
    DeadlineAlert alert =
        new DeadlineAlert(
            "sla", Deadlines.dagRunQueuedAt(), Duration.ofHours(1), CallbackFixtures::escalate);

    assertEquals(
        "The callback of deadline alert 'sla' is a function of this SDK, which a worker runs through a coordinator, and "
            + "that needs a callback queue this SDK does not take. Pass a Python.callbackRef or a Python.asyncCallbackRef",
        message(() -> dag.deadline(alert)));
  }

  @Test
  @DisplayName("a null element of a callback list is refused from Java with its position")
  void nullCallbackFromJava() {
    DagDef dag = new DagDef("d");
    TaskRef<Object> task = dag.task("load", Load.class);

    assertEquals(
        "onFailureCallback of Dag 'd': callbacks[1] is null",
        message(() -> dag.onFailureCallback(CallbackFixtures::escalate, null)));
    assertEquals(
        "onRetryCallback of task 'load': callbacks[0] is null",
        message(() -> task.onRetryCallback((Callback) null)));
    assertEquals(
        "deadline of Dag 'd': alerts[0] is null",
        message(() -> dag.deadline((DeadlineAlert) null)));
  }
}
