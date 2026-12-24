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
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.airflow.sdk.execution.SerdeKt;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** The Java spelling of {@code OperatorTask.useOperator}, as the ADR's example writes it. */
class PythonOperatorJavaTest {
  private static final String BASH = "airflow.providers.standard.operators.bash.BashOperator";

  @SuppressWarnings("unchecked")
  private static Map<String, Object> written(DagDef dag, String id) {
    List<Map<String, Object>> tasks =
        (List<Map<String, Object>>) SerdeKt.serializeDag(dag, "", ".").get("tasks");
    return tasks.stream()
        .map(task -> (Map<String, Object>) task.get("__var"))
        .filter(task -> id.equals(task.get("task_id")))
        .findFirst()
        .orElseThrow();
  }

  @Test
  @DisplayName(
      "a Java Dag adds an operator by its class path with Map.of, and the task is written as that operator")
  void useOperatorWithMapOf() {
    DagDef dag = new DagDef("d");
    TaskRef<Object> shell =
        dag.task(
            "shell",
            OperatorTask.useOperator(
                BASH, Map.of("bash_command", "echo {{ ds }}", "append_env", true)));
    shell.config("retries", 2);

    Map<String, Object> task = written(dag, "shell");

    assertEquals("BashOperator", task.get("task_type"));
    assertEquals(2, task.get("retries"));
    assertEquals(
        List.of(
            Map.of("name", "append_env", "kind", "literal", "value", true),
            Map.of("name", "bash_command", "kind", "literal", "value", "echo {{ ds }}")),
        task.get("_operator_kwargs"));
  }

  @Test
  @DisplayName(
      "a HashMap, a boxed Double, a Duration, an Instant and a task result are written as the Dag records them")
  void boxedValues() {
    DagDef dag = new DagDef("d");
    TaskRef<Object> first = dag.task("first", OperatorTask.useOperator(BASH, Map.of()));
    Map<String, Object> kwargs = new HashMap<>();
    kwargs.put("whole", 3.0);
    kwargs.put("span", Duration.ofSeconds(90));
    kwargs.put("at", Instant.parse("2026-12-01T08:00:00Z"));
    kwargs.put("upstream", first);
    kwargs.put("nothing", null);
    dag.task("second", OperatorTask.useOperator(BASH, kwargs));

    Map<String, Object> task = written(dag, "second");

    assertEquals(
        List.of(
            Map.of(
                "name",
                "at",
                "kind",
                "literal",
                "value",
                "2026-12-01T08:00:00Z",
                "value_schema",
                Map.of("type", "string", "format", "date-time")),
            literalNull("nothing"),
            Map.of(
                "name",
                "span",
                "kind",
                "literal",
                "value",
                90.0,
                "value_schema",
                Map.of("type", "number", "format", "duration-seconds")),
            Map.of("name", "upstream", "kind", "xcom", "task_id", "first"),
            Map.of("name", "whole", "kind", "literal", "value", 3.0)),
        task.get("_operator_kwargs"));
    assertEquals(List.of("second"), written(dag, "first").get("downstream_task_ids"));
  }

  private static Map<String, Object> literalNull(String name) {
    Map<String, Object> binding = new java.util.LinkedHashMap<>();
    binding.put("name", name);
    binding.put("kind", "literal");
    binding.put("value", null);
    return binding;
  }

  @Test
  @DisplayName("a null class path or map is refused with the name of the parameter")
  void nullArguments() {
    String path =
        assertThrows(NullPointerException.class, () -> OperatorTask.useOperator(null, Map.of()))
            .getMessage();
    String kwargs =
        assertThrows(NullPointerException.class, () -> OperatorTask.useOperator(BASH, null))
            .getMessage();

    assertEquals(true, path.contains("classpath"), path);
    assertEquals(true, kwargs.contains("kwargs"), kwargs);
  }

  @Test
  @DisplayName("a setting the worker ignores is refused on the handle a Java caller holds")
  void refusedSetting() {
    DagDef dag = new DagDef("d");
    TaskRef<Object> shell = dag.task("shell", OperatorTask.useOperator(BASH, Map.of()));

    String message =
        assertThrows(IllegalArgumentException.class, () -> shell.config("do_xcom_push", false))
            .getMessage();

    assertEquals(
        "Task \"shell\" of Dag \"d\" is an operator that Python implements, which does not apply config(\"do_xcom_push\"): "
            + "the Python worker builds the operator from its arguments and applies no other task setting",
        message);
  }
}
