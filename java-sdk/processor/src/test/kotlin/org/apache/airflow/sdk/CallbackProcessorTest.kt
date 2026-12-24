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

package org.apache.airflow.sdk

import com.google.testing.compile.Compilation
import com.google.testing.compile.CompilationSubject.assertThat
import com.google.testing.compile.Compiler
import com.google.testing.compile.JavaFileObjects
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import javax.annotation.processing.SupportedAnnotationTypes
import javax.tools.JavaFileObject

private fun compileCallbacks(body: String): Compilation =
  Compiler.javac().withProcessors(AirflowProcessor()).compile(
    JavaFileObjects.forSourceString(
      "org.apache.airflow.example.DailyReport",
      """
      package org.apache.airflow.example;
      import java.time.Duration;
      import org.apache.airflow.sdk.Airflow;
      import org.apache.airflow.sdk.CallbackContext;
      import org.apache.airflow.sdk.Client;
      import org.apache.airflow.sdk.Context;
      import org.apache.airflow.sdk.ConditionTask;
      import org.apache.airflow.sdk.SwitchTask;
      import org.apache.airflow.sdk.Task;
      import org.apache.airflow.sdk.TriggerDagRun;
      $body
      """,
    ),
  )

/** The Dag `build()` returns, serialized as the runtime writes it. */
@Suppress("UNCHECKED_CAST")
private fun serialized(compilation: Compilation): Map<String, Any?> {
  val classes =
    compilation
      .generatedFiles()
      .filter { it.kind == JavaFileObject.Kind.CLASS }
      .associate {
        it.name
          .removePrefix("/CLASS_OUTPUT/")
          .removeSuffix(".class")
          .replace('/', '.') to it.openInputStream().readBytes()
      }
  val loader =
    object : ClassLoader(CallbackProcessorTest::class.java.classLoader) {
      override fun findClass(name: String): Class<*> {
        val bytes = classes[name] ?: throw ClassNotFoundException(name)
        return defineClass(name, bytes, 0, bytes.size)
      }
    }
  val dag = loader.loadClass("org.apache.airflow.example.DailyReportBuilder").getMethod("build").invoke(null)
  return Class
    .forName("org.apache.airflow.sdk.execution.SerdeKt")
    .getMethod("serializeDag", DagDef::class.java, String::class.java, String::class.java)
    .invoke(null, dag, "", ".") as Map<String, Any?>
}

@Suppress("UNCHECKED_CAST")
private fun taskOf(
  dag: Map<String, Any?>,
  id: String,
): Map<String, Any?> = (dag["tasks"] as List<Map<String, Any?>>).map { it["__var"] as Map<String, Any?> }.first { it["task_id"] == id }

private fun flagsOf(written: Map<String, Any?>): Set<String> = written.keys.filter { it.startsWith("has_on_") }.toSet()

private fun errors(compilation: Compilation): List<String> = compilation.errors().map { it.getMessage(null) }

private const val CALLBACK = "(CallbackContext context, Client client)"

class CallbackProcessorTest {
  @Test
  @DisplayName("the container of each repeatable annotation is the nested Container the processor lists beside it")
  fun containerNames() {
    val listed =
      AirflowProcessor::class.java
        .getAnnotation(SupportedAnnotationTypes::class.java)
        .value
        .toSet()

    listOf("OnSuccessCallback", "OnFailureCallback", "OnExecuteCallback", "OnRetryCallback", "OnSkippedCallback").forEach { name ->
      val annotation = Class.forName("org.apache.airflow.sdk.Airflow${'$'}$name")
      val container = Class.forName("org.apache.airflow.sdk.Airflow${'$'}$name${'$'}Container")

      assertEquals("org.apache.airflow.sdk.Airflow.$name.Container", container.canonicalName)
      assertEquals(container, annotation.getAnnotation(java.lang.annotation.Repeatable::class.java).value.java)
      assertTrue("org.apache.airflow.sdk.Airflow.$name" in listed, name)
      assertTrue("org.apache.airflow.sdk.Airflow.$name.Container" in listed, name)
    }
  }

  @Test
  @DisplayName("Dag and task callbacks are handed to the Dag and the task in declaration order, and the Dag serializes their flags")
  fun generatesAndSerializes() {
    val compilation =
      compileCallbacks(
        """
        @Airflow.Dag(id = "daily_report")
        public class DailyReport {
          @Airflow.Task(id = "load")
          public void load(Client client) {}

          @Airflow.OnSuccessCallback
          public void notifyTeam$CALLBACK {}

          @Airflow.OnSuccessCallback
          static void second$CALLBACK {}

          @Airflow.OnFailureCallback
          public String page$CALLBACK throws Exception { return "dropped"; }

          @Airflow.OnFailureCallback(task = "load")
          @Airflow.OnRetryCallback(task = "load")
          public void pageTask$CALLBACK {}

          @Airflow.OnExecuteCallback(task = "load")
          @Airflow.OnSkippedCallback(task = "load")
          protected void trace$CALLBACK {}

          @Airflow.Deps
          static class Wiring implements DailyReportDeps {
            void depends() { load(); }
          }
        }
        """,
      )

    assertThat(compilation).succeeded()
    val builder =
      assertThat(compilation).generatedSourceFile("org.apache.airflow.example.DailyReportBuilder").contentsAsUtf8String()
    builder.contains(
      "dag.onSuccessCallback((airflowContext, airflowClient) -> new DailyReport().notifyTeam(airflowContext, airflowClient))",
    )
    builder.contains("dag.onSuccessCallback((airflowContext, airflowClient) -> DailyReport.second(airflowContext, airflowClient))")
    builder.contains("dag.onFailureCallback((airflowContext, airflowClient) -> new DailyReport().page(airflowContext, airflowClient))")
    val source =
      compilation
        .generatedSourceFiles()
        .first { it.name.endsWith("DailyReportBuilder.java") }
        .getCharContent(true)
        .toString()
    assertTrue(source.indexOf("notifyTeam(") < source.indexOf("second("), "declaration order")
    val dag = serialized(compilation)
    val load = taskOf(dag, "load")

    assertEquals(true, dag["has_on_success_callback"])
    assertEquals(true, dag["has_on_failure_callback"])
    assertEquals(
      setOf("has_on_execute_callback", "has_on_failure_callback", "has_on_retry_callback", "has_on_skipped_callback"),
      flagsOf(load),
    )
    assertFalse(load.containsKey("has_on_success_callback"))
  }

  @Test
  @DisplayName("one repeated annotation serves several tasks, and a method may serve a task and the Dag")
  fun repeated() {
    val compilation =
      compileCallbacks(
        """
        @Airflow.Dag(id = "daily_report")
        public class DailyReport {
          @Airflow.Task(id = "a")
          public void a(Client client) {}

          @Airflow.Task(id = "b")
          public void b(Client client) {}

          @Airflow.Task(id = "c")
          public void c(Client client) {}

          @Airflow.OnFailureCallback(task = "a")
          @Airflow.OnFailureCallback(task = "b")
          @Airflow.OnFailureCallback
          public void page$CALLBACK {}

          @Airflow.Deps
          static class Wiring implements DailyReportDeps {
            void depends() { a(); b(); c(); }
          }
        }
        """,
      )

    assertThat(compilation).succeeded()
    val dag = serialized(compilation)

    assertEquals(true, dag["has_on_failure_callback"])
    assertEquals(setOf("has_on_failure_callback"), flagsOf(taskOf(dag, "a")))
    assertEquals(setOf("has_on_failure_callback"), flagsOf(taskOf(dag, "b")))
    assertEquals(emptySet<String>(), flagsOf(taskOf(dag, "c")))
  }

  @Test
  @DisplayName(
    "every kind of task takes callbacks, a trigger task and a task in a group included, and a mapped task keeps them in its partial arguments",
  )
  fun everyKindOfTask() {
    val compilation =
      compileCallbacks(
        """
        import java.util.List;

        @Airflow.Dag(id = "daily_report")
        public class DailyReport {
          @Airflow.Task(id = "plain")
          public List<String> plain(Client client) { return List.of(); }

          @Airflow.Setup(id = "prepare")
          public void prepare(Client client) {}

          @Airflow.Teardown(id = "cleanup")
          public void cleanup(Client client) {}

          @Airflow.If(id = "check")
          public boolean check(Client client) { return true; }

          @Airflow.Switch(id = "route")
          public Class<? extends Task> route(Client client) { return Plain.class; }

          @Airflow.Task(id = "trigger")
          public TriggerDagRun trigger() { return new TriggerDagRun("other"); }

          @Airflow.Task(id = "files")
          public List<String> files() { return List.of(); }

          @Airflow.Task(id = "each")
          @Airflow.Mapped
          public void each(String item) {}

          @Airflow.TaskGroup(id = "group")
          static class Group {
            @Airflow.Task(id = "inner")
            public void inner(Client client) {}

            @Airflow.OnFailureCallback(task = "inner")
            public void innerPage$CALLBACK {}
          }

          public static class Plain implements Task {
            public void execute(Context context, Client client) {}
          }

          @Airflow.OnRetryCallback(task = "plain")
          @Airflow.OnRetryCallback(task = "prepare")
          @Airflow.OnRetryCallback(task = "cleanup")
          @Airflow.OnRetryCallback(task = "check")
          @Airflow.OnRetryCallback(task = "route")
          @Airflow.OnRetryCallback(task = "trigger")
          @Airflow.OnRetryCallback(task = "each")
          public void retry$CALLBACK {}

          @Airflow.Deps
          static class Wiring implements DailyReportDeps {
            void depends() {
              var plain = plain();
              prepare().before(plain);
              plain.before(cleanup());
              check().Then(trigger());
              route().Case(prepare());
              each(expand(files()));
              group().inner();
            }
          }
        }
        """,
      )

    assertThat(compilation).succeeded()
    val dag = serialized(compilation)

    listOf("plain", "prepare", "cleanup", "check", "route", "trigger").forEach { id ->
      assertEquals(true, taskOf(dag, id)["has_on_retry_callback"], id)
    }
    assertEquals(true, (taskOf(dag, "each")["partial_kwargs"] as Map<*, *>)["has_on_retry_callback"])
    assertEquals(true, taskOf(dag, "group.inner")["has_on_failure_callback"])
  }

  @Test
  @DisplayName("a task data parameter named like a local of the generated lambda still compiles, for every kind of task")
  fun dataParametersNamedLikeTheLambdaLocals() {
    val compilation =
      compileCallbacks(
        """
        import java.util.List;

        @Airflow.Dag(id = "daily_report")
        public class DailyReport {
          @Airflow.Task(id = "plain")
          public void plain(String airflowContext, String airflowContext_, String airflowClient) {}

          @Airflow.Task(id = "each")
          @Airflow.Mapped
          public void each(String airflowContext, String airflowClient) {}

          @Airflow.Task(id = "files")
          public List<String> files() { return List.of(); }

          @Airflow.Task(id = "load")
          public String load() { return "x"; }

          @Airflow.OnFailureCallback(task = "plain")
          @Airflow.OnFailureCallback(task = "each")
          @Airflow.OnFailureCallback
          public void page$CALLBACK {}

          @Airflow.Deps
          static class Wiring implements DailyReportDeps {
            void depends() {
              plain(load(), load(), load());
              each(expand(files()), load());
            }
          }
        }
        """,
      )

    assertThat(compilation).succeeded()
    val dag = serialized(compilation)
    assertEquals(true, taskOf(dag, "plain")["has_on_failure_callback"])
    assertEquals(true, (taskOf(dag, "each")["partial_kwargs"] as Map<*, *>)["has_on_failure_callback"])
    assertEquals(true, dag["has_on_failure_callback"])
  }

  private fun refused(
    body: String,
    expected: String,
  ) {
    val compilation = compileCallbacks(body)
    assertThat(compilation).failed()
    assertTrue(expected in errors(compilation), "${errors(compilation)} lacks $expected")
  }

  private fun dag(members: String) =
    """
    @Airflow.Dag(id = "daily_report")
    public class DailyReport {
      @Airflow.Task(id = "load")
      public void load(Client client) {}

      $members

      @Airflow.Deps
      static class Wiring implements DailyReportDeps {
        void depends() { load(); }
      }
    }
    """

  @Test
  @DisplayName("a private or an abstract callback method is refused on the method")
  fun modifiers() {
    refused(
      dag("@Airflow.OnFailureCallback private void page$CALLBACK {}"),
      "@Airflow.OnFailureCallback method 'page' must not be private or abstract",
    )
    refused(
      """
      @Airflow.Dag(id = "daily_report")
      public abstract class DailyReport {
        @Airflow.OnSuccessCallback
        public abstract void notifyTeam$CALLBACK;
      }
      """,
      "@Airflow.OnSuccessCallback method 'notifyTeam' must not be private or abstract",
    )
  }

  @Test
  @DisplayName("a callback method that does not take a CallbackContext and a Client is refused")
  fun parameters() {
    val expected = "@Airflow.OnFailureCallback method 'page' must take a CallbackContext and a Client, as Callback.call does"
    refused(dag("@Airflow.OnFailureCallback public void page() {}"), expected)
    refused(dag("@Airflow.OnFailureCallback public void page(Client client) {}"), expected)
    refused(dag("@Airflow.OnFailureCallback public void page(Client client, CallbackContext context) {}"), expected)
    refused(dag("@Airflow.OnFailureCallback public void page(CallbackContext context, Client client, String extra) {}"), expected)
    refused(dag("@Airflow.OnFailureCallback public void page(Context context, Client client) {}"), expected)
  }

  @Test
  @DisplayName("a task the class does not declare is refused, with the class and the way out")
  fun unknownTask() {
    refused(
      dag("@Airflow.OnFailureCallback(task = \"missing\") public void page$CALLBACK {}"),
      "@Airflow.OnFailureCallback method 'page' names task 'missing', but class DailyReport declares no such task; the method " +
        "must be in the class that declares the task",
    )
    refused(
      """
      @Airflow.Dag(id = "daily_report")
      public class DailyReport {
        @Airflow.Task(id = "load")
        public void load(Client client) {}

        @Airflow.TaskGroup(id = "group")
        static class Group {
          @Airflow.Task(id = "inner")
          public void inner(Client client) {}
        }

        @Airflow.OnRetryCallback(task = "inner")
        public void retry$CALLBACK {}

        @Airflow.Deps
        static class Wiring implements DailyReportDeps {
          void depends() { load(); group().inner(); }
        }
      }
      """,
      "@Airflow.OnRetryCallback method 'retry' names task 'inner', but class DailyReport declares no such task; the method " +
        "must be in the class that declares the task",
    )
  }

  @Test
  @DisplayName("a method without a task outside the Dag class, or of a kind a Dag has none of, is refused")
  fun dagCallbacks() {
    refused(
      """
      @Airflow.Dag(id = "daily_report")
      public class DailyReport {
        @Airflow.Task(id = "load")
        public void load(Client client) {}

        @Airflow.TaskGroup(id = "group")
        static class Group {
          @Airflow.Task(id = "inner")
          public void inner(Client client) {}

          @Airflow.OnSuccessCallback
          public void notifyTeam$CALLBACK {}
        }

        @Airflow.Deps
        static class Wiring implements DailyReportDeps {
          void depends() { load(); group().inner(); }
        }
      }
      """,
      "@Airflow.OnSuccessCallback method 'notifyTeam' has no task, so it is a Dag callback, and a Dag callback must be in the " +
        "@Airflow.Dag class",
    )
    refused(
      dag("@Airflow.OnExecuteCallback(task = \"\") public void trace$CALLBACK {}"),
      "@Airflow.OnExecuteCallback method 'trace' must name a task, since a Dag has no on_execute_callback",
    )
    refused(
      dag("@Airflow.OnRetryCallback(task = \"\") public void retry$CALLBACK {}"),
      "@Airflow.OnRetryCallback method 'retry' must name a task, since a Dag has no on_retry_callback",
    )
    refused(
      dag("@Airflow.OnSkippedCallback(task = \"\") public void skipped$CALLBACK {}"),
      "@Airflow.OnSkippedCallback method 'skipped' must name a task, since a Dag has no on_skipped_callback",
    )
  }

  @Test
  @DisplayName("a task handler of a Python Dag and a loop gate take no callbacks")
  fun tasksThatTakeNone() {
    refused(
      """
      public class DailyReport {
        @Airflow.TaskHandler(dag = "python_dag", task = "stub")
        public void stub(Client client) {}

        @Airflow.OnFailureCallback(task = "stub")
        public void page$CALLBACK {}
      }
      """,
      "@Airflow.OnFailureCallback method 'page' names task 'stub', which is an @Airflow.TaskHandler; a task of a Python Dag gets no " +
        "task callbacks",
    )
    refused(
      """
      @Airflow.Dag(id = "daily_report")
      public class DailyReport {
        @Airflow.Loop(id = "refine", maxIterations = 3)
        static class Refine {
          @Airflow.Task(id = "improve")
          public double improve(org.apache.airflow.sdk.Loop<Double> loop) { return 1.0; }

          @Airflow.Until(id = "done")
          public boolean done(double result) { return true; }

          @Airflow.OnFailureCallback(task = "done")
          public void page$CALLBACK {}
        }

        @Airflow.Deps
        static class Wiring implements DailyReportDeps {
          void depends() { var improved = refine().improve(); refine().done(improved); }
        }
      }
      """,
      "@Airflow.OnFailureCallback method 'page' names task 'done', which is the gate of an @Airflow.Loop class; a loop gate takes no " +
        "callbacks",
    )
  }

  @Test
  @DisplayName("a Dag callback sits in a class that also holds task handlers, without making a handler a task of the Dag")
  fun dagAndHandlers() {
    val compilation =
      compileCallbacks(
        """
        @Airflow.Dag(id = "daily_report")
        public class DailyReport {
          @Airflow.Task(id = "load")
          public void load(Client client) {}

          @Airflow.TaskHandler(dag = "python_dag", task = "stub")
          public void stub(Client client) {}

          @Airflow.OnFailureCallback
          public void page$CALLBACK {}

          @Airflow.Deps
          static class Wiring implements DailyReportDeps {
            void depends() { load(); }
          }
        }
        """,
      )

    assertThat(compilation).succeeded()
    assertEquals(true, serialized(compilation)["has_on_failure_callback"])
  }
}
