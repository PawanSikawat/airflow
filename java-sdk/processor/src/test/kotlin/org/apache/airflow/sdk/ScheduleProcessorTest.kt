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
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

private fun compileDag(
  members: String,
  dagAttributes: String = "",
  extra: String = "",
): Compilation =
  Compiler.javac().withProcessors(AirflowProcessor()).compile(
    JavaFileObjects.forSourceString(
      "org.apache.airflow.example.TestExample",
      """
      package org.apache.airflow.example;

      import java.io.IOException;
      import org.apache.airflow.sdk.*;
      import org.apache.airflow.sdk.schedule.Schedules;

      @Airflow.Dag$dagAttributes
      public class TestExample {
        @Airflow.Task
        public void t1() {}

        $members

        @Airflow.Deps
        static class Wiring implements TestExampleDeps {
          void depends() {
            t1();
          }
        }
      }
      $extra
      """,
    ),
  )

private fun builder(compilation: Compilation): String =
  compilation
    .generatedSourceFile("org.apache.airflow.example.TestExampleBuilder")
    .get()
    .getCharContent(true)
    .toString()

private const val TYPE = "org.apache.airflow.sdk.Timetable"

private fun reported(
  name: String,
  reason: String,
) = "@Airflow.Schedule method '$name' of TestExample must be static, take no arguments and return $TYPE; $reason"

class ScheduleProcessorTest {
  @Test
  @DisplayName("a static method that returns a Timetable becomes the Dag's schedule")
  fun valid() {
    val compilation = compileDag("@Airflow.Schedule static Timetable when() { return Schedules.cron(\"0 3 * * *\", \"UTC\"); }")

    assertThat(compilation).succeeded()
    assertTrue(builder(compilation).contains("dag.schedule(TestExample.when())"), builder(compilation))
  }

  @Test
  @DisplayName("a Dag with no such method writes no schedule call, and keeps the schedule attribute")
  fun none() {
    val plain = builder(compileDag(""))
    val attribute = builder(compileDag("", "(schedule = \"@daily\")"))

    assertTrue(!plain.contains("dag.schedule("), plain)
    assertTrue(attribute.contains("dag.config(\"schedule\", \"@daily\")"), attribute)
  }

  @Test
  @DisplayName("a method that throws an unchecked exception, or a type variable the call infers, is accepted")
  fun uncheckedThrows() {
    assertThat(compileDag("@Airflow.Schedule static Timetable a() throws IllegalStateException { return Schedules.once(); }")).succeeded()
    assertThat(
      compileDag("@Airflow.Schedule static <E extends Exception> Timetable a() throws E { return Schedules.once(); }"),
    ).succeeded()
  }

  @Test
  @DisplayName("a type variable that only throws names is refused when the call infers a checked exception for it")
  fun checkedTypeVariable() {
    // javac infers RuntimeException when it satisfies every bound, and the bound itself otherwise
    val compiles =
      listOf("Exception", "Throwable", "RuntimeException", "IllegalStateException", "Error", "Exception & java.io.Serializable")
    val doesNot =
      listOf(
        "IOException",
        "java.io.IOException & Runnable",
        "Exception & Runnable",
        "InterruptedException",
        "Exception & java.util.concurrent.Callable<String>",
      )
    val method = { bound: String -> "static <E extends $bound> Timetable m() throws E { return Schedules.once(); }" }
    val plain = { bound: String ->
      Compiler.javac().compile(
        JavaFileObjects.forSourceString(
          "org.apache.airflow.example.Plain",
          "package org.apache.airflow.example; import java.io.IOException; import org.apache.airflow.sdk.*; " +
            "import org.apache.airflow.sdk.schedule.Schedules; " +
            "public class Plain { ${method(bound)} static void call() { m(); } }",
        ),
      )
    }

    compiles.forEach { bound ->
      assertThat(plain(bound)).succeeded()
      assertThat(compileDag("@Airflow.Schedule ${method(bound)}")).succeeded()
    }
    doesNot.forEach { bound ->
      assertThat(plain(bound)).failed()
      val compilation = compileDag("@Airflow.Schedule ${method(bound)}")
      assertThat(compilation).failed()
      assertThat(compilation).hadErrorContaining(reported("m", "it declares a checked exception: E is inferred as"))
      assertTrue(compilation.errors().none { it.source?.name?.contains("Builder") == true }, compilation.errors().toString())
    }
  }

  @Test
  @DisplayName(
    "a method that is not static, takes arguments, is private, is generic, throws a checked exception or returns another type is refused on the method",
  )
  fun refused() {
    val cases =
      mapOf(
        "@Airflow.Schedule Timetable m() { return Schedules.once(); }" to reported("m", "it is not static"),
        "@Airflow.Schedule static Timetable m(int x) { return Schedules.once(); }" to reported("m", "it takes arguments"),
        "@Airflow.Schedule private static Timetable m() { return Schedules.once(); }" to reported("m", "it is private"),
        "@Airflow.Schedule static <T> Timetable m() { return Schedules.once(); }" to reported("m", "it is generic"),
        "@Airflow.Schedule static Timetable m() throws IOException { return Schedules.once(); }" to
          reported("m", "it declares a checked exception: java.io.IOException"),
        "@Airflow.Schedule static String m() { return \"@daily\"; }" to reported("m", "it returns java.lang.String"),
        "@Airflow.Schedule Timetable m(int x) { return Schedules.once(); }" to reported("m", "it is not static, it takes arguments"),
      )

    cases.forEach { (member, message) ->
      val compilation = compileDag(member)
      assertThat(compilation).failed()
      assertThat(compilation).hadErrorContaining(message)
    }
  }

  @Test
  @DisplayName("a method that is also a task, whatever the kind, is refused on the method, naming the task annotation")
  fun alsoATask() {
    val rows =
      mapOf(
        "@Airflow.Task" to "@Airflow.Task",
        "@Airflow.Setup" to "@Airflow.Setup",
        "@Airflow.Teardown" to "@Airflow.Teardown",
        "@Airflow.If" to "@Airflow.If",
        "@Airflow.Task.Sensor" to "@Airflow.Task.Sensor",
      )
    for ((annotation, spelling) in rows) {
      val compilation = compileDag("@Airflow.Schedule $annotation static Timetable m() { return Schedules.once(); }")

      assertThat(compilation).failed()
      assertThat(compilation).hadErrorContaining(
        "@Airflow.Schedule method 'm' of TestExample also carries $spelling, which declares a task; " +
          "a schedule method only returns the Dag's timetable, so move the task to another method",
      )
    }
  }

  @Test
  @DisplayName("a Dag class that sets the schedule attribute and has a method is refused")
  fun both() {
    val compilation = compileDag("@Airflow.Schedule static Timetable m() { return Schedules.once(); }", "(schedule = \"@daily\")")

    assertThat(compilation).failed()
    assertThat(compilation).hadErrorContaining("TestExample sets both @Airflow.Dag(schedule) and an @Airflow.Schedule method; set one")
  }

  @Test
  @DisplayName("two methods, and a method outside a Dag class, are refused")
  fun placement() {
    val two =
      compileDag(
        "@Airflow.Schedule static Timetable a() { return Schedules.once(); }\n@Airflow.Schedule static Timetable b() { return Schedules.once(); }",
      )
    val outside =
      Compiler.javac().withProcessors(AirflowProcessor()).compile(
        JavaFileObjects.forSourceString(
          "org.apache.airflow.example.Other",
          """
          package org.apache.airflow.example;
          import org.apache.airflow.sdk.*;
          import org.apache.airflow.sdk.schedule.Schedules;
          public class Other {
            @Airflow.Schedule static Timetable m() { return Schedules.once(); }
          }
          """,
        ),
      )
    val nested = compileDag("", extra = "class Deps2 { @Airflow.Schedule static Timetable m() { return Schedules.once(); } }")

    assertThat(two).hadErrorContaining("TestExample has more than one @Airflow.Schedule method")
    assertThat(outside).hadErrorContaining("@Airflow.Schedule method 'm' must be in an @Airflow.Dag class")
    assertThat(nested).hadErrorContaining("@Airflow.Schedule method 'm' must be in an @Airflow.Dag class")
  }

  @Test
  @DisplayName("a refused method leaves no error in the generated file")
  fun noGeneratedError() {
    val compilation = compileDag("@Airflow.Schedule Timetable m() { return Schedules.once(); }")

    assertTrue(compilation.errors().none { it.source?.name?.contains("Builder") == true }, compilation.errors().toString())
  }
}
