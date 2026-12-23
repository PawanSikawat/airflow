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

import org.junit.jupiter.api.Assertions
import org.junit.jupiter.api.Test
import java.net.URI
import java.nio.file.Files
import javax.tools.Diagnostic
import javax.tools.DiagnosticCollector
import javax.tools.JavaFileObject
import javax.tools.SimpleJavaFileObject
import javax.tools.ToolProvider

private fun dagRun(
  dagId: String = "d",
  runId: String = "r",
  conf: Map<String, Any?> = emptyMap(),
) = DagRun(dagId, runId, null, null, null, null, null, conf)

@Suppress("DEPRECATION")
class TaskContextTest {
  @Test
  fun aContextBuiltByHandNestsItsDagRunInTheTaskInstance() {
    val dagRun = dagRun()
    val ti = TaskInstance("d", "r", "t", null, 1)

    val context = Context(dagRun, ti)

    Assertions.assertSame(dagRun, context.dagRun)
    Assertions.assertSame(dagRun, context.ti.dagRun)
    Assertions.assertSame(context.dagRun, context.ti.dagRun)
  }

  @Test
  fun aTaskInstanceThatNoContextHoldsHasNoDagRun() {
    Assertions.assertNull(TaskInstance("d", "r", "t", null, 1).dagRun)
  }

  @Test
  fun aOneDotZeroCallerSeesExactlyWhatItPassed() {
    // Ids that disagree, as a 1.0.0 test may build them, are neither refused nor filled across.
    val dagRun = dagRun(dagId = "b", runId = "y")
    val ti = TaskInstance("a", "x", "t", null, 1)

    val context = Context(dagRun, ti)

    Assertions.assertSame(dagRun, context.dagRun)
    Assertions.assertEquals("a", context.ti.dagId)
    Assertions.assertEquals("x", context.ti.runId)
    Assertions.assertEquals("b", context.dagRun.dagId)
    Assertions.assertEquals(TaskInstance("a", "x", "t", null, 1), context.ti)
  }

  @Test
  fun emptyIdsOnEitherSideStayEmpty() {
    val context = Context(dagRun(dagId = "", runId = ""), TaskInstance("d", "r", "t", null, 1))
    Assertions.assertEquals("", context.dagRun.dagId)
    Assertions.assertEquals("d", context.ti.dagId)

    val other = Context(dagRun(), TaskInstance("", "", "t", null, 1))
    Assertions.assertEquals("", other.ti.dagId)
    Assertions.assertEquals("d", other.dagRun.dagId)
  }

  @Test
  fun aTaskInstanceTwoContextsShareHoldsTheDagRunOfTheLastOne() {
    val ti = TaskInstance("d", "r", "t", null, 1)
    val first = dagRun(conf = mapOf("a" to 1))
    val second = dagRun(conf = mapOf("a" to 2))
    Context(first, ti)

    val context = Context(second, ti)

    Assertions.assertSame(second, context.ti.dagRun)
    Assertions.assertSame(context.dagRun, context.ti.dagRun)
  }

  @Test
  fun copyingAContextNestsTheNewDagRun() {
    val context = Context(dagRun(conf = mapOf("a" to 1)), TaskInstance("d", "r", "t", null, 1))
    val other = dagRun(conf = mapOf("a" to 2))

    val copied = context.copy(dagRun = other)

    Assertions.assertSame(other, copied.ti.dagRun)
    // The two contexts share one task instance, so the old context sees the Dag run of the copy.
    Assertions.assertSame(copied.ti, context.ti)
    Assertions.assertSame(other, context.ti.dagRun)
    Assertions.assertNotSame(context.dagRun, context.ti.dagRun)
  }

  @Test
  fun theDagRunStaysOutOfTheShippedConstructorCopyAndEquality() {
    val nested = TaskInstance("d", "r", "t", null, 1).also { Context(dagRun(), it) }
    val bare = TaskInstance("d", "r", "t", null, 1)

    Assertions.assertEquals(nested, bare)
    Assertions.assertEquals(nested.hashCode(), bare.hashCode())
    Assertions.assertEquals(nested.toString(), bare.toString())
    // copy() builds a task instance from the constructor members, so the copy has no Dag run until a Context holds it.
    Assertions.assertNull(nested.copy().dagRun)
    Assertions.assertEquals(
      listOf(String::class.java, String::class.java, String::class.java, Integer::class.java, Int::class.javaPrimitiveType),
      TaskInstance::class.java.constructors
        .single()
        .parameterTypes
        .toList(),
    )
  }

  @Test
  fun noPublicSetterLetsATaskChangeItsDagRun() {
    Assertions.assertEquals(DagRun::class.java, TaskInstance::class.java.getMethod("getDagRun").returnType)
    Assertions.assertTrue(TaskInstance::class.java.methods.none { it.name == "setDagRun" })
  }

  /** What javac reports, with `-Xlint:deprecation`, for a Java source that reads the given expression. */
  private fun javacWarnings(expression: String): List<String> {
    val source =
      object : SimpleJavaFileObject(URI.create("string:///Probe.java"), JavaFileObject.Kind.SOURCE) {
        override fun getCharContent(ignoreEncodingErrors: Boolean) =
          "class Probe { Object read(org.apache.airflow.sdk.TaskInstance ti) { return $expression; } }"
      }
    val diagnostics = DiagnosticCollector<JavaFileObject>()
    val out = Files.createTempDirectory("probe").toFile()
    try {
      val compiler = ToolProvider.getSystemJavaCompiler()
      val ok =
        compiler
          .getTask(
            null,
            null,
            diagnostics,
            listOf("-Xlint:deprecation", "-d", out.path, "-classpath", System.getProperty("java.class.path")),
            null,
            listOf(source),
          ).call()
      Assertions.assertTrue(ok) { diagnostics.diagnostics.toString() }
      return diagnostics.diagnostics
        .filter { it.kind == Diagnostic.Kind.WARNING || it.kind == Diagnostic.Kind.MANDATORY_WARNING }
        .map { it.getMessage(null) }
    } finally {
      out.deleteRecursively()
    }
  }

  @Test
  fun javacWarnsWhenJavaReadsTheDeprecatedIds() {
    Assertions.assertEquals(1, javacWarnings("ti.dagId").size)
    Assertions.assertEquals(1, javacWarnings("ti.runId").size)
  }

  @Test
  fun javacDoesNotWarnForTheMembersThatStay() {
    Assertions.assertEquals(emptyList<String>(), javacWarnings("ti.taskId"))
    Assertions.assertEquals(emptyList<String>(), javacWarnings("ti.mapIndex"))
    Assertions.assertEquals(emptyList<String>(), javacWarnings("ti.getDagRun()"))
  }
}
