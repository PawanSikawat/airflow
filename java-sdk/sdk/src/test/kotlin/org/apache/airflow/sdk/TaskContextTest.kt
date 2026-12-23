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

import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.comm.TIRunContext
import org.junit.jupiter.api.Assertions
import org.junit.jupiter.api.Test
import java.net.URI
import java.nio.file.Files
import java.time.OffsetDateTime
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

private fun instant(text: String) = OffsetDateTime.parse(text)

/** A request with every field of the context set, for a test to change one of them. */
private fun request(
  mapIndex: Int? = null,
  tryNumber: Int = 2,
  maxTries: Int? = 3,
  startDate: Any? = instant("2026-12-01T08:00:05Z"),
  tiConf: (org.apache.airflow.sdk.execution.comm.DagRun) -> Unit = {},
): StartupDetails =
  StartupDetails().apply {
    this.startDate = startDate as OffsetDateTime?
    ti =
      org.apache.airflow.sdk.execution.comm.TaskInstance().apply {
        dagId = "d"
        runId = "r"
        taskId = "t"
        this.tryNumber = tryNumber
        this.mapIndex = mapIndex
      }
    tiContext =
      TIRunContext().apply {
        this.maxTries = maxTries
        dagRun =
          org.apache.airflow.sdk.execution.comm
            .DagRun()
            .apply {
              dagId = "d"
              runId = "r"
              runAfter = instant("2026-12-01T08:00:00Z")
              tiConf(this)
            }
      }
  }

private fun contextOf(request: StartupDetails): Context = Context.from(request)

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

  @Test
  fun fromFillsEveryFieldOfTheContext() {
    val context =
      contextOf(
        request(mapIndex = 5) {
          it.logicalDate = "2026-12-01T08:00:00Z"
          it.dataIntervalStart = "2026-11-30T08:00:00Z"
          it.dataIntervalEnd = "2026-12-01T08:00:00Z"
          it.startDate = "2026-12-01T08:00:02Z"
          it.clearNumber = 4
          it.partitionKey = "eu"
          it.partitionDate = "2026-12-01T00:00:00Z"
          it.triggeringUserName = "alice"
          it.note = "first note"
        },
      )

    val ti = context.ti
    val dagRun = context.dagRun
    Assertions.assertEquals(
      listOf("t", 5, 2, 3, instant("2026-12-01T08:00:05Z")),
      listOf(ti.taskId, ti.mapIndex, ti.tryNumber, ti.maxTries, ti.startDate),
    )
    Assertions.assertEquals(
      listOf<Any?>(
        "d",
        "r",
        instant("2026-12-01T08:00:00Z"),
        instant("2026-11-30T08:00:00Z"),
        instant("2026-12-01T08:00:00Z"),
        instant("2026-12-01T08:00:00Z"),
        instant("2026-12-01T08:00:02Z"),
        4,
        "eu",
        instant("2026-12-01T00:00:00Z"),
        "alice",
        "first note",
      ),
      listOf(
        dagRun.dagId,
        dagRun.runId,
        dagRun.logicalDate,
        dagRun.dataIntervalStart,
        dagRun.dataIntervalEnd,
        dagRun.runAfter,
        dagRun.startDate,
        dagRun.clearNumber,
        dagRun.partitionKey,
        dagRun.partitionDate,
        dagRun.triggeringUserName,
        dagRun.note,
      ),
    )
    Assertions.assertSame(dagRun, ti.dagRun)
  }

  @Test
  fun aDagRunWithNoOptionalValueHasNullsAndAZeroClearNumber() {
    val dagRun = contextOf(request()).dagRun

    Assertions.assertNull(dagRun.startDate)
    Assertions.assertNull(dagRun.partitionKey)
    Assertions.assertNull(dagRun.partitionDate)
    Assertions.assertNull(dagRun.triggeringUserName)
    Assertions.assertNull(dagRun.note)
    Assertions.assertEquals(0, dagRun.clearNumber)
  }

  @Test
  fun aClearNumberThatIsAbsentIsZero() {
    Assertions.assertEquals(0, contextOf(request { it.clearNumber = null }).dagRun.clearNumber)
    Assertions.assertEquals(2, contextOf(request { it.clearNumber = 2 }).dagRun.clearNumber)
  }

  @Test
  fun theStringFieldsKeepNullEmptyAndTextAndReadANonStringAsNull() {
    fun read(value: Any?) =
      contextOf(
        request {
          it.partitionKey = value
          it.triggeringUserName = value
          it.note = value
        },
      ).dagRun

    for (value in listOf<Any?>(null, "", "x")) {
      val dagRun = read(value)
      Assertions.assertEquals(listOf(value, value, value), listOf(dagRun.partitionKey, dagRun.triggeringUserName, dagRun.note))
    }
    val bad = read(5)
    Assertions.assertEquals(listOf(null, null, null), listOf(bad.partitionKey, bad.triggeringUserName, bad.note))
  }

  @Test
  fun theNewDatesAreInUtcWhateverZoneTheyArriveIn() {
    val context =
      contextOf(
        request(startDate = instant("2026-12-01T10:00:05+02:00")) {
          it.startDate = "2026-12-01T10:00:02+02:00"
          it.partitionDate = "2026-12-01T03:00:00-05:00"
        },
      )

    Assertions.assertEquals(instant("2026-12-01T08:00:05Z"), context.ti.startDate)
    Assertions.assertEquals(java.time.ZoneOffset.UTC, context.ti.startDate!!.offset)
    Assertions.assertEquals(instant("2026-12-01T08:00:02Z"), context.dagRun.startDate)
    Assertions.assertEquals(java.time.ZoneOffset.UTC, context.dagRun.startDate!!.offset)
    Assertions.assertEquals(instant("2026-12-01T08:00:00Z"), context.dagRun.partitionDate)
    Assertions.assertEquals(java.time.ZoneOffset.UTC, context.dagRun.partitionDate!!.offset)
  }

  @Test
  fun theNoteIsTheNoteAsTheTaskStartedAndAnEmptyNoteStaysEmpty() {
    // Two tries of one run: the context is built from the startup details alone, so a note that try 1 set is what try 2
    // sees only when Airflow sends it, and a read after an update elsewhere shows nothing new.
    val tryTwo = contextOf(request(tryNumber = 2) { it.note = "set by try 1" })

    Assertions.assertEquals("set by try 1", tryTwo.dagRun.note)
    Assertions.assertEquals("", contextOf(request { it.note = "" }).dagRun.note)
    Assertions.assertNull(contextOf(request { it.note = null }).dagRun.note)
  }

  @Test
  fun maxTriesIsPassedThroughWhateverItsValue() {
    for (maxTries in listOf(0, 3, -1)) {
      Assertions.assertEquals(maxTries, contextOf(request(maxTries = maxTries)).ti.maxTries)
    }
    Assertions.assertEquals(0, contextOf(request(maxTries = null)).ti.maxTries)
  }

  @Test
  fun theMapIndexIsPassedAsAirflowSendsIt() {
    Assertions.assertEquals(
      listOf(null, -1, 0, 5),
      listOf(null, -1, 0, 5).map { contextOf(request(mapIndex = it)).ti.mapIndex },
    )
  }

  @Test
  fun aRequestWithoutAStartDateIsRefused() {
    val error = Assertions.assertThrows(IllegalStateException::class.java) { contextOf(request(startDate = null)) }

    Assertions.assertEquals("StartupDetails has no start_date", error.message)
  }

  @Test
  fun aTaskInstanceBuiltByHandHasNoMaxTriesOrStartDate() {
    val ti = TaskInstance("d", "r", "t", null, 1)

    Assertions.assertEquals(0, ti.maxTries)
    Assertions.assertNull(ti.startDate)
    val dagRun = dagRun()
    Assertions.assertEquals(0, dagRun.clearNumber)
    Assertions.assertNull(dagRun.startDate)
    Assertions.assertNull(dagRun.partitionKey)
    Assertions.assertNull(dagRun.partitionDate)
    Assertions.assertNull(dagRun.triggeringUserName)
    Assertions.assertNull(dagRun.note)
  }

  @Test
  fun theNewMembersStayOutOfTheShippedConstructorsCopyAndEquality() {
    val full =
      contextOf(
        request {
          it.clearNumber = 3
          it.partitionKey = "eu"
        },
      )
    val bare = Context(full.dagRun.copy(), TaskInstance("d", "r", "t", null, 2))

    Assertions.assertEquals(full.dagRun, bare.dagRun)
    Assertions.assertEquals(full.dagRun.hashCode(), bare.dagRun.hashCode())
    Assertions.assertEquals(full.dagRun.toString(), bare.dagRun.toString())
    Assertions.assertEquals(0, full.dagRun.copy().clearNumber)
    Assertions.assertNull(full.dagRun.copy().partitionKey)
    Assertions.assertEquals(0, full.ti.copy().maxTries)
    Assertions.assertEquals(
      listOf(
        String::class.java,
        String::class.java,
        java.time.OffsetDateTime::class.java,
        java.time.OffsetDateTime::class.java,
        java.time.OffsetDateTime::class.java,
        java.time.OffsetDateTime::class.java,
        DagRunType::class.java,
        Map::class.java,
      ),
      DagRun::class.java.constructors
        .single()
        .parameterTypes
        .toList(),
    )
  }

  @Test
  fun noPublicSetterLetsATaskChangeTheNewMembers() {
    val setters = (TaskInstance::class.java.methods + DagRun::class.java.methods).map { it.name }
    for (name in listOf("MaxTries", "StartDate", "ClearNumber", "PartitionKey", "PartitionDate", "TriggeringUserName", "Note")) {
      Assertions.assertFalse("set$name" in setters, name)
    }
  }

  @Test
  fun aJavaTaskReadsTheNewMembersThroughGetters() {
    val read =
      TaskContextReader.read(
        contextOf(
          request(mapIndex = 1) {
            it.clearNumber = 2
            it.partitionKey = "eu"
            it.triggeringUserName = "alice"
            it.note = "loaded"
          },
        ),
      )

    Assertions.assertEquals(
      listOf<Any?>("t", 1, 2, 3, instant("2026-12-01T08:00:05Z"), "d", "r", null, 2, "eu", null, "alice", "loaded"),
      read,
    )
  }
}
