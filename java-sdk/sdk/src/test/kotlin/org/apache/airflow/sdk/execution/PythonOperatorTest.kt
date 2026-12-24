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

package org.apache.airflow.sdk.execution

import org.apache.airflow.sdk.Callback
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.OperatorFixtures
import org.apache.airflow.sdk.OperatorTask
import org.apache.airflow.sdk.TaskDef
import org.apache.airflow.sdk.TaskRef
import org.apache.airflow.sdk.execution.comm.TaskState
import org.apache.airflow.sdk.internal.OperatorBuilder
import org.apache.airflow.sdk.internal.PythonOperatorSettings
import org.apache.airflow.sdk.internal.PythonParam
import org.apache.airflow.sdk.internal.Refs
import org.apache.airflow.sdk.internal.SchemaFields
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.Instant
import java.time.LocalDate
import java.time.OffsetDateTime
import java.util.TreeMap

private const val BASH = "airflow.providers.standard.operators.bash.BashOperator"
private const val FILE_SENSOR = "airflow.providers.standard.sensors.filesystem.FileSensor"

/** A binding of a Python operator, with an argument of each kind: template field, number, time, map and list. */
private fun put(build: OperatorBuilder<Any?>.() -> Unit = { literal("bucket", "reports").literal("key", "k") }): OperatorTask<Any?> =
  OperatorBuilder
    .python<Any?>(
      "example.provider.operators",
      "PutObject",
      "PutObject",
      listOf(
        PythonParam("bucket", "bucket", String::class.java, true, false),
        PythonParam("key", "key", String::class.java, true, true),
        PythonParam("body", "body", Any::class.java, false, true),
        PythonParam("size", "size", java.lang.Long::class.java, false, false),
        PythonParam("ratio", "ratio", java.lang.Double::class.java, false, false),
        PythonParam("replace", "replace", java.lang.Boolean::class.java, false, false),
        PythonParam("timeout", "timeout", Duration::class.java, false, false),
        PythonParam("since", "since", Instant::class.java, false, false),
        PythonParam("tags", "tags", Map::class.java, false, false),
        PythonParam("parts", "parts", List::class.java, false, false),
      ),
    ).also(build)
    .build()

/** An operator that this SDK implements, for the cases that must stay as they were. */
private fun implemented(): OperatorTask<String> =
  OperatorBuilder.of<String>(OperatorFixtures.MinimalOperator::class.java, "MinimalOperator").build()

@Suppress("UNCHECKED_CAST")
private fun written(
  dag: DagDef,
  id: String,
): Map<String, Any?> {
  val tasks = serializeDag(dag, "", ".")["tasks"] as List<Map<String, Any?>>
  return tasks.map { it["__var"] as Map<String, Any?> }.first { it["task_id"] == id }
}

private fun message(call: () -> Unit): String = assertThrows(IllegalArgumentException::class.java) { call() }.message!!

private fun literal(
  name: String,
  value: Any?,
  schema: Map<String, String>? = null,
): Map<String, Any?> =
  linkedMapOf<String, Any?>("name" to name, "kind" to "literal", "value" to value).also { if (schema != null) it["value_schema"] = schema }

private val DURATION = mapOf("type" to "number", "format" to "duration-seconds")
private val DATE_TIME = mapOf("type" to "string", "format" to "date-time")

internal class PythonOperatorTest {
  // ---- useOperator: what it writes ----

  @Test
  @DisplayName("Should write a useOperator task with the class of the path, no template fields, and no Dag queue or marker")
  fun shouldWriteUseOperator() {
    val dag = DagDef("d").config("queue", "java")
    dag.task("shell", OperatorTask.useOperator(BASH, mapOf("bash_command" to "echo {{ ds }}")))

    val task = written(dag, "shell")

    assertEquals("BashOperator", task["task_type"])
    assertEquals("airflow.providers.standard.operators.bash", task["_task_module"])
    assertEquals("java", task["language"])
    assertEquals(emptyList<Any?>(), task["template_fields"])
    assertEquals(true, task["is_stub"])
    assertEquals(false, task["_needs_expansion"])
    assertEquals(listOf(literal("bash_command", "echo {{ ds }}")), task["_operator_kwargs"])
    assertFalse("_arg_bindings" in task)
    assertFalse("provider_operator" in task)
    assertFalse("queue" in task)
  }

  @Test
  @DisplayName("Should write _is_sensor for a Python sensor, from useOperator and from a binding, and no other sensor key")
  fun shouldWriteIsSensorForAPythonSensor() {
    val dag = DagDef("d")
    dag.task("file", OperatorTask.useSensor(FILE_SENSOR, mapOf("filepath" to "/x", "mode" to "reschedule")))
    dag.task("bound", OperatorBuilder.python<Any?>("a.b", "S", "S", emptyList(), true).build())
    dag.task("plain", OperatorTask.useOperator(BASH, mapOf("bash_command" to "true")))
    dag.task("bound_plain", OperatorBuilder.python<Any?>("a.b", "S", "S", emptyList()).build())

    for (id in listOf("file", "bound")) {
      val task = written(dag, id)
      assertEquals(true, task["_is_sensor"], id)
      assertFalse("reschedule" in task || "ui_color" in task || "mode" in task || "poke_interval" in task, id)
    }
    assertEquals(
      listOf(literal("filepath", "/x"), literal("mode", "reschedule")),
      written(dag, "file")["_operator_kwargs"],
    )
    for (id in listOf(
      "plain",
      "bound_plain",
    )) {
      assertFalse("_is_sensor" in written(dag, id), "$id is no sensor, and Python never writes false")
    }
  }

  @Test
  @DisplayName("Should write the arguments in the order of their names whatever the map's order, and the same Dag twice")
  fun shouldSortUseOperatorArguments() {
    val hashed = HashMap<String, Any?>().also { map -> listOf("zeta", "alpha", "mid", "Beta", "_x", "a10", "a9").forEach { map[it] = 1L } }
    val sorted = listOf("Beta", "_x", "a10", "a9", "alpha", "mid", "zeta")
    for (kwargs in listOf(hashed, LinkedHashMap(hashed), TreeMap<String, Any?>(Comparator.reverseOrder()).also { it.putAll(hashed) })) {
      val dag = DagDef("d")
      dag.task("t", OperatorTask.useOperator("a.B", kwargs))

      val first = written(dag, "t")["_operator_kwargs"] as List<*>
      val second = written(dag, "t")["_operator_kwargs"]

      assertEquals(sorted, first.map { (it as Map<*, *>)["name"] })
      assertEquals(first, second)
    }
  }

  @Test
  @DisplayName("Should order names by code point, as UTF-8 does, and not by UTF-16 unit")
  fun shouldOrderNamesByCodePoint() {
    // U+FF5E is one UTF-16 unit above the surrogates of U+1F600, which is the smaller code point's opposite.
    val dag = DagDef("d")
    dag.task("t", OperatorTask.useOperator("a.B", mapOf("～" to 1L, "😀" to 2L)))

    val names = (written(dag, "t")["_operator_kwargs"] as List<*>).map { (it as Map<*, *>)["name"] }

    assertEquals(listOf("～", "😀"), names)
  }

  @Test
  @DisplayName("Should write each kind of value as JSON, with the schema of a time or a duration, and leave a copy of the map")
  fun shouldWriteEachKindOfValue() {
    val nested = linkedMapOf<String, Any?>("b" to 1L, "a" to listOf(true, null, 2.5))
    val kwargs = linkedMapOf<String, Any?>()
    kwargs["text"] = "x{{ ds }}"
    kwargs["big"] = Long.MAX_VALUE - 1
    kwargs["half"] = 0.5
    kwargs["whole"] = 1.0
    kwargs["negzero"] = -0.0
    kwargs["flag"] = false
    kwargs["none"] = null
    kwargs["empty_list"] = emptyList<Any?>()
    kwargs["empty_map"] = emptyMap<String, Any?>()
    kwargs["nested"] = nested
    kwargs["span"] = Duration.ofMillis(1500)
    kwargs["zero_span"] = Duration.ZERO
    kwargs["back"] = Duration.ofSeconds(-30)
    kwargs["at"] = Instant.parse("2026-12-01T08:00:00.123456789Z")
    kwargs["offset"] = OffsetDateTime.parse("2026-12-01T10:00:00+02:00")
    kwargs["set"] = linkedSetOf("b", "a")
    val task = OperatorTask.useOperator("a.B", kwargs)
    nested["c"] = "changed after the call"
    kwargs.clear()
    val dag = DagDef("d")
    dag.task("t", task)

    val bindings = (written(dag, "t")["_operator_kwargs"] as List<Map<String, Any?>>).associateBy { it["name"] }

    val expected =
      mapOf(
        "text" to literal("text", "x{{ ds }}"),
        "big" to literal("big", Long.MAX_VALUE - 1),
        "half" to literal("half", 0.5),
        "whole" to literal("whole", 1.0),
        "negzero" to literal("negzero", -0.0),
        "flag" to literal("flag", false),
        "none" to literal("none", null),
        "empty_list" to literal("empty_list", emptyList<Any?>()),
        "empty_map" to literal("empty_map", emptyMap<String, Any?>()),
        "nested" to literal("nested", mapOf("a" to listOf(true, null, 2.5), "b" to 1L)),
        "span" to literal("span", 1.5, DURATION),
        "zero_span" to literal("zero_span", 0.0, DURATION),
        "back" to literal("back", -30.0, DURATION),
        "at" to literal("at", "2026-12-01T08:00:00.123456789Z", DATE_TIME),
        "offset" to literal("offset", "2026-12-01T08:00:00Z", DATE_TIME),
        "set" to literal("set", listOf("a", "b")),
      )
    assertEquals(expected, bindings)
    assertTrue(bindings.getValue("whole")["value"] is Double)
    assertTrue(bindings.getValue("zero_span")["value"] is Double)
  }

  @Test
  @DisplayName("Should write a whole-number double as a float after MessagePack, which Python reads as 1.0 and not 1")
  fun shouldKeepAWholeDoubleAFloat() {
    val dag = DagDef("d")
    dag.task("t", OperatorTask.useOperator("a.B", mapOf("whole" to 1.0, "list" to listOf(2.0, 3L), "span" to Duration.ofSeconds(90))))
    val body = linkedMapOf<String, Any?>("kwargs" to written(dag, "t")["_operator_kwargs"])

    val bytes = Frame.encodeRequest(1, body).flatMap { it.toByteArray().toList() }.toByteArray()
    val decoded =
      Frame
        .decodeRaw(
          org.msgpack.core.buffer
            .ArrayBufferInput(bytes),
        ).rawBody as Map<*, *>
    val bindings = (decoded["kwargs"] as List<*>).map { it as Map<*, *> }.associateBy { it["name"] }

    assertEquals(1.0, bindings.getValue("whole")["value"])
    assertInstanceOf(java.lang.Double::class.java, bindings.getValue("whole")["value"])
    assertEquals(listOf(2.0, 3L), bindings.getValue("list")["value"])
    assertInstanceOf(java.lang.Double::class.java, (bindings.getValue("list")["value"] as List<*>)[0])
    assertInstanceOf(java.lang.Double::class.java, bindings.getValue("span")["value"])
    assertEquals(90.0, bindings.getValue("span")["value"])
  }

  @Test
  @DisplayName("Should write a BigDecimal and a Float so that they survive MessagePack, and a bean with a task result is refused")
  fun shouldSurviveMessagePack() {
    class Holder(
      @JvmField val ref: TaskRef<*>,
    )

    val dag = DagDef("d")
    val produce = dag.task("produce", implemented())
    dag.task(
      "t",
      OperatorTask.useOperator(
        "a.B",
        mapOf(
          "ratio" to 0.25f,
          "n" to java.math.BigInteger.TEN,
          "big" to
            java.math.BigInteger.TWO
              .pow(64)
              .subtract(java.math.BigInteger.ONE),
          "low" to
            java.math.BigInteger.TWO
              .pow(63)
              .negate(),
        ),
      ),
    )
    val body = linkedMapOf<String, Any?>("kwargs" to written(dag, "t")["_operator_kwargs"])

    val bytes = Frame.encodeRequest(1, body).flatMap { it.toByteArray().toList() }.toByteArray()
    val decoded =
      Frame
        .decodeRaw(
          org.msgpack.core.buffer
            .ArrayBufferInput(bytes),
        ).rawBody as Map<*, *>
    val values = (decoded["kwargs"] as List<*>).associate { (it as Map<*, *>)["name"] to it["value"] }

    assertEquals(
      mapOf(
        "n" to 10L,
        "ratio" to 0.25,
        "big" to
          java.math.BigInteger.TWO
            .pow(64)
            .subtract(java.math.BigInteger.ONE),
        "low" to Long.MIN_VALUE,
      ),
      values,
    )
    val big = { n: java.math.BigInteger -> message { OperatorTask.useOperator("a.B", mapOf("x" to listOf(n))) } }
    for (n in listOf(
      java.math.BigInteger.TWO
        .pow(64),
      java.math.BigInteger.TWO
        .pow(63)
        .negate()
        .subtract(java.math.BigInteger.ONE),
    )) {
      assertEquals(
        "OperatorTask.useOperator: argument \"x\": holds the integer $n, which MessagePack cannot hold: it takes -2^63 up to 2^64-1",
        big(n),
      )
    }
    val decimal =
      "OperatorTask.useOperator: argument \"x\": holds a java.math.BigDecimal, which MessagePack cannot hold; " +
        "pass a Double, or a String to keep every digit"
    assertEquals(decimal, message { OperatorTask.useOperator("a.B", mapOf("x" to java.math.BigDecimal("10.50"))) })
    assertEquals(decimal, message { OperatorTask.useOperator("a.B", mapOf("x" to listOf(mapOf("k" to java.math.BigDecimal.ONE)))) })
    assertTrue(
      message {
        OperatorTask.useOperator("a.B", mapOf("x" to Holder(produce)))
      }.startsWith("OperatorTask.useOperator: argument \"x\": "),
    )
  }

  @Test
  @DisplayName("Should write a task result as an xcom binding and an edge, and refuse a result inside a value")
  fun shouldWriteATaskResult() {
    val dag = DagDef("d")
    val produce = dag.task("produce", implemented())
    dag.task("use", OperatorTask.useOperator(BASH, mapOf("bash_command" to produce, "env" to mapOf("A" to "b"))))

    val task = written(dag, "use")

    assertEquals(
      listOf(mapOf("name" to "bash_command", "kind" to "xcom", "task_id" to "produce"), literal("env", mapOf("A" to "b"))),
      task["_operator_kwargs"],
    )
    assertEquals(listOf("use"), written(dag, "produce")["downstream_task_ids"])
    assertFalse("downstream_task_ids" in task)

    val inside = "OperatorTask.useOperator: argument \"x\" holds a task result inside a value; a task result must be the whole argument"
    assertEquals(inside, message { OperatorTask.useOperator(BASH, mapOf("x" to listOf(produce))) })
    assertEquals(inside, message { OperatorTask.useOperator(BASH, mapOf("x" to mapOf("k" to produce))) })
    assertEquals(inside, message { OperatorTask.useOperator(BASH, mapOf("x" to mapOf(produce to "k"))) })
    assertEquals(inside, message { OperatorTask.useOperator(BASH, mapOf("x" to arrayOf<Any>(produce))) })
    assertEquals(inside, message { OperatorTask.useOperator(BASH, mapOf("x" to setOf(produce))) })
    assertEquals(inside, message { OperatorTask.useOperator(BASH, mapOf("x" to listOf(listOf(mapOf("k" to produce))))) })
  }

  @Test
  @DisplayName("Should refuse the result of a task that runs more than once, and a task of a loop read from outside it")
  fun shouldRefuseAMappedResult() {
    val dag = DagDef("d")
    val produce = dag.task("produce", implemented())
    val mapped =
      produce.def.also {
        it.mapped =
          org.apache.airflow.sdk
            .MappedSpec(emptyList())
      }

    val error = message { OperatorTask.useOperator(BASH, mapOf("x" to TaskRef<Any?>(mapped))) }

    assertEquals("OperatorTask.useOperator: argument \"x\" takes the result of task \"produce\", which runs more than once", error)
  }

  @Test
  @DisplayName("Should refuse the values that JSON cannot hold, naming the argument")
  fun shouldRefuseWhatJsonCannotHold() {
    fun refused(value: Any?) = message { OperatorTask.useOperator(BASH, mapOf("x" to value)) }

    assertTrue(refused(Double.NaN).startsWith("OperatorTask.useOperator: argument \"x\": "), refused(Double.NaN))
    assertTrue(refused(Double.POSITIVE_INFINITY).startsWith("OperatorTask.useOperator: argument \"x\": "))
    assertTrue(refused(listOf(Float.NEGATIVE_INFINITY)).startsWith("OperatorTask.useOperator: argument \"x\": "))
    assertEquals(
      "OperatorTask.useOperator: argument \"x\": holds a byte array or buffer, which JSON has no form for; pass a String, or a List of numbers",
      refused(ByteArray(2)),
    )
    assertEquals(
      "OperatorTask.useOperator: argument \"x\": holds a byte array or buffer, which JSON has no form for; pass a String, or a List of numbers",
      refused(mapOf("k" to listOf(java.nio.ByteBuffer.wrap(ByteArray(1))))),
    )
    assertEquals(
      "OperatorTask.useOperator: argument \"x\": holds a string with a lone surrogate, which has no UTF-8 encoding",
      refused("a\uD800"),
    )
    assertEquals(
      "OperatorTask.useOperator: argument \"x\": holds a string with a lone surrogate, which has no UTF-8 encoding",
      refused(listOf(mapOf("k\uDC00" to 1L))),
    )
    assertEquals(
      "OperatorTask.useOperator: argument \"x\": holds a string with a lone surrogate, which has no UTF-8 encoding",
      refused(mapOf("k" to "\uD83D")),
    )
    val self = ArrayList<Any?>().also { it.add(it) }
    assertTrue(refused(self).startsWith("OperatorTask.useOperator: argument \"x\": "), refused(self))
    assertTrue(refused(Any()).startsWith("OperatorTask.useOperator: argument \"x\": "), refused(Any()))
  }

  @Test
  @DisplayName("Should refuse a java.time value that is not a whole Duration, Instant or OffsetDateTime argument")
  fun shouldRefuseOtherTimes() {
    val instant = Instant.parse("2026-12-01T08:00:00Z")

    fun text(type: String) =
      "OperatorTask.useOperator: argument \"x\" holds a $type, which JSON has no form for; only a whole argument that is a " +
        "java.time.Duration, java.time.Instant or java.time.OffsetDateTime is converted"

    assertEquals(text("java.time.LocalDate"), message { OperatorTask.useOperator(BASH, mapOf("x" to LocalDate.of(2026, 1, 1))) })
    assertEquals(
      text("java.time.ZonedDateTime"),
      message {
        OperatorTask.useOperator(
          BASH,
          mapOf(
            "x" to instant.atZone(java.time.ZoneOffset.UTC),
          ),
        )
      },
    )
    assertEquals(text("java.util.Date"), message { OperatorTask.useOperator(BASH, mapOf("x" to java.util.Date())) })
    assertEquals(text("java.time.Duration"), message { OperatorTask.useOperator(BASH, mapOf("x" to listOf(Duration.ofSeconds(1)))) })
    assertEquals(text("java.time.Instant"), message { OperatorTask.useOperator(BASH, mapOf("x" to mapOf("k" to instant))) })
    assertEquals(
      text("java.time.OffsetDateTime"),
      message {
        OperatorTask.useOperator(
          BASH,
          mapOf(
            "x" to arrayOf(instant.atOffset(java.time.ZoneOffset.UTC)),
          ),
        )
      },
    )
  }

  @Test
  @DisplayName("Should refuse a duration or a time that Python's timedelta or datetime cannot hold")
  fun shouldRefuseOutOfRangeTimes() {
    val long = message { OperatorTask.useOperator(BASH, mapOf("x" to Duration.ofSeconds(Long.MAX_VALUE / 2))) }
    val early = message { OperatorTask.useOperator(BASH, mapOf("x" to Instant.ofEpochSecond(-62_135_596_801L))) }
    val late = message { OperatorTask.useOperator(BASH, mapOf("x" to OffsetDateTime.parse("+10000-01-01T00:00:00Z"))) }

    assertEquals(
      "OperatorTask.useOperator: argument \"x\": is ${Duration.ofSeconds(
        Long.MAX_VALUE / 2,
      )}, which is outside what Python's timedelta holds (999999999 days either way)",
      long,
    )
    assertTrue(
      early.startsWith("OperatorTask.useOperator: argument \"x\": is 0000-12-31T23:59:59Z, which is outside what Python's datetime holds"),
      early,
    )
    assertTrue(late.startsWith("OperatorTask.useOperator: argument \"x\": is +10000-01-01T00:00:00Z, which is outside"), late)
  }

  @Test
  @DisplayName("Should refuse a class path that is not a module and a class, and a name that is null, empty or not UTF-8")
  fun shouldRefuseABadClassPathOrName() {
    fun path(classpath: String) = message { OperatorTask.useOperator(classpath, emptyMap()) }

    fun bad(classpath: String) = "OperatorTask.useOperator: classpath \"$classpath\" must be a module and a class, such as \"$BASH\""

    assertEquals("OperatorTask.useOperator: classpath is empty", path(""))
    assertEquals(bad("BashOperator"), path("BashOperator"))
    assertEquals(bad(".BashOperator"), path(".BashOperator"))
    assertEquals(bad("airflow.providers."), path("airflow.providers."))
    assertEquals(bad("."), path("."))
    assertEquals(
      "OperatorTask.useOperator: classpath \"a.B\uD800\" holds a lone surrogate, which has no UTF-8 encoding",
      path("a.B\uD800"),
    )
    assertEquals(
      "OperatorTask.useOperator: kwargs has an empty argument name",
      message { OperatorTask.useOperator("a.B", mapOf("" to 1L)) },
    )
    val nullKey = HashMap<String?, Any?>().also { it[null] = 1L }

    @Suppress("UNCHECKED_CAST")
    assertEquals(
      "OperatorTask.useOperator: kwargs has a null argument name",
      message {
        OperatorTask.useOperator("a.B", nullKey as Map<String, Any?>)
      },
    )
    assertEquals(
      "OperatorTask.useOperator: argument name \"k\uDC00\" holds a lone surrogate, which has no UTF-8 encoding",
      message { OperatorTask.useOperator("a.B", mapOf("k\uDC00" to 1L)) },
    )
    // A module with a dot of its own and a class: the last dot splits them.
    val dag = DagDef("d")
    dag.task("t", OperatorTask.useOperator("a.b.c.D", emptyMap()))
    assertEquals("a.b.c", written(dag, "t")["_task_module"])
    assertEquals("D", written(dag, "t")["task_type"])
    assertEquals(emptyList<Any?>(), written(dag, "t")["_operator_kwargs"])
  }

  // ---- the builder of a binding ----

  @Test
  @DisplayName("Should check a binding's description, and name the argument of a builder call that is wrong")
  fun shouldCheckTheBinding() {
    fun python(
      module: String = "m.n",
      name: String = "Op",
      vararg params: PythonParam,
    ) = message { OperatorBuilder.python<Any?>(module, name, "Op", params.toList()) }

    val text = PythonParam("a", "a", String::class.java, false, false)

    assertEquals("Op: module 'm..n' is not a dotted Python module name", python(module = "m..n"))
    assertEquals("Op: module '' is not a dotted Python module name", python(module = ""))
    assertEquals("Op: class name 'Not Valid' is not a Python identifier", python(name = "Not Valid"))
    assertEquals(
      "Op: argument 'x' has the Python name '1x', which is not a Python identifier",
      python(params = arrayOf(PythonParam("x", "1x", String::class.java, false, false))),
    )
    assertEquals(
      "Op: arguments 'a' and 'b' both take the Python name 'a'",
      python(params = arrayOf(text, PythonParam("b", "a", String::class.java, false, false))),
    )
    assertEquals("Op: two arguments are named 'a'", python(params = arrayOf(text, PythonParam("a", "c", String::class.java, false, false))))

    val builder = OperatorBuilder.python<Any?>("m", "Op", "Op", listOf(PythonParam("a", "a", String::class.java, true, false)))
    assertEquals("Op has no argument 'z'; it takes 'a'", message { builder.literal("z", "x") })
    assertEquals("Op needs the argument a; set it with .a(...)", message { builder.build() })
    val dag = DagDef("d")
    val produce = dag.task("produce", implemented())
    assertEquals(
      "Op argument a takes the result of task 'produce', but only a templated argument can take a task result",
      message { builder.resultOf("a", produce) },
    )
  }

  @Test
  @DisplayName("Should refuse an ObjectStoragePath at any depth, naming the method called, since the worker would give the operator a dict")
  fun shouldRefuseAnObjectStoragePath() {
    class Holder(
      @JvmField val path: org.apache.airflow.sdk.ObjectStoragePath,
    )

    val path =
      org.apache.airflow.sdk.ObjectStoragePath
        .of("s3://bucket/key")
    val refused =
      "holds an ObjectStoragePath, which the Python worker would give the operator as a dict and not as a path; " +
        "pass the path as a String, with its toString()"
    val builder = OperatorBuilder.python<Any?>("m", "Op", "Op", listOf(PythonParam("a", "a", Any::class.java, false, false)))

    for (value in listOf(path, listOf(path), mapOf("k" to listOf(mapOf("p" to path))), arrayOf<Any>(path), Holder(path))) {
      assertEquals("OperatorTask.useOperator: argument \"x\": $refused", message { OperatorTask.useOperator("a.B", mapOf("x" to value)) })
      assertEquals(
        "OperatorTask.useOperator: argument \"x\": $refused",
        message {
          OperatorTask.useOperator(
            "a.B",
            mapOf(
              "x" to
                org.apache.airflow.sdk.Arg
                  .lit(value),
            ),
          )
        },
      )
      assertEquals("Op argument a: $refused", message { builder.literal("a", value) })
    }
    OperatorTask.useOperator("a.B", mapOf("x" to path.toString()))
    // An operator that this SDK implements reads the envelope back into a path field, so it takes one.
    OperatorBuilder
      .of<String>(OperatorFixtures.EchoOperator::class.java, "Echo")
      .literal("anything", path)
  }

  @Test
  @DisplayName("Should refuse a task result that does not fit the argument of a binding that declares a type, and take one that does")
  fun shouldCheckTheResultAgainstTheDeclaredType() {
    val dag = DagDef("d")
    val text = dag.task("text", OperatorBuilder.of<String>(OperatorFixtures.MinimalOperator::class.java, "MinimalOperator").build())
    val binding =
      { type: Class<*> ->
        OperatorBuilder.python<Any?>("m", "Op", "Op", listOf(PythonParam("a", "a", type, true, true)))
      }

    assertEquals(
      "Op argument a takes the result of task 'text', which is a String, but the field is a Long",
      message { binding(java.lang.Long::class.java).resultOf("a", text) },
    )
    dag.task("ok", binding(String::class.java).resultOf("a", text).build())
    assertEquals(listOf("ok"), written(dag, "text")["downstream_task_ids"])
  }

  // ---- a binding: what it writes ----

  @Test
  @DisplayName("Should write a binding with every kind of argument in the constructor's order, its template fields and no Dag queue")
  fun shouldWriteABinding() {
    val dag = DagDef("d").config("queue", "java")
    val produce = dag.task("produce", implemented())
    dag
      .task(
        "put",
        put {
          literal("bucket", "reports")
          resultOf("key", produce)
          literal("size", 12345678901L)
          literal("ratio", 2.0)
          literal("replace", false)
          literal("timeout", Duration.ofMillis(90_500))
          literal("since", Instant.parse("2026-12-01T08:00:00Z"))
          literal("tags", mapOf("team" to "data", "env" to "prod"))
          literal("parts", listOf(1L, 2L, 3L))
        },
      ).config("retries", 2)
      .config("queue", "python")

    val task = written(dag, "put")

    assertEquals("PutObject", task["task_type"])
    assertEquals("example.provider.operators", task["_task_module"])
    assertEquals("java", task["language"])
    assertEquals(listOf("key", "body"), task["template_fields"])
    assertEquals(true, task["is_stub"])
    assertFalse("_arg_bindings" in task)
    assertEquals(
      listOf(
        literal("bucket", "reports"),
        mapOf("name" to "key", "kind" to "xcom", "task_id" to "produce"),
        literal("size", 12345678901L),
        literal("ratio", 2.0),
        literal("replace", false),
        literal("timeout", 90.5, DURATION),
        literal("since", "2026-12-01T08:00:00Z", DATE_TIME),
        literal("tags", mapOf("env" to "prod", "team" to "data")),
        literal("parts", listOf(1L, 2L, 3L)),
      ),
      task["_operator_kwargs"],
    )
    assertEquals("python", task["queue"])
    assertEquals(2, task["retries"])
    assertEquals(listOf("put"), written(dag, "produce")["downstream_task_ids"])
  }

  @Test
  @DisplayName("Should leave out an argument that was not set, and write one that was set to null or to its default")
  fun shouldLeaveOutWhatWasNotSet() {
    val dag = DagDef("d")
    dag.task("only", put())
    dag.task("nulls", put { literal("bucket", "b").literal("key", "k").literal("size", null).literal("replace", false) })

    assertEquals(listOf(literal("bucket", "reports"), literal("key", "k")), written(dag, "only")["_operator_kwargs"])
    assertEquals(
      listOf(literal("bucket", "b"), literal("key", "k"), literal("size", null), literal("replace", false)),
      written(dag, "nulls")["_operator_kwargs"],
    )
  }

  @Test
  @DisplayName("Should take the Dag's queue for an operator this SDK implements, and none for the operators Python implements")
  fun shouldApplyTheQueueRule() {
    val dag = DagDef("d").config("queue", "java")
    val group = dag.taskGroup("g")
    dag.task("own", implemented())
    dag.task("binding", put())
    dag.task("use", OperatorTask.useOperator(BASH, emptyMap()))
    group.task("in_group", put())
    group.task("in_group_use", OperatorTask.useOperator(BASH, emptyMap()))
    dag.setup("setup", put())
    dag.teardown("teardown", OperatorTask.useOperator(BASH, emptyMap()))
    dag.task("set", put()).config("queue", "python")
    dag.task("set_use", OperatorTask.useOperator(BASH, emptyMap())).config("queue", "other")

    assertEquals("java", written(dag, "own")["queue"])
    for (id in listOf("binding", "use", "g.in_group", "g.in_group_use", "setup", "teardown")) assertFalse("queue" in written(dag, id), id)
    assertEquals("python", written(dag, "set")["queue"])
    assertEquals("other", written(dag, "set_use")["queue"])
  }

  @Test
  @DisplayName("Should run through setup, teardown and a group, and take the settings that Airflow applies")
  fun shouldTakeTheSettingsAirflowApplies() {
    val dag = DagDef("d")
    val group = dag.taskGroup("g")
    dag.setup("setup", put()).config("retries", 1)
    group.task("in_group", OperatorTask.useOperator(BASH, emptyMap())).config("pool", "slots").config("trigger_rule", "all_done")
    val teardown = dag.teardown("teardown", put())
    teardown.config("on_failure_fail_dagrun", true).config("execution_timeout", Duration.ofMinutes(5))

    assertEquals(true, written(dag, "setup")["is_setup"])
    assertEquals(1, written(dag, "setup")["retries"])
    assertEquals("slots", written(dag, "g.in_group")["pool"])
    assertEquals(true, written(dag, "teardown")["is_teardown"])
    assertEquals(true, written(dag, "teardown")["on_failure_fail_dagrun"])
    assertEquals(300.0, written(dag, "teardown")["execution_timeout"])
  }

  // ---- the settings the worker ignores ----

  private val refusedKeys =
    mapOf("do_xcom_push" to false, "map_index_template" to "{{ x }}", "email_on_failure" to true, "email_on_retry" to true)

  private fun refusal(
    task: String,
    dag: String?,
    setting: String,
  ) = "Task \"$task\"${dag?.let { " of Dag \"$it\"" } ?: ""} is an operator that Python implements, which does not apply $setting: " +
    "the Python worker builds the operator from its arguments and applies no other task setting"

  @Test
  @DisplayName("Should refuse each setting the worker ignores, for a binding and for useOperator, on a handle and on a task")
  fun shouldRefuseWhatTheWorkerIgnores() {
    val dag = DagDef("d")
    val group = dag.taskGroup("g")
    val handles =
      mapOf(
        "binding" to dag.task("binding", put()),
        "use" to dag.task("use", OperatorTask.useOperator(BASH, emptyMap())),
        "g.grouped" to group.task("grouped", put()),
        "setup" to dag.setup("setup", OperatorTask.useOperator(BASH, emptyMap())),
        "teardown" to dag.teardown("teardown", put()),
      )
    for ((id, handle) in handles) {
      for ((key, value) in refusedKeys) {
        assertEquals(refusal(id, "d", "config(\"$key\")"), message { handle.config(key, value) }, "$id $key")
        assertEquals(refusal(id, "d", "config(\"$key\")"), message { handle.def.config(key, value) }, "$id $key on the task")
        // The check does not look at the value, so a wrong value still names the setting.
        assertEquals(refusal(id, "d", "config(\"$key\")"), message { handle.config(key, Any()) }, "$id $key with a wrong value")
      }
      val asset =
        org.apache.airflow.sdk
          .Asset("a", "s3://a")
      assertEquals(refusal(id, "d", "inlets(...)"), message { handle.inlets(asset) }, id)
      assertEquals(refusal(id, "d", "outlets(...)"), message { handle.outlets(asset) }, id)
      val callback = Callback { _, _ -> }
      assertEquals(refusal(id, "d", "onExecuteCallback(...)"), message { handle.onExecuteCallback(callback) }, id)
      assertEquals(refusal(id, "d", "onSuccessCallback(...)"), message { handle.onSuccessCallback(callback) }, id)
      assertEquals(refusal(id, "d", "onFailureCallback(...)"), message { handle.onFailureCallback(callback) }, id)
      assertEquals(refusal(id, "d", "onRetryCallback(...)"), message { handle.onRetryCallback(callback) }, id)
      assertEquals(refusal(id, "d", "onSkippedCallback(...)"), message { handle.onSkippedCallback(callback) }, id)
      val python =
        org.apache.airflow.sdk.python.Python
          .callbackRef("a.b", emptyMap<String, Any?>())
      assertEquals(refusal(id, "d", "onExecuteCallback(...)"), message { handle.onExecuteCallback(python) }, id)
      assertEquals(refusal(id, "d", "onSuccessCallback(...)"), message { handle.onSuccessCallback(python) }, id)
      assertEquals(refusal(id, "d", "onFailureCallback(...)"), message { handle.onFailureCallback(python) }, id)
      assertEquals(refusal(id, "d", "onRetryCallback(...)"), message { handle.onRetryCallback(python) }, id)
      assertEquals(refusal(id, "d", "onSkippedCallback(...)"), message { handle.onSkippedCallback(python) }, id)
      // Nothing of the refused calls was kept.
      assertFalse(listOf("do_xcom_push", "email_on_failure", "inlets", "outlets", "on_success_callback").any { it in written(dag, id) }, id)
    }
  }

  @Test
  @DisplayName("Should name no Dag for a task that is configured before a Dag has it")
  fun shouldRefuseBeforeTheDagHasTheTask() {
    val def = TaskDef("loose", put())

    assertEquals(refusal("loose", null, "config(\"do_xcom_push\")"), message { def.config("do_xcom_push", true) })
  }

  @Test
  @DisplayName("Should still take each of these settings on a task that this SDK implements")
  fun shouldKeepTheSettingsOfAnImplementedOperator() {
    val dag = DagDef("d")
    val handle = dag.task("own", implemented())

    handle.config("do_xcom_push", false).config("email_on_failure", true).outlets(
      org.apache.airflow.sdk
        .Asset("a", "s3://a"),
    )
    handle.onSuccessCallback(Callback { _, _ -> })

    assertEquals(false, written(dag, "own")["do_xcom_push"])
    assertTrue("outlets" in written(dag, "own"))
  }

  @Test
  @DisplayName("Should refuse to map a task that Python implements, naming the task")
  fun shouldRefuseMapping() {
    val binding = TaskDef("mapped", put())
    val own = TaskDef("own", implemented())

    val error = message { Refs.callMapped<Any?>("", binding, emptyList(), emptyList()) }

    assertEquals("Task \"mapped\" is an operator that Python implements, which cannot be mapped", error)
    // An operator this SDK implements gets past this check, and is stopped by the next one: nothing is recording a
    // wiring.
    assertTrue(
      assertThrows(IllegalStateException::class.java) {
        Refs.callMapped<Any?>("", own, emptyList(), emptyList())
      }.message!!.contains("wired outside"),
    )
  }

  // ---- the classification of every task key ----

  @Test
  @DisplayName("Should put every key of SchemaFields.TASK in exactly one class, so a key that a later change adds must be classified")
  fun shouldClassifyEveryTaskKeyOnce() {
    val sets =
      listOf(
        "worker" to PythonOperatorSettings.appliedByWorker,
        "Airflow" to PythonOperatorSettings.appliedByAirflow,
        "rejected" to PythonOperatorSettings.rejected,
      )
    for (key in SchemaFields.TASK.keys) {
      val classes = sets.filter { key in it.second }.map { it.first }
      assertEquals(1, classes.size, "task key '$key' is in ${classes.ifEmpty { listOf("no class") }}")
    }
    // A class lists only keys that a task takes: a renamed or removed key fails here and not silently.
    val known = SchemaFields.TASK.keys + "on_failure_fail_dagrun"
    for ((name, keys) in sets) assertEquals(emptySet<String>(), keys - known, "the $name class lists a key no task takes")
  }

  @Test
  @DisplayName("Should refuse exactly the rejected keys and accept every other key of a task that Python implements")
  fun shouldRefuseExactlyTheRejectedKeys() {
    val samples =
      mapOf<String, Any?>(
        "owner" to "me",
        "start_date" to OffsetDateTime.parse("2026-01-01T00:00:00Z"),
        "end_date" to OffsetDateTime.parse("2027-01-01T00:00:00Z"),
        "trigger_rule" to "all_done",
        "depends_on_past" to true,
        "ignore_first_depends_on_past" to false,
        "wait_for_past_depends_before_skipping" to true,
        "wait_for_downstream" to true,
        "retries" to 3,
        "queue" to "python",
        "pool" to "slots",
        "pool_slots" to 2,
        "execution_timeout" to Duration.ofMinutes(1),
        "retry_delay" to Duration.ofSeconds(5),
        "retry_exponential_backoff" to 2.0,
        "max_retry_delay" to Duration.ofMinutes(10),
        "priority_weight" to 4,
        "weight_rule" to "upstream",
        "executor" to "e",
        "doc_md" to "# text",
        "max_active_tis_per_dag" to 2,
        "max_active_tis_per_dagrun" to 1,
      )
    assertEquals(SchemaFields.TASK.keys - PythonOperatorSettings.rejected, samples.keys, "give every other key a sample value")
    val dag = DagDef("d")
    val handle = dag.task("t", put())

    for ((key, value) in samples) handle.config(key, value)
    for (key in PythonOperatorSettings.rejected) assertTrue(message { handle.config(key, null) }.contains("config(\"$key\")"))
  }

  // ---- what the Java runtime does when it is routed a task Python implements ----

  private fun run(
    task: TaskDef,
    shouldRetry: Boolean,
  ): Pair<Any, OperatorTransport> {
    val transport = OperatorTransport()
    val details = operatorDetails(task.id, emptyList(), shouldRetry)
    return TaskRunner.runTask(bundleOf(task), details, Client(details, transport)) to transport
  }

  @Test
  @DisplayName("Should end a task that Python implements as failed without a retry, even when a retry is allowed")
  fun shouldEndAMisroutedTaskWithoutRetry() {
    val tasks =
      listOf<Pair<() -> TaskDef, String>>(
        { TaskDef("binding", put()) } to "Operator example.provider.operators.PutObject",
        { TaskDef("use", OperatorTask.useOperator(BASH, mapOf("bash_command" to "true"))) } to
          "Operator airflow.providers.standard.operators.bash.BashOperator",
      )
    for ((newTask, subject) in tasks) {
      for (shouldRetry in listOf(true, false)) {
        val task = newTask()
        val (result, transport) = run(task, shouldRetry)

        val failed = assertInstanceOf(TaskState::class.java, result, "${task.id} retry=$shouldRetry")
        assertEquals(TaskState.State.FAILED, failed.state)
        assertEquals(
          "$subject is implemented in Python, so a Python worker has to run it; do not route its queue to a Java coordinator",
          failed.error,
        )
        assertEquals(emptyList<Pair<String, Any?>>(), transport.xComs)
        assertEquals(emptyList<String>(), transport.events)
      }
    }
  }

  @Test
  @DisplayName("Should still run an operator that this SDK implements")
  fun shouldStillRunAnImplementedOperator() {
    val (result, transport) = run(TaskDef("own", implemented()), shouldRetry = true)

    assertInstanceOf(org.apache.airflow.sdk.execution.comm.SucceedTask::class.java, result)
    assertEquals(listOf("return_value" to "done"), transport.xComs)
  }

  @Test
  @DisplayName("Should compile as a Kotlin operator that a task takes without a class, to keep the annotation path whole")
  fun shouldKeepTheAnnotatedPath() {
    // An annotated class still builds a task with its class, so the binding flavour added nothing to its metadata.
    val task =
      OperatorBuilder
        .of<String>(
          OperatorFixtures.EchoOperator::class.java,
          "EchoOperator",
        ).also { it.literal("text", "x") }
        .build()
    val dag = DagDef("d").config("queue", "java")
    dag.task("echo", task)

    assertEquals("java", written(dag, "echo")["queue"])
    assertEquals(listOf("text", "items", "anything"), written(dag, "echo")["template_fields"])
  }
}
