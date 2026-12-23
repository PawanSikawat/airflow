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

import com.fasterxml.jackson.annotation.JsonIgnore
import com.fasterxml.jackson.annotation.JsonValue
import com.fasterxml.jackson.core.JsonGenerator
import com.fasterxml.jackson.databind.SerializerProvider
import com.fasterxml.jackson.databind.annotation.JsonSerialize
import com.fasterxml.jackson.databind.ser.std.StdSerializer
import org.apache.airflow.sdk.Airflow
import org.apache.airflow.sdk.Arg
import org.apache.airflow.sdk.Bundle
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.OperatorFixtures
import org.apache.airflow.sdk.OperatorTask
import org.apache.airflow.sdk.internal.OperatorBuilder
import org.apache.airflow.sdk.provider.Operator
import org.apache.airflow.sdk.provider.ProviderOperator
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.Instant
import java.time.OffsetDateTime

/** What each field of this operator holds is the test's own, so one class covers every kind of value. */
@ProviderOperator(module = "ops.values", name = "Values")
class ValuesOperator : Operator<String> {
  @JvmField @Airflow.Param
  var anything: Any? = null

  @JvmField @Airflow.Param
  var items: List<Any?>? = null

  @JvmField @Airflow.Param
  var labels: Map<String, Any?>? = null

  @JvmField @Airflow.Param
  var names: Set<Any?>? = null

  @JvmField @Airflow.Param
  var wait: Duration? = null

  override fun execute(
    context: Context,
    client: Client,
  ): String = "v"
}

/** Writes bytes from its own serializer, which Jackson's tree turns into a byte array. */
@JsonSerialize(using = BytesWriter::class)
class WritesBytes

class BytesWriter : StdSerializer<WritesBytes>(WritesBytes::class.java) {
  override fun serialize(
    value: WritesBytes,
    gen: JsonGenerator,
    provider: SerializerProvider,
  ) = gen.writeBinary(ByteArray(3))
}

class HoldsDuration {
  @JvmField var span: Duration = Duration.ofSeconds(1)
}

class HoldsIgnoredDuration {
  @JvmField @JsonIgnore
  var span: Duration = Duration.ofSeconds(1)

  @JvmField var kept: String = "kept"
}

class HoldsTransientDuration {
  @JvmField @Transient
  var span: Duration = Duration.ofSeconds(1)

  @JvmField var kept: String = "kept"
}

class CustomSerializedDuration {
  @JvmField
  @JsonSerialize(using = SpanAsText::class)
  var span: Duration = Duration.ofSeconds(90)
}

class SpanAsText : StdSerializer<Duration>(Duration::class.java) {
  override fun serialize(
    value: Duration,
    gen: JsonGenerator,
    provider: SerializerProvider,
  ) = gen.writeString("${value.seconds}s")
}

class ValueClass(
  private val span: Duration,
) {
  @JsonValue fun asText() = "${span.seconds}s"
}

internal class OperatorSerdeTest {
  private fun echo(build: OperatorBuilder<String>.() -> Unit): OperatorTask<String> =
    OperatorBuilder.of<String>(OperatorFixtures.EchoOperator::class.java, "EchoOperator").also(build).build()

  private fun values(build: OperatorBuilder<String>.() -> Unit): OperatorTask<String> =
    OperatorBuilder.of<String>(ValuesOperator::class.java, "ValuesOperator").also(build).build()

  @Suppress("UNCHECKED_CAST")
  private fun task(
    dag: DagDef,
    id: String,
  ): Map<String, Any?> {
    val tasks = serializeDag(dag, "", ".")["tasks"] as List<Map<String, Any?>>
    return tasks.map { it["__var"] as Map<String, Any?> }.first { it["task_id"] == id }
  }

  @Test
  @DisplayName("Should write an operator task with its Python identity, template fields and arguments, and no _arg_bindings")
  fun shouldWriteTheOperatorTask() {
    val dag = DagDef("d")
    val produce =
      dag.task(
        "produce",
        OperatorFixtures.MinimalOperator::class.java.let {
          OperatorBuilder.of<String>(it, "MinimalOperator").build()
        },
      )
    dag.task(
      "echo",
      echo {
        resultOf("text", produce)
        literal("wait", Duration.ofMillis(1500))
        literal("since", Instant.parse("2026-12-01T08:00:00Z"))
        literal("until", OffsetDateTime.parse("2026-12-01T10:00:00+02:00"))
        literal("items", listOf("a", "{{ ds }}"))
        literal("labels", mapOf("b" to 1L, "a" to listOf(true, null)))
        literal("count", 7)
        literal("anything", null)
      },
    )

    val written = task(dag, "echo")

    assertEquals("Echo", written["task_type"])
    assertEquals("ops.echo", written["_task_module"])
    assertEquals("java", written["language"])
    assertEquals(listOf("text", "items", "anything"), written["template_fields"])
    assertEquals(true, written["is_stub"])
    assertEquals(false, written["_needs_expansion"])
    assertFalse("_arg_bindings" in written)
    assertFalse("provider_operator" in written)
    assertEquals(
      listOf(
        mapOf("name" to "text", "kind" to "xcom", "task_id" to "produce"),
        mapOf(
          "name" to "wait",
          "kind" to "literal",
          "value" to 1.5,
          "value_schema" to mapOf("type" to "number", "format" to "duration-seconds"),
        ),
        mapOf(
          "name" to "since_time",
          "kind" to "literal",
          "value" to "2026-12-01T08:00:00Z",
          "value_schema" to mapOf("type" to "string", "format" to "date-time"),
        ),
        mapOf(
          "name" to "until",
          "kind" to "literal",
          "value" to "2026-12-01T08:00:00Z",
          "value_schema" to mapOf("type" to "string", "format" to "date-time"),
        ),
        mapOf("name" to "items", "kind" to "literal", "value" to listOf("a", "{{ ds }}")),
        mapOf("name" to "labels", "kind" to "literal", "value" to mapOf("a" to listOf(true, null), "b" to 1L)),
        mapOf("name" to "count", "kind" to "literal", "value" to 7),
        mapOf("name" to "anything", "kind" to "literal", "value" to null),
      ),
      written["_operator_kwargs"],
    )
    assertEquals(listOf("echo"), task(dag, "produce")["downstream_task_ids"])
    assertEquals(
      emptyList<Any?>(),
      task(
        dag.also {
          it.task("min", OperatorBuilder.of<String>(OperatorFixtures.MinimalOperator::class.java, "MinimalOperator").build())
        },
        "min",
      )["_operator_kwargs"],
    )
  }

  @Test
  @DisplayName("Should write the same Dag for the same arguments whatever order a map or set holds them in")
  fun shouldWriteDeterministically() {
    val forward = linkedMapOf<String, Any?>().also { m -> ('a'..'p').forEach { m["k$it"] = it.code } }
    val backward = linkedMapOf<String, Any?>().also { m -> ('p' downTo 'a').forEach { m["k$it"] = it.code } }
    val numbers = listOf(5L, 3L, 9L, 1L)
    val written =
      listOf(forward to numbers.toSet(), backward to numbers.reversed().toCollection(LinkedHashSet())).map { (map, set) ->
        val dag = DagDef("d")
        dag.task(
          "v",
          values {
            literal("labels", map)
            literal("names", set)
            literal("items", listOf(java.util.Set.of("b", "a")))
          },
        )
        task(dag, "v")["_operator_kwargs"]
      }

    // Compared as text: a map compares equal whatever order it holds its entries in.
    assertEquals(written[0].toString(), written[1].toString())
    assertEquals(listOf(1L, 3L, 5L, 9L), ((written[0] as List<*>)[2] as Map<*, *>)["value"])
    assertEquals(listOf("a", "b"), (((written[0] as List<*>)[0] as Map<*, *>)["value"] as List<*>)[0])
  }

  @Test
  @DisplayName("Should write a set in the order of Python's sorted(items, key=repr), whatever it holds")
  fun shouldOrderASetByItsPythonRepr() {
    fun written(vararg items: Any?): Any? {
      val dag = DagDef("d")
      dag.task("v", values { literal("names", items.toCollection(LinkedHashSet())) })
      return ((task(dag, "v")["_operator_kwargs"] as List<*>).single() as Map<*, *>)["value"]
    }

    // 10 sorts before 2 as the text "10" does before "2".
    assertEquals(listOf(10L, 2L, 9L), written(2L, 9L, 10L))
    assertEquals(listOf("B", "a", "b"), written("b", "a", "B"))
    // 'a' (a quote first) < 1 < 2.5 < None < True.
    assertEquals(listOf("a", 1L, 2.5, null, true), written(true, null, 2.5, "a", 1L))
    assertEquals(listOf(listOf(1L, 2L), listOf(3L)), written(listOf(3L), listOf(1L, 2L)))
  }

  @Test
  @DisplayName("Should spell a value as Python's repr does")
  fun shouldSpellPythonRepr() {
    val mapper =
      com.fasterxml.jackson.databind
        .ObjectMapper()

    fun repr(value: Any?) = pythonRepr(mapper.valueToTree(value))

    assertEquals("None", repr(null))
    assertEquals("True", repr(true))
    assertEquals("-12", repr(-12))
    assertEquals("1.5", repr(1.5))
    assertEquals("1.0", repr(1.0))
    assertEquals("1e+16", repr(1e16))
    assertEquals("1e-05", repr(0.00001))
    assertEquals("0.0001", repr(0.0001))
    assertEquals("1.2345678901234568e+17", repr(123456789012345680.0))
    assertEquals("'it'", repr("it"))
    assertEquals("\"it's\"", repr("it's"))
    assertEquals("'a\\nb'", repr("a\nb"))
    assertEquals("{'a': [1, None]}", repr(mapOf("a" to listOf(1, null))))
  }

  @Test
  @DisplayName("Should refuse NaN and the infinities, alone and nested, as Python does")
  fun shouldRefuseNonFiniteNumbers() {
    for (number in listOf(Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, Float.NaN)) {
      for (holder in listOf(number, listOf(1L, number), mapOf("k" to number), setOf(number), setOf(number, 1.5))) {
        val message = assertThrows(IllegalArgumentException::class.java) { values { literal("anything", holder) } }.message!!
        assertTrue(message.startsWith("ValuesOperator argument anything: is "), message)
        assertTrue("which JSON cannot carry" in message, message)
      }
    }
    // A number JSON can carry is not refused.
    values { literal("anything", listOf(1.5, Float.MAX_VALUE, Double.MIN_VALUE)) }
  }

  @Test
  @DisplayName("Should refuse a ByteBuffer, and bytes that a custom serializer writes")
  fun shouldRefuseByteBuffersAndWrittenBytes() {
    for (holder in listOf(java.nio.ByteBuffer.wrap(ByteArray(2)), listOf(java.nio.ByteBuffer.allocate(1)), WritesBytes())) {
      val message = assertThrows(IllegalArgumentException::class.java) { values { literal("anything", holder) } }.message!!
      assertTrue(message.startsWith("ValuesOperator argument anything: holds a byte array"), message)
    }
  }

  @Test
  @DisplayName("Should make a Dag that cannot be packed an import error of its own, and keep the other Dags")
  fun shouldKeepTheOtherDagsWhenOneCannotBePacked() {
    val broken = DagDef("broken")
    val spec =
      org.apache.airflow.sdk.internal.OperatorSpec
        .of(ValuesOperator::class.java)
    // Bytes that no authoring check let through, as a future writer or a hand-built task could leave.
    val args =
      linkedMapOf<String, org.apache.airflow.sdk.OperatorArg>(
        "anything" to
          org.apache.airflow.sdk.OperatorArg
            .Literal(ByteArray(1), null),
      )
    broken.addTask(
      org.apache.airflow.sdk
        .TaskDef(
          "t",
          org.apache.airflow.sdk
            .OperatorTaskImpl<String>(spec, "ValuesOperator", args),
        ),
    )
    val healthy = DagDef("healthy")
    healthy.task("v", values { literal("items", listOf(1L)) })
    val request =
      org.apache.airflow.sdk.execution.comm.DagFileParseRequest().also {
        it.file = "/bundles/app/dags.jar"
        it.bundlePath = "/bundles"
      }

    val result = parseDags(Bundle(listOf(broken, healthy)), request)

    assertEquals(1, (result["serialized_dags"] as List<*>).size)
    val errors = (result["import_errors"] as Map<*, *>).values.single() as String
    assertTrue(errors.startsWith("Dag \"broken\": "), errors)
  }

  @Test
  @DisplayName("Should refuse a key that is not a string, and a time as a key with the text of a time")
  fun shouldRefuseNonStringKeys() {
    for (key in listOf<Any>(1, 2L, true, 'c', java.util.UUID.randomUUID(), java.math.BigDecimal.ONE)) {
      for (holder in listOf(mapOf(key to "x"), listOf(mapOf(key to 1)))) {
        val message = assertThrows(IllegalArgumentException::class.java) { values { literal("anything", holder) } }.message!!
        assertTrue(message.startsWith("ValuesOperator argument anything: has a key of "), message)
        assertTrue(message.endsWith("which is not a string; JSON keys are strings"), message)
      }
    }
    // A string key is still taken.
    values { literal("labels", mapOf("a" to 1)) }
  }

  @Test
  @DisplayName("Should refuse an Instant, an OffsetDateTime and a Duration outside what Python holds")
  fun shouldRefuseWhatPythonCannotHold() {
    fun instant(setArguments: OperatorBuilder<String>.() -> Unit) =
      assertThrows(IllegalArgumentException::class.java) {
        echo {
          literal("text", "x")
          setArguments()
        }
      }.message!!

    for (outside in listOf(Instant.parse("0000-12-31T23:59:59Z"), Instant.parse("+10000-01-01T00:00:00Z"), Instant.MAX, Instant.MIN)) {
      assertTrue(instant { literal("since", outside) }.contains("outside what Python's datetime holds"), outside.toString())
    }
    assertTrue(
      instant { literal("until", OffsetDateTime.parse("+10000-01-01T00:00:00Z")) }.contains("outside what Python's datetime holds"),
    )
    for (outside in listOf(
      Duration.ofSeconds(999_999_999L * 86_400 + 86_400),
      Duration.ofSeconds(-999_999_999L * 86_400 - 1),
      Duration.ofSeconds(Long.MAX_VALUE),
    )) {
      assertTrue(instant { literal("wait", outside) }.contains("outside what Python's timedelta holds"), outside.toString())
    }
    // The edges themselves are taken.
    echo {
      literal("text", "x")
      literal("since", Instant.parse("0001-01-01T00:00:00Z"))
      literal("until", OffsetDateTime.parse("9999-12-31T23:59:59Z"))
      literal("wait", Duration.ofSeconds(999_999_999L * 86_400 + 86_399))
    }
    echo {
      literal("text", "x")
      literal("wait", Duration.ofSeconds(-999_999_999L * 86_400))
    }
  }

  @Test
  @DisplayName("Should refuse nesting past Jackson's limit of 1000 consistently, and say so without a stack trace")
  fun shouldRefuseNestingPastTheLimit() {
    fun nested(levels: Int): Any? {
      var holder: Any? = 1L
      repeat(levels) { holder = listOf(holder) }
      return holder
    }

    // Jackson writes 1000 levels, and refuses the 1001st.
    values { literal("anything", nested(1000)) }
    for (levels in listOf(1001, 2000, 4000)) {
      val message = assertThrows(IllegalArgumentException::class.java) { values { literal("anything", nested(levels)) } }.message!!
      assertTrue(message.startsWith("ValuesOperator argument anything: "), message)
      assertTrue(message.length < 300 && "reference chain" !in message, message)
    }
  }

  @Test
  @DisplayName("Should refuse a duration or a time wherever it nests, and name the argument")
  fun shouldRefuseNestedTemporalValues() {
    val temporal =
      listOf(
        Duration.ofSeconds(1),
        Instant.EPOCH,
        OffsetDateTime.parse("2026-12-01T08:00:00Z"),
        java.time.LocalDate.of(2026, 12, 1),
        java.util.Date(0),
      )
    for (value in temporal) {
      val cases =
        mapOf(
          "anything" to value,
          "items" to listOf("a", value),
          "labels" to mapOf("k" to mapOf("deeper" to listOf(value))),
          "names" to setOf(value),
        )
      for ((field, holder) in cases) {
        val message = assertThrows(IllegalArgumentException::class.java) { values { literal(field, holder) } }.message!!
        assertTrue(
          message.startsWith("ValuesOperator argument $field: holds a ${value.javaClass.name}, which JSON has no form for"),
          message,
        )
      }
    }
    // A whole argument of a field that is not declared as that type is refused too.
    assertTrue(
      assertThrows(IllegalArgumentException::class.java) {
        values { literal("anything", Duration.ofSeconds(1)) }
      }.message!!.contains("declared as java.time.Duration"),
    )
    assertTrue(
      assertThrows(IllegalArgumentException::class.java) {
        values { literal("wait", Instant.EPOCH) }
      }.message!!.contains("holds a java.time.Instant"),
    )
    // A bean is refused when it holds one, even where it holds it in a field of its own.
    assertTrue(
      assertThrows(IllegalArgumentException::class.java) {
        values { literal("anything", HoldsDuration()) }
      }.message!!.contains("java.time.Duration"),
    )
  }

  @Test
  @DisplayName("Should refuse a duration or a time used as a map key, at any depth")
  fun shouldRefuseTemporalMapKeys() {
    val keyed = linkedMapOf<Any, Any?>(Duration.ofSeconds(1) to "x")
    val deep = linkedMapOf<String, Any?>("a" to listOf(linkedMapOf<Any, Any?>(Instant.EPOCH to 1L)))
    for (holder in listOf(keyed, deep, listOf(keyed))) {
      val message = assertThrows(IllegalArgumentException::class.java) { values { literal("anything", holder) } }.message!!
      assertTrue(message.startsWith("ValuesOperator argument anything: holds a java.time."), message)
    }
  }

  @Test
  @DisplayName("Should refuse a structure nested too deeply to check, and not let a deep duration pass")
  fun shouldRefuseTooDeepNesting() {
    var nested: Any? = Duration.ofSeconds(1)
    repeat(100_000) { nested = listOf(nested) }

    val message = assertThrows(IllegalArgumentException::class.java) { values { literal("anything", nested) } }.message!!

    assertTrue(message.startsWith("ValuesOperator argument anything: "), message)
  }

  @Test
  @DisplayName("Should not refuse what Jackson would not write: an ignored field, a transient one, a custom serializer, a JsonValue")
  fun shouldAcceptWhatJacksonWritesWithoutTheTime() {
    val dag = DagDef("d")
    dag.task(
      "v",
      values {
        literal(
          "items",
          listOf(HoldsIgnoredDuration(), HoldsTransientDuration(), CustomSerializedDuration(), ValueClass(Duration.ofSeconds(5))),
        )
      },
    )

    val value = (task(dag, "v")["_operator_kwargs"] as List<*>).map { it as Map<*, *> }.single()["value"]

    assertEquals(
      listOf(mapOf("kept" to "kept"), mapOf("kept" to "kept"), mapOf("span" to "90s"), "5s"),
      value,
    )
  }

  @Test
  @DisplayName("Should fail cleanly on a map or a list that holds itself, directly or through another")
  fun shouldRefuseCycles() {
    val selfMap = linkedMapOf<String, Any?>().also { it["me"] = it }
    val selfList = arrayListOf<Any?>().also { it.add(it) }
    val first = linkedMapOf<String, Any?>()
    val second = linkedMapOf<String, Any?>("first" to first)
    first["second"] = second
    for ((field, cycle) in listOf("labels" to selfMap, "items" to selfList, "anything" to first, "names" to setOf(selfMap))) {
      val message = assertThrows(IllegalArgumentException::class.java) { values { literal(field, cycle) } }.message!!
      assertTrue(message.startsWith("ValuesOperator argument $field: "), message)
    }
  }

  @Test
  @DisplayName("Should keep a checked copy of an argument, so a list the author changes later does not change the Dag")
  fun shouldCopyWhenGiven() {
    val items = arrayListOf<Any?>("a")
    val labels = linkedMapOf<String, Any?>("k" to arrayListOf<Any?>(1L))
    val built =
      values {
        literal("items", items)
        literal("labels", labels)
      }
    items += "b"
    (labels["k"] as MutableList<Any?>) += 2L
    val dag = DagDef("d").also { it.task("v", built) }

    val kwargs = task(dag, "v")["_operator_kwargs"] as List<*>

    assertEquals(listOf("a"), (kwargs[0] as Map<*, *>)["value"])
    assertEquals(mapOf("k" to listOf(1L)), (kwargs[1] as Map<*, *>)["value"])
  }

  @Test
  @DisplayName("Should refuse what a build cannot take, with the texts of the Dag build")
  fun shouldRefuseWhatBuildCannotTake() {
    assertEquals(
      "EchoOperator needs the argument text; set it with .text(...)",
      assertThrows(IllegalArgumentException::class.java) { echo { } }.message,
    )
    assertEquals(
      "EchoOperator has no argument 'nope'; it takes 'text', 'wait', 'since', 'until', 'items', 'labels', 'count', 'note', 'anything'",
      assertThrows(IllegalArgumentException::class.java) { echo { literal("nope", 1) } }.message,
    )
    val upstream =
      DagDef(
        "d",
      ).task("u", OperatorBuilder.of<String>(OperatorFixtures.MinimalOperator::class.java, "MinimalOperator").build())
    assertEquals(
      "EchoOperator argument count takes the result of task 'u', but only a templated argument can take a task result",
      assertThrows(IllegalArgumentException::class.java) {
        echo {
          literal("text", "x")
          resultOf("count", upstream)
        }
      }.message,
    )
    assertTrue(
      assertThrows(IllegalArgumentException::class.java) {
        echo { literal("text", ByteArray(1)) }
      }.message!!.startsWith("EchoOperator argument text: "),
    )
    assertTrue(
      assertThrows(IllegalArgumentException::class.java) {
        echo { literal("text", Any()) }
      }.message!!.startsWith("EchoOperator argument text: "),
    )
  }

  @Test
  @DisplayName("Should refuse the result of a task of another type, as javac does for a typed handle")
  fun shouldRefuseAResultOfAnotherType() {
    val dag = DagDef("d")
    val number = dag.task("n", OperatorBuilder.of<Int>(OperatorFixtures.ShapesOperator::class.java, "ShapesOperator").build())
    val nothing = dag.task("v", OperatorBuilder.of<Void>(OperatorFixtures.VoidOperator::class.java, "VoidOperator").build())

    @Suppress("UNCHECKED_CAST")
    val asString = number as Arg<String>
    for (producer in listOf(asString, nothing as Arg<String>)) {
      val message = assertThrows(IllegalArgumentException::class.java) { echo { resultOf("text", producer) } }.message!!
      assertTrue(message.startsWith("EchoOperator argument text takes the result of task '"), message)
      assertTrue(message.endsWith("but the field is a String"), message)
    }
    echo {
      literal("text", "x")
      resultOf("anything", number)
    }
  }

  @Test
  @DisplayName("Should refuse the result of a mapped task, which runs more than once")
  fun shouldRefuseAMappedProducer() {
    val dag = DagDef("d")
    val mapped = dag.task("m", OperatorBuilder.of<String>(OperatorFixtures.MinimalOperator::class.java, "MinimalOperator").build())
    mapped.def.let { def ->
      def.mapped =
        org.apache.airflow.sdk
          .MappedSpec(emptyList())
    }

    val message = assertThrows(IllegalArgumentException::class.java) { echo { resultOf("text", mapped) } }.message
    assertEquals("EchoOperator argument text takes the result of task 'm', which runs more than once", message)
  }

  @Test
  @DisplayName("Should refuse the result of a loop body task from outside the loop, and take it inside the loop")
  fun shouldRefuseALoopBodyResultFromOutside() {
    fun dagWith(readerInside: Boolean): DagDef {
      val dag = DagDef("d")
      val loop = dag.loop("l", 2)
      val produce =
        loop.task(
          "produce",
          OperatorBuilder.of<String>(OperatorFixtures.MinimalOperator::class.java, "MinimalOperator").build(),
        )
      if (readerInside) {
        loop.task("read", echo { resultOf("text", produce) }).also { produce.before(it) }
      } else {
        dag.task("read", echo { resultOf("text", produce) })
      }
      return dag
    }

    Bundle(listOf(dagWith(readerInside = true)))
    val message = assertThrows(IllegalArgumentException::class.java) { Bundle(listOf(dagWith(readerInside = false))) }.message
    assertEquals(
      "Argument 'text' of task 'read' takes the result of 'l.produce', which runs more than once, in Dag 'd'",
      message,
    )
  }

  @Test
  @DisplayName("Should prefix the id of an operator task in a task group, and refuse a repeated id")
  fun shouldPrefixTheIdInAGroup() {
    val dag = DagDef("d")
    val minimal = OperatorBuilder.of<String>(OperatorFixtures.MinimalOperator::class.java, "MinimalOperator")
    val group = dag.taskGroup("g")
    group.task("m", minimal.build())

    assertEquals("g.m", task(dag, "g.m")["task_id"])
    assertEquals(
      "Tasks in Dag have duplicate ID: g.m",
      assertThrows(IllegalArgumentException::class.java) { group.task("m", minimal.build()) }.message,
    )
    // One OperatorTask added twice under two ids shares nothing.
    val shared = minimal.build()
    dag.task("one", shared)
    dag.task("two", shared)
    assertNotNull(task(dag, "two"))
  }

  @Test
  @DisplayName("Should write do_xcom_push false and the queue of the Dag for an operator task")
  fun shouldWriteTheTaskSettings() {
    val dag = DagDef("d").config("queue", "java")
    dag
      .task(
        "m",
        OperatorBuilder.of<String>(OperatorFixtures.MinimalOperator::class.java, "MinimalOperator").build(),
      ).config("do_xcom_push", false)

    val written = task(dag, "m")

    assertEquals(false, written["do_xcom_push"])
    assertEquals("java", written["queue"])
  }

  @Test
  @DisplayName("Should refuse an operator task that is not what a generated binding builds")
  fun shouldRefuseAForeignOperatorTask() {
    val foreign = object : OperatorTask<String> {}

    val message = assertThrows(IllegalArgumentException::class.java) { DagDef("d").task("t", foreign) }.message!!

    assertTrue(message.startsWith("Task 't' takes the OperatorTask that the build method of a generated binding returns"), message)
  }
}
