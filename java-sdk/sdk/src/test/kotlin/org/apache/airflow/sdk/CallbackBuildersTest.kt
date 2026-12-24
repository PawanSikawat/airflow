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

import org.apache.airflow.sdk.deadline.Deadlines
import org.apache.airflow.sdk.python.Python
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.math.BigDecimal
import java.math.BigInteger
import java.time.Duration
import java.time.OffsetDateTime
import java.time.ZoneOffset

private fun message(block: () -> Unit): String? = assertThrows(IllegalArgumentException::class.java, block).message

private val NOOP = Callback { _, _ -> }

class PythonCallbackRefTest {
  @Test
  @DisplayName("a callback reference is its kind, path and encoded arguments, and no executor unless one is given")
  fun form() {
    assertEquals(
      mapOf("kind" to "python_sync", "path" to "my_plugin.alerts.notify", "kwargs" to mapOf("channel" to "#ops")),
      Python.callbackRef("my_plugin.alerts.notify", mapOf("channel" to "#ops")).form(),
    )
    assertEquals(
      mapOf("kind" to "python_sync", "path" to "a.b", "kwargs" to emptyMap<String, Any?>(), "executor" to "CeleryExecutor"),
      Python.callbackRef("a.b", emptyMap<String, Any?>(), "CeleryExecutor").form(),
    )
  }

  @Test
  @DisplayName("an async callback reference is its kind, path and arguments, and no queue unless one is given")
  fun asyncForm() {
    assertEquals(
      mapOf("kind" to "python_async", "path" to "a.b", "kwargs" to mapOf("n" to 1)),
      Python.asyncCallbackRef("a.b", mapOf("n" to 1)).form(),
    )
    assertEquals(
      mapOf("kind" to "python_async", "path" to "a.b", "kwargs" to emptyMap<String, Any?>(), "queue" to "default"),
      Python.asyncCallbackRef("a.b", emptyMap<String, Any?>(), "default").form(),
    )
  }

  @Test
  @DisplayName("a deadline reference is its kind, path and arguments, and takes the name context")
  fun referenceForm() {
    assertEquals(
      mapOf("kind" to "python", "path" to "my_plugin.deadlines.Landed", "kwargs" to mapOf("context" to 1, "batch" to "eu")),
      Python.deadlineReferenceRef("my_plugin.deadlines.Landed", mapOf("context" to 1, "batch" to "eu")).form,
    )
  }

  @Test
  @DisplayName("a path is stripped, and a single name passes, as in Python")
  fun pathsAccepted() {
    assertEquals("a.b", Python.callbackRef("a.b", emptyMap<String, Any?>()).path)
    assertEquals("a.b", Python.callbackRef(" a.b ", emptyMap<String, Any?>()).path)
    assertEquals("a.b", Python.callbackRef("\ta.b\n", emptyMap<String, Any?>()).path)
    assertEquals("a", Python.callbackRef("a", emptyMap<String, Any?>()).path)
    assertEquals("_a1.B_2.c", Python.asyncCallbackRef("_a1.B_2.c", emptyMap<String, Any?>()).path)
    assertEquals("a", Python.asyncCallbackRef(" a ", emptyMap<String, Any?>()).path)
    assertEquals("a.B", Python.deadlineReferenceRef(" a.B", emptyMap<String, Any?>()).form["path"])
  }

  @Test
  @DisplayName("a path that is not names joined by dots is refused with the way out, as typed")
  fun pathsRefused() {
    listOf("", "  ", "a..b", ".a", "a.", "1a.b", "a-b.c", "a b.c", "a\tb.c", "ü.b", "a.ü", "a.b()", "a/b").forEach { path ->
      assertEquals(
        "Python.callbackRef needs the import path of a Python callback, such as \"my_plugin.alerts.notify\", not \"$path\"",
        message { Python.callbackRef(path, emptyMap<String, Any?>()) },
        "path \"$path\"",
      )
    }
    assertEquals(
      "Python.asyncCallbackRef needs the import path of a Python callback, such as \"my_plugin.alerts.notify\", not \"my plugin\"",
      message { Python.asyncCallbackRef("my plugin", emptyMap<String, Any?>()) },
    )
    assertEquals(
      "Python.deadlineReferenceRef needs the import path of a Python deadline reference, such as \"my_plugin.deadlines.Landed\", " +
        "not \"a..b\"",
      message { Python.deadlineReferenceRef("a..b", emptyMap<String, Any?>()) },
    )
  }

  @Test
  @DisplayName("the name context is reserved at the top level of a callback's arguments, and not in a nested one")
  fun contextName() {
    val expected = "arguments cannot use the name \"context\", which Airflow passes the context in"
    assertEquals("Python.callbackRef $expected", message { Python.callbackRef("a.b", mapOf("context" to 1)) })
    assertEquals("Python.asyncCallbackRef $expected", message { Python.asyncCallbackRef("a.b", mapOf("context" to 1)) })
    assertEquals(
      mapOf("x" to mapOf("__type" to "dict", "__var" to mapOf("context" to 1))),
      Python.callbackRef("a.b", mapOf("x" to mapOf("context" to 1))).kwargs,
    )
  }

  @Test
  @DisplayName("arguments are encoded as Python needs them, with a refused value named by its position")
  fun kwargsEncoded() {
    val when1 = OffsetDateTime.of(2026, 12, 31, 0, 0, 0, 0, ZoneOffset.UTC)
    val kwargs = Python.callbackRef("a.b", mapOf("when" to when1, "every" to Duration.ofSeconds(90), "tags" to listOf("a", null))).kwargs

    assertEquals(
      mapOf(
        "every" to mapOf("__type" to "timedelta", "__var" to 90.0),
        "tags" to listOf("a", null),
        "when" to mapOf("__type" to "datetime", "__var" to when1.toEpochSecond().toDouble()),
      ),
      kwargs,
    )
    assertEquals(
      "Python.callbackRef: kwargs[\"x\"] holds NaN",
      message { Python.callbackRef("a.b", mapOf("x" to Double.NaN)) },
    )
    assertEquals(
      "Python.callbackRef: kwargs[\"x\"][1] holds a java.math.BigDecimal, which JSON cannot hold exactly; use an Int, a " +
        "Long, a Double or a BigInteger that fits a Long, or a String to keep the digits",
      message { Python.callbackRef("a.b", mapOf("x" to listOf(1, BigDecimal.ONE))) },
    )
  }

  @Test
  @DisplayName("every number type survives, a BigInteger that fits a Long is written as one, and a larger one is refused")
  fun numbers() {
    val kwargs =
      Python
        .callbackRef(
          "a.b",
          mapOf("l" to 1L, "f" to 1.5f, "d" to 2.5, "i" to 3, "b" to BigInteger.TEN, "n" to null),
        ).kwargs

    assertEquals(mapOf("b" to 10L, "d" to 2.5, "f" to 1.5, "i" to 3, "l" to 1L, "n" to null), kwargs)
    assertTrue(
      message { Python.callbackRef("a.b", mapOf("x" to BigInteger.TWO.pow(70))) }!!.startsWith("Python.callbackRef: kwargs[\"x\"]"),
    )
  }

  @Test
  @DisplayName("a cycle, a lone surrogate in a key or a value, and an object of another type are refused")
  fun refused() {
    val cycle = mutableMapOf<String, Any?>()
    cycle["self"] = cycle

    assertEquals(
      "Python.callbackRef: kwargs[\"c\"][\"self\"] refers back to itself, so it cannot be sent",
      message { Python.callbackRef("a.b", mapOf("c" to cycle)) },
    )
    assertTrue(message { Python.callbackRef("a.b", mapOf("x" to "\ud800")) }!!.contains("holds a lone surrogate"))
    assertEquals(
      "Python.callbackRef: kwargs has a key that holds a lone surrogate, which has no UTF-8 encoding and would be stored as `?`",
      message { Python.callbackRef("a.b", mapOf("\ud800" to "x")) },
    )
    mapOf<String, () -> Unit>(
      "timetableRef" to { Python.timetableRef("a.b", mapOf("\ud800" to "x")) },
      "partitionMapperRef" to { Python.partitionMapperRef("a.b", mapOf("\ud800" to "x")) },
      "triggerRef" to { Python.triggerRef("a.b", mapOf("\ud800" to "x")) },
      "triggerRef with a queue" to { Python.triggerRef("a.b", mapOf("\ud800" to "x"), "q") },
      "asyncCallbackRef" to { Python.asyncCallbackRef("a.b", mapOf("\ud800" to "x")) },
    ).forEach { (name, call) ->
      assertTrue(message(call)!!.contains("kwargs has a key that holds a lone surrogate"), name)
    }
    assertTrue(message { Python.callbackRef("a.b", mapOf("x" to Object())) }!!.contains("which a Python reference cannot take"))
  }

  @Test
  @DisplayName("the arguments are copied when the reference is built, so a later write to the map changes nothing")
  fun copied() {
    val source = mutableMapOf<String, Any?>("a" to 1, "nested" to mutableMapOf("k" to "v"))
    val callback = Python.callbackRef("a.b", source)
    val before = callback.form()

    source["a"] = 2
    source["extra"] = true
    @Suppress("UNCHECKED_CAST")
    (source["nested"] as MutableMap<String, Any?>)["k"] = "changed"

    assertEquals(before, callback.form())
  }

  @Test
  @DisplayName("the arguments are written in code point order whatever order they came in, and one map may serve two references")
  fun determinism() {
    val keys = (1..50).map { "key$it" } + listOf("😀", "Ａ", "b", "B")
    val forward = LinkedHashMap<String, Any?>().also { map -> keys.forEach { map[it] = 1 } }
    val backward = LinkedHashMap<String, Any?>().also { map -> keys.reversed().forEach { map[it] = 1 } }
    val shared = mapOf("shared" to true)

    val first =
      Python
        .callbackRef("a.b", forward)
        .kwargs.keys
        .toList()

    assertEquals(
      first,
      Python
        .callbackRef("a.b", backward)
        .kwargs.keys
        .toList(),
    )
    assertEquals(
      first,
      Python
        .callbackRef("a.b", java.util.Map.copyOf(forward))
        .kwargs.keys
        .toList(),
    )
    assertEquals(keys.size, first.size)
    assertEquals(first.sortedWith { a, b -> compareCodePoints(a, b) }, first)
    assertEquals(Python.callbackRef("x.y", shared).kwargs, Python.callbackRef("z.w", shared).kwargs)
  }

  private fun compareCodePoints(
    a: String,
    b: String,
  ): Int {
    val left = a.codePoints().toArray()
    val right = b.codePoints().toArray()
    for (i in 0 until minOf(left.size, right.size)) if (left[i] != right[i]) return left[i].compareTo(right[i])
    return left.size.compareTo(right.size)
  }

  @Test
  @DisplayName("an executor or a queue is a name: blank is refused, unset is none")
  fun executorAndQueue() {
    assertEquals("Python.callbackRef executor must not be blank", message { Python.callbackRef("a.b", emptyMap<String, Any?>(), "") })
    assertEquals("Python.callbackRef executor must not be blank", message { Python.callbackRef("a.b", emptyMap<String, Any?>(), "  ") })
    assertEquals(
      "Python.asyncCallbackRef queue must not be blank",
      message { Python.asyncCallbackRef("a.b", emptyMap<String, Any?>(), " ") },
    )
    assertTrue(message { Python.callbackRef("a.b", emptyMap<String, Any?>(), "x\ud800") }!!.contains("lone surrogate"))
    assertTrue(message { Python.asyncCallbackRef("a.b", emptyMap<String, Any?>(), "\udc00") }!!.contains("lone surrogate"))
    assertEquals(null, Python.callbackRef("a.b", emptyMap<String, Any?>()).executor)
    assertEquals(null, Python.asyncCallbackRef("a.b", emptyMap<String, Any?>()).queue)
  }
}

class DeadlinesTest {
  @Test
  @DisplayName("the built-in references are their kinds, with the run counts only when given")
  fun builtIns() {
    assertEquals(mapOf("kind" to "dag_run_logical_date"), Deadlines.dagRunLogicalDate().form)
    assertEquals(mapOf("kind" to "dag_run_queued_at"), Deadlines.dagRunQueuedAt().form)
    assertEquals(mapOf("kind" to "average_runtime"), Deadlines.averageRuntime().form)
    assertEquals(mapOf("kind" to "average_runtime", "max_runs" to 5), Deadlines.averageRuntime(5).form)
    assertEquals(mapOf("kind" to "average_runtime", "max_runs" to 5, "min_runs" to 2), Deadlines.averageRuntime(5, 2).form)
    assertEquals(mapOf("kind" to "average_runtime", "max_runs" to 2, "min_runs" to 5), Deadlines.averageRuntime(2, 5).form)
  }

  @Test
  @DisplayName("a run count below 1 is refused, and a min above the max is not")
  fun runCounts() {
    assertEquals("Deadlines.averageRuntime maxRuns must be 1 or more, not 0", message { Deadlines.averageRuntime(0) })
    assertEquals("Deadlines.averageRuntime maxRuns must be 1 or more, not -1", message { Deadlines.averageRuntime(-1, 1) })
    assertEquals("Deadlines.averageRuntime minRuns must be 1 or more, not 0", message { Deadlines.averageRuntime(5, 0) })
    assertEquals("Deadlines.averageRuntime minRuns must be 1 or more, not -3", message { Deadlines.averageRuntime(5, -3) })
  }

  @Test
  @DisplayName("a fixed time is written in UTC with six fractional digits and an offset, with nanoseconds truncated")
  fun fixedDatetime() {
    fun at(value: String) = Deadlines.fixedDatetime(OffsetDateTime.parse(value)).form["at"]

    assertEquals("2026-12-31T00:00:00.000000+00:00", at("2026-12-31T00:00:00Z"))
    assertEquals("2026-12-30T18:30:00.000000+00:00", at("2026-12-31T00:00:00+05:30"))
    assertEquals("2026-12-31T08:00:00.000000+00:00", at("2026-12-31T00:00:00-08:00"))
    assertEquals("2026-12-31T00:00:00.123456+00:00", at("2026-12-31T00:00:00.123456789Z"))
    assertEquals("1850-01-01T00:00:00.000001+00:00", at("1850-01-01T00:00:00.000001Z"))
    assertEquals("0001-01-01T00:00:00.000000+00:00", at("0001-01-01T00:00:00Z"))
    assertEquals("9999-12-31T23:59:59.999984+00:00", at("9999-12-31T23:59:59.999984999Z"))
    assertEquals(
      mapOf("kind" to "fixed_datetime", "at" to "2026-12-31T00:00:00.000000+00:00"),
      Deadlines.fixedDatetime(OffsetDateTime.parse("2026-12-31T00:00:00Z")).form,
    )
  }

  @Test
  @DisplayName("the last microseconds of the year 9999 are refused, since Airflow stores the time as a float that rounds them to 10000")
  fun fixedDatetimeFloatRange() {
    val refusal =
      "Deadlines.fixedDatetime cannot take 9999-12-31T23:59:59.999985Z: Airflow stores the time as a float number of " +
        "seconds, which rounds the last microseconds of the year 9999 up to the year 10000, and the Dag processor then cannot " +
        "load it. The last time it takes is 9999-12-31T23:59:59.999984Z"

    assertEquals(refusal, message { Deadlines.fixedDatetime(OffsetDateTime.parse("9999-12-31T23:59:59.999985Z")) })
    assertEquals(
      refusal.replace("59.999985Z:", "59.999999999Z:"),
      message { Deadlines.fixedDatetime(OffsetDateTime.parse("9999-12-31T23:59:59.999999999Z")) },
    )
    assertEquals(
      refusal,
      message { Deadlines.fixedDatetime(OffsetDateTime.parse("9999-12-31T22:59:59.999985-01:00")) },
    )
  }

  @Test
  @DisplayName("a time outside the years 1 to 9999 in UTC is refused with the time as UTC")
  fun fixedDatetimeRange() {
    assertEquals(
      "Deadlines.fixedDatetime takes a time from the year 1 to 9999 in UTC, not 0000-12-31T23:59:59Z",
      message { Deadlines.fixedDatetime(OffsetDateTime.parse("0000-12-31T23:59:59Z")) },
    )
    assertEquals(
      "Deadlines.fixedDatetime takes a time from the year 1 to 9999 in UTC, not +10000-01-01T00:00Z",
      message { Deadlines.fixedDatetime(OffsetDateTime.parse("+10000-01-01T00:00:00Z")) },
    )
    // The year is that of the UTC instant, not of the offset the author typed.
    assertEquals(
      "Deadlines.fixedDatetime takes a time from the year 1 to 9999 in UTC, not 0000-12-31T23:00Z",
      message { Deadlines.fixedDatetime(OffsetDateTime.parse("0001-01-01T00:00:00+01:00")) },
    )
    assertEquals(
      "9999-12-31T23:00:00.000000+00:00",
      Deadlines.fixedDatetime(OffsetDateTime.parse("+10000-01-01T00:00:00+01:00")).form["at"],
    )
  }
}

class DeadlineAlertTest {
  private val reference = Deadlines.dagRunQueuedAt()

  @Test
  @DisplayName("an alert holds its name, reference, interval and callback, and an empty name is no name")
  fun holds() {
    val python = Python.callbackRef("a.b", emptyMap<String, Any?>())
    val named = DeadlineAlert("sla", reference, Duration.ofHours(1), python)

    assertEquals("sla", named.name)
    assertEquals(3600.0, named.intervalSeconds())
    assertTrue(named.callback === python)
    assertEquals(null, DeadlineAlert(reference, Duration.ZERO, python).name)
    assertEquals(null, DeadlineAlert("", reference, Duration.ZERO, python).name)
  }

  @Test
  @DisplayName("an interval is written in seconds with its fraction, from zero to the longest a Python timedelta holds")
  fun intervals() {
    val python = Python.asyncCallbackRef("a.b", emptyMap<String, Any?>())

    assertEquals(0.0, DeadlineAlert(reference, Duration.ZERO, python).intervalSeconds())
    assertEquals(1.5, DeadlineAlert(reference, Duration.ofMillis(1500), python).intervalSeconds())
    assertEquals(1e-9, DeadlineAlert(reference, Duration.ofNanos(1), python).intervalSeconds())
    assertEquals(86_399_999_999_999.0, DeadlineAlert(reference, Duration.ofSeconds(86_399_999_999_999L), python).intervalSeconds())
    assertEquals(
      86_399_999_999_999.984375,
      DeadlineAlert(reference, Duration.ofSeconds(86_399_999_999_999L, 991_000_000), python).intervalSeconds(),
    )
  }

  @Test
  @DisplayName("a negative interval is refused with the reason, by the alert's name, or without one")
  fun negative() {
    val python = Python.callbackRef("a.b", emptyMap<String, Any?>())

    assertEquals(
      "Deadline alert 'sla' has a negative interval (PT-30M), which Airflow's Dag processor does not accept for a Lang SDK Dag; " +
        "Python allows it",
      message { DeadlineAlert("sla", reference, Duration.ofMinutes(-30), python) },
    )
    assertEquals(
      "A deadline alert has a negative interval (PT-0.000000001S), which Airflow's Dag processor does not accept for a Lang SDK Dag; " +
        "Python allows it",
      message { DeadlineAlert(reference, Duration.ofNanos(-1), python) },
    )
  }

  @Test
  @DisplayName("an interval a Python timedelta cannot hold, or that Airflow reads as one it cannot hold, is refused")
  fun tooLarge() {
    val python = Python.callbackRef("a.b", emptyMap<String, Any?>())

    assertEquals(
      "Deadline alert 'sla' has an interval too large for a Python timedelta",
      message { DeadlineAlert("sla", reference, Duration.ofSeconds(Long.MAX_VALUE), python) },
    )
    assertEquals(
      "A deadline alert has an interval too large for a Python timedelta",
      message { DeadlineAlert(reference, Duration.ofSeconds(86_400_000_000_000L), python) },
    )
    // The seconds are written as a double, so an interval within 8 milliseconds of the longest rounds up to 86400000000000.
    assertEquals(
      "A deadline alert has an interval too large for a Python timedelta",
      message { DeadlineAlert(reference, Duration.ofSeconds(86_399_999_999_999L, 993_000_000), python) },
    )
    assertEquals(
      "A deadline alert has an interval too large for a Python timedelta",
      message { DeadlineAlert(reference, Duration.ofSeconds(86_399_999_999_999L, 999_999_999), python) },
    )
  }

  @Test
  @DisplayName("a name with a lone surrogate is refused")
  fun surrogate() {
    assertEquals(
      "DeadlineAlert name holds a lone surrogate, which has no UTF-8 encoding and would be stored as `?`",
      message { DeadlineAlert("\ud800", reference, Duration.ZERO, NOOP) },
    )
  }

  @Test
  @DisplayName("a deadline alert names an alert that has no name by its position")
  fun label() {
    assertEquals("deadline alert 'sla'", DeadlineAlert("sla", reference, Duration.ZERO, NOOP).label(3))
    assertEquals("deadline alert 3", DeadlineAlert(reference, Duration.ZERO, NOOP).label(3))
  }
}

private fun topLevelFunction(
  context: CallbackContext,
  client: Client,
) {}

object KotlinReports {
  @JvmStatic
  fun escalate(
    context: CallbackContext,
    client: Client,
  ) {}
}

/** What a Kotlin author passes to an alert: the Kotlin compiler wraps each of them in a method with a dollar sign. */
class KotlinCallerNamesTest {
  private fun refusedName(callback: Callback): String {
    val text = message { sdkFunctionPath(callback, "deadline alert 'sla'") }!!
    val match =
      Regex(
        "The callback of deadline alert 'sla' is the compiler-generated function '([^']+)', which the runtime cannot find by name. " +
          "Pass a static Java method reference such as Reports::escalate",
      ).matchEntire(text)
    assertTrue(match != null, text)
    return match!!.groupValues[1]
  }

  @Test
  @DisplayName("a Kotlin lambda is refused as a compiler-generated function")
  fun kotlinLambda() {
    assertTrue('$' in refusedName(Callback { _, _ -> }))
    assertTrue('$' in refusedName(NOOP))
  }

  @Test
  @DisplayName("a Kotlin top-level function reference is refused as a compiler-generated function")
  fun topLevel() {
    assertTrue('$' in refusedName(Callback(::topLevelFunction)))
  }

  @Test
  @DisplayName("a reference to a @JvmStatic method of a Kotlin object is refused as a compiler-generated function")
  fun jvmStatic() {
    assertTrue('$' in refusedName(Callback(KotlinReports::escalate)))
  }

  @Test
  @DisplayName("a reference to a Java static method written in Kotlin is refused as a compiler-generated function")
  fun javaStaticFromKotlin() {
    assertTrue('$' in refusedName(Callback(CallbackFixtures::escalate)))
  }

  @Test
  @DisplayName("an anonymous object has no name to read")
  fun anonymousObject() {
    val callback =
      object : Callback {
        override fun call(
          context: CallbackContext,
          client: Client,
        ) {}
      }

    assertTrue(message { sdkFunctionPath(callback, "deadline alert 0") }!!.startsWith("The callback of deadline alert 0 is not a lambda"))
  }
}
