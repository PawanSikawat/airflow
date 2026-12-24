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

import org.apache.airflow.sdk.internal.MapperImpl
import org.apache.airflow.sdk.internal.TimetableImpl
import org.apache.airflow.sdk.python.Python
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.math.BigDecimal
import java.math.BigInteger
import java.time.Duration
import java.time.Instant
import java.time.LocalDateTime
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.Optional
import java.util.concurrent.atomic.AtomicInteger

private fun message(block: () -> Unit): String? = assertThrows(IllegalArgumentException::class.java, block).message

private const val ACCEPTED =
  "pass a String, a Number, a Boolean, null, a List, a Map, an Instant, an OffsetDateTime, a Duration or an AssetExpression"

enum class Color { RED }

private fun kwargsOf(vararg pairs: Pair<String, Any?>): Map<String, Any?> {
  val form = (Python.timetableRef("my_plugin.timetables.Workday", mapOf(*pairs)) as TimetableImpl).wire as Map<*, *>
  @Suppress("UNCHECKED_CAST")
  return form["__kwargs"] as Map<String, Any?>
}

class PythonRefTest {
  @Test
  @DisplayName("a timetable reference is the class path with its arguments encoded")
  fun timetableRef() {
    val timetable = Python.timetableRef("my_plugin.timetables.Workday", mapOf("holidays" to "us")) as TimetableImpl

    assertEquals(mapOf("__type" to "my_plugin.timetables.Workday", "__kwargs" to mapOf("holidays" to "us")), timetable.wire)
  }

  @Test
  @DisplayName("a partition mapper reference is the class path with its arguments encoded")
  fun mapperRef() {
    val mapper = Python.partitionMapperRef("my_plugin.mappers.FiscalQuarter", mapOf("start_month" to 4)) as MapperImpl

    assertEquals(mapOf("__type" to "my_plugin.mappers.FiscalQuarter", "__kwargs" to mapOf("start_month" to 4)), mapper.form)
  }

  @Test
  @DisplayName("a trigger reference has a classpath and kwargs, and a queue only when one is given")
  fun triggerRef() {
    val form = { trigger: Trigger -> AssetWatcher("w", trigger).form()["trigger"] }

    assertEquals(
      mapOf("classpath" to "my_plugin.triggers.FileTrigger", "kwargs" to mapOf("path" to "/data")),
      form(Python.triggerRef("my_plugin.triggers.FileTrigger", mapOf("path" to "/data"))),
    )
    assertEquals(
      mapOf("classpath" to "my_plugin.triggers.FileTrigger", "kwargs" to emptyMap<String, Any?>(), "queue" to "default"),
      form(Python.triggerRef("my_plugin.triggers.FileTrigger", emptyMap<String, Any?>(), "default")),
    )
    assertEquals(
      mapOf("classpath" to "my_plugin.triggers.FileTrigger", "kwargs" to emptyMap<String, Any?>()),
      form(Python.triggerRef("my_plugin.triggers.FileTrigger", emptyMap<String, Any?>(), "")),
    )
  }

  @Test
  @DisplayName("a path that is blank, undotted or holds a space is not an import path")
  fun paths() {
    listOf("", "x", " a.b", "a b.c", "a..b", ".a.b", "a.b.", "1a.b").forEach { path ->
      assertEquals(
        "Python.timetableRef: path \"$path\" is not the import path of a Python class, such as \"my_plugin.timetables.Workday\"",
        message { Python.timetableRef(path, emptyMap<String, Any?>()) },
      )
    }
    assertEquals(
      "Python.triggerRef: path \"x\" is not the import path of a Python class, such as \"my_plugin.triggers.OrdersQueueTrigger\"",
      message { Python.triggerRef("x", emptyMap<String, Any?>()) },
    )
    Python.timetableRef("a.b", emptyMap<String, Any?>())
    Python.timetableRef("_a.b_1.C", emptyMap<String, Any?>())
  }

  @Test
  @DisplayName("strings, booleans, null and numbers keep their value and their kind")
  fun scalars() {
    val kwargs =
      kwargsOf(
        "s" to "x",
        "b" to false,
        "n" to null,
        "i" to 1,
        "l" to Long.MAX_VALUE,
        "short" to 2.toShort(),
        "byte" to 3.toByte(),
        "f" to 1.5f,
        "d" to 2.0,
        "big" to BigInteger.valueOf(9),
      )

    assertEquals(
      mapOf(
        "b" to false,
        "big" to 9L,
        "byte" to 3.toByte(),
        "d" to 2.0,
        "f" to 1.5,
        "i" to 1,
        "l" to Long.MAX_VALUE,
        "n" to null,
        "s" to "x",
        "short" to 2.toShort(),
      ),
      kwargs,
    )
    assertEquals(Double::class.javaObjectType, kwargs["d"]!!.javaClass)
    assertEquals(Integer::class.javaObjectType, kwargs["i"]!!.javaClass)
  }

  @Test
  @DisplayName("a number that is not a Byte, Short, Int, Long, Float, Double or BigInteger is refused with what to use")
  fun refusedNumbers() {
    val use =
      "which JSON cannot hold exactly; use an Int, a Long, a Double or a BigInteger that fits a Long, " +
        "or a String to keep the digits"
    assertEquals(
      "Python.timetableRef: kwargs[\"dec\"] holds a java.math.BigDecimal, $use",
      message { kwargsOf("dec" to BigDecimal("0.25")) },
    )
    assertEquals(
      "Python.timetableRef: kwargs[\"list\"][0] holds a java.util.concurrent.atomic.AtomicInteger, $use",
      message { kwargsOf("list" to listOf(AtomicInteger(4))) },
    )
  }

  @Test
  @DisplayName("a list is written element by element, and a map as a dict in key order")
  fun collections() {
    val kwargs = kwargsOf("list" to listOf(1, listOf("a")), "map" to linkedMapOf("z" to 1, "a" to mapOf("k" to null)))

    assertEquals(listOf(1, listOf("a")), kwargs["list"])
    assertEquals(
      mapOf("__type" to "dict", "__var" to mapOf("a" to mapOf("__type" to "dict", "__var" to mapOf("k" to null)), "z" to 1)),
      kwargs["map"],
    )
    assertEquals(listOf("a", "z"), ((kwargs["map"] as Map<*, *>)["__var"] as Map<*, *>).keys.toList())
  }

  @Test
  @DisplayName("an unmodifiable view, List.of and Map.of are accepted, and the order of a HashMap does not matter")
  fun views() {
    val keys = (1..40).map { "k$it" }
    val hashed = kwargsOf("m" to HashMap(keys.associateWith { 1 }))
    val reversed = kwargsOf("m" to linkedMapOf(*keys.reversed().map { it to 1 }.toTypedArray()))

    assertEquals(hashed, reversed)
    assertEquals(keys.sorted(), (((hashed["m"] as Map<*, *>)["__var"]) as Map<*, *>).keys.toList())
    kwargsOf("a" to java.util.Collections.unmodifiableList(listOf(1)), "b" to java.util.Collections.unmodifiableMap(mapOf("k" to 1)))
    kwargsOf("a" to java.util.List.of(1, 2), "b" to java.util.Map.of("k", 1))
  }

  @Test
  @DisplayName("a date-time is its epoch seconds, a duration its seconds, and an asset its form")
  fun specials() {
    val kwargs =
      kwargsOf(
        "at" to OffsetDateTime.of(2026, 12, 24, 0, 0, 1, 500_000_000, ZoneOffset.ofHours(1)),
        "instant" to Instant.parse("2026-12-23T23:00:01.5Z"),
        "d" to Duration.ofMillis(1500),
        "neg" to Duration.ofSeconds(-3),
        "asset" to Asset("a", "u"),
      )

    assertEquals(mapOf("__type" to "datetime", "__var" to 1_798_066_801.5), kwargs["at"])
    assertEquals(kwargs["at"], kwargs["instant"])
    assertEquals(mapOf("__type" to "timedelta", "__var" to 1.5), kwargs["d"])
    assertEquals(mapOf("__type" to "timedelta", "__var" to -3.0), kwargs["neg"])
    assertEquals(formOf(Asset("a", "u")), kwargs["asset"])
    assertEquals(mapOf("__type" to "timedelta", "__var" to 0.0), kwargsOf("z" to Duration.ZERO)["z"])
  }

  @Test
  @DisplayName("a date outside the years 1 to 9999 is refused")
  fun yearRange() {
    kwargsOf(
      "a" to OffsetDateTime.of(1, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC),
      "b" to OffsetDateTime.of(9999, 12, 31, 23, 59, 59, 0, ZoneOffset.UTC),
    )
    assertEquals(
      "Python.timetableRef: kwargs[\"a\"] holds a date in the year 10000, but Python takes the years 1 to 9999",
      message { kwargsOf("a" to OffsetDateTime.of(10000, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC)) },
    )
    assertEquals(
      "Python.timetableRef: kwargs[\"a\"] holds a date in the year 0, but Python takes the years 1 to 9999",
      message { kwargsOf("a" to OffsetDateTime.of(0, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC)) },
    )
  }

  @Test
  @DisplayName("a value of another type is refused with the path to it")
  fun otherTypes() {
    val text = { type: String -> "Python.timetableRef: kwargs[\"a\"] holds $type, which a Python reference cannot take; $ACCEPTED" }

    assertEquals(text("java.lang.Thread"), message { kwargsOf("a" to Thread()) })
    assertEquals(text("java.time.LocalDateTime"), message { kwargsOf("a" to LocalDateTime.now()) })
    assertEquals(text("java.lang.Character"), message { kwargsOf("a" to 'c') })
    assertEquals(text("java.util.Optional"), message { kwargsOf("a" to Optional.of(1)) })
    assertEquals(text("org.apache.airflow.sdk.Color"), message { kwargsOf("a" to Color.RED) })
    assertEquals(text("java.util.HashSet"), message { kwargsOf("a" to hashSetOf(1)) })
    assertEquals(text("[I"), message { kwargsOf("a" to intArrayOf(1)) })
    assertEquals(
      "Python.timetableRef: kwargs[\"a\"][1][\"b\"] holds java.lang.Thread, which a Python reference cannot take; $ACCEPTED",
      message { kwargsOf("a" to listOf(1, mapOf("b" to Thread()))) },
    )
  }

  @Test
  @DisplayName("NaN, an infinite number and a number MessagePack cannot hold are refused")
  fun numbers() {
    assertEquals("Python.timetableRef: kwargs[\"a\"] holds NaN", message { kwargsOf("a" to Double.NaN) })
    assertEquals("Python.timetableRef: kwargs[\"a\"] holds NaN", message { kwargsOf("a" to Float.NaN) })
    assertEquals("Python.timetableRef: kwargs[\"a\"] holds an infinite number", message { kwargsOf("a" to Double.POSITIVE_INFINITY) })
    assertEquals("Python.triggerRef: kwargs[\"a\"] holds NaN", message { Python.triggerRef("a.b", mapOf("a" to Double.NaN)) })
    assertEquals(
      "Python.timetableRef: kwargs[\"a\"] holds a number MessagePack cannot hold",
      message {
        kwargsOf(
          "a" to BigInteger.TWO.pow(64),
        )
      },
    )
    kwargsOf("a" to BigInteger.valueOf(Long.MIN_VALUE))
  }

  @Test
  @DisplayName("a map with a key that is not a String, and a collection that holds itself, are refused")
  fun keysAndCycles() {
    assertEquals(
      "Python.timetableRef: kwargs[\"a\"] has a key of type Integer; keys must be Strings",
      message { kwargsOf("a" to mapOf(1 to "x")) },
    )
    val map = mutableMapOf<String, Any?>()
    map["self"] = map
    assertEquals(
      "Python.timetableRef: kwargs[\"a\"][\"self\"] refers back to itself, so it cannot be sent",
      message { kwargsOf("a" to map) },
    )
    val list = mutableListOf<Any?>()
    list.add(list)
    assertEquals("Python.timetableRef: kwargs[\"a\"][0] refers back to itself, so it cannot be sent", message { kwargsOf("a" to list) })
  }

  @Test
  @DisplayName("one map shared by two keys is encoded twice and is not a cycle")
  fun sharedMap() {
    val shared = mapOf("k" to 1)

    val kwargs = kwargsOf("a" to shared, "b" to shared)

    assertEquals(kwargs["a"], kwargs["b"])
  }

  @Test
  @DisplayName("an asset with watchers cannot be an argument, and one without can")
  fun assetWatchers() {
    val trigger = Python.triggerRef("my_plugin.triggers.FileTrigger", emptyMap<String, Any?>())
    val watched = Asset("a", "u").withWatchers(AssetWatcher("w", trigger))

    assertEquals(
      "Python.timetableRef: kwargs[\"a\"] is an asset with watchers; declare watchers on the asset a Dag uses",
      message { kwargsOf("a" to watched) },
    )
    assertEquals(
      "Python.timetableRef: kwargs[\"a\"] is an asset with watchers; declare watchers on the asset a Dag uses",
      message { kwargsOf("a" to Asset.all(Asset("x"), watched)) },
    )
    kwargsOf("a" to Asset.all(Asset("x"), AssetRef.byName("y")))
  }

  @Test
  @DisplayName("an asset watcher is written with its trigger, and a watched asset lists its watchers")
  fun watcherForm() {
    val trigger =
      Python.triggerRef(
        "airflow.providers.standard.triggers.file.FileDeleteTrigger",
        mapOf(
          "filepath" to "/tmp/incoming.csv",
          "poke_interval" to 2.0,
        ),
      )
    val asset = Asset.fromUri("file:///tmp/incoming.csv").withWatchers(AssetWatcher("incoming_file", trigger))

    assertEquals(
      listOf(
        mapOf(
          "name" to "incoming_file",
          "trigger" to
            mapOf(
              "classpath" to "airflow.providers.standard.triggers.file.FileDeleteTrigger",
              "kwargs" to mapOf("filepath" to "/tmp/incoming.csv", "poke_interval" to 2.0),
            ),
        ),
      ),
      formOf(asset)["watchers"],
    )
    assertEquals(
      Double::class.javaObjectType,
      ((formOf(asset)["watchers"] as List<*>)[0] as Map<*, *>)
        .let {
          (it["trigger"] as Map<*, *>)["kwargs"] as Map<*, *>
        }["poke_interval"]!!
        .javaClass,
    )
    assertEquals(null, formOf(Asset("a", "u"))["watchers"])
  }

  @Test
  @DisplayName("withWatchers returns a new asset, takes none or two watchers, and refuses an empty name")
  fun watcherErrors() {
    val trigger = Python.triggerRef("a.b", emptyMap<String, Any?>())
    val first = Asset("a", "u")

    val two = first.withWatchers(AssetWatcher("one", trigger), AssetWatcher("two", trigger))

    assertEquals(null, formOf(first)["watchers"])
    assertEquals(listOf("one", "two"), (formOf(two)["watchers"] as List<*>).map { (it as Map<*, *>)["name"] })
    assertEquals(null, formOf(first.withWatchers())["watchers"])
    assertEquals("AssetWatcher: name cannot be empty", message { AssetWatcher("", trigger) })
  }

  @Test
  @DisplayName("a blank watcher name is accepted, as Python accepts it, and a trigger that is not a Python reference is refused")
  fun watcherNameAndTrigger() {
    val trigger = Python.triggerRef("a.b", emptyMap<String, Any?>())
    val own = object : Trigger {}

    assertEquals(" ", AssetWatcher(" ", trigger).name)
    assertEquals(
      "AssetWatcher: a trigger takes the value of Python.triggerRef; ${own.javaClass.name} is not one",
      message { AssetWatcher("w", own) },
    )
    assertEquals("Asset: watcher 2 is null", message { Asset("a").withWatchers(AssetWatcher("w", trigger), null) })
    assertEquals("AssetWatcher: name cannot be null", message { AssetWatcher(null, trigger) })
    assertEquals("AssetWatcher: trigger cannot be null", message { AssetWatcher("w", null) })
  }

  @Test
  @DisplayName("a lone surrogate in a watcher name, a trigger queue or an argument is refused, since it would be stored as a question mark")
  fun loneSurrogates() {
    val refusal = "holds a lone surrogate, which has no UTF-8 encoding and would be stored as `?`"
    val trigger = Python.triggerRef("a.b", emptyMap<String, Any?>())

    assertEquals("AssetWatcher: name $refusal", message { AssetWatcher("w\uD800", trigger) })
    assertEquals("Python.triggerRef: queue $refusal", message { Python.triggerRef("a.b", emptyMap<String, Any?>(), "\uDC00") })
    assertEquals("Python.timetableRef: kwargs[\"a\"] $refusal", message { kwargsOf("a" to "x\uD800") })
    assertEquals("Python.timetableRef: kwargs[\"a\"][1] $refusal", message { kwargsOf("a" to listOf("ok", "\uDC00")) })
    assertEquals("Python.timetableRef: kwargs[\"a\"] has a key that $refusal", message { kwargsOf("a" to mapOf("\uD800" to 1)) })
    assertEquals("Python.triggerRef: kwargs[\"a\"] $refusal", message { Python.triggerRef("a.b", mapOf("a" to "\uD800")) })
    // A pair is no lone surrogate.
    assertEquals("\uD83D\uDE00", AssetWatcher("\uD83D\uDE00", trigger).name)
    assertEquals("\uD83D\uDE00", kwargsOf("a" to "\uD83D\uDE00")["a"])
  }

  @Test
  @DisplayName("watchers count in equality as Python's == counts them, by name, and the trigger and access control do not")
  fun watchersInEquality() {
    val one = Python.triggerRef("a.b", emptyMap<String, Any?>())
    val other = Python.triggerRef("c.d", mapOf("x" to 1))
    val watched = Asset("a").withWatchers(AssetWatcher("w", one))

    assertNotEquals(Asset("a"), watched)
    assertEquals(watched, Asset("a", "a").withWatchers(AssetWatcher("w", other)))
    assertEquals(watched.hashCode(), Asset("a").withWatchers(AssetWatcher("w", other)).hashCode())
    assertNotEquals(watched, Asset("a").withWatchers(AssetWatcher("v", one)))
    assertNotEquals(watched, Asset("a").withWatchers(AssetWatcher("w", one), AssetWatcher("w", one)))
    assertEquals(watched, watched.withAccessControl { it.allowGlobal(false) })
  }
}
