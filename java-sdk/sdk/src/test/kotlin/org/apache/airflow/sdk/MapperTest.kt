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
import org.apache.airflow.sdk.internal.WaitPolicyImpl
import org.apache.airflow.sdk.internal.WindowImpl
import org.apache.airflow.sdk.python.Python
import org.apache.airflow.sdk.schedule.Direction
import org.apache.airflow.sdk.schedule.Mappers
import org.apache.airflow.sdk.schedule.Window
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

private fun message(block: () -> Unit): String? = assertThrows(IllegalArgumentException::class.java, block).message

private fun form(mapper: PartitionMapper) = (mapper as MapperImpl).form

private fun kwargs(mapper: PartitionMapper) = form(mapper)["__kwargs"] as Map<*, *>

private const val BASE = "airflow.partition_mappers."

private fun expected(
  path: String,
  vararg kwargs: Pair<String, Any?>,
) = mapOf("__type" to BASE + path, "__kwargs" to mapOf(*kwargs))

class MapperTest {
  private val temporals =
    mapOf(
      "startOfHour" to ("StartOfHourMapper" to { Mappers.startOfHour() }),
      "startOfDay" to ("StartOfDayMapper" to { Mappers.startOfDay() }),
      "startOfWeek" to ("StartOfWeekMapper" to { Mappers.startOfWeek() }),
      "startOfMonth" to ("StartOfMonthMapper" to { Mappers.startOfMonth() }),
      "startOfQuarter" to ("StartOfQuarterMapper" to { Mappers.startOfQuarter() }),
      "startOfYear" to ("StartOfYearMapper" to { Mappers.startOfYear() }),
    )

  private val dateWindows =
    mapOf(
      "hourWindow" to ("HourWindow" to { Mappers.hourWindow() }),
      "dayWindow" to ("DayWindow" to { Mappers.dayWindow() }),
      "weekWindow" to ("WeekWindow" to { Mappers.weekWindow() }),
      "monthWindow" to ("MonthWindow" to { Mappers.monthWindow() }),
      "quarterWindow" to ("QuarterWindow" to { Mappers.quarterWindow() }),
      "yearWindow" to ("YearWindow" to { Mappers.yearWindow() }),
    )

  @Test
  @DisplayName("each temporal mapper is its class with no argument, and only the options that are set")
  fun temporal() {
    temporals.forEach { (_, builder) ->
      assertEquals(expected("temporal." + builder.first), form(builder.second()))
    }
    assertEquals(
      expected(
        "temporal.StartOfDayMapper",
        "timezone" to "Europe/Amsterdam",
        "input_format" to "%Y-%m-%d",
        "output_format" to "%d",
        "max_downstream_keys" to 1,
      ),
      form(
        Mappers.startOfDay {
          it
            .timezone("Europe/Amsterdam")
            .inputFormat("%Y-%m-%d")
            .outputFormat("%d")
            .maxDownstreamKeys(1)
        },
      ),
    )
    assertEquals(
      expected("temporal.StartOfYearMapper", "timezone" to "Mars/Olympus"),
      form(
        Mappers.startOfYear {
          it.timezone("Mars/Olympus")
        },
      ),
    )
    assertEquals(
      expected("temporal.StartOfWeekMapper", "output_format" to "%Y-%m-%d"),
      form(
        Mappers.startOfWeek {
          it.outputFormat("%Y-%m-%d")
        },
      ),
    )
  }

  @Test
  @DisplayName("every mapper refuses a maxDownstreamKeys that is not positive, and a blank timezone")
  fun maxDownstreamKeys() {
    listOf(0, -1).forEach { n ->
      assertEquals("Mappers.identity: maxDownstreamKeys must be positive, not $n", message { Mappers.identity(n) })
      assertEquals("Mappers.fixedKey: maxDownstreamKeys must be positive, not $n", message { Mappers.fixedKey("k", n) })
      assertEquals("Mappers.allowedKey: maxDownstreamKeys must be positive, not $n", message { Mappers.allowedKey(listOf("a"), n) })
      assertEquals(
        "Mappers.startOfHour: maxDownstreamKeys must be positive, not $n",
        message { Mappers.startOfHour { it.maxDownstreamKeys(n) } },
      )
      assertEquals(
        "Mappers.chain: maxDownstreamKeys must be positive, not $n",
        message {
          Mappers.chain(listOf(Mappers.identity(), Mappers.identity()), n)
        },
      )
      assertEquals(
        "Mappers.product: maxDownstreamKeys must be positive, not $n",
        message { Mappers.product(listOf(Mappers.identity(), Mappers.identity())) { it.maxDownstreamKeys(n) } },
      )
      assertEquals(
        "Mappers.rollup: maxDownstreamKeys must be positive, not $n",
        message { Mappers.rollup(Mappers.startOfDay(), Mappers.dayWindow()) { it.maxDownstreamKeys(n) } },
      )
      assertEquals(
        "Mappers.fanOut: maxDownstreamKeys must be positive, not $n",
        message { Mappers.fanOut(Mappers.startOfDay(), Mappers.dayWindow()) { it.maxDownstreamKeys(n) } },
      )
    }
    assertEquals(1, kwargs(Mappers.identity(1))["max_downstream_keys"])
    assertEquals("Mappers.startOfDay: timezone cannot be empty", message { Mappers.startOfDay { it.timezone(" ") } })
  }

  @Test
  @DisplayName("identity, fixedKey and allowedKey are written with their arguments")
  fun simple() {
    assertEquals(expected("identity.IdentityMapper"), form(Mappers.identity()))
    assertEquals(expected("identity.IdentityMapper", "max_downstream_keys" to 2), form(Mappers.identity(2)))
    assertEquals(expected("fixed_key.FixedKeyMapper", "downstream_key" to "all"), form(Mappers.fixedKey("all")))
    assertEquals(
      expected("fixed_key.FixedKeyMapper", "downstream_key" to "all", "max_downstream_keys" to 1),
      form(Mappers.fixedKey("all", 1)),
    )
    assertEquals(
      expected("allowed_key.AllowedKeyMapper", "allowed_keys" to listOf("eu", "eu")),
      form(Mappers.allowedKey(listOf("eu", "eu"))),
    )
    assertEquals(expected("allowed_key.AllowedKeyMapper", "allowed_keys" to emptyList<String>()), form(Mappers.allowedKey(emptyList())))
    assertEquals("Mappers.fixedKey: downstreamKey cannot be empty", message { Mappers.fixedKey("") })
    assertEquals(" ", kwargs(Mappers.fixedKey(" "))["downstream_key"])
  }

  @Test
  @DisplayName("chain and product take two or more mappers, in order, and nest")
  fun chainAndProduct() {
    val a = Mappers.startOfHour()
    val b = Mappers.fixedKey("all")
    val c = Mappers.identity()

    assertEquals(expected("chain.ChainMapper", "mappers" to listOf(form(a), form(b))), form(Mappers.chain(listOf(a, b))))
    assertEquals(
      expected("chain.ChainMapper", "mappers" to listOf(form(a), form(b), form(c)), "max_downstream_keys" to 10),
      form(Mappers.chain(listOf(a, b, c), 10)),
    )
    assertEquals(expected("product.ProductMapper", "mappers" to listOf(form(a), form(b))), form(Mappers.product(listOf(a, b))))
    assertEquals(
      expected("product.ProductMapper", "mappers" to listOf(form(a), form(b)), "delimiter" to "", "max_downstream_keys" to 4),
      form(Mappers.product(listOf(a, b)) { it.delimiter("").maxDownstreamKeys(4) }),
    )
    assertEquals(
      expected("chain.ChainMapper", "mappers" to listOf(form(Mappers.chain(listOf(a, b))), form(c))),
      form(Mappers.chain(listOf(Mappers.chain(listOf(a, b)), c))),
    )
    listOf(0, 1).forEach { n ->
      assertEquals("Mappers.chain: needs two or more mappers, not $n", message { Mappers.chain(List(n) { a }) })
      assertEquals("Mappers.product: needs two or more mappers, not $n", message { Mappers.product(List(n) { a }) })
    }
  }

  @Test
  @DisplayName("a window is its class, and writes its direction only when one is given")
  fun windows() {
    dateWindows.forEach { (_, builder) -> assertEquals(expected("window." + builder.first), (builder.second() as WindowImpl).form) }
    assertEquals(expected("window.DayWindow", "direction" to "forward"), (Mappers.dayWindow(Direction.FORWARD) as WindowImpl).form)
    assertEquals(expected("window.YearWindow", "direction" to "backward"), (Mappers.yearWindow(Direction.BACKWARD) as WindowImpl).form)
    assertEquals(expected("window.HourWindow", "direction" to "backward"), (Mappers.hourWindow(Direction.BACKWARD) as WindowImpl).form)
    assertEquals(
      expected("window.SegmentWindow", "segments" to listOf("eu", "eu", "us")),
      (Mappers.segmentWindow(listOf("eu", "eu", "us")) as WindowImpl).form,
    )
    assertEquals("Mappers.segmentWindow: segments needs at least one segment", message { Mappers.segmentWindow(emptyList()) })
    assertEquals("Mappers.segmentWindow: segment 2 cannot be empty", message { Mappers.segmentWindow(listOf("eu", "")) })
  }

  @Test
  @DisplayName("a wait policy is waitForAll or a minimum count, which is not zero")
  fun waitPolicies() {
    assertEquals(expected("wait_policy.WaitForAll"), (Mappers.waitForAll() as WaitPolicyImpl).form)
    listOf(-2, 3, 1).forEach { n ->
      assertEquals(expected("wait_policy.MinimumCount", "n" to n), (Mappers.minimumCount(n) as WaitPolicyImpl).form)
    }
    assertEquals(
      "Mappers.minimumCount: n cannot be 0, which is degenerate; use waitForAll() to wait for every key",
      message { Mappers.minimumCount(0) },
    )
  }

  private val dateUpstreams: Map<String, PartitionMapper> = temporals.mapValues { it.value.second() }

  // Python decodes a chain, a product, a rollup and a fan-out to text, as it does a mapper that reads no date
  private val textUpstreams =
    mapOf(
      "identity" to Mappers.identity(),
      "fixedKey" to Mappers.fixedKey("k"),
      "allowedKey" to Mappers.allowedKey(listOf("a")),
      "chain" to Mappers.chain(listOf(Mappers.startOfDay(), Mappers.fixedKey("k"))),
      "product" to Mappers.product(listOf(Mappers.identity(), Mappers.startOfDay())),
      "rollup" to Mappers.rollup(Mappers.startOfDay(), Mappers.dayWindow()),
      "fanOut" to Mappers.fanOut(Mappers.startOfDay(), Mappers.dayWindow()),
    )
  private val unclassified =
    mapOf("ref" to Python.partitionMapperRef("my_plugin.mappers.FiscalQuarter", emptyMap<String, Any?>()))
  private val windows: Map<String, Window> =
    dateWindows.mapValues { it.value.second() } + ("segmentWindow" to Mappers.segmentWindow(listOf("eu")))

  @Test
  @DisplayName("a rollup pairs a date window with a temporal mapper and a segment window with a mapper that reads text, as Python checks")
  fun rollupPairing() {
    windows.forEach { (windowName, window) ->
      val windowReadsDates = windowName != "segmentWindow"
      dateUpstreams.forEach { (name, upstream) ->
        if (windowReadsDates) {
          assertEquals(true, (Mappers.rollup(upstream, window) as MapperImpl).isRollup)
        } else {
          assertEquals(
            "Mappers.rollup: window segmentWindow reads text but upstream $name reads dates; pair them",
            message {
              Mappers.rollup(upstream, window)
            },
          )
        }
      }
      textUpstreams.forEach { (name, upstream) ->
        if (windowReadsDates) {
          assertEquals(
            "Mappers.rollup: window $windowName reads dates but upstream $name reads text; pair them",
            message {
              Mappers.rollup(upstream, window)
            },
          )
        } else {
          Mappers.rollup(upstream, window)
        }
      }
      unclassified.values.forEach { Mappers.rollup(it, window) }
    }
  }

  @Test
  @DisplayName("a rollup writes the wait policy and a fan-out accepts a mismatched pair, as Python does")
  fun rollupAndFanOutForms() {
    val up = Mappers.startOfHour()
    val window = Mappers.dayWindow(Direction.BACKWARD)

    assertEquals(
      expected(
        "base.RollupMapper",
        "upstream_mapper" to form(up),
        "window" to (window as WindowImpl).form,
        "wait_policy" to (Mappers.minimumCount(20) as WaitPolicyImpl).form,
        "max_downstream_keys" to 1,
      ),
      form(Mappers.rollup(up, window) { it.waitPolicy(Mappers.minimumCount(20)).maxDownstreamKeys(1) }),
    )
    assertEquals(expected("base.RollupMapper", "upstream_mapper" to form(up), "window" to window.form), form(Mappers.rollup(up, window)))
    assertEquals(
      expected(
        "temporal.FanOutMapper",
        "upstream_mapper" to form(up),
        "window" to window.form,
        "downstream_mapper" to form(Mappers.identity()),
        "max_downstream_keys" to 7,
      ),
      form(Mappers.fanOut(up, window) { it.downstream(Mappers.identity()).maxDownstreamKeys(7) }),
    )
    assertEquals(
      expected("temporal.FanOutMapper", "upstream_mapper" to form(up), "window" to window.form),
      form(Mappers.fanOut(up, window)),
    )
    Mappers.fanOut(Mappers.fixedKey("k"), Mappers.dayWindow())
    Mappers.fanOut(Mappers.startOfDay(), Mappers.segmentWindow(listOf("eu"))) { it.downstream(Mappers.identity()) }
  }

  @Test
  @DisplayName("a fan-out over an hour or a segment window needs a downstream mapper, and no other window does")
  fun fanOutDownstream() {
    assertEquals(
      "Mappers.fanOut: downstream is required for hourWindow; set FanOutOptions.downstream",
      message { Mappers.fanOut(Mappers.startOfHour(), Mappers.hourWindow()) },
    )
    assertEquals(
      "Mappers.fanOut: downstream is required for segmentWindow; set FanOutOptions.downstream",
      message { Mappers.fanOut(Mappers.identity(), Mappers.segmentWindow(listOf("eu"))) },
    )
    Mappers.fanOut(Mappers.startOfHour(), Mappers.hourWindow(Direction.FORWARD)) { it.downstream(Mappers.startOfHour()) }
    listOf("dayWindow", "weekWindow", "monthWindow", "quarterWindow", "yearWindow").forEach {
      Mappers.fanOut(Mappers.startOfDay(), windows.getValue(it))
    }
  }

  @Test
  @DisplayName("a mapper, window or wait policy that Mappers and Python did not build is refused")
  fun foreign() {
    val own = object : PartitionMapper {}

    assertEquals(
      "Mappers.chain: ${own.javaClass.name} is not a value that Mappers or Python built",
      message {
        Mappers.chain(listOf(Mappers.identity(), own))
      },
    )
    assertEquals(
      "Mappers.rollup: ${own.javaClass.name} is not a value that Mappers or Python built",
      message {
        Mappers.rollup(own, Mappers.dayWindow())
      },
    )
  }
}
