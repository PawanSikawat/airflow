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

import org.apache.airflow.sdk.execution.serializeDag
import org.apache.airflow.sdk.internal.MapperImpl
import org.apache.airflow.sdk.internal.TimetableImpl
import org.apache.airflow.sdk.python.Python
import org.apache.airflow.sdk.schedule.Schedules
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.time.Duration

private fun message(block: () -> Unit): String? = assertThrows(IllegalArgumentException::class.java, block).message

private fun kwargs(timetable: Timetable): Map<*, *> = (((timetable as TimetableImpl).wire) as Map<*, *>)["__kwargs"] as Map<*, *>

private fun path(timetable: Timetable): Any? = (((timetable as TimetableImpl).wire) as Map<*, *>)["__type"]

private val rollup =
  MapperImpl(
    mapOf("__type" to "airflow.partition_mappers.base.RollupMapper", "__kwargs" to emptyMap<String, Any?>()),
    "rollup",
    isRollup = true,
  )
private val identity =
  MapperImpl(
    mapOf(
      "__type" to "airflow.partition_mappers.identity.IdentityMapper",
      "__kwargs" to emptyMap<String, Any?>(),
    ),
    "identity",
  )

class AssetScheduleTest {
  private val a = Asset("a", "u://a")
  private val b = Asset("b")
  private val c = AssetRef.byName("c")
  private val cron = Schedules.cron("0 3 * * *", "UTC")

  @Test
  @DisplayName("asset writes the flat condition, and the batching setting only when it is given")
  fun asset() {
    assertEquals("airflow.timetables.simple.AssetTriggeredTimetable", path(Schedules.asset(a)))
    assertEquals(mapOf("assets" to formOf(a)), kwargs(Schedules.asset(a)))
    assertEquals(mapOf("assets" to formOf(Asset.any(a, c))), kwargs(Schedules.asset(Asset.any(a, c))))
    assertEquals(mapOf("assets" to formOf(a), "batch_asset_events" to true), kwargs(Schedules.asset(a, true)))
    assertEquals(mapOf("assets" to formOf(a), "batch_asset_events" to false), kwargs(Schedules.asset(a, false)))
  }

  @Test
  @DisplayName("batching cannot be turned off for a condition that needs it, as Python's validate says")
  fun batching() {
    val text = "Schedules.asset: batchAssetEvents cannot be false: Asset AND conditions require batching"

    assertEquals(text, message { Schedules.asset(a.and(b), false) })
    assertEquals(text, message { Schedules.asset(Asset.any(Asset.all(a, b), c), false) })
    assertEquals(text, message { Schedules.asset(Asset.all(Asset.any(Asset.all(a, b))), false) })
    Schedules.asset(Asset.all(a), false)
    Schedules.asset(Asset.any(a, b), false)
    Schedules.asset(Asset.all(), false)
    Schedules.asset(a.and(b), true)
    Schedules.asset(a.and(b))
  }

  @Test
  @DisplayName("assetOrTime and assetAndTime wrap a timetable, and only the first takes a batching setting")
  fun assetOrTime() {
    assertEquals("airflow.timetables.assets.AssetOrTimeSchedule", path(Schedules.assetOrTime(a, cron)))
    assertEquals(mapOf("assets" to formOf(a), "timetable" to (cron as TimetableImpl).wire), kwargs(Schedules.assetOrTime(a, cron)))
    assertEquals(
      mapOf("assets" to formOf(a), "timetable" to cron.wire, "batch_asset_events" to false),
      kwargs(Schedules.assetOrTime(a, cron, false)),
    )
    assertEquals("airflow.timetables.assets.AssetAndTimeSchedule", path(Schedules.assetAndTime(a.and(b), cron)))
    assertEquals(mapOf("assets" to formOf(a.and(b)), "timetable" to cron.wire), kwargs(Schedules.assetAndTime(a.and(b), cron)))
    assertEquals(
      "Schedules.assetOrTime: batchAssetEvents cannot be false: Asset AND conditions require batching",
      message { Schedules.assetOrTime(a.and(b), cron, false) },
    )
  }

  @Test
  @DisplayName("none and a timetable that takes assets cannot be the timetable of assetOrTime or assetAndTime")
  fun refusedInner() {
    assertEquals("Schedules.assetOrTime: the timetable cannot be Schedules.none()", message { Schedules.assetOrTime(a, Schedules.none()) })
    assertEquals(
      "Schedules.assetAndTime: the timetable cannot be Schedules.none()",
      message { Schedules.assetAndTime(a, Schedules.none()) },
    )
    assertEquals(
      "Schedules.assetOrTime: the timetable cannot be a timetable that takes assets",
      message { Schedules.assetOrTime(a, Schedules.assetOrTime(b, cron)) },
    )
    assertEquals(
      "Schedules.assetAndTime: the timetable cannot be a timetable that takes assets",
      message { Schedules.assetAndTime(a, Schedules.asset(b)) },
    )
    assertEquals(
      "Schedules.assetOrTime: the timetable cannot be a timetable that takes assets",
      message { Schedules.assetOrTime(a, Schedules.partitionedAsset(b)) },
    )
    Schedules.assetOrTime(a, Python.timetableRef("my_plugin.timetables.Workday", emptyMap<String, Any?>()))
    Schedules.assetOrTime(a, Schedules.partitionedAtRuntime())
  }

  private fun timetableOf(dag: DagDef): Any? = serializeDag(dag, "", ".")["timetable"]

  @Test
  @DisplayName("the run limit and catch-up rules of the inner timetable reach the asset timetable around it")
  fun innerRules() {
    assertEquals(
      "Dag 'd' schedule is Schedules.assetOrTime(Asset(\"a\", \"u://a\"), Schedules.continuous()), " +
        "which allows at most 1 active Dag run at a time; " +
        "set max_active_runs to 1 or less",
      message { timetableOf(DagDef("d").schedule(Schedules.assetOrTime(a, Schedules.continuous())).config("max_active_runs", 2)) },
    )
    timetableOf(DagDef("d").schedule(Schedules.assetAndTime(a, Schedules.continuous())).config("max_active_runs", 1))
    val catchup = "Dag 'd' sets catchup to true, which needs a start_date to catch up from; set start_date"
    assertEquals(catchup, message { timetableOf(DagDef("d").schedule(Schedules.assetOrTime(a, cron)).config("catchup", true)) })
    assertEquals(catchup, message { timetableOf(DagDef("d").schedule(Schedules.asset(a)).config("catchup", true)) })
    timetableOf(DagDef("d").schedule(Schedules.assetOrTime(a, Schedules.partitionedAtRuntime())).config("catchup", true))
    timetableOf(DagDef("d").schedule(Schedules.assetAndTime(a, Schedules.delta(Duration.ofHours(1)))))
  }

  @Test
  @DisplayName("partitionedAsset writes the default mapper, the per-asset pairs in order and the batching setting when set")
  fun partitionedAsset() {
    assertEquals("airflow.timetables.simple.PartitionedAssetTimetable", path(Schedules.partitionedAsset(a)))
    assertEquals(mapOf("assets" to formOf(a)), kwargs(Schedules.partitionedAsset(a)))
    val ref = Python.partitionMapperRef("my_plugin.mappers.FiscalQuarter", mapOf("start_month" to 4))

    val timetable =
      Schedules.partitionedAsset(Asset.any(a, b, c)) { o ->
        o
          .defaultMapper(ref)
          .mapper(c, identity)
          .mapper(a, ref)
          .batchAssetEvents(false)
      }

    assertEquals(
      mapOf(
        "assets" to formOf(Asset.any(a, b, c)),
        "default_mapper" to (ref as MapperImpl).form,
        "mappers" to listOf(listOf(formOf(c), identity.form), listOf(formOf(a), ref.form)),
        "batch_asset_events" to false,
      ),
      kwargs(timetable),
    )
  }

  @Test
  @DisplayName("an asset given two mappers keeps the last one in the place of the first, as a Python dict does")
  fun lastMapperWins() {
    val other = MapperImpl(mapOf("__type" to "x.Y"), "other")

    val timetable =
      Schedules.partitionedAsset(
        Asset.any(a, b),
      ) { o -> o.mapper(a, identity).mapper(b, identity).mapper(Asset("a", "u://a"), other) }

    assertEquals(listOf(listOf(formOf(a), other.form), listOf(formOf(b), identity.form)), kwargs(timetable)["mappers"])
  }

  @Test
  @DisplayName("a rollup mapper, as default or for one asset, and an AND condition, refuse batching turned off")
  fun partitionedBatching() {
    val rollups = "Schedules.partitionedAsset: batchAssetEvents cannot be false: Partition rollups require batching"
    val and = "Schedules.partitionedAsset: batchAssetEvents cannot be false: Asset AND conditions require batching"

    assertEquals(rollups, message { Schedules.partitionedAsset(a) { it.defaultMapper(rollup).batchAssetEvents(false) } })
    assertEquals(rollups, message { Schedules.partitionedAsset(a) { it.mapper(a, rollup).batchAssetEvents(false) } })
    assertEquals(and, message { Schedules.partitionedAsset(a.and(b)) { it.batchAssetEvents(false) } })
    assertEquals(rollups, message { Schedules.partitionedAsset(a.and(b)) { it.mapper(a, rollup).batchAssetEvents(false) } })
    Schedules.partitionedAsset(a) { it.defaultMapper(rollup).batchAssetEvents(true) }
    Schedules.partitionedAsset(a) { it.defaultMapper(rollup) }
    Schedules.partitionedAsset(a) { it.defaultMapper(identity).batchAssetEvents(false) }
  }

  @Test
  @DisplayName("a mapper that Mappers and Python did not build is refused")
  fun foreignMapper() {
    val own = object : PartitionMapper {}

    assertEquals(
      "Schedules.partitionedAsset: ${own.javaClass.name} is not a PartitionMapper that Mappers or Python built",
      message { Schedules.partitionedAsset(a) { it.defaultMapper(own) } },
    )
  }
}
