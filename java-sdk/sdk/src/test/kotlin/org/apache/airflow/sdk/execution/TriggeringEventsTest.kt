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

import org.apache.airflow.sdk.Asset
import org.apache.airflow.sdk.AssetAlias
import org.apache.airflow.sdk.AssetLike
import org.apache.airflow.sdk.AssetRef
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.TriggeringAssetEvent
import org.apache.airflow.sdk.execution.comm.AssetEventDagRunReference
import org.apache.airflow.sdk.execution.comm.SucceedTask
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.time.OffsetDateTime

class TriggeringEventsTest {
  private val orders = Asset("orders", "s3://lake/orders")
  private val customers = Asset("customers", "s3://lake/customers")
  private val supervisor = AssetSupervisor()

  /** What a task's `triggeringAssetEvents(asked)` returns, run with [consumed] as the events that caused the run. */
  private fun ask(
    asked: AssetLike,
    consumed: List<AssetEventDagRunReference>,
    wire: Map<String, Any?>? = taskAssetsWire(),
    declare: org.apache.airflow.sdk.DagDef.() -> Unit = {},
  ): List<TriggeringAssetEvent> {
    var found: List<TriggeringAssetEvent> = emptyList()
    AssetBodyTask.body = { context: Context, _: Client -> found = context.triggeringAssetEvents(asked) }
    val details = assetDetails("t", wire, consumed = consumed)
    val bundle =
      dagBundle {
        task<Unit>("t", AssetBodyTask::class.java)
        declare()
      }
    assertInstanceOf(SucceedTask::class.java, TaskRunner.runTask(bundle, details, Client(details, supervisor)))
    return found
  }

  @BeforeEach
  fun reset() {
    LogSender.messages.clear()
    AssetBodyTask.body = { _, _ -> }
  }

  private val schedule = taskAssetsWire(schedule = listOf(wireProfile("Asset", "orders", "s3://lake/orders")))

  @Test
  @DisplayName("the events of an asset are those of its name and URI, in the order Airflow lists them, with every field")
  fun eventsOfAnAsset() {
    val events =
      listOf(
        consumedEvent("orders", "s3://lake/orders", mapOf("rows" to 3), timestamp = "2026-11-22T10:00:00Z", partitionKey = "p1"),
        consumedEvent("customers", "s3://lake/customers"),
        consumedEvent(
          "orders",
          "s3://lake/orders",
          mapOf("rows" to 4),
          sourceTaskId = null,
          sourceDagId = null,
          sourceRunId = null,
          sourceMapIndex = null,
        ),
        consumedEvent("orders", "s3://lake/other"),
      )

    val found = ask(orders, events, schedule)

    assertEquals(2, found.size)
    with(found[0]) {
      assertEquals(OffsetDateTime.parse("2026-11-22T10:00:00Z"), timestamp)
      assertEquals("3", extra["rows"].toString())
      assertEquals(Triple("orders", "s3://lake/orders", null), Triple(asset.name, asset.uri, asset.group))
      assertEquals("3", asset.extra["rows"].toString())
      assertEquals(
        listOf("producer", "produce", "run_1", -1, "p1"),
        listOf(sourceDagId, sourceTaskId, sourceRunId, sourceMapIndex, partitionKey),
      )
      assertEquals(emptyList<String>(), sourceAliases)
    }
    with(found[1]) {
      assertEquals("4", extra["rows"].toString())
      assertNull(sourceDagId)
      assertNull(sourceTaskId)
      assertNull(sourceRunId)
      assertNull(sourceMapIndex)
      assertNull(partitionKey)
    }
    assertEquals(emptyList<String>(), supervisor.calls)
  }

  @Test
  @DisplayName("an asset with no events gives an empty list, as Python's accessor does")
  fun noEvents() {
    assertEquals(emptyList<TriggeringAssetEvent>(), ask(orders, listOf(consumedEvent("customers", "s3://lake/customers")), schedule))
    assertEquals(emptyList<TriggeringAssetEvent>(), ask(orders, emptyList(), schedule))
  }

  @Test
  @DisplayName("what an event carries cannot be changed at any depth, so a later call sees what Airflow sent")
  fun eventsAreFrozen() {
    val nested = mutableMapOf<String, Any?>("rows" to mutableListOf<Any?>(1, mutableMapOf("deep" to 1)))
    val events = listOf(consumedEvent("orders", "s3://lake/orders", nested))
    val refused = mutableListOf<String>()
    AssetBodyTask.body = { context, _ ->
      repeat(2) {
        val event = context.triggeringAssetEvents(orders).single()
        for ((label, extra) in listOf("event" to event.extra, "asset" to event.asset.extra)) {
          val rows = extra["rows"] as MutableList<Any?>
          refused += label
          assertThrows(UnsupportedOperationException::class.java) { (extra as MutableMap<String, Any?>)["x"] = 1 }
          assertThrows(UnsupportedOperationException::class.java) { rows.add(2) }
          assertThrows(UnsupportedOperationException::class.java) { (rows[1] as MutableMap<String, Any?>)["deep"] = 2 }
        }
      }
    }
    val details = assetDetails("t", schedule, consumed = events)

    assertInstanceOf(
      SucceedTask::class.java,
      TaskRunner.runTask(dagBundle { task<Unit>("t", AssetBodyTask::class.java) }, details, Client(details, supervisor)),
    )

    assertEquals(listOf("event", "asset", "event", "asset"), refused)
  }

  @Test
  @DisplayName("what an event carries keeps the key order Airflow sent, at every depth, as Python's dict does")
  fun eventsKeepTheOrderOfTheirKeys() {
    // Insertion order differs from sorted order and from the order a hash map would iterate these keys in.
    val order = listOf("z", "a", "m", "b", "y")
    val inner = { linkedMapOf<String, Any?>().also { map -> order.forEach { map[it] = 1 } } }
    val extra = linkedMapOf<String, Any?>().also { map -> order.forEach { map[it] = inner() } }
    val seen = mutableListOf<List<String>>()
    AssetBodyTask.body = { context, _ ->
      val event = context.triggeringAssetEvents(orders).single()
      seen += event.extra.keys.toList()
      seen += (event.extra.getValue("z") as Map<*, *>).keys.map { it as String }
      seen +=
        event.asset.extra.keys
          .toList()
    }
    val details = assetDetails("t", schedule, consumed = listOf(consumedEvent("orders", "s3://lake/orders", extra)))

    assertInstanceOf(
      SucceedTask::class.java,
      TaskRunner.runTask(dagBundle { task<Unit>("t", AssetBodyTask::class.java) }, details, Client(details, supervisor)),
    )

    assertEquals(listOf(order, order, order), seen)
  }

  @Test
  @DisplayName("an asset of the name of an event's asset and another URI is another asset, and gets that URI's events")
  fun sameNameOtherUri() {
    val events =
      listOf(
        consumedEvent("orders", "s3://lake/orders", mapOf("n" to 1)),
        consumedEvent(
          "orders",
          "s3://lake/other",
          mapOf(
            "n" to 2,
          ),
        ),
      )
    val other = Asset("orders", "S3://Lake/Other")

    val declared = ask(orders, events, schedule)
    val found = ask(other, events, schedule)
    val none = ask(Asset("orders", "S3://Lake/Third"), events, schedule)

    assertEquals(listOf("s3://lake/orders"), declared.map { it.asset.uri })
    assertEquals(listOf("s3://lake/other"), found.map { it.asset.uri })
    assertEquals(emptyList<TriggeringAssetEvent>(), none)
    assertEquals(listOf("NormalizeAssetUris:[S3://Lake/Other]", "NormalizeAssetUris:[S3://Lake/Third]"), supervisor.calls)
  }

  @Test
  @DisplayName("an alias has the events that arrived through it, and an event through two aliases is in both")
  fun aliases() {
    val events =
      listOf(
        consumedEvent("orders", "s3://lake/orders", aliases = listOf("a", "b")),
        consumedEvent("customers", "s3://lake/customers", aliases = listOf("b")),
        consumedEvent("orders", "s3://lake/orders"),
      )

    val a = ask(AssetAlias("a"), events)
    val b = ask(AssetAlias("b"), events)

    assertEquals(listOf("orders"), a.map { it.asset.name })
    assertEquals(listOf("a", "b"), a.single().sourceAliases)
    assertEquals(listOf("orders", "customers"), b.map { it.asset.name })
    assertEquals(emptyList<TriggeringAssetEvent>(), ask(AssetAlias("c"), events))
    assertEquals(emptyList<String>(), supervisor.calls)
  }

  @Test
  @DisplayName("an asset of the Dag's schedule that the task does not declare is matched without a request, and so is a declared one")
  fun scheduledAndDeclaredAssets() {
    val events = listOf(consumedEvent("orders", "s3://lake/orders"), consumedEvent("customers", "s3://lake/customers"))
    val wire =
      taskAssetsWire(
        inlets = listOf(wireProfile("Asset", "customers", "s3://lake/customers")),
        schedule = schedule["schedule_assets"] as List<Map<String, Any?>>,
      )

    val scheduled = ask(orders, events, wire)
    val declared = ask(customers, events, wire) { }

    assertEquals(listOf("orders"), scheduled.map { it.asset.name })
    assertEquals(listOf("customers"), declared.map { it.asset.name })
    assertEquals(emptyList<String>(), supervisor.calls.filter { it != "ValidateInletsAndOutlets" })
  }

  @Test
  @DisplayName("an asset the run context does not know is matched with its normalized URI, which is asked once")
  fun unknownAssetIsNormalized() {
    val events = listOf(consumedEvent("fresh", "s3://lake/fresh"))
    val fresh = Asset("fresh", "S3://Lake/Fresh")

    val found = ask(fresh, events)

    assertEquals(listOf("fresh"), found.map { it.asset.name })
    assertEquals(listOf("NormalizeAssetUris:[S3://Lake/Fresh]"), supervisor.calls)
  }

  @Test
  @DisplayName("a reference is looked up once and matched with the name and URI of the asset it points at")
  fun references() {
    supervisor.byName["orders"] = assetOf("orders", "s3://lake/orders")
    supervisor.byUri["s3://lake/customers"] = assetOf("customers", "s3://lake/customers")
    val events =
      listOf(
        consumedEvent("orders", "s3://lake/orders"),
        consumedEvent("customers", "s3://lake/customers"),
        consumedEvent("orders", "s3://lake/x"),
      )

    val byName = ask(AssetRef.byName("orders"), events)
    val byUri = ask(AssetRef.byUri("s3://lake/customers"), events)

    assertEquals(listOf("s3://lake/orders"), byName.map { it.asset.uri })
    assertEquals(listOf("customers"), byUri.map { it.asset.name })
    assertEquals(listOf("GetAssetByName:orders", "GetAssetByUri:s3://lake/customers"), supervisor.calls)
  }

  @Test
  @DisplayName("a reference that points at no asset throws with its label, as Python raises")
  fun referenceThatPointsAtNothing() {
    var message: String? = null
    AssetBodyTask.body = { context, _ ->
      message = assertThrows(IllegalStateException::class.java) { context.triggeringAssetEvents(AssetRef.byUri("s3://gone")) }.message
    }
    val details = assetDetails("t", taskAssetsWire())

    TaskRunner.runTask(dagBundle { task<Unit>("t", AssetBodyTask::class.java) }, details, Client(details, supervisor))

    assertEquals("Context.triggeringAssetEvents: AssetRef.byUri(\"s3://gone\") points at no asset", message)
  }

  @Test
  @DisplayName("a context that no run made has no task assets, and says so")
  fun contextWithoutAssets() {
    val context =
      Context(
        org.apache.airflow.sdk
          .DagRun("d", "r", null, null, null, null, null, emptyMap()),
        org.apache.airflow.sdk
          .TaskInstance("d", "r", "t", null, 1),
      )

    val failure = assertThrows(IllegalStateException::class.java) { context.triggeringAssetEvents(orders) }

    assertEquals("Context.triggeringAssetEvents: this context has no task assets; the runtime sets them", failure.message)
    assertEquals(
      "Context.triggeringAssetEvents: asset cannot be null",
      assertThrows(IllegalArgumentException::class.java) {
        context
          .also {
            it.runAssets =
              RunAssets(emptyList(), emptyList(), emptyList(), true, supervisor, { error("no") })
          }.triggeringAssetEvents(null)
      }.message,
    )
  }

  @Test
  @DisplayName("the list a task gets cannot be changed")
  fun listIsUnmodifiable() {
    val found = ask(orders, listOf(consumedEvent("orders", "s3://lake/orders")), schedule)

    assertThrows(UnsupportedOperationException::class.java) { (found as MutableList<TriggeringAssetEvent>).clear() }
  }
}
