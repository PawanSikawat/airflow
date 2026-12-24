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
import org.apache.airflow.sdk.AssetEvent
import org.apache.airflow.sdk.AssetLike
import org.apache.airflow.sdk.AssetRef
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.InletEventAccessor
import org.apache.airflow.sdk.execution.comm.SucceedTask
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneOffset

class InletEventsTest {
  private val orders = Asset("orders", "s3://lake/orders")
  private val customers = Asset("customers", "s3://lake/customers")
  private val supervisor = AssetSupervisor()
  private val ordersWire = wireProfile("Asset", "orders", "s3://lake/orders")

  @BeforeEach
  fun reset() {
    LogSender.messages.clear()
    AssetBodyTask.body = { _, _ -> }
  }

  /** Runs a task that declares [inlets] and [outlets], and gives [body] its client. */
  private fun run(
    inlets: List<AssetLike>,
    wire: Map<String, Any?>?,
    outlets: List<AssetLike> = emptyList(),
    body: (Client) -> Unit,
  ) {
    AssetBodyTask.body = { _, client -> body(client) }
    val details = assetDetails("t", wire)
    val bundle: DagDef.() -> Unit = {
      task<Unit>("t", AssetBodyTask::class.java).inlets(*inlets.toTypedArray()).outlets(*outlets.toTypedArray())
    }
    assertInstanceOf(SucceedTask::class.java, TaskRunner.runTask(dagBundle(bundle), details, Client(details, supervisor)))
  }

  private fun query(
    asset: AssetLike = orders,
    wire: Map<String, Any?> = taskAssetsWire(inlets = listOf(ordersWire)),
    call: (InletEventAccessor) -> Unit,
  ): Map<String, Any?> {
    run(listOf(orders), wire) { client -> call(client.inletEvents(asset)) }
    return supervisor.eventQueries.single()
  }

  private fun sent(
    name: String? = "orders",
    uri: String? = "s3://lake/orders",
    after: OffsetDateTime? = null,
    before: OffsetDateTime? = null,
    limit: Int? = null,
    ascending: Boolean = true,
    partitionKey: String? = null,
    pattern: String? = null,
    extra: Map<String, String> = emptyMap(),
  ): Map<String, Any?> =
    linkedMapOf(
      "kind" to "GetAssetEventByAsset",
      "name" to name,
      "uri" to uri,
      "after" to after,
      "before" to before,
      "limit" to limit,
      "ascending" to ascending,
      "partition_key" to partitionKey,
      "partition_key_regexp_pattern" to pattern,
      "extra" to extra,
    )

  @Test
  @DisplayName("query() sends the asset's name and URI and no filter, ordered oldest first")
  fun plainQuery() {
    assertEquals(sent(), query { it.query() })
  }

  @Test
  @DisplayName("each filter is sent alone, and all of them together; the params are applied once")
  fun filters() {
    val after = OffsetDateTime.parse("2026-11-01T00:00:00+05:30")
    val before = Instant.parse("2026-11-23T00:00:00Z")
    var applied = 0

    assertEquals(sent(after = after), query { it.query { p -> p.after(after) } })
    supervisor.eventQueries.clear()
    assertEquals(sent(before = before.atOffset(ZoneOffset.UTC)), query { it.query { p -> p.before(before) } })
    supervisor.eventQueries.clear()
    assertEquals(sent(after = before.atOffset(ZoneOffset.UTC)), query { it.query { p -> p.after(before) } })
    supervisor.eventQueries.clear()
    assertEquals(sent(ascending = false), query { it.query { p -> p.ascending(false) } })
    supervisor.eventQueries.clear()
    assertEquals(sent(limit = 10), query { it.query { p -> p.limit(10) } })
    supervisor.eventQueries.clear()
    assertEquals(sent(partitionKey = "2026-11-22"), query { it.query { p -> p.partitionKey("2026-11-22") } })
    supervisor.eventQueries.clear()
    assertEquals(sent(pattern = "^2026-11-"), query { it.query { p -> p.partitionKeyRegexpPattern("^2026-11-") } })
    supervisor.eventQueries.clear()
    assertEquals(sent(extra = mapOf("region" to "eu")), query { it.query { p -> p.extra("region", "eu") } })
    supervisor.eventQueries.clear()
    assertEquals(
      sent(
        after = after,
        before = before.atOffset(ZoneOffset.UTC),
        limit = 5,
        ascending = false,
        partitionKey = "k",
        pattern = "p",
        extra = mapOf("region" to "eu", "tier" to "gold"),
      ),
      query {
        it.query { p ->
          applied += 1
          p
            .after(after)
            .before(before)
            .limit(5)
            .ascending(false)
            .partitionKey("k")
            .partitionKeyRegexpPattern("p")
            .extra("region", "eu")
            .extra("tier", "gold")
        }
      },
    )
    assertEquals(1, applied)
  }

  @Test
  @DisplayName("a later extra value for a key replaces an earlier one, as Python's does")
  fun extraReplaces() {
    assertEquals(
      sent(extra = mapOf("a" to "2", "b" to "1")),
      query { it.query { p -> p.extra("a", "1").extra("b", "1").extra("a", "2") } },
    )
  }

  @Test
  @DisplayName("first() asks for one event, oldest first, and last() for the newest; no event is null")
  fun firstAndLast() {
    run(listOf(orders), taskAssetsWire(inlets = listOf(ordersWire))) { client ->
      val accessor = client.inletEvents(orders)
      assertNull(accessor.first())
      assertNull(accessor.last { p -> p.partitionKey("x") })
      supervisor.events = listOf(eventResponse(7), eventResponse(8))
      assertEquals(7, accessor.first { p -> p.extra("a", "b") }!!.id)
      assertEquals(7, accessor.last()!!.id)
    }

    assertEquals(
      listOf(
        sent(limit = 1),
        sent(limit = 1, ascending = false, partitionKey = "x"),
        sent(limit = 1, extra = mapOf("a" to "b")),
        sent(limit = 1, ascending = false),
      ),
      supervisor.eventQueries,
    )
  }

  @Test
  @DisplayName("first and last refuse params that set ascending or limit, which they set themselves, and send nothing")
  fun firstAndLastRefuseOrderAndLimit() {
    val messages = mutableListOf<String?>()
    run(listOf(orders), taskAssetsWire(inlets = listOf(ordersWire))) { client ->
      val accessor = client.inletEvents(orders)
      messages += assertThrows(IllegalArgumentException::class.java) { accessor.first { p -> p.limit(3) } }.message
      messages += assertThrows(IllegalArgumentException::class.java) { accessor.last { p -> p.ascending(true) } }.message
    }

    assertEquals(
      listOf(
        "InletEventAccessor.first: the params cannot set ascending or limit, which first sets itself",
        "InletEventAccessor.last: the params cannot set ascending or limit, which last sets itself",
      ),
      messages,
    )
    assertEquals(emptyList<Map<String, Any?>>(), supervisor.eventQueries)
  }

  @Test
  @DisplayName("a name reference asks by name only, a URI reference by URI only, and an alias by its name")
  fun targets() {
    val wire =
      taskAssetsWire(
        inlets = listOf(ordersWire, wireProfile("Asset", "customers", "s3://lake/customers"), wireProfile("AssetAlias", "exports")),
      )

    run(listOf(orders, customers, AssetAlias("exports")), wire) { client ->
      client.inletEvents(AssetRef.byName("customers")).query()
      client.inletEvents(AssetRef.byUri("s3://lake/orders")).query()
      client.inletEvents(AssetAlias("exports")).query()
      client.inletEvents(Asset("customers", "S3://Lake/Customers")).query()
    }

    assertEquals(
      listOf(
        sent(name = "customers", uri = null),
        sent(name = null, uri = "s3://lake/orders"),
        linkedMapOf<String, Any?>("kind" to "GetAssetEventByAssetAlias", "alias_name" to "exports") +
          sent().filterKeys { it !in listOf("kind", "name", "uri") },
        sent(name = "customers", uri = "s3://lake/customers"),
      ),
      supervisor.eventQueries,
    )
  }

  @Test
  @DisplayName("an inlet declared as a reference is the asset it points at, and is asked for by that asset's name and URI")
  fun inletReference() {
    supervisor.byName["orders"] = assetOf("orders", "s3://lake/orders")

    run(listOf(AssetRef.byName("orders")), taskAssetsWire(inlets = listOf(wireProfile("AssetNameRef", name = "orders")))) { client ->
      client.inletEvents(orders).query()
      client.inletEvents(AssetRef.byUri("s3://lake/orders")).query()
    }

    assertEquals(listOf(sent(), sent(name = null)), supervisor.eventQueries)
    assertEquals(listOf("GetAssetByName:orders", "ValidateInletsAndOutlets"), supervisor.calls.take(2))
  }

  @Test
  @DisplayName("an asset, an alias or a reference that is not an inlet throws with its label, and an outlet is not an inlet")
  fun notAnInlet() {
    val messages = mutableListOf<String?>()
    val wire =
      taskAssetsWire(
        inlets = listOf(ordersWire),
        outlets = listOf(wireProfile("Asset", "customers", "s3://lake/customers"), wireProfile("AssetAlias", "exports")),
      )

    run(listOf(orders), wire, outlets = listOf(customers, AssetAlias("exports"))) { client ->
      for (asset in listOf<AssetLike>(
        customers,
        AssetAlias("exports"),
        AssetRef.byName("customers"),
        AssetRef.byUri("s3://x"),
        Asset.fromUri("s3://lake/orders"),
      )) {
        messages += assertThrows(IllegalStateException::class.java) { client.inletEvents(asset) }.message
      }
    }

    assertEquals(
      listOf(
        "Client.inletEvents: Asset(\"customers\", \"s3://lake/customers\") is not an inlet of this task",
        "Client.inletEvents: AssetAlias(\"exports\") is not an inlet of this task",
        "Client.inletEvents: AssetRef.byName(\"customers\") is not an inlet of this task",
        "Client.inletEvents: AssetRef.byUri(\"s3://x\") is not an inlet of this task",
        "Client.inletEvents: Asset.fromUri(\"s3://lake/orders\") is not an inlet of this task",
      ),
      messages,
    )
  }

  @Test
  @DisplayName("an asset of the name of an inlet and another URI is not an inlet, and one with the inlet's URI in another spelling is")
  fun sameNameOtherUri() {
    val messages = mutableListOf<String?>()

    run(listOf(orders), taskAssetsWire(inlets = listOf(ordersWire))) { client ->
      repeat(2) {
        messages += assertThrows(IllegalStateException::class.java) { client.inletEvents(Asset("orders", "S3://Lake/Other")) }.message
      }
      client.inletEvents(Asset("orders", "S3://LAKE/orders")).query()
      client.inletEvents(orders).query()
    }

    assertEquals(
      List(2) { "Client.inletEvents: Asset(\"orders\", \"S3://Lake/Other\") is not an inlet of this task" },
      messages,
    )
    assertEquals(listOf(sent(), sent()), supervisor.eventQueries)
    assertEquals(
      listOf("ValidateInletsAndOutlets", "NormalizeAssetUris:[S3://Lake/Other]", "NormalizeAssetUris:[S3://LAKE/orders]"),
      supervisor.calls.filterNot { it.startsWith("GetAssetEvent") },
    )
  }

  @Test
  @DisplayName("a negative limit and an equals sign in an extra key are refused, and nothing is sent")
  fun limitAndExtraKeyRefusals() {
    val messages = mutableListOf<String?>()
    run(listOf(orders), taskAssetsWire(inlets = listOf(ordersWire))) { client ->
      for (call in listOf<(org.apache.airflow.sdk.InletEventQueryParams) -> Unit>(
        { it.limit(-1) },
        { it.limit(Int.MIN_VALUE) },
        { it.extra("a=b", "v") },
        { it.extra("=", "v") },
      )) {
        messages += assertThrows(IllegalArgumentException::class.java) { client.inletEvents(orders).query { p -> call(p) } }.message
      }
      // First and last refuse a negative limit in the setter too, before their own check of the limit.
      assertThrows(IllegalArgumentException::class.java) { client.inletEvents(orders).first { p -> p.limit(-1) } }
      // Zero is no limit, and an equals sign in the value is fine.
      client.inletEvents(orders).query { p -> p.limit(0).extra("k", "a=b") }
    }
    assertEquals(
      listOf(
        "InletEventQueryParams.limit: limit -1 is negative; use 0 for no limit",
        "InletEventQueryParams.limit: limit -2147483648 is negative; use 0 for no limit",
        "InletEventQueryParams.extra: key \"a=b\" has an \"=\", which Airflow reads as the end of the key",
        "InletEventQueryParams.extra: key \"=\" has an \"=\", which Airflow reads as the end of the key",
      ),
      messages,
    )
    assertEquals(1, supervisor.eventQueries.size, "only the call with a zero limit was sent")
  }

  @Test
  @DisplayName("a null or a lone surrogate in a filter is refused with the method's name, and nothing is sent")
  fun badFilters() {
    val messages = mutableListOf<String?>()

    fun refused(call: (org.apache.airflow.sdk.InletEventQueryParams) -> Unit) {
      run(listOf(orders), taskAssetsWire(inlets = listOf(ordersWire))) { client ->
        messages += assertThrows(IllegalArgumentException::class.java) { client.inletEvents(orders).query { p -> call(p) } }.message
      }
    }

    refused { it.after(null as OffsetDateTime?) }
    refused { it.after(null as Instant?) }
    refused { it.before(null as OffsetDateTime?) }
    refused { it.before(null as Instant?) }
    refused { it.partitionKey(null) }
    refused { it.partitionKeyRegexpPattern(null) }
    refused { it.extra(null, "v") }
    refused { it.extra("k", null) }
    refused { it.partitionKey("a\ud800") }
    refused { it.partitionKeyRegexpPattern("\udc00") }
    refused { it.extra("k\ud800", "v") }
    refused { it.extra("k", "v\ud800") }

    val surrogate = "holds a lone surrogate, which has no UTF-8 encoding and would be stored as `?`"
    assertEquals(
      listOf(
        "InletEventQueryParams.after: after cannot be null",
        "InletEventQueryParams.after: after cannot be null",
        "InletEventQueryParams.before: before cannot be null",
        "InletEventQueryParams.before: before cannot be null",
        "InletEventQueryParams.partitionKey: key cannot be null",
        "InletEventQueryParams.partitionKeyRegexpPattern: pattern cannot be null",
        "InletEventQueryParams.extra: key cannot be null",
        "InletEventQueryParams.extra: value cannot be null",
        "InletEventQueryParams.partitionKey: key $surrogate",
        "InletEventQueryParams.partitionKeyRegexpPattern: pattern $surrogate",
        "InletEventQueryParams.extra: key $surrogate",
        "InletEventQueryParams.extra: value $surrogate",
      ),
      messages,
    )
    assertEquals(emptyList<Map<String, Any?>>(), supervisor.eventQueries)
  }

  @Test
  @DisplayName("an event has every getter Airflow's answer carries, and the list and maps cannot be changed")
  fun eventFields() {
    supervisor.events =
      listOf(
        eventResponse(1, partitionKey = "p"),
        eventResponse(2, extra = null, sourceDagId = null, sourceTaskId = null, sourceRunId = null, sourceMapIndex = null),
      )
    var events: List<AssetEvent> = emptyList()

    query { events = it.query() }

    with(events[0]) {
      assertEquals(1, id)
      assertEquals(OffsetDateTime.parse("2026-11-22T10:00:00Z"), timestamp)
      assertEquals(mapOf("rows" to 1).toString(), extra.toString())
      assertEquals(
        listOf("orders", "s3://lake/orders", "sales", "{owner=sales}"),
        listOf(asset.name, asset.uri, asset.group, asset.extra.toString()),
      )
      assertEquals(
        listOf("producer", "produce", "run_1", -1, "p"),
        listOf(sourceDagId, sourceTaskId, sourceRunId, sourceMapIndex, partitionKey),
      )
    }
    with(events[1]) {
      assertEquals(emptyMap<String, Any?>(), extra)
      assertNull(sourceDagId)
      assertNull(sourceMapIndex)
      assertNull(partitionKey)
    }
    assertThrows(UnsupportedOperationException::class.java) { (events as MutableList<AssetEvent>).clear() }
    assertThrows(UnsupportedOperationException::class.java) { (events[0].extra as MutableMap<String, Any?>).clear() }
  }

  @Test
  @DisplayName("an error of the request reaches the task")
  fun errorsReachTheTask() {
    supervisor.failure = null
    var failure: Throwable? = null
    run(listOf(orders), taskAssetsWire(inlets = listOf(ordersWire))) { client ->
      supervisor.failure =
        org.apache.airflow.sdk
          .ApiError("[GENERIC_ERROR] boom")
      failure = assertThrows(org.apache.airflow.sdk.ApiError::class.java) { client.inletEvents(orders).query() }
    }

    assertEquals("[GENERIC_ERROR] boom", failure!!.message)
  }

  @Test
  @DisplayName("a client that no run made has no task assets, and says so")
  fun clientWithoutAssets() {
    val details = assetDetails("t", taskAssetsWire())
    val client = Client(details, supervisor)

    val failure = assertThrows(IllegalStateException::class.java) { client.inletEvents(orders) }

    assertEquals("Client.inletEvents: this client has no task assets; the runtime sets them", failure.message)
    assertEquals(
      "Client.inletEvents: asset cannot be null",
      assertThrows(IllegalArgumentException::class.java) {
        client.also { it.runAssets = RunAssets(emptyList(), emptyList(), emptyList(), true, supervisor, { error("no") }) }.inletEvents(null)
      }.message,
    )
  }
}
