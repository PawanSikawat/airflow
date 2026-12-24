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
import org.apache.airflow.sdk.execution.comm.SucceedTask
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

class AssetStateStoreTest {
  private val orders = Asset("orders", "s3://lake/orders")
  private val supervisor = AssetSupervisor()

  @BeforeEach
  fun reset() {
    LogSender.messages.clear()
    AssetBodyTask.body = { _, _ -> }
  }

  private fun run(
    inlets: List<AssetLike> = emptyList(),
    outlets: List<AssetLike> = emptyList(),
    wire: Map<String, Any?>,
    body: (Client) -> Unit,
  ) {
    AssetBodyTask.body = { _, client -> body(client) }
    val details = assetDetails("t", wire)
    val bundle = dagBundle { task<Unit>("t", AssetBodyTask::class.java).inlets(*inlets.toTypedArray()).outlets(*outlets.toTypedArray()) }
    assertInstanceOf(SucceedTask::class.java, TaskRunner.runTask(bundle, details, Client(details, supervisor)))
  }

  private val inletWire = taskAssetsWire(inlets = listOf(wireProfile("Asset", "orders", "s3://lake/orders")))

  private fun stateCalls() = supervisor.calls.filter { it.contains("AssetStateStore") }

  @Test
  @DisplayName("an asset, a name reference and a URI reference are addressed by name, by name and by URI, as Python addresses them")
  fun addressing() {
    val wire =
      taskAssetsWire(
        inlets = listOf(wireProfile("Asset", "orders", "s3://lake/orders"), wireProfile("AssetUriRef", uri = "s3://lake/raw")),
        outlets = listOf(wireProfile("AssetNameRef", name = "customers")),
      )
    supervisor.byName["customers"] = assetOf("customers", "s3://lake/customers")
    supervisor.byUri["s3://lake/raw"] = assetOf("raw", "s3://lake/raw")

    run(inlets = listOf(orders, AssetRef.byUri("s3://lake/raw")), outlets = listOf(AssetRef.byName("customers")), wire = wire) { client ->
      client.assetStateStore(orders).get("a")
      client.assetStateStore(Asset("orders", "S3://Other")).get("b")
      client.assetStateStore(AssetRef.byName("orders")).get("c")
      client.assetStateStore(AssetRef.byUri("s3://lake/raw")).get("d")
      client.assetStateStore(Asset("customers", "s3://lake/customers")).get("e")
      client.assetStateStore(AssetRef.byName("customers")).get("f")
    }

    assertEquals(
      listOf(
        "GetAssetStateStore:name:orders:a",
        "GetAssetStateStore:name:orders:b",
        "GetAssetStateStore:name:orders:c",
        "GetAssetStateStore:uri:s3://lake/raw:d",
        "GetAssetStateStore:name:customers:e",
        "GetAssetStateStore:name:customers:f",
      ),
      stateCalls(),
    )
  }

  @Test
  @DisplayName(
    "an asset that is neither an inlet nor an outlet is refused with its label, and so is a URI the task does not declare as a reference",
  )
  fun notDeclared() {
    val messages = mutableListOf<String?>()
    val wire =
      taskAssetsWire(
        inlets = listOf(wireProfile("Asset", "orders", "s3://lake/orders")),
        outlets = listOf(wireProfile("AssetAlias", "exports")),
      )

    run(inlets = listOf(orders), outlets = listOf(AssetAlias("exports")), wire = wire) { client ->
      messages += assertThrows(IllegalStateException::class.java) { client.assetStateStore(Asset("other", "s3://x")) }.message
      messages += assertThrows(IllegalStateException::class.java) { client.assetStateStore(AssetRef.byName("exports")) }.message
      messages += assertThrows(IllegalStateException::class.java) { client.assetStateStore(AssetRef.byUri("s3://lake/orders")) }.message
    }

    assertEquals(
      listOf(
        "Client.assetStateStore: Asset(\"other\", \"s3://x\") is neither an inlet nor an outlet of this task",
        "Client.assetStateStore: AssetRef.byName(\"exports\") is neither an inlet nor an outlet of this task",
        "Client.assetStateStore: AssetRef.byUri(\"s3://lake/orders\") is neither an inlet nor an outlet of this task",
      ),
      messages,
    )
  }

  @Test
  @DisplayName("an absent key is null, a stored value comes back as stored, and set, delete and clear reach the supervisor")
  fun roundTrip() {
    val seen = mutableListOf<Any?>()
    run(inlets = listOf(orders), wire = inletWire) { client ->
      val store = client.assetStateStore(orders)
      seen += store.get("watermark")
      store.set("watermark", "2026-11-22")
      store.set("n", 3)
      store.set("nested", mapOf("a" to listOf(1, 2.5, null, "x"), "b" to true))
      seen += store.get("watermark")
      seen += store.get("n")
      seen += store.get("nested")
      store.delete("n")
      seen += store.get("n")
      store.clear()
      seen += store.get("watermark")
    }

    assertEquals(listOf(null, "2026-11-22", 3, mapOf("a" to listOf(1, 2.5, null, "x"), "b" to true), null, null), seen)
    assertEquals(
      listOf(
        "GetAssetStateStore:name:orders:watermark",
        "SetAssetStateStore:name:orders:watermark=2026-11-22",
        "SetAssetStateStore:name:orders:n=3",
        "SetAssetStateStore:name:orders:nested={a=[1, 2.5, null, x], b=true}",
        "GetAssetStateStore:name:orders:watermark",
        "GetAssetStateStore:name:orders:n",
        "GetAssetStateStore:name:orders:nested",
        "DeleteAssetStateStore:name:orders:n",
        "GetAssetStateStore:name:orders:n",
        "ClearAssetStateStore:name:orders",
        "GetAssetStateStore:name:orders:watermark",
      ),
      stateCalls(),
    )
  }

  @Test
  @DisplayName("a store addressed by URI sends the URI")
  fun byUri() {
    val wire = taskAssetsWire(inlets = listOf(wireProfile("AssetUriRef", uri = "s3://lake/raw")))
    supervisor.byUri["s3://lake/raw"] = assetOf("raw", "s3://lake/raw")

    run(inlets = listOf(AssetRef.byUri("s3://lake/raw")), wire = wire) { client ->
      val store = client.assetStateStore(AssetRef.byUri("s3://lake/raw"))
      store.set("k", "v")
      assertEquals("v", store.get("k"))
      store.delete("k")
      store.clear()
    }

    assertEquals(
      listOf(
        "SetAssetStateStore:uri:s3://lake/raw:k=v",
        "GetAssetStateStore:uri:s3://lake/raw:k",
        "DeleteAssetStateStore:uri:s3://lake/raw:k",
        "ClearAssetStateStore:uri:s3://lake/raw",
      ),
      stateCalls(),
    )
  }

  @Test
  @DisplayName("a value that is null, not JSON, or holds Airflow's reserved key is refused, and nothing is sent")
  fun valuesAreChecked() {
    val messages = mutableListOf<String?>()
    run(inlets = listOf(orders), wire = inletWire) { client ->
      val store = client.assetStateStore(orders)
      messages += assertThrows(IllegalArgumentException::class.java) { store.set("k", null) }.message
      messages += assertThrows(IllegalArgumentException::class.java) { store.set("k", Thread()) }.message
      messages += assertThrows(IllegalArgumentException::class.java) { store.set("k", mapOf("__airflow_state_ref__" to 1)) }.message
      store.set("k", mapOf("nested" to mapOf("__airflow_state_ref__" to 1)))
    }

    assertEquals(
      listOf(
        "AssetStateStore.set: value cannot be null, which Airflow reads as no value",
        "AssetStateStore.set: value holds java.lang.Thread, which JSON cannot hold; use a String, a Number, a Boolean, null, a List or a Map with String keys",
        "AssetStateStore.set: '__airflow_state_ref__' is reserved and cannot be a top-level key of the value",
      ),
      messages,
    )
    assertEquals(listOf("SetAssetStateStore:name:orders:k={nested={__airflow_state_ref__=1}}"), stateCalls())
  }

  @Test
  @DisplayName("a key or a value with a lone surrogate is refused, since it would be stored as a question mark")
  fun loneSurrogates() {
    val messages = mutableListOf<String?>()
    run(inlets = listOf(orders), wire = inletWire) { client ->
      val store = client.assetStateStore(orders)
      messages += assertThrows(IllegalArgumentException::class.java) { store.get("k\ud800") }.message
      messages += assertThrows(IllegalArgumentException::class.java) { store.set("k\ud800", 1) }.message
      messages += assertThrows(IllegalArgumentException::class.java) { store.delete("\udc00") }.message
      messages += assertThrows(IllegalArgumentException::class.java) { store.set("k", listOf("v\ud800")) }.message
      store.set("pair", "\ud83d\ude00")
    }

    val surrogate = "holds a lone surrogate, which has no UTF-8 encoding and would be stored as `?`"
    assertEquals(
      listOf(
        "AssetStateStore.get: key $surrogate",
        "AssetStateStore.set: key $surrogate",
        "AssetStateStore.delete: key $surrogate",
        "AssetStateStore.set: value[0] $surrogate",
      ),
      messages,
    )
    assertEquals(listOf("SetAssetStateStore:name:orders:pair=\ud83d\ude00"), stateCalls())
  }

  @Test
  @DisplayName("a client that no run made has no task assets, and a null asset is refused")
  fun clientWithoutAssets() {
    val details = assetDetails("t", taskAssetsWire())
    val client = Client(details, supervisor)

    assertEquals(
      "Client.assetStateStore: this client has no task assets; the runtime sets them",
      assertThrows(IllegalStateException::class.java) { client.assetStateStore(orders) }.message,
    )
    assertEquals(
      "Client.assetStateStore: asset cannot be null",
      assertThrows(IllegalArgumentException::class.java) { client.assetStateStore(null as Asset?) }.message,
    )
    assertNull(supervisor.calls.firstOrNull())
  }
}
