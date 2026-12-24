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

import org.apache.airflow.sdk.AirflowSkipException
import org.apache.airflow.sdk.ApiError
import org.apache.airflow.sdk.Asset
import org.apache.airflow.sdk.AssetAlias
import org.apache.airflow.sdk.AssetLike
import org.apache.airflow.sdk.AssetRef
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.TriggerDagRun
import org.apache.airflow.sdk.execution.comm.RetryTask
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.comm.SucceedTask
import org.apache.airflow.sdk.execution.comm.TaskState
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

class OutletEventsTest {
  private val orders = Asset("orders", "s3://lake/orders")
  private val customers = Asset("customers", "s3://lake/customers")
  private val exports = AssetAlias("exports")
  private val supervisor = AssetSupervisor()
  private val ordersKey = mapOf("name" to "orders", "uri" to "s3://lake/orders")

  @BeforeEach
  fun reset() {
    LogSender.messages.clear()
    AssetBodyTask.body = { _, _ -> }
  }

  /** Runs one task that declares [outlets] and the Dag's [wire] assets, with [body] as its code, and returns the result. */
  private fun run(
    outlets: List<AssetLike>,
    wire: Map<String, Any?>?,
    inlets: List<AssetLike> = emptyList(),
    shouldRetry: Boolean = false,
    details: StartupDetails = assetDetails("t", wire, shouldRetry),
    body: (Context, Client) -> Unit,
  ): Any {
    AssetBodyTask.body = body
    val bundle =
      dagBundle {
        task<Unit>("t", AssetBodyTask::class.java).inlets(*inlets.toTypedArray()).outlets(*outlets.toTypedArray())
      }
    return TaskRunner.runTask(bundle, details, Client(details, supervisor))
  }

  private fun succeeded(result: Any): SucceedTask = assertInstanceOf(SucceedTask::class.java, result) as SucceedTask

  private val ordersWire = listOf(wireProfile("Asset", "orders", "s3://lake/orders"))

  private fun outlets(vararg profiles: Map<String, Any?>) = taskAssetsWire(outlets = profiles.toList())

  private fun errors() = LogSender.messages.filter { it.level == Level.ERROR }.map { it.event }

  @Test
  @DisplayName("an outlet the task touches is reported with empty extra, and task_outlets lists every outlet")
  fun touchedOutletIsReported() {
    val result =
      succeeded(
        run(
          listOf(orders, exports),
          outlets(ordersWire[0], wireProfile("AssetAlias", "exports")),
        ) { context, _ -> context.outletEvents(orders) },
      )

    assertEquals(listOf(mapOf("dest_asset_key" to ordersKey, "extra" to emptyMap<String, Any?>())), result.events)
    assertEquals(
      listOf("Asset:orders:s3://lake/orders", "AssetAlias:exports:null"),
      result.outlets.map { "${it.type}:${it.name}:${it.uri}" },
    )
  }

  @Test
  @DisplayName("a task that touches no outlet reports no event, and still lists its outlets for Airflow to record one each")
  fun untouchedOutlet() {
    val result = succeeded(run(listOf(orders), outlets(ordersWire[0])) { _, _ -> })

    assertEquals(emptyList<Any>(), result.events)
    assertEquals(listOf("orders"), result.outlets.map { it.name })
  }

  @Test
  @DisplayName("a task with no outlet sends empty lists")
  fun noOutlets() {
    val result = succeeded(run(emptyList(), taskAssetsWire()) { _, _ -> })

    assertEquals(emptyList<Any>(), result.outlets)
    assertEquals(emptyList<Any>(), result.events)
  }

  @Test
  @DisplayName("setExtra replaces what an earlier call set, and null is an empty map")
  fun setExtraLastWins() {
    val result =
      succeeded(
        run(listOf(orders), outlets(ordersWire[0])) { context, _ ->
          context.outletEvents(orders).setExtra(mapOf("a" to 1, "b" to listOf(1, 2.0, null)))
          context.outletEvents(orders).setExtra(mapOf("z" to "last", "a" to mapOf("k" to true)))
        },
      )
    val cleared =
      succeeded(
        run(listOf(orders), outlets(ordersWire[0])) { context, _ ->
          context.outletEvents(orders).setExtra(mapOf("a" to 1))
          context.outletEvents(orders).setExtra(null)
        },
      )

    assertEquals(
      listOf(mapOf("dest_asset_key" to ordersKey, "extra" to mapOf("a" to mapOf("k" to true), "z" to "last"))),
      result.events,
    )
    assertEquals(listOf(mapOf("dest_asset_key" to ordersKey, "extra" to emptyMap<String, Any?>())), cleared.outletEvents)
  }

  @Test
  @DisplayName("an extra that is not JSON is refused with the method's name")
  fun extraMustBeJson() {
    var failure: Throwable? = null
    run(listOf(orders), outlets(ordersWire[0])) { context, _ ->
      failure = assertThrows(IllegalArgumentException::class.java) { context.outletEvents(orders).setExtra(mapOf("t" to Thread())) }
    }

    assertEquals(
      "OutletEventAccessor.setExtra: extra[\"t\"] holds java.lang.Thread, which JSON cannot hold; use a String, a Number, a Boolean, " +
        "null, a List or a Map with String keys",
      failure!!.message,
    )
  }

  @Test
  @DisplayName("partition keys: one event each, in code point order, with the extra, each key once")
  fun partitionKeys() {
    val result =
      succeeded(
        run(listOf(orders), outlets(ordersWire[0])) { context, _ ->
          val accessor = context.outletEvents(orders)
          accessor.setExtra(mapOf("rows" to 3))
          accessor.addPartitions("b", "a")
          accessor.addPartitions("a", "\ud83d\ude00", "\uff21")
          accessor.addPartitions()
        },
      )

    assertEquals(
      listOf("a", "b", "\uff21", "\ud83d\ude00").map {
        mapOf("dest_asset_key" to ordersKey, "extra" to mapOf("rows" to 3), "partition_key" to it)
      },
      result.events,
    )
  }

  @Test
  @DisplayName("an accessor with no key added gives one event, as Python's empty set does")
  fun noPartitionKeys() {
    val result = succeeded(run(listOf(orders), outlets(ordersWire[0])) { context, _ -> context.outletEvents(orders).addPartitions() })

    assertEquals(listOf(mapOf("dest_asset_key" to ordersKey, "extra" to emptyMap<String, Any?>())), result.events)
  }

  @Test
  @DisplayName("a partition key must not be blank or over 250 characters, counted as code points, and no key is kept when one is refused")
  fun partitionKeyLimits() {
    val messages = mutableListOf<String?>()
    val result =
      succeeded(
        run(listOf(orders), outlets(ordersWire[0])) { context, _ ->
          val accessor = context.outletEvents(orders)
          val astral = "\ud83d\ude00".repeat(250)
          accessor.addPartitions("a".repeat(250), astral)
          for (key in listOf("", "  ", "\u00a0\t", "\u0085", "a".repeat(251), astral + "x", "\ud83d\ude00".repeat(251))) {
            messages += assertThrows(IllegalArgumentException::class.java) { accessor.addPartitions("kept?", key) }.message
          }
          @Suppress("UNCHECKED_CAST")
          assertThrows(IllegalArgumentException::class.java) { accessor.addPartitions(*(arrayOf<String?>("kept?", null) as Array<String>)) }
        },
      )

    assertEquals(
      listOf(
        "OutletEventAccessor.addPartitions: a partition key must not be empty or only whitespace, got \"\"",
        "OutletEventAccessor.addPartitions: a partition key must not be empty or only whitespace, got \"  \"",
        "OutletEventAccessor.addPartitions: a partition key must not be empty or only whitespace, got \"\u00a0\t\"",
        "OutletEventAccessor.addPartitions: a partition key must not be empty or only whitespace, got \"\u0085\"",
        "OutletEventAccessor.addPartitions: a partition key must be at most 250 characters, got 251",
        "OutletEventAccessor.addPartitions: a partition key must be at most 250 characters, got 251",
        "OutletEventAccessor.addPartitions: a partition key must be at most 250 characters, got 251",
      ),
      messages,
    )
    assertEquals(listOf("a".repeat(250), "\ud83d\ude00".repeat(250)), result.events.map { it["partition_key"] })
  }

  @Test
  @DisplayName("an alias event names its destination asset and carries its own extra, the asset's extra and a normalized URI")
  fun aliasEvents() {
    supervisor.byName["known"] = assetOf("known", "s3://lake/known", mapOf("owner" to "x"))
    supervisor.byUri["s3://lake/by-uri"] = assetOf("by_uri", "s3://lake/by-uri")
    val declared = Asset("declared", "S3://Lake/Declared") { it.extra(mapOf("tier" to 1)) }
    val fresh = Asset("fresh", "S3://Lake/Fresh") { it.extra(mapOf("a" to "b")) }
    val wire =
      outlets(
        wireProfile("AssetAlias", "exports"),
        wireProfile("AssetAlias", "other"),
        wireProfile("Asset", "declared", "s3://lake/declared"),
      )

    val result =
      succeeded(
        run(listOf(exports, AssetAlias("other"), declared), wire) { context, _ ->
          val alias = context.outletEvents(exports)
          alias.add(declared)
          alias.add(fresh, mapOf("rows" to 10))
          alias.add(AssetRef.byName("known"))
          alias.add(AssetRef.byUri("s3://lake/by-uri"), mapOf("n" to 1))
          context.outletEvents(AssetAlias("other")).add(fresh)
        },
      )

    fun event(
      alias: String,
      name: String,
      uri: String,
      destExtra: Map<String, Any?>,
      extra: Map<String, Any?>,
    ) = mapOf(
      "source_alias_name" to alias,
      "dest_asset_key" to mapOf("name" to name, "uri" to uri),
      "dest_asset_extra" to destExtra,
      "extra" to extra,
    )
    assertEquals(
      listOf(
        event("exports", "declared", "s3://lake/declared", mapOf("tier" to 1), emptyMap()),
        event("exports", "fresh", "s3://lake/fresh", mapOf("a" to "b"), mapOf("rows" to 10)),
        event("exports", "known", "s3://lake/known", mapOf("owner" to "x"), emptyMap()),
        event("exports", "by_uri", "s3://lake/by-uri", emptyMap(), mapOf("n" to 1)),
        event("other", "fresh", "s3://lake/fresh", mapOf("a" to "b"), emptyMap()),
      ),
      result.events,
    )
    // Each URI the author typed that the run context does not hold in that spelling is normalized once, and each
    // reference looked up once.
    assertEquals(
      listOf(
        "ValidateInletsAndOutlets",
        "NormalizeAssetUris:[S3://Lake/Declared]",
        "NormalizeAssetUris:[S3://Lake/Fresh]",
        "GetAssetByName:known",
        "GetAssetByUri:s3://lake/by-uri",
      ),
      supervisor.calls,
    )
  }

  @Test
  @DisplayName("an alias event of a reference that points at no asset throws, and an alias takes no partition key")
  fun aliasMisuse() {
    val messages = mutableListOf<String?>()
    val result =
      succeeded(
        run(listOf(exports), outlets(wireProfile("AssetAlias", "exports"))) { context, _ ->
          val alias = context.outletEvents(exports)
          messages += assertThrows(IllegalStateException::class.java) { alias.add(AssetRef.byName("gone")) }.message
          messages += assertThrows(IllegalStateException::class.java) { alias.add(AssetRef.byUri("s3://gone"), mapOf("a" to 1)) }.message
          messages += assertThrows(IllegalStateException::class.java) { alias.addPartitions("p") }.message
          alias.setExtra(mapOf("ignored" to true))
        },
      )

    assertEquals(
      listOf(
        "OutletEventAccessor.add: AssetRef.byName(\"gone\") points at no asset",
        "OutletEventAccessor.add: AssetRef.byUri(\"s3://gone\") points at no asset",
        "OutletEventAccessor.addPartitions is not supported on AssetAlias(\"exports\"): a partition key belongs to a concrete asset",
      ),
      messages,
    )
    assertEquals(emptyList<Any>(), result.events)
  }

  @Test
  @DisplayName("an asset that is not an outlet logs an error and its events are dropped, and so does an alias")
  fun undeclaredOutletIsLoggedAndDropped() {
    val other = Asset("other", "s3://lake/other")
    val result =
      succeeded(
        run(listOf(orders), outlets(ordersWire[0])) { context, _ ->
          context.outletEvents(other).setExtra(mapOf("a" to 1))
          context.outletEvents(other).addPartitions("p")
          context.outletEvents(AssetAlias("nope")).add(orders)
          context.outletEvents(orders).setExtra(mapOf("kept" to 1))
        },
      )

    assertEquals(listOf(mapOf("dest_asset_key" to ordersKey, "extra" to mapOf("kept" to 1))), result.events)
    assertEquals(
      listOf(
        "Context.outletEvents: Asset(\"other\", \"s3://lake/other\") is not an outlet of this task; its events are dropped",
        "Context.outletEvents: AssetAlias(\"nope\") is not an outlet of this task; its events are dropped",
      ),
      errors(),
    )
  }

  @Test
  @DisplayName("add on the accessor of an asset logs an error and records nothing, where Python returns silently")
  fun addOnAnAssetIsLoggedAndDropped() {
    val result =
      succeeded(
        run(listOf(orders), outlets(ordersWire[0])) { context, _ -> context.outletEvents(orders).add(Asset("x", "s3://x")) },
      )

    assertEquals(listOf(mapOf("dest_asset_key" to ordersKey, "extra" to emptyMap<String, Any?>())), result.events)
    assertEquals(
      listOf(
        "Context.outletEvents: add is only for an alias outlet, but this outlet is Asset(\"orders\", \"s3://lake/orders\"); the event is dropped",
      ),
      errors(),
    )
  }

  @Test
  @DisplayName("an outlet declared as a reference is looked up when the task first touches it, once, and its events are the asset's")
  fun outletReference() {
    supervisor.byName["orders"] = assetOf("orders", "s3://lake/orders")
    val ref = AssetRef.byName("orders")

    val result =
      succeeded(
        run(listOf(ref), outlets(wireProfile("AssetNameRef", name = "orders"))) { context, _ ->
          context.outletEvents(ref).setExtra(mapOf("a" to 1))
          context.outletEvents(ref).addPartitions("p")
          context.outletEvents(orders).setExtra(mapOf("b" to 2))
        },
      )

    assertEquals(
      listOf(mapOf("dest_asset_key" to ordersKey, "extra" to mapOf("b" to 2), "partition_key" to "p")),
      result.events,
    )
    assertEquals(listOf("ValidateInletsAndOutlets", "GetAssetByName:orders"), supervisor.calls)
    assertEquals(listOf("AssetNameRef:orders"), result.outlets.map { "${it.type}:${it.name}" })
    assertEquals(emptyList<String>(), errors())
  }

  @Test
  @DisplayName("an asset that an outlet reference points at is an outlet: touching it looks the reference up, once")
  fun assetBehindAnOutletReference() {
    supervisor.byUri["s3://lake/orders"] = assetOf("orders", "s3://lake/orders")

    val result =
      succeeded(
        run(listOf(AssetRef.byUri("s3://lake/orders")), outlets(wireProfile("AssetUriRef", uri = "s3://lake/orders"))) { context, _ ->
          context.outletEvents(orders).setExtra(mapOf("a" to 1))
          context.outletEvents(orders).addPartitions("p")
        },
      )

    assertEquals(listOf(mapOf("dest_asset_key" to ordersKey, "extra" to mapOf("a" to 1), "partition_key" to "p")), result.events)
    assertEquals(
      listOf("ValidateInletsAndOutlets", "NormalizeAssetUris:[s3://lake/orders]", "GetAssetByUri:s3://lake/orders"),
      supervisor.calls,
    )
    assertEquals(emptyList<String>(), errors())
  }

  @Test
  @DisplayName("an outlet reference that points at no asset throws when the task touches it, and not before")
  fun outletReferenceMiss() {
    var message: String? = null

    val result =
      succeeded(
        run(listOf(AssetRef.byName("gone")), outlets(wireProfile("AssetNameRef", name = "gone"))) { context, _ ->
          message = assertThrows(IllegalStateException::class.java) { context.outletEvents(AssetRef.byName("gone")) }.message
        },
      )

    assertEquals("Context.outletEvents: AssetRef.byName(\"gone\") points at no asset", message)
    assertEquals(emptyList<Any>(), result.events)
  }

  @Test
  @DisplayName("a URI the run context does not hold as typed is normalized once, and one that it holds is not")
  fun urisOfOtherAssets() {
    val fresh = Asset("fresh", "S3://Lake/Fresh")

    val result =
      succeeded(
        run(listOf(orders), outlets(ordersWire[0])) { context, _ ->
          context.outletEvents(fresh).setExtra(mapOf("a" to 1))
          context.outletEvents(fresh).addPartitions("p")
          context.outletEvents(Asset("orders", "S3://LAKE/orders")).setExtra(mapOf("b" to 1))
          context.outletEvents(Asset("orders", "S3://LAKE/orders")).setExtra(mapOf("b" to 2))
          context.outletEvents(Asset("orders", "s3://lake/orders")).setExtra(mapOf("b" to 3))
        },
      )

    assertEquals(listOf(mapOf("dest_asset_key" to ordersKey, "extra" to mapOf("b" to 3))), result.events)
    assertEquals(
      listOf("ValidateInletsAndOutlets", "NormalizeAssetUris:[S3://Lake/Fresh]", "NormalizeAssetUris:[S3://LAKE/orders]"),
      supervisor.calls,
    )
  }

  @Test
  @DisplayName("a URI that cannot be normalized when the task first touches its asset throws, records nothing, and is asked again")
  fun normalizationFailsWhenTheTaskTouchesTheAsset() {
    val fresh = Asset("fresh", "S3://Lake/Fresh")
    val messages = mutableListOf<String?>()

    val result =
      succeeded(
        run(listOf(orders), outlets(ordersWire[0])) { context, _ ->
          supervisor.failure = ApiError("[GENERIC_ERROR] bad scheme")
          messages += assertThrows(IllegalStateException::class.java) { context.outletEvents(fresh) }.message
          supervisor.failure = null
          context.outletEvents(fresh).setExtra(mapOf("a" to 1))
        },
      )

    assertEquals(listOf("normalizing the asset URIs: [GENERIC_ERROR] bad scheme"), messages)
    // The asset is no outlet, so its events are dropped, but its URI was asked for again after the failure.
    assertEquals(emptyList<Any>(), result.events)
    assertEquals(
      listOf("ValidateInletsAndOutlets", "NormalizeAssetUris:[S3://Lake/Fresh]", "NormalizeAssetUris:[S3://Lake/Fresh]"),
      supervisor.calls,
    )
  }

  @Test
  @DisplayName("an asset of the name of an outlet and another URI is another asset: it is no outlet, and no event of it is sent")
  fun sameNameOtherUri() {
    val elsewhere = Asset("orders", "S3://Lake/Elsewhere")

    val result =
      succeeded(
        run(listOf(orders), outlets(ordersWire[0])) { context, _ ->
          context.outletEvents(elsewhere).setExtra(mapOf("lost" to true))
          context.outletEvents(elsewhere).addPartitions("p")
          context.outletEvents(orders).setExtra(mapOf("kept" to true))
        },
      )

    assertEquals(listOf(mapOf("dest_asset_key" to ordersKey, "extra" to mapOf("kept" to true))), result.events)
    assertEquals(
      listOf("Context.outletEvents: Asset(\"orders\", \"S3://Lake/Elsewhere\") is not an outlet of this task; its events are dropped"),
      errors(),
    )
  }

  @Test
  @DisplayName("an alias event for an asset of the name of a declared one and another URI is for that other URI")
  fun aliasEventSameNameOtherUri() {
    val elsewhere = Asset("orders", "S3://Lake/Elsewhere")

    val result =
      succeeded(
        run(listOf(exports, orders), outlets(wireProfile("AssetAlias", "exports"), ordersWire[0])) { context, _ ->
          context.outletEvents(exports).add(elsewhere)
        },
      )

    assertEquals(
      listOf(
        mapOf(
          "source_alias_name" to "exports",
          "dest_asset_key" to mapOf("name" to "orders", "uri" to "s3://lake/elsewhere"),
          "dest_asset_extra" to emptyMap<String, Any?>(),
          "extra" to emptyMap<String, Any?>(),
        ),
      ),
      result.events,
    )
  }

  @Test
  @DisplayName("a reference is looked up once, and so is one that points at no asset, whichever way it is asked for")
  fun lookupsAreKept() {
    supervisor.byName["orders"] = assetOf("orders", "s3://lake/orders")
    val messages = mutableListOf<String?>()

    succeeded(
      run(listOf(orders), outlets(ordersWire[0])) { context, _ ->
        context.outletEvents(AssetRef.byName("orders")).setExtra(mapOf("a" to 1))
        context.outletEvents(AssetRef.byName("orders")).setExtra(mapOf("a" to 2))
        // The lookup by name taught the SDK the URI too.
        context.outletEvents(AssetRef.byUri("s3://lake/orders")).setExtra(mapOf("a" to 3))
        repeat(2) { messages += assertThrows(IllegalStateException::class.java) { context.outletEvents(AssetRef.byName("gone")) }.message }
      },
    )

    assertEquals(listOf("ValidateInletsAndOutlets", "GetAssetByName:orders", "GetAssetByName:gone"), supervisor.calls)
    assertEquals(2, messages.size)
  }

  @Test
  @DisplayName("add refuses null with the method's name, on an alias and on another accessor")
  fun addRefusesNull() {
    val messages = mutableListOf<String?>()

    run(listOf(exports, orders), outlets(wireProfile("AssetAlias", "exports"), ordersWire[0])) { context, _ ->
      for (accessor in listOf(context.outletEvents(exports), context.outletEvents(orders))) {
        messages += assertThrows(IllegalArgumentException::class.java) { accessor.add(null as Asset?) }.message
        messages += assertThrows(IllegalArgumentException::class.java) { accessor.add(null as Asset?, mapOf("a" to 1)) }.message
        messages += assertThrows(IllegalArgumentException::class.java) { accessor.add(null as AssetRef?) }.message
        messages += assertThrows(IllegalArgumentException::class.java) { accessor.add(null as AssetRef?, null) }.message
      }
    }

    assertEquals(List(8) { "OutletEventAccessor.add: asset cannot be null" }, messages)
    assertEquals(emptyList<String>(), errors())
  }

  @Test
  @DisplayName("a lone surrogate in a partition key or an extra is refused, since it would be stored as a question mark")
  fun loneSurrogates() {
    val lone = "a\ud800b"
    val messages = mutableListOf<String?>()

    val result =
      succeeded(
        run(listOf(exports, orders), outlets(wireProfile("AssetAlias", "exports"), ordersWire[0])) { context, _ ->
          val accessor = context.outletEvents(orders)
          messages += assertThrows(IllegalArgumentException::class.java) { accessor.addPartitions("kept?", lone) }.message
          messages += assertThrows(IllegalArgumentException::class.java) { accessor.setExtra(mapOf("k" to listOf(lone))) }.message
          messages += assertThrows(IllegalArgumentException::class.java) { accessor.setExtra(mapOf(lone to 1)) }.message
          messages +=
            assertThrows(IllegalArgumentException::class.java) { context.outletEvents(exports).add(orders, mapOf("k" to lone)) }.message
          // A pair is not lone.
          accessor.setExtra(mapOf("k" to "\ud83d\ude00"))
        },
      )

    assertEquals(
      listOf(
        "OutletEventAccessor.addPartitions: a partition key holds a lone surrogate, which has no UTF-8 encoding and would be stored as `?`",
        "OutletEventAccessor.setExtra: extra[\"k\"][0] holds a lone surrogate, which has no UTF-8 encoding and would be stored as `?`",
        "OutletEventAccessor.setExtra: extra has a key that holds a lone surrogate, which has no UTF-8 encoding and would be stored as `?`",
        "OutletEventAccessor.add: extra[\"k\"] holds a lone surrogate, which has no UTF-8 encoding and would be stored as `?`",
      ),
      messages,
    )
    assertEquals(listOf(mapOf("dest_asset_key" to ordersKey, "extra" to mapOf("k" to "\ud83d\ude00"))), result.events)
  }

  @Test
  @DisplayName("a mapped instance reports the same outlets as any other")
  fun mappedInstance() {
    val details = assetDetails("t", outlets(ordersWire[0])).also { it.ti.mapIndex = 2 }

    val result = succeeded(run(listOf(orders), null, details = details) { context, _ -> context.outletEvents(orders) })

    assertEquals(listOf(mapOf("dest_asset_key" to ordersKey, "extra" to emptyMap<String, Any?>())), result.events)
  }

  @Test
  @DisplayName("a task that fails or retries reports no outlet and no event")
  fun failedTaskReportsNothing() {
    val body: (Context, Client) -> Unit = { context, _ ->
      context.outletEvents(orders).setExtra(mapOf("a" to 1))
      error("boom")
    }

    val failed = run(listOf(orders), outlets(ordersWire[0]), body = body)
    val retried = run(listOf(orders), outlets(ordersWire[0]), shouldRetry = true, body = body)

    assertEquals(TaskState.State.FAILED, (failed as TaskState).state)
    assertInstanceOf(RetryTask::class.java, retried)
  }

  @Test
  @DisplayName("a task that skips itself reports no outlet and no event")
  fun skippedTaskReportsNothing() {
    val skipped =
      run(listOf(orders), outlets(ordersWire[0])) { context, _ ->
        context.outletEvents(orders).setExtra(mapOf("a" to 1))
        throw AirflowSkipException("nothing to do")
      }

    assertEquals(TaskState.State.SKIPPED, (skipped as TaskState).state)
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

    val failure = assertThrows(IllegalStateException::class.java) { context.outletEvents(orders) }

    assertEquals("Context.outletEvents: this context has no task assets; the runtime sets them", failure.message)
  }

  @Test
  @DisplayName("a handler of a Python Dag uses the assets of the @task.stub that the run context carries, and reports them")
  fun handlerUsesTheStubsAssets() {
    val dag =
      DagDef("test_dag").also {
        it.addTask(
          org.apache.airflow.sdk
            .TaskDef("t", AssetBodyTask::class.java),
        )
      }
    val bundle =
      org.apache.airflow.sdk
        .Bundle(emptyList())
    bundle.taskHandlers["test_dag"] = dag
    val details =
      assetDetails("t", taskAssetsWire(inlets = listOf(wireProfile("Asset", "customers", "s3://lake/customers")), outlets = ordersWire))
    supervisor.events = listOf(eventResponse(4))
    var inletIds: List<Int> = emptyList()
    AssetBodyTask.body = { context, client ->
      context.outletEvents(orders).setExtra(mapOf("from" to "handler"))
      inletIds = client.inletEvents(customers).query().map { it.id }
    }

    val result = succeeded(TaskRunner.runTask(bundle, details, Client(details, supervisor)))

    assertEquals(listOf(4), inletIds)
    assertEquals(listOf(mapOf("dest_asset_key" to ordersKey, "extra" to mapOf("from" to "handler"))), result.events)
    assertEquals(listOf("orders"), result.outlets.map { it.name })
  }

  @Test
  @DisplayName("a handler of a Python Dag matches an asset by name and URI: the name of a stub asset and another URI is another asset")
  fun handlerMatchesByNameAndUri() {
    val dag =
      DagDef("test_dag").also {
        it.addTask(
          org.apache.airflow.sdk
            .TaskDef("t", AssetBodyTask::class.java),
        )
      }
    val bundle =
      org.apache.airflow.sdk
        .Bundle(emptyList())
    bundle.taskHandlers["test_dag"] = dag
    val details =
      assetDetails(
        "t",
        taskAssetsWire(inlets = listOf(wireProfile("Asset", "customers", "s3://lake/customers")), outlets = ordersWire),
        consumed = listOf(consumedEvent("orders", "s3://lake/orders"), consumedEvent("orders", "s3://lake/other")),
      )
    val elsewhere = Asset("orders", "S3://Lake/Other")
    val inletElsewhere = Asset("customers", "S3://Lake/Other")
    val messages = mutableListOf<String?>()
    var triggering: List<String> = emptyList()
    AssetBodyTask.body = { context, client ->
      context.outletEvents(elsewhere).setExtra(mapOf("lost" to true))
      context.outletEvents(orders).setExtra(mapOf("kept" to true))
      messages += assertThrows(IllegalStateException::class.java) { client.inletEvents(inletElsewhere) }.message
      triggering = context.triggeringAssetEvents(elsewhere).map { it.asset.uri }
      // The state store addresses an asset by its name, whatever its URI, as Python's does.
      client.assetStateStore(Asset("customers", "S3://Lake/Other")).set("k", 1)
    }

    val result = succeeded(TaskRunner.runTask(bundle, details, Client(details, supervisor)))

    assertEquals(listOf(mapOf("dest_asset_key" to ordersKey, "extra" to mapOf("kept" to true))), result.events)
    assertEquals(listOf("Client.inletEvents: Asset(\"customers\", \"S3://Lake/Other\") is not an inlet of this task"), messages)
    assertEquals(listOf("s3://lake/other"), triggering)
    assertEquals(listOf("SetAssetStateStore:name:customers:k=1"), supervisor.calls.filter { it.contains("AssetStateStore") })
    assertEquals(
      listOf(
        "Context.outletEvents: Asset(\"orders\", \"S3://Lake/Other\") is not an outlet of this task; its events are dropped",
      ),
      errors(),
    )
  }

  @Test
  @DisplayName("a task that triggers a Dag run reports its outlets too")
  fun triggerTaskReportsOutlets() {
    val details = assetDetails("trigger", outlets(ordersWire[0]))
    val bundle = dagBundle { task("trigger", TriggerDagRun("downstream")).outlets(orders) }
    val client =
      object : org.apache.airflow.sdk.execution.Client by supervisor {
        override fun triggerDagRun(
          dagId: String,
          runId: String,
          logicalDate: java.time.OffsetDateTime?,
          runAfter: java.time.OffsetDateTime?,
          conf: Map<String, Any?>?,
          resetDagRun: Boolean,
          note: String?,
        ) = false

        override fun isDagPaused(dagId: String) = false

        override fun setXCom(
          key: String,
          value: Any?,
          dagId: String,
          taskId: String,
          runId: String,
          mapIndex: Int,
        ) = Unit
      }

    val result = succeeded(TaskRunner.runTask(bundle, details, Client(details, client)))

    assertEquals(listOf("orders"), result.outlets.map { it.name })
    assertEquals(emptyList<Any>(), result.events)
  }
}
