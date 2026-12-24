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

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.math.BigDecimal
import java.math.BigInteger

private fun message(block: () -> Unit): String? = assertThrows(IllegalArgumentException::class.java, block).message

private fun asset(
  name: String,
  uri: String,
  group: String = "asset",
  extra: Map<String, Any?> = emptyMap(),
) = mapOf("__type" to "asset", "name" to name, "uri" to uri, "group" to group, "extra" to extra)

class AssetTest {
  @Test
  @DisplayName("an asset with a name and a URI, a group and an extra is sent as Python's encode_asset_like writes it")
  fun fullAsset() {
    val asset = Asset("orders", "s3://lake/orders") { it.group("sales").extra(mapOf("b" to 1, "a" to listOf(2.0, null))) }

    assertEquals(asset("orders", "s3://lake/orders", "sales", mapOf("a" to listOf(2.0, null), "b" to 1)), formOf(asset))
  }

  @Test
  @DisplayName("an asset with only a name, or only a URI, leaves the other for Airflow to fill in")
  fun nameOrUriOnly() {
    assertEquals(mapOf("__type" to "asset", "name" to "x", "group" to "asset", "extra" to emptyMap<String, Any?>()), formOf(Asset("x")))
    assertEquals(
      mapOf("__type" to "asset", "uri" to "FILE:///tmp/Customers/", "group" to "asset", "extra" to emptyMap<String, Any?>()),
      formOf(Asset.fromUri("FILE:///tmp/Customers/")),
    )
  }

  @Test
  @DisplayName("a group is sent as typed, an empty one too, and an unset or null one is the group asset")
  fun group() {
    assertEquals("", formOf(Asset("a", "b") { it.group("") })["group"])
    assertEquals("g", formOf(Asset("a", "b") { it.group("g") })["group"])
    assertEquals("asset", formOf(Asset("a", "b") { })["group"])
    assertEquals("asset", formOf(Asset("a", "b") { it.group(null) })["group"])
  }

  @Test
  @DisplayName("the extra keeps null, integers and floats as typed, and is written in key order")
  fun extraValues() {
    val extra =
      linkedMapOf<String, Any?>(
        "z" to null,
        "int" to 1,
        "float" to 2.0,
        "long" to Long.MAX_VALUE,
        "big" to BigInteger.valueOf(7),
        "nested" to mapOf("k" to listOf(true, "s")),
      )

    val written = formOf(Asset("a", "b") { it.extra(extra) })["extra"] as Map<*, *>

    assertEquals(listOf("big", "float", "int", "long", "nested", "z"), written.keys.toList())
    assertEquals(
      mapOf(
        "z" to null,
        "int" to 1,
        "float" to 2.0,
        "long" to Long.MAX_VALUE,
        "big" to 7L,
        "nested" to mapOf("k" to listOf(true, "s")),
      ),
      written,
    )
    assertEquals(Double::class.javaObjectType, written["float"]!!.javaClass)
    assertEquals(Integer::class.javaObjectType, written["int"]!!.javaClass)
  }

  @Test
  @DisplayName("a number that is not a Byte, Short, Int, Long, Float, Double or BigInteger is refused with what to use")
  fun extraRefusesOtherNumbers() {
    val use =
      "which JSON cannot hold exactly; use an Int, a Long, a Double or a BigInteger that fits a Long, " +
        "or a String to keep the digits"
    assertEquals(
      "Asset: extra[\"a\"] holds a java.math.BigDecimal, $use",
      message { Asset("n", "u") { it.extra(mapOf("a" to BigDecimal("1.10"))) } },
    )
    assertEquals(
      "Asset: extra[\"a\"][0] holds a java.util.concurrent.atomic.AtomicInteger, $use",
      message {
        Asset("n", "u") {
          it.extra(
            mapOf(
              "a" to
                listOf(
                  java.util.concurrent.atomic
                    .AtomicInteger(1),
                ),
            ),
          )
        }
      },
    )
    assertEquals(7L, (formOf(Asset("n", "u") { it.extra(mapOf("a" to BigInteger.valueOf(7))) })["extra"] as Map<*, *>)["a"])
  }

  @Test
  @DisplayName("the extra is copied, so changing the map afterwards changes nothing")
  fun extraIsCopied() {
    val extra = mutableMapOf<String, Any?>("a" to mutableListOf("x"))
    val asset = Asset("n", "u") { it.extra(extra) }

    extra["b"] = 1
    (extra["a"] as MutableList<String>).add("y")

    assertEquals(mapOf("a" to listOf("x")), formOf(asset)["extra"])
  }

  @Test
  @DisplayName("an extra that JSON cannot hold is refused with the key that holds it")
  fun extraErrors() {
    assertEquals(
      "Asset: extra[\"a\"] holds NaN, which JSON cannot hold",
      message { Asset("n", "u") { it.extra(mapOf("a" to Double.NaN)) } },
    )
    assertEquals(
      "Asset: extra[\"a\"][1] holds an infinite number, which JSON cannot hold",
      message { Asset("n", "u") { it.extra(mapOf("a" to listOf(1, Float.POSITIVE_INFINITY))) } },
    )
    assertEquals(
      "Asset: extra[\"a\"] holds a number MessagePack cannot hold",
      message { Asset("n", "u") { it.extra(mapOf("a" to BigInteger.TWO.pow(64))) } },
    )
    assertEquals(
      "Asset: extra[\"a\"] holds java.lang.Thread, which JSON cannot hold; use a String, a Number, a Boolean, null, a List or a Map with String keys",
      message { Asset("n", "u") { it.extra(mapOf("a" to Thread())) } },
    )
    assertEquals(
      "Asset: extra[\"a\"] has a key of type Integer; keys must be Strings",
      message { Asset("n", "u") { it.extra(mapOf("a" to mapOf(1 to "x"))) } },
    )
    val cycle = mutableMapOf<String, Any?>()
    cycle["self"] = cycle
    assertEquals("Asset: extra[\"self\"] refers back to itself, so it cannot be sent", message { Asset("n", "u") { it.extra(cycle) } })
  }

  @Test
  @DisplayName("a lone surrogate in an extra, as a value or as a key, is refused, since it would be stored as a question mark")
  fun extraRefusesALoneSurrogate() {
    val refusal = "holds a lone surrogate, which has no UTF-8 encoding and would be stored as `?`"

    assertEquals("Asset: extra[\"a\"] $refusal", message { Asset("n", "u") { it.extra(mapOf("a" to "\uD800")) } })
    assertEquals("Asset: extra[\"a\"][1] $refusal", message { Asset("n", "u") { it.extra(mapOf("a" to listOf("ok", "x\uDC00"))) } })
    assertEquals("Asset: extra has a key that $refusal", message { Asset("n", "u") { it.extra(mapOf("\uD800" to 1)) } })
    assertEquals(
      "Asset: extra[\"a\"] has a key that $refusal",
      message { Asset("n", "u") { it.extra(mapOf("a" to mapOf("\uDC00x" to 1))) } },
    )
    // A pair is no lone surrogate.
    assertEquals(mapOf("a" to "\uD83D\uDE00"), formOf(Asset("n", "u") { it.extra(mapOf("a" to "\uD83D\uDE00")) })["extra"])
  }

  @Test
  @DisplayName("a lone surrogate in a name, URI, group, reference, alias or team is refused, since it would be stored as a question mark")
  fun identifiersRefuseALoneSurrogate() {
    val refusal = "holds a lone surrogate, which has no UTF-8 encoding and would be stored as `?`"
    val lone = "a\uD800b"

    assertEquals("Asset: name $refusal", message { Asset(lone) })
    assertEquals("Asset: name $refusal", message { Asset(lone, "u") })
    assertEquals("Asset: uri $refusal", message { Asset("n", lone) })
    assertEquals("Asset: uri $refusal", message { Asset.fromUri(lone) })
    assertEquals("Asset: group $refusal", message { Asset("n", "u") { it.group(lone) } })
    assertEquals("AssetRef: name $refusal", message { AssetRef.byName(lone) })
    assertEquals("AssetRef: uri $refusal", message { AssetRef.byUri(lone) })
    assertEquals("AssetAlias: name $refusal", message { AssetAlias(lone) })
    assertEquals("AssetAlias: group $refusal", message { AssetAlias("al", lone) })
    assertEquals(
      "AssetAccessControl: an entry of producerTeams $refusal",
      message { Asset("a", "b").withAccessControl { it.producerTeams(listOf("ok", lone)) } },
    )
    assertEquals(
      "AssetAccessControl: an entry of consumerTeams $refusal",
      message { Asset("a", "b").withAccessControl { it.consumerTeams(listOf(lone)) } },
    )
    // A pair is no lone surrogate.
    assertEquals("a\uD83D\uDE00", formOf(Asset("a\uD83D\uDE00", "u"))["name"])
  }

  @Test
  @DisplayName("one map shared by two keys is written twice, not refused as a cycle")
  fun sharedMap() {
    val shared = mapOf("k" to 1)

    assertEquals(mapOf("a" to shared, "b" to shared), formOf(Asset("n", "u") { it.extra(mapOf("a" to shared, "b" to shared)) })["extra"])
  }

  @Test
  @DisplayName("access control is written only when it differs from the default")
  fun accessControl() {
    val plain = Asset("a", "b")
    assertEquals(null, formOf(plain.withAccessControl { })["access_control"])
    assertEquals(null, formOf(plain.withAccessControl { it.allowGlobal(true).producerTeams(emptyList()) })["access_control"])
    assertEquals(
      mapOf("producer_teams" to listOf("t"), "allow_global" to true),
      formOf(plain.withAccessControl { it.producerTeams(listOf("t")) })["access_control"],
    )
    assertEquals(
      mapOf("producer_teams" to emptyList<String>(), "allow_global" to false),
      formOf(plain.withAccessControl { it.allowGlobal(false) })["access_control"],
    )
    assertEquals(
      mapOf("producer_teams" to emptyList<String>(), "allow_global" to true, "consumer_teams" to emptyList<String>()),
      formOf(plain.withAccessControl { it.consumerTeams(emptyList()) })["access_control"],
    )
    assertEquals(
      mapOf("producer_teams" to listOf("p"), "allow_global" to false, "consumer_teams" to listOf("c")),
      formOf(plain.withAccessControl { it.producerTeams(listOf("p")).consumerTeams(listOf("c")).allowGlobal(false) })["access_control"],
    )
  }

  @Test
  @DisplayName("a blank access control team is refused")
  fun accessControlErrors() {
    assertEquals(
      "AssetAccessControl: each entry of producerTeams must be a non-empty string",
      message { Asset("a", "b").withAccessControl { it.producerTeams(listOf("ok", " ")) } },
    )
    assertEquals(
      "AssetAccessControl: each entry of consumerTeams must be a non-empty string",
      message { Asset("a", "b").withAccessControl { it.consumerTeams(listOf("")) } },
    )
  }

  @Test
  @DisplayName("withAccessControl returns a new asset and leaves the first as it was")
  fun immutable() {
    val first = Asset("a", "b")
    val second = first.withAccessControl { it.allowGlobal(false) }

    assertEquals(null, formOf(first)["access_control"])
    assertNotEquals(null, formOf(second)["access_control"])
  }

  @Test
  @DisplayName("an alias and a reference are sent as Python writes them")
  fun aliasAndRef() {
    assertEquals(mapOf("__type" to "asset_alias", "name" to "al", "group" to "g"), formOf(AssetAlias("al", "g")))
    assertEquals(mapOf("__type" to "asset_alias", "name" to "al", "group" to "asset"), formOf(AssetAlias("al")))
    assertEquals(mapOf("__type" to "asset_alias", "name" to "al", "group" to ""), formOf(AssetAlias("al", "")))
    assertEquals(mapOf("__type" to "asset_ref", "name" to "n"), formOf(AssetRef.byName("n")))
    assertEquals(mapOf("__type" to "asset_ref", "uri" to "u://x"), formOf(AssetRef.byUri("u://x")))
    assertEquals(mapOf("__type" to "asset_ref", "name" to " "), formOf(AssetRef.byName(" ")))
  }

  @Test
  @DisplayName("a task lists an asset with its fields under __var, as BaseSerialization writes them")
  fun taskForms() {
    assertEquals(
      mapOf("__type" to "asset", "__var" to mapOf("extra" to emptyMap<String, Any?>(), "group" to "asset", "name" to "x")),
      taskAssetForm(Asset("x")),
    )
    assertEquals(mapOf("__type" to "asset_ref", "__var" to mapOf("name" to "n")), taskAssetForm(AssetRef.byName("n")))
    assertEquals(mapOf("__type" to "asset_alias", "__var" to mapOf("group" to "asset", "name" to "al")), taskAssetForm(AssetAlias("al")))
  }

  @Test
  @DisplayName("an asset is refused for each name, URI and group Airflow refuses")
  fun validation() {
    assertEquals("Asset: name cannot be empty", message { Asset("") })
    assertEquals("Asset: name cannot be empty", message { Asset("", "u") })
    assertEquals("Asset: name cannot be just whitespace", message { Asset("  ", "u") })
    assertEquals("Asset: uri cannot be empty", message { Asset("n", "") })
    assertEquals("Asset: uri cannot be just whitespace", message { Asset("n", " \t") })
    assertEquals("Asset: uri cannot be empty", message { Asset.fromUri("") })
    assertEquals("Asset: group cannot be just whitespace", message { Asset("n", "u") { it.group(" ") } })
    assertEquals("Asset: prohibited name for asset: self", message { Asset("self") })
    assertEquals("Asset: prohibited name for asset: context", message { Asset("context", "u") })
    assertEquals("Asset: the URI scheme \"airflow\" is reserved", message { Asset("n", "airflow://x") })
    assertEquals("Asset: the URI scheme \"airflow\" is reserved", message { Asset.fromUri("AIRFLOW://x") })
  }

  @Test
  @DisplayName("1500 characters are accepted, 1501 are refused, and an emoji counts once")
  fun lengths() {
    Asset("n".repeat(1500), "u".repeat(1500))
    Asset("\uD83D\uDE00".repeat(1500))
    assertEquals("Asset: name cannot exceed 1500 characters", message { Asset("n".repeat(1501)) })
    assertEquals("Asset: uri cannot exceed 1500 characters", message { Asset("n", "u".repeat(1501)) })
    assertEquals("Asset: group cannot exceed 1500 characters", message { Asset("n", "u") { it.group("g".repeat(1501)) } })
    assertEquals("AssetAlias: name cannot exceed 1500 characters", message { AssetAlias("a".repeat(1501)) })
  }

  @Test
  @DisplayName("an asset is refused where Python's Asset refuses it: the name taken as the URI, the URI taken as the name")
  fun validationOfTheOtherField() {
    val reserved = "Asset: the URI scheme \"airflow\" is reserved"
    assertEquals(reserved, message { Asset("airflow://x") })
    assertEquals("Asset: prohibited name for asset: self", message { Asset.fromUri("self") })
    assertEquals("Asset: prohibited name for asset: context", message { Asset.fromUri("context") })
    // urlsplit drops leading control characters and spaces, and tabs and newlines anywhere
    assertEquals(reserved, message { Asset("n", " airflow://x") })
    assertEquals(reserved, message { Asset("n", "\u0001airflow://x") })
    assertEquals(reserved, message { Asset("n", "air\nflow://x") })
    assertEquals(reserved, message { Asset("n", "air\tflow://x") })
    assertEquals(reserved, message { Asset.fromUri("\r\nAirflow://x") })
  }

  @Test
  @DisplayName("a name that is only characters Python counts as white space is refused, as the NEL and the no-break space")
  fun pythonWhitespace() {
    assertEquals("Asset: name cannot be just whitespace", message { Asset("\u0085", "u") })
    assertEquals("Asset: name cannot be just whitespace", message { Asset("\u00a0 \u2007") })
    assertEquals("Asset: uri cannot be just whitespace", message { Asset("n", "\u202f") })
    assertEquals("AssetAlias: name cannot be just whitespace", message { AssetAlias("\u0085") })
    Asset("\u200b", "u")
  }

  @Test
  @DisplayName("a scheme that merely starts with airflow, a non-URI and an x- scheme are accepted")
  fun uriShapes() {
    Asset("n", "airflowx://x")
    Asset("n", "x-airflow://x")
    Asset("n", "not a uri")
    Asset("n", "s3://user:password@bucket/key")
  }

  @Test
  @DisplayName("a reference with no name or URI, and an alias with a blank name or group, are refused")
  fun refAndAliasErrors() {
    assertEquals("AssetRef: set name or uri", message { AssetRef.byName("") })
    assertEquals("AssetRef: set name or uri", message { AssetRef.byUri("") })
    assertEquals("AssetAlias: name cannot be empty", message { AssetAlias("") })
    assertEquals("AssetAlias: name cannot be just whitespace", message { AssetAlias(" ") })
    assertEquals("AssetAlias: group cannot be just whitespace", message { AssetAlias("a", " ") })
  }

  @Test
  @DisplayName("assets are equal over name, URI, group, extra and watcher names as Python's ==, whatever the order of the extra")
  fun equality() {
    val a = Asset("n", "u") { it.extra(linkedMapOf("x" to 1, "y" to 2)) }
    val b = Asset("n", "u") { it.extra(linkedMapOf("y" to 2, "x" to 1)) }

    assertEquals(a, b)
    assertEquals(a.hashCode(), b.hashCode())
    assertNotEquals(a, Asset("n", "u"))
    assertNotEquals(a, Asset("n", "u") { it.extra(mapOf("x" to 1, "y" to 2)).group("g") })
    assertEquals(AssetRef.byName("n"), AssetRef.byName("n"))
    assertNotEquals(AssetRef.byName("n"), AssetRef.byUri("n"))
    assertEquals(AssetAlias("a"), AssetAlias("a", "asset"))
    assertEquals(mapOf(a to 1)[b], 1)
  }

  @Test
  @DisplayName("assets are equal as Python's == says: a left-out URI or name is the other, 1 is 1.0, access control does not count")
  fun pythonEquality() {
    assertEquals(Asset("a"), Asset("a", "a"))
    assertEquals(Asset("a").hashCode(), Asset("a", "a").hashCode())
    assertEquals(Asset.fromUri("a"), Asset("a"))
    assertNotEquals(Asset("a"), Asset("a", "b"))
    assertEquals(Asset("a", "u") { it.extra(mapOf("x" to 1)) }, Asset("a", "u") { it.extra(mapOf("x" to 1L)) })
    assertEquals(
      Asset("a", "u") { it.extra(mapOf("x" to listOf(1, mapOf("y" to 2.0)))) },
      Asset("a", "u") {
        it.extra(
          mapOf(
            "x" to listOf(1L, mapOf("y" to 2)),
          ),
        )
      },
    )
    assertEquals(
      Asset("a", "u") { it.extra(mapOf("x" to 1)) }.hashCode(),
      Asset("a", "u") { it.extra(mapOf("x" to 1.0)) }.hashCode(),
    )
    assertNotEquals(Asset("a", "u") { it.extra(mapOf("x" to 1)) }, Asset("a", "u") { it.extra(mapOf("x" to 1.5)) })
    assertEquals(Asset("a").withAccessControl { it.allowGlobal(false) }, Asset("a"))
  }

  @Test
  @DisplayName("a boolean is 0 or 1 and a Float is a Double in an extra, as Python compares them")
  fun pythonEqualityOfBooleansAndFloats() {
    fun withExtra(value: Any?) = Asset("a", "u") { it.extra(mapOf("x" to value)) }

    assertEquals(withExtra(true), withExtra(1))
    assertEquals(withExtra(false), withExtra(0.0))
    assertEquals(withExtra(true).hashCode(), withExtra(1L).hashCode())
    assertNotEquals(withExtra(true), withExtra(2))
    assertNotEquals(withExtra(true), withExtra("true"))
    assertEquals(withExtra(1.5f), withExtra(1.5))
    assertEquals(withExtra(2.0f), withExtra(2))
    assertEquals(withExtra(listOf(true, 1.5f)), withExtra(listOf(1, 1.5)))
    assertNotEquals(withExtra(0.1f), withExtra(0.1))
  }

  @Test
  @DisplayName("an extra written from different map types is written the same, run to run")
  fun determinism() {
    val keys = (1..50).map { "key$it" }
    val forward = Asset("n", "u") { it.extra(linkedMapOf(*keys.map { k -> k to 1 }.toTypedArray())) }
    val backward = Asset("n", "u") { it.extra(linkedMapOf(*keys.reversed().map { k -> k to 1 }.toTypedArray())) }
    val hashed = Asset("n", "u") { it.extra(HashMap(keys.associateWith { 1 })) }

    val order = (formOf(forward)["extra"] as Map<*, *>).keys.toList()
    assertEquals(keys.sorted(), order)
    assertEquals(order, (formOf(backward)["extra"] as Map<*, *>).keys.toList())
    assertEquals(order, (formOf(hashed)["extra"] as Map<*, *>).keys.toList())
  }

  private val a = Asset("a")
  private val b = Asset("b")
  private val c = Asset("c")
  private val d = Asset("d")

  private fun condition(expression: AssetExpression): Any =
    when (expression) {
      is AssetCondition -> (if (expression.all) "all" else "any") to expression.objects.map(::condition)
      else -> labelOf(expression)
    }

  @Test
  @DisplayName("and and or follow Python's & and |: only a left operand of the same kind flattens")
  fun flattening() {
    assertEquals("all" to listOf("Asset(\"a\")", "Asset(\"b\")"), condition(a.and(b)))
    assertEquals("all" to listOf("Asset(\"a\")", "Asset(\"b\")", "Asset(\"c\")"), condition(a.and(b).and(c)))
    assertEquals("all" to listOf("Asset(\"a\")", "Asset(\"b\")", "Asset(\"c\")"), condition(a.and(b, c)))
    assertEquals(
      "all" to listOf("Asset(\"a\")", "all" to listOf("Asset(\"b\")", "Asset(\"c\")")),
      condition(a.and(b.and(c))),
    )
    assertEquals(
      "any" to listOf("all" to listOf("Asset(\"a\")", "Asset(\"b\")"), "Asset(\"c\")"),
      condition(Asset.all(a, b).or(c)),
    )
    assertEquals("any" to listOf("Asset(\"a\")", "Asset(\"b\")", "Asset(\"c\")"), condition(Asset.any(a, b).or(c)))
    assertEquals(
      "any" to listOf("Asset(\"a\")", "all" to listOf("Asset(\"b\")", "Asset(\"c\")"), "Asset(\"d\")"),
      condition(Asset.any(a, Asset.all(b, c)).or(d)),
    )
    assertEquals(
      "any" to listOf("all" to listOf("Asset(\"a\")", "Asset(\"b\")"), "Asset(\"c\")"),
      condition(a.and(b).or(c)),
    )
  }

  @Test
  @DisplayName("Asset.all and Asset.any never flatten, and accept no item at all")
  fun allAndAny() {
    assertEquals("all" to listOf("all" to listOf("Asset(\"a\")", "Asset(\"b\")"), "Asset(\"c\")"), condition(Asset.all(Asset.all(a, b), c)))
    assertEquals("any" to listOf("any" to listOf("Asset(\"a\")", "Asset(\"b\")"), "Asset(\"c\")"), condition(Asset.any(Asset.any(a, b), c)))
    assertEquals(mapOf("__type" to "asset_all", "objects" to emptyList<Any>()), formOf(Asset.all()))
    assertEquals(mapOf("__type" to "asset_any", "objects" to emptyList<Any>()), formOf(Asset.any()))
    assertEquals("asset_all", formOf(Asset.all(a))["__type"])
  }

  @Test
  @DisplayName("a condition holds assets, references and aliases, and is written with their flat forms")
  fun conditionForm() {
    val form = formOf(Asset.any(Asset("a", "u"), Asset.all(AssetRef.byName("r"), AssetAlias("al"))))

    assertEquals(
      mapOf(
        "__type" to "asset_any",
        "objects" to
          listOf(
            asset("a", "u"),
            mapOf(
              "__type" to "asset_all",
              "objects" to
                listOf(mapOf("__type" to "asset_ref", "name" to "r"), mapOf("__type" to "asset_alias", "name" to "al", "group" to "asset")),
            ),
          ),
      ),
      form,
    )
  }

  @Test
  @DisplayName("a condition requires batching as Python's requires_batching says")
  fun requiresBatching() {
    fun batching(expression: AssetExpression) = (expression as AssetCondition).requiresBatching

    assertEquals(false, batching(Asset.all()))
    assertEquals(false, batching(Asset.all(a)))
    assertEquals(true, batching(Asset.all(a, b)))
    assertEquals(false, batching(Asset.any(a, b)))
    assertEquals(true, batching(Asset.any(Asset.all(a, b), c)))
    assertEquals(false, batching(Asset.all(Asset.any(a, b))))
    assertEquals(true, batching(Asset.all(Asset.any(Asset.all(a, b)))))
  }
}
