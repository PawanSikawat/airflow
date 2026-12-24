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

import org.apache.airflow.sdk.internal.MAX_IDENTIFIER_LENGTH
import org.apache.airflow.sdk.internal.TriggerImpl
import org.apache.airflow.sdk.internal.copyJson
import org.apache.airflow.sdk.internal.isPythonSpace
import org.apache.airflow.sdk.internal.pythonComparable
import org.apache.airflow.sdk.internal.requireEncodable
import org.apache.airflow.sdk.internal.sortedByCodePoint
import java.util.function.Consumer

/**
 * Something a Dag schedules on, or a task lists as an inlet or an outlet: an [Asset], an [AssetRef], an [AssetAlias],
 * or a condition built from them with [and], [or], [Asset.all] and [Asset.any].
 *
 * The conditions follow Python's `&` and `|`. `x.and(a, b)` is `AssetAll(*x.objects, a, b)` when `x` is already an
 * all-condition and `AssetAll(x, a, b)` otherwise, and `or` does the same with an any-condition. An argument that is a
 * condition stays nested.
 */
sealed interface AssetExpression {
  /** A condition that holds when this expression and every one of [others] hold. */
  fun and(vararg others: AssetExpression): AssetExpression

  /** A condition that holds when this expression or any one of [others] holds. */
  fun or(vararg others: AssetExpression): AssetExpression
}

/**
 * An [Asset], an [AssetRef] or an [AssetAlias]: what a task lists as an inlet or an outlet, and what an event is read
 * or written for.
 */
sealed interface AssetLike : AssetExpression

/**
 * One asset, as Python's `Asset`.
 *
 * Airflow fills in what the author leaves out and normalizes the URI with the handler of its scheme, so an asset has
 * the same name and URI whichever language declares it. The SDK sends them as typed. `Asset(name)` leaves the URI to
 * Airflow, which takes the name, and [fromUri] leaves the name, which Airflow takes from the URI.
 *
 * An `Asset` is immutable: [withAccessControl] and [withWatchers] return a new one. Two assets are equal as Python's
 * `==` says: when their name, URI, group, extra and the names of their watchers are, whatever the order of the keys of
 * the extra. An asset that leaves out its URI has the name as its URI, and one that leaves out its name has the URI as
 * its name, and `1` and `1.0` in an extra are equal. Access control does not count. The SDK compares what the author
 * typed, where Python normalizes the URI when it builds the asset, so two spellings of one URI are not equal here.
 *
 * ```java
 * Asset orders = new Asset("orders", "s3://lake/orders", o -> o.group("sales").extra(Map.of("owner", "sales")));
 * ```
 */
class Asset private constructor(
  internal val name: String?,
  internal val uri: String?,
  internal val group: String,
  internal val extra: Map<String, Any?>,
  internal val watchers: List<AssetWatcher>,
  internal val accessControl: AssetAccessControl?,
) : AssetLike {
  /**
   * An asset with a name, and the URI Airflow gives it: the name.
   *
   * @throws IllegalArgumentException if [name] is null, empty or blank, is `self` or `context`, is longer than 1500
   *    characters, holds a lone surrogate, which has no UTF-8 encoding, or has the scheme `airflow`, which Airflow
   *    reserves for a URI.
   */
  constructor(name: String?) : this(notNull("Asset", "name", name), null, "asset", emptyMap(), emptyList(), null) {
    checkName(name!!)
    checkUri(name)
  }

  /**
   * An asset with a name and a URI.
   *
   * @throws IllegalArgumentException if [name] or [uri] is null, empty or blank, longer than 1500 characters or holds a
   *    lone surrogate, which has no UTF-8 encoding, if [name] is `self` or `context`, or if the scheme of [uri] is
   *    `airflow`, which Airflow reserves.
   */
  constructor(name: String?, uri: String?) : this(
    notNull("Asset", "name", name),
    notNull("Asset", "uri", uri),
    "asset",
    emptyMap(),
    emptyList(),
    null,
  ) {
    checkName(name!!)
    checkUri(uri!!)
  }

  /**
   * An asset with a name, a URI and the options [options] sets: its `group` and its `extra`.
   *
   * @throws IllegalArgumentException as [Asset] with a name and a URI, and if the group is blank, longer than 1500
   *    characters or holds a lone surrogate, or the extra holds a value JSON cannot hold or a string with a lone
   *    surrogate, as a value or a key.
   */
  constructor(name: String?, uri: String?, options: Consumer<AssetOptions>?) : this(
    notNull("Asset", "name", name),
    notNull("Asset", "uri", uri),
    AssetOptions().also { notNull("Asset", "options", options).accept(it) },
  )

  private constructor(name: String, uri: String, options: AssetOptions) : this(
    name,
    uri,
    options.finishedGroup(),
    options.extraCopy(),
    emptyList(),
    null,
  ) {
    checkName(name)
    checkUri(uri)
  }

  /** What Python's `==` compares: the name and URI each taken from the other when left out, the group, the extra and the watcher names. */
  private val identity: List<Any?> =
    listOf(name ?: uri, uri ?: name, group, pythonComparable(extra), watchers.map { it.name })

  private val hash: Int = identity.hashCode()

  /** A copy of this asset that has the access control [accessControl] sets. Unset fields take Python's defaults. */
  fun withAccessControl(accessControl: Consumer<AssetAccessControl>?): Asset =
    Asset(
      name,
      uri,
      group,
      extra,
      watchers,
      AssetAccessControl().also { notNull("Asset", "accessControl", accessControl).accept(it) }.finished(),
    )

  /**
   * A copy of this asset that has [watchers], which feed Airflow's triggerer. Each watcher is built with
   * [org.apache.airflow.sdk.python.Python.triggerRef], since the trigger is a Python class.
   */
  fun withWatchers(vararg watchers: AssetWatcher?): Asset =
    Asset(
      name,
      uri,
      group,
      extra,
      watchers.mapIndexed { index, watcher -> requireNotNull(watcher) { "Asset: watcher ${index + 1} is null" } },
      accessControl,
    )

  internal val hasWatchers: Boolean get() = watchers.isNotEmpty()

  override fun and(vararg others: AssetExpression): AssetExpression = AssetCondition.combine(true, this, others)

  override fun or(vararg others: AssetExpression): AssetExpression = AssetCondition.combine(false, this, others)

  internal fun label(): String =
    when {
      name == null -> "Asset.fromUri(${quote(uri)})"
      uri == null -> "Asset(${quote(name)})"
      else -> "Asset(${quote(name)}, ${quote(uri)})"
    }

  internal fun form(): Map<String, Any?> {
    val form = linkedMapOf<String, Any?>("__type" to "asset")
    name?.let { form["name"] = it }
    uri?.let { form["uri"] = it }
    form["group"] = group
    form["extra"] = extra
    if (watchers.isNotEmpty()) form["watchers"] = watchers.map { it.form() }
    accessControl?.form()?.let { form["access_control"] = it }
    return form
  }

  override fun equals(other: Any?): Boolean = other is Asset && identity == other.identity

  override fun hashCode(): Int = hash

  override fun toString(): String = label()

  companion object {
    /**
     * An asset with a URI and no name, which Airflow takes from the URI.
     *
     * @throws IllegalArgumentException if [uri] is null, empty or blank, longer than 1500 characters or holds a lone
     *    surrogate, which has no UTF-8 encoding, is `self` or `context`, or its scheme is `airflow`.
     */
    @JvmStatic
    fun fromUri(uri: String?): Asset =
      Asset(null, notNull("Asset", "uri", uri), "asset", emptyMap(), emptyList(), null).also {
        checkUri(uri!!)
        checkReserved(uri)
      }

    /** A condition that holds when every one of [items] has an event. It does not flatten [items]. */
    @JvmStatic
    fun all(vararg items: AssetExpression): AssetExpression = AssetCondition.of(true, "Asset.all", items.toList())

    /** A condition that holds when any one of [items] has an event. It does not flatten [items]. */
    @JvmStatic
    fun any(vararg items: AssetExpression): AssetExpression = AssetCondition.of(false, "Asset.any", items.toList())

    private fun checkName(name: String) {
      checkIdentifier("Asset", "name", name)
      checkReserved(name)
    }

    private fun checkReserved(name: String) {
      require(name != "self" && name != "context") { "Asset: prohibited name for asset: $name" }
    }

    private fun checkUri(uri: String) {
      checkIdentifier("Asset", "uri", uri)
      require(!hasReservedScheme(uri)) { "Asset: the URI scheme \"airflow\" is reserved" }
    }

    private const val SCHEME_CHARS = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789+-."

    /** Whether Python's `urlsplit` reads the scheme `airflow`: it drops leading control characters and spaces, and tabs and newlines anywhere. */
    private fun hasReservedScheme(uri: String): Boolean {
      val url = uri.trimStart { it.code <= 0x20 }.filter { it != '\t' && it != '\r' && it != '\n' }
      val end = url.indexOf(':')
      if (end <= 0 || url[0] !in 'A'..'Z' && url[0] !in 'a'..'z') return false
      val scheme = url.substring(0, end)
      return scheme.all { it in SCHEME_CHARS } && scheme.equals("airflow", ignoreCase = true)
    }
  }
}

/** What an [Asset] takes besides its name and URI. */
class AssetOptions internal constructor() {
  private var group: String? = null
  private var extra: Map<String, Any?> = emptyMap()

  /** The asset's group, which Airflow shows and filters by. Unset or `null` is `"asset"`, and an empty group is sent as it is. */
  fun group(group: String?): AssetOptions {
    this.group = group
    return this
  }

  /**
   * Extra information stored on the asset, as a JSON object: values are Strings, Booleans, `null`, finite numbers, Lists
   * and Maps with String keys, none of which holds a lone surrogate, which has no UTF-8 encoding. The map is copied, so
   * changing it later changes nothing. `null` is an empty map.
   */
  fun extra(extra: Map<String, Any?>?): AssetOptions {
    this.extra = extra ?: emptyMap()
    return this
  }

  internal fun finishedGroup(): String {
    val value = group ?: return "asset"
    if (value.isNotEmpty()) checkIdentifier("Asset", "group", value)
    return value
  }

  internal fun extraCopy(): Map<String, Any?> {
    @Suppress("UNCHECKED_CAST")
    return try {
      copyJson("extra", extra) as Map<String, Any?>
    } catch (e: IllegalArgumentException) {
      throw IllegalArgumentException("Asset: ${e.message}", e)
    }
  }
}

/**
 * Which teams may produce and consume an asset, as Python's `AssetAccessControl`. Unset fields take Python's defaults:
 * no producer teams, any consumer, and global access allowed.
 */
class AssetAccessControl internal constructor() {
  private var producers: List<String> = emptyList()
  private var consumers: List<String>? = null
  private var global: Boolean = true

  /** The teams that may produce events for the asset. Each has to be a non-blank string with no lone surrogate. */
  fun producerTeams(teams: List<String?>?): AssetAccessControl {
    producers = checkTeams("producerTeams", teams)
    return this
  }

  /**
   * The teams that may consume the asset's events, each a non-blank string with no lone surrogate. An empty list allows
   * no team, and leaving it unset allows every team.
   */
  fun consumerTeams(teams: List<String?>?): AssetAccessControl {
    consumers = checkTeams("consumerTeams", teams)
    return this
  }

  /** Whether a Dag that is not owned by a team may consume the asset. The default is `true`. */
  fun allowGlobal(allowGlobal: Boolean): AssetAccessControl {
    global = allowGlobal
    return this
  }

  internal fun finished(): AssetAccessControl = this

  /** Written only when it differs from the default, as Python's `encode_asset_like` writes it. */
  internal fun form(): Map<String, Any?>? {
    if (producers.isEmpty() && consumers == null && global) return null
    val form = linkedMapOf<String, Any?>("producer_teams" to producers, "allow_global" to global)
    consumers?.let { form["consumer_teams"] = it }
    return form
  }

  private fun checkTeams(
    argument: String,
    teams: List<String?>?,
  ): List<String> =
    notNull("AssetAccessControl", argument, teams).map { team ->
      require(!team.isNullOrBlank()) { "AssetAccessControl: each entry of $argument must be a non-empty string" }
      requireEncodable("AssetAccessControl: an entry of $argument", team)
      team
    }
}

/**
 * A reference to an asset by name or by URI, as Python's `Asset.ref`. The SDK sends it as typed and does not look the
 * asset up.
 */
class AssetRef private constructor(
  internal val name: String?,
  internal val uri: String?,
) : AssetLike {
  override fun and(vararg others: AssetExpression): AssetExpression = AssetCondition.combine(true, this, others)

  override fun or(vararg others: AssetExpression): AssetExpression = AssetCondition.combine(false, this, others)

  internal fun label(): String = if (name != null) "AssetRef.byName(${quote(name)})" else "AssetRef.byUri(${quote(uri)})"

  internal fun form(): Map<String, Any?> = linkedMapOf("__type" to "asset_ref", (if (name != null) "name" else "uri") to (name ?: uri))

  override fun equals(other: Any?): Boolean = other is AssetRef && name == other.name && uri == other.uri

  override fun hashCode(): Int = listOf(name, uri).hashCode()

  override fun toString(): String = label()

  companion object {
    /**
     * A reference to the asset that has the name [name].
     *
     * @throws IllegalArgumentException if [name] is null or empty, as Python's `Asset.ref(name="")` is, or holds a
     *    lone surrogate, which has no UTF-8 encoding.
     */
    @JvmStatic
    fun byName(name: String?): AssetRef {
      require(!name.isNullOrEmpty()) { "AssetRef: set name or uri" }
      requireEncodable("AssetRef: name", name)
      return AssetRef(name, null)
    }

    /**
     * A reference to the asset that has the URI [uri].
     *
     * @throws IllegalArgumentException if [uri] is null or empty, or holds a lone surrogate, which has no UTF-8
     *    encoding.
     */
    @JvmStatic
    fun byUri(uri: String?): AssetRef {
      require(!uri.isNullOrEmpty()) { "AssetRef: set name or uri" }
      requireEncodable("AssetRef: uri", uri)
      return AssetRef(null, uri)
    }
  }
}

/**
 * An alias for the assets a task decides at run time, as Python's `AssetAlias`. A task lists it as an outlet, and a Dag
 * may schedule on it. A task adds the assets it produced to it with [OutletEventAccessor.add], on the accessor that
 * [Context.outletEvents] returns for the alias.
 *
 * @param name The alias name.
 * @param group The alias group, sent as it is, so an empty group stays empty.
 * @throws IllegalArgumentException if [name] or [group] is null, blank, longer than 1500 characters or holds a lone
 *    surrogate, which has no UTF-8 encoding, or [name] is empty.
 */
class AssetAlias(
  name: String?,
  group: String?,
) : AssetLike {
  internal val name: String = notNull("AssetAlias", "name", name)
  internal val group: String = notNull("AssetAlias", "group", group)

  init {
    checkIdentifier("AssetAlias", "name", this.name)
    if (this.group.isNotEmpty()) checkIdentifier("AssetAlias", "group", this.group)
  }

  /**
   * An alias of the group `"asset"`.
   *
   * @throws IllegalArgumentException if [name] is null, empty or blank, longer than 1500 characters or holds a lone
   *    surrogate, which has no UTF-8 encoding.
   */
  constructor(name: String?) : this(name, "asset")

  override fun and(vararg others: AssetExpression): AssetExpression = AssetCondition.combine(true, this, others)

  override fun or(vararg others: AssetExpression): AssetExpression = AssetCondition.combine(false, this, others)

  internal fun label(): String = "AssetAlias(${quote(name)})"

  internal fun form(): Map<String, Any?> = linkedMapOf("__type" to "asset_alias", "name" to name, "group" to group)

  override fun equals(other: Any?): Boolean = other is AssetAlias && name == other.name && group == other.group

  override fun hashCode(): Int = listOf(name, group).hashCode()

  override fun toString(): String = label()
}

/**
 * Feeds an asset's events from a trigger, as Python's `AssetWatcher`.
 *
 * @param name Names the watcher. It cannot be empty, which Python accepts and Airflow refuses when it parses the Dag;
 *    a blank name is accepted, as in Python.
 * @param trigger A trigger that Airflow's triggerer runs, built with [org.apache.airflow.sdk.python.Python.triggerRef].
 *    Its class has to inherit `BaseEventTrigger`, which Airflow checks when it parses the Dag.
 * @throws IllegalArgumentException if [name] is null, empty or holds a lone surrogate, which has no UTF-8 encoding, or
 *    [trigger] is null or not the value of
 *    `Python.triggerRef`.
 */
class AssetWatcher(
  name: String?,
  trigger: Trigger?,
) {
  val name: String = notNull("AssetWatcher", "name", name)
  internal val trigger: Trigger = notNull("AssetWatcher", "trigger", trigger)

  init {
    require(this.name.isNotEmpty()) { "AssetWatcher: name cannot be empty" }
    requireEncodable("AssetWatcher: name", this.name)
    require(this.trigger is TriggerImpl) {
      "AssetWatcher: a trigger takes the value of Python.triggerRef; ${this.trigger.javaClass.name} is not one"
    }
  }

  internal fun form(): Map<String, Any?> =
    linkedMapOf(
      "name" to name,
      "trigger" to (trigger as TriggerImpl).form(),
    )
}

/**
 * A condition of [AssetExpression]s, as Python's `AssetAll` and `AssetAny`. It is built with [Asset.all], [Asset.any],
 * [AssetExpression.and] and [AssetExpression.or]. An empty one is accepted, as Python accepts it.
 */
internal class AssetCondition private constructor(
  val all: Boolean,
  val objects: List<AssetExpression>,
) : AssetExpression {
  override fun and(vararg others: AssetExpression): AssetExpression = combine(true, this, others)

  override fun or(vararg others: AssetExpression): AssetExpression = combine(false, this, others)

  internal fun label(): String = "Asset.${if (all) "all" else "any"}(${objects.joinToString { labelOf(it) }})"

  internal fun form(): Map<String, Any?> =
    linkedMapOf("__type" to if (all) "asset_all" else "asset_any", "objects" to objects.map { formOf(it) })

  /** Whether the Dag has to batch events, as Python's `requires_batching`: an AND of two or more, or one inside. */
  val requiresBatching: Boolean
    get() = (all && objects.size > 1) || objects.any { it is AssetCondition && it.requiresBatching }

  companion object {
    fun of(
      all: Boolean,
      method: String,
      items: List<AssetExpression?>,
    ): AssetExpression {
      items.forEachIndexed { index, item ->
        requireNotNull(item) { "$method: item ${index + 1} is null" }
        require(
          item is Asset || item is AssetRef || item is AssetAlias || item is AssetCondition,
        ) { "$method: ${unsupported(item).message}" }
      }
      return AssetCondition(all, items.filterNotNull())
    }

    /** `left & others` or `left | others`: [left] joins the conditions of its own kind, and the rest stay nested. */
    fun combine(
      all: Boolean,
      left: AssetExpression,
      others: Array<out AssetExpression>,
    ): AssetExpression {
      val method = if (all) "and" else "or"
      others.forEachIndexed { index, other -> requireNotNull(other as AssetExpression?) { "$method: argument ${index + 1} is null" } }
      val head = if (left is AssetCondition && left.all == all) left.objects else listOf(left)
      return of(all, method, head + others.toList())
    }
  }
}

/** What the author typed, for an error message. */
internal fun labelOf(expression: AssetExpression): String =
  when (expression) {
    is Asset -> expression.label()
    is AssetRef -> expression.label()
    is AssetAlias -> expression.label()
    is AssetCondition -> expression.label()
    else -> throw unsupported(expression)
  }

/** The form core reads in a condition: the keys of Python's `encode_asset_like`. */
internal fun formOf(expression: AssetExpression): Map<String, Any?> =
  when (expression) {
    is Asset -> expression.form()
    is AssetRef -> expression.form()
    is AssetAlias -> expression.form()
    is AssetCondition -> expression.form()
    else -> throw unsupported(expression)
  }

/** What a class that implements [AssetExpression] itself gets: only this SDK's own assets and conditions are known to Airflow. */
internal fun unsupported(expression: AssetExpression): IllegalArgumentException =
  IllegalArgumentException(
    "${expression.javaClass.name} is not an asset expression this SDK can send; use Asset, AssetRef, AssetAlias, " +
      "Asset.all, Asset.any, and, or",
  )

/** [value] or an error that names [type] and [field], for what a Java caller passed as `null`. */
internal fun <T : Any> notNull(
  type: String,
  field: String,
  value: T?,
): T = requireNotNull(value) { "$type: $field cannot be null" }

internal fun quote(text: String?): String = "\"$text\""

/** Checks a name, URI or group as Airflow's identifier check does, with the error text of [type] and [field]. */
internal fun checkIdentifier(
  type: String,
  field: String,
  value: String,
) {
  require(value.isNotEmpty()) { "$type: $field cannot be empty" }
  require(!value.all(::isPythonSpace)) { "$type: $field cannot be just whitespace" }
  require(value.codePointCount(0, value.length) <= MAX_IDENTIFIER_LENGTH) {
    "$type: $field cannot exceed $MAX_IDENTIFIER_LENGTH characters"
  }
  requireEncodable("$type: $field", value)
}

/** The asset as a task lists it: the fields of [AssetLike.form] under `__var`, wrapped by the type. */
internal fun taskAssetForm(asset: AssetLike): Map<String, Any?> {
  val form = formOf(asset)
  return linkedMapOf("__type" to form["__type"], "__var" to sortedByCodePoint(form.filterKeys { it != "__type" }))
}
