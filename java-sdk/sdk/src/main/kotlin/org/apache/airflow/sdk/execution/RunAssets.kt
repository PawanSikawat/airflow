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

import org.apache.airflow.sdk.ApiError
import org.apache.airflow.sdk.Asset
import org.apache.airflow.sdk.AssetAlias
import org.apache.airflow.sdk.AssetCondition
import org.apache.airflow.sdk.AssetEventAsset
import org.apache.airflow.sdk.AssetExpression
import org.apache.airflow.sdk.AssetLike
import org.apache.airflow.sdk.AssetRef
import org.apache.airflow.sdk.OutletEventAccessor
import org.apache.airflow.sdk.Timetable
import org.apache.airflow.sdk.TriggeringAssetEvent
import org.apache.airflow.sdk.execution.comm.AssetEventDagRunReference
import org.apache.airflow.sdk.execution.comm.AssetProfile
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.comm.SucceedTask
import org.apache.airflow.sdk.internal.TimetableImpl
import org.apache.airflow.sdk.internal.compareByCodePoint
import org.apache.airflow.sdk.internal.copyJson
import org.apache.airflow.sdk.internal.frozenJson
import org.apache.airflow.sdk.internal.isPythonSpace
import org.apache.airflow.sdk.internal.requireEncodable
import org.apache.airflow.sdk.labelOf
import org.apache.airflow.sdk.notNull
import org.apache.airflow.sdk.quote
import java.util.UUID

/**
 * One asset of a task as Airflow's `AssetProfile` lists it: a concrete asset with its normalized URI, a reference by
 * name or by URI, or an alias.
 */
internal sealed class Profile {
  /** An asset with the name and the URI Airflow stores. */
  data class Concrete(
    val name: String,
    val uri: String,
  ) : Profile()

  data class NameRef(
    val name: String,
  ) : Profile()

  /** The URI is the one the author typed: Airflow looks a URI reference up as it stands. */
  data class UriRef(
    val uri: String,
  ) : Profile()

  data class Alias(
    val name: String,
  ) : Profile()

  /** What an error message calls it: how the author spells it in this SDK. */
  fun label(): String =
    when (this) {
      is Concrete -> "Asset(${quote(name)}, ${quote(uri)})"
      is NameRef -> "AssetRef.byName(${quote(name)})"
      is UriRef -> "AssetRef.byUri(${quote(uri)})"
      is Alias -> "AssetAlias(${quote(name)})"
    }

  val isRef: Boolean get() = this is NameRef || this is UriRef

  /** The profile as the run's final message lists it. */
  fun toWire(): AssetProfile =
    AssetProfile().also {
      when (this) {
        is Concrete -> {
          it.type = "Asset"
          it.name = name
          it.uri = uri
        }
        is NameRef -> {
          it.type = "AssetNameRef"
          it.name = name
        }
        is UriRef -> {
          it.type = "AssetUriRef"
          it.uri = uri
        }
        is Alias -> {
          it.type = "AssetAlias"
          it.name = name
        }
      }
    }

  companion object {
    /**
     * The profile Airflow sent. A concrete asset that lacks its name or its URI takes the other, as Python's
     * `AssetUniqueKey.from_profile` does.
     */
    fun of(wire: AssetProfile): Profile {
      val name = (wire.name as? String)?.takeIf { it.isNotEmpty() }
      val uri = (wire.uri as? String)?.takeIf { it.isNotEmpty() }
      return when (wire.type) {
        "Asset" -> if (name != null || uri != null) Concrete(name ?: uri!!, uri ?: name!!) else null
        "AssetNameRef" -> name?.let(::NameRef)
        "AssetUriRef" -> uri?.let(::UriRef)
        "AssetAlias" -> name?.let(::Alias)
        else -> null
      } ?: throw IllegalStateException("Airflow sent the task an asset it cannot read: ${wireText(wire)}")
    }

    /**
     * What the author declared, with the URI as typed. An asset that leaves out its URI takes the name, and one that
     * leaves out its name takes the URI, as Python's `Asset` does.
     */
    fun of(declared: AssetLike): Profile =
      when (declared) {
        is Asset -> Concrete(declared.name ?: declared.uri!!, declared.uri ?: declared.name!!)
        is AssetRef -> declared.name?.let(::NameRef) ?: UriRef(declared.uri!!)
        is AssetAlias -> Alias(declared.name)
      }

    private fun wireText(wire: AssetProfile) = "{type=${wire.type}, name=${wire.name}, uri=${wire.uri}}"
  }
}

/**
 * Airflow reports that an inlet or an outlet of the task is inactive: no Dag declares it any more. Python raises
 * `AirflowInactiveAssetInInletOrOutletException`, an `AirflowFailException`, so the task fails without a retry.
 */
internal class InactiveAssetsException(
  inactive: List<Profile>,
) : NonRetryableException(
    "Task has the following inactive assets in its inlets or outlets: " +
      inactive.joinToString(", ") { profile ->
        // Python turns every profile into an AssetUniqueKey, so a reference reads as an asset with both fields.
        val (name, uri) =
          when (profile) {
            is Profile.Concrete -> profile.name to profile.uri
            is Profile.NameRef -> profile.name to profile.name
            is Profile.UriRef -> profile.uri to profile.uri
            is Profile.Alias -> profile.name to profile.name
          }
        "Asset(name=${pythonRepr(name)}, uri=${pythonRepr(uri)})"
      },
  )

/**
 * `repr` of a Python `str`: single-quoted unless it holds a single quote and no double quote, with the escapes Python
 * writes for what it does not print.
 */
internal fun pythonRepr(text: String): String {
  val quote = if ('\'' in text && '"' !in text) '"' else '\''
  val out = StringBuilder().append(quote)
  var i = 0
  while (i < text.length) {
    val cp = text.codePointAt(i)
    i += Character.charCount(cp)
    when {
      cp == quote.code || cp == '\\'.code -> out.append('\\').appendCodePoint(cp)
      cp == '\n'.code -> out.append("\\n")
      cp == '\r'.code -> out.append("\\r")
      cp == '\t'.code -> out.append("\\t")
      cp != ' '.code && !isPrintable(cp) ->
        out.append(
          when {
            cp < 0x100 -> "\\x%02x".format(cp)
            cp < 0x10000 -> "\\u%04x".format(cp)
            else -> "\\U%08x".format(cp)
          },
        )
      else -> out.appendCodePoint(cp)
    }
  }
  return out.append(quote).toString()
}

private fun isPrintable(cp: Int): Boolean =
  when (Character.getType(cp).toByte()) {
    Character.CONTROL,
    Character.FORMAT,
    Character.SURROGATE,
    Character.PRIVATE_USE,
    Character.UNASSIGNED,
    Character.LINE_SEPARATOR,
    Character.PARAGRAPH_SEPARATOR,
    Character.SPACE_SEPARATOR,
    -> false
    else -> true
  }

/**
 * What a task of a Dag definition declares, which the runtime reads when Airflow's run context has no `task_assets`,
 * as it has none from an API server older than the worker.
 *
 * @property inlets The task's inlets.
 * @property outlets The task's outlets.
 * @property schedule The Dag's schedule: a String, a [Timetable] or `null`.
 */
internal class DeclaredAssets(
  val inlets: List<AssetLike>,
  val outlets: List<AssetLike>,
  val schedule: Any?,
)

/**
 * The assets of the task that is running: what Airflow says it declares, the lookups that need the supervisor, and the
 * events the task records. The run context carries the task's inlets, outlets and the assets its Dag is scheduled on,
 * with the URIs Airflow stores. The runtime cannot normalize a URI itself, so a URI it builds is sent to the
 * supervisor.
 *
 * It is made before the task's code runs, and kept in the [org.apache.airflow.sdk.Context] and the
 * [org.apache.airflow.sdk.Client] the task receives. Every method takes one lock, which is never held while author
 * code runs, though it is held across a request to the supervisor.
 */
internal class RunAssets(
  private var inlets: List<Profile>,
  private var outlets: List<Profile>,
  private var scheduled: List<Profile>,
  /** Whether every URI is as Airflow stores it, which is so when the run context carried the assets. */
  private var normalized: Boolean,
  private val requests: Client,
  /** The task instance's ID, read only when a request needs it. */
  private val tiId: () -> UUID,
  /** The events that caused the Dag run, as the run context lists them. */
  private val consumed: List<AssetEventDagRunReference> = emptyList(),
) {
  private val lock = Any()

  /** What a supervisor lookup of a reference found. */
  private class Found(
    val name: String,
    val uri: String,
    val extra: Map<String, Any?>,
  )

  // Keyed "name:<name>" and "uri:<uri>"; null for a reference that points at no asset.
  private val lookups = HashMap<String, Found?>()
  private val normalizedUris = HashMap<String, String>()

  /** Whether the task has any inlet or outlet, which is when it has anything to validate. */
  val declares: Boolean get() = inlets.isNotEmpty() || outlets.isNotEmpty()

  /** The inlets as `TaskStarted` lists them. */
  fun taskInlets(): List<AssetProfile> = inlets.map { it.toWire() }

  /** The outlets as the run's final message lists them. */
  fun taskOutlets(): List<AssetProfile> = outlets.map { it.toWire() }

  /**
   * Gets the task ready to run, in Python's order: normalize what the run context did not, look up the asset of each
   * inlet reference, then ask Airflow whether an asset is inactive. An outlet reference is not looked up here: it is
   * resolved when the task first uses it.
   *
   * @throws IllegalStateException if an inlet reference points at no asset, or a URI is not normalized.
   * @throws InactiveAssetsException if Airflow reports an inactive asset.
   * @throws ApiError if a request fails.
   */
  fun prepare() =
    synchronized(lock) {
      normalizeDeclared()
      for (inlet in inlets) {
        if (inlet.isRef && lookUp(inlet) == null) throw IllegalStateException("${inlet.label()} points at no asset")
      }
      val inactive = requests.validateInletsAndOutlets(tiId())
      if (inactive.isNotEmpty()) throw InactiveAssetsException(inactive.map { Profile.of(it) })
    }

  /** Normalizes every concrete URI of the declared assets in one request, when the run context did not carry them. */
  private fun normalizeDeclared() {
    if (normalized) return
    val raw = (inlets + outlets + scheduled).filterIsInstance<Profile.Concrete>().map { it.uri }.distinct()
    if (raw.isNotEmpty()) normalizedUris += normalize(raw)
    normalized = true

    fun swap(profile: Profile): Profile =
      if (profile is Profile.Concrete) profile.copy(uri = normalizedUris.getValue(profile.uri)) else profile
    inlets = inlets.map(::swap)
    outlets = outlets.map(::swap)
    scheduled = scheduled.map(::swap)
  }

  private fun normalize(raw: List<String>): Map<String, String> {
    val reply =
      try {
        requests.normalizeAssetUris(raw)
      } catch (e: ApiError) {
        throw IllegalStateException("normalizing the asset URIs: ${e.message}", e)
      }
    for (uri in raw) {
      check(uri in reply) { "the supervisor did not normalize the asset URI ${quote(uri)}" }
    }
    return reply
  }

  /** The asset a reference points at, asked of the supervisor once per task instance; `null` when there is none. */
  private fun lookUp(ref: Profile): Found? {
    val key =
      when (ref) {
        is Profile.NameRef -> "name:${ref.name}"
        is Profile.UriRef -> "uri:${ref.uri}"
        else -> throw IllegalArgumentException("not a reference: ${ref.label()}")
      }
    if (key in lookups) return lookups[key]
    val result =
      when (ref) {
        is Profile.NameRef -> requests.getAssetByName(ref.name)
        else -> requests.getAssetByUri((ref as Profile.UriRef).uri)
      }
    val found =
      result?.let {
        @Suppress("UNCHECKED_CAST")
        Found(it.name, it.uri, (it.extra as? Map<String, Any?>) ?: emptyMap())
      }
    lookups[key] = found
    if (found != null) {
      lookups["name:${found.name}"] = found
      lookups["uri:${found.uri}"] = found
    }
    return found
  }

  private val log = Logger(RunAssets::class)

  /** Where the events of an outlet are recorded: an asset by its name and URI, or an alias by its name. */
  private data class OutletKey(
    val alias: String? = null,
    val name: String? = null,
    val uri: String? = null,
  )

  private val recorders = LinkedHashMap<OutletKey, Recorder>()

  /**
   * The name and the URI Airflow stores for [asset], which are the key Python's `AssetUniqueKey.from_asset` makes:
   * the asset's name, and its URI as the handler of its scheme normalizes it. Two assets of one name and two URIs are
   * two assets. A URI the task already has in the form Airflow stores, in its own definitions or an earlier lookup,
   * is not sent to the supervisor, and any other is sent once per task instance.
   */
  private fun keyOf(asset: Asset): Pair<String, String> {
    val profile = Profile.of(asset) as Profile.Concrete
    normalizeDeclared()
    val storedAsIs =
      storedAssets().any { it.first == profile.name && it.second == profile.uri }
    return profile.name to if (storedAsIs) profile.uri else normalizedUri(profile.uri)
  }

  /** The name and URI of each asset in the task's own definitions and the lookups so far, as Airflow stores them. */
  private fun storedAssets(): List<Pair<String, String>> =
    (outlets + inlets + scheduled).filterIsInstance<Profile.Concrete>().map { it.name to it.uri } +
      lookups.values.filterNotNull().map { it.name to it.uri }

  /** The URI Airflow stores for [raw], which the supervisor normalizes once per task instance. */
  private fun normalizedUri(raw: String): String = normalizedUris.getOrPut(raw) { normalize(listOf(raw)).getValue(raw) }

  /** Whether [name] and [uri] are an outlet: an asset outlet, or the asset an outlet reference points at. */
  private fun isOutlet(
    name: String,
    uri: String,
  ): Boolean {
    normalizeDeclared()
    if (outlets.any { it is Profile.Concrete && it.name == name && it.uri == uri }) return true
    return outlets.filter { it.isRef }.any { ref -> lookUp(ref)?.let { it.name == name && it.uri == uri } == true }
  }

  /**
   * The accessor of the events of [like], which records them for the final message. The same accessor comes back for
   * the same outlet. An asset or an alias that is not an outlet gets an accessor that works and drops what it
   * records, after one error in the task log, where Python sends the events and Airflow drops them.
   *
   * @throws IllegalStateException if [like] is a reference that points at no asset.
   */
  fun outletEvents(like: AssetLike): OutletEventAccessor =
    synchronized(lock) {
      val label = labelOf(like)
      val (key, declared) =
        when (like) {
          is AssetAlias -> OutletKey(alias = like.name) to outlets.any { it is Profile.Alias && it.name == like.name }
          is Asset -> keyOf(like).let { (name, uri) -> OutletKey(name = name, uri = uri) to isOutlet(name, uri) }
          is AssetRef -> {
            val found =
              lookUp(Profile.of(like)) ?: throw IllegalStateException("Context.outletEvents: $label points at no asset")
            OutletKey(name = found.name, uri = found.uri) to isOutlet(found.name, found.uri)
          }
        }
      recorders.getOrPut(key) {
        if (!declared) log.error("Context.outletEvents: $label is not an outlet of this task; its events are dropped")
        Recorder(key, declared, label)
      }
    }

  /** Puts the outlets and the events of the task on its final message, which only a task that succeeded sends. */
  fun attachTo(message: SucceedTask) {
    message.taskOutlets = taskOutlets()
    message.outletEvents = outletEventsPayload()
  }

  /** What an inlet event query asks Airflow about: an asset by its name and URI, or one of them, or an alias. */
  sealed class InletTarget {
    data class Asset(
      val name: String?,
      val uri: String?,
    ) : InletTarget()

    data class Alias(
      val name: String,
    ) : InletTarget()
  }

  /**
   * What a query for the events of [like] asks about, as Python's `InletEventsAccessors` finds it: an asset among the
   * inlets, which is also the asset an inlet reference points at, is asked for by its name and URI, and a reference by
   * the one it holds; an alias among the inlets by its name. An asset is matched by its name and its stored URI, and a
   * reference by its name or its URI.
   *
   * @throws IllegalStateException if [like] is not an inlet of the task.
   */
  fun inletTarget(like: AssetLike): InletTarget =
    synchronized(lock) {
      normalizeDeclared()
      val notInlet = IllegalStateException("Client.inletEvents: ${labelOf(like)} is not an inlet of this task")
      if (like is AssetAlias) {
        if (inlets.none { it is Profile.Alias && it.name == like.name }) throw notInlet
        return@synchronized InletTarget.Alias(like.name)
      }
      val assets =
        inlets.mapNotNull {
          when (it) {
            is Profile.Concrete -> it.name to it.uri
            is Profile.NameRef, is Profile.UriRef -> lookUp(it)?.let { found -> found.name to found.uri }
            is Profile.Alias -> null
          }
        }
      when (like) {
        is Asset -> {
          val key = keyOf(like)
          val found = assets.firstOrNull { it == key } ?: throw notInlet
          InletTarget.Asset(found.first, found.second)
        }
        is AssetRef -> {
          if (like.name != null) {
            val found = assets.firstOrNull { it.first == like.name } ?: throw notInlet
            InletTarget.Asset(found.first, null)
          } else {
            val found = assets.firstOrNull { it.second == like.uri } ?: throw notInlet
            InletTarget.Asset(null, found.second)
          }
        }
        else -> throw notInlet
      }
    }

  /** How the asset state store addresses an asset: by its name, or by the URI of a reference by URI. */
  data class StateTarget(
    val name: String?,
    val uri: String?,
  )

  /**
   * How the state store addresses [like], as Python's `AssetStateStoreAccessors` does: an asset or a reference by name
   * by its name, and a reference by URI by the URI it was declared with, when the task declares it as an inlet or an
   * outlet. An alias is not expanded.
   *
   * @throws IllegalStateException if [like] is neither an inlet nor an outlet of the task, or is an alias.
   */
  fun stateTarget(like: AssetLike): StateTarget =
    synchronized(lock) {
      normalizeDeclared()
      val label = labelOf(like)
      val declared = inlets + outlets
      when (like) {
        is AssetAlias -> throw IllegalStateException(
          "Client.assetStateStore: $label is an alias; the asset state store takes an asset or a reference",
        )
        is AssetRef ->
          if (like.uri != null &&
            declared.any { it is Profile.UriRef && it.uri == like.uri }
          ) {
            return@synchronized StateTarget(null, like.uri)
          }
        is Asset -> Unit
      }
      val name = (like as? AssetRef)?.name ?: (like as? Asset)?.let { (Profile.of(it) as Profile.Concrete).name }
      if (name != null && declared.any { (it is Profile.Concrete && it.name == name) || (it is Profile.NameRef && it.name == name) }) {
        return@synchronized StateTarget(name, null)
      }
      throw IllegalStateException("Client.assetStateStore: $label is neither an inlet nor an outlet of this task")
    }

  private val triggering: List<TriggeringAssetEvent> by lazy(LazyThreadSafetyMode.NONE) { consumed.map(::triggeringEventOf) }

  /**
   * The events that caused the Dag run, for [like]: those of the asset, or those that came through the alias. A
   * reference is looked up once and matched with the name and URI of the asset it points at.
   *
   * @throws IllegalStateException if [like] is a reference that points at no asset.
   */
  fun triggeringEvents(like: AssetLike): List<TriggeringAssetEvent> =
    synchronized(lock) {
      val events = triggering
      val matching =
        when (like) {
          is AssetAlias -> events.filter { like.name in it.sourceAliases }
          is Asset -> keyOf(like).let { (name, uri) -> events.filter { it.asset.name == name && it.asset.uri == uri } }
          is AssetRef -> {
            val found =
              lookUp(Profile.of(like))
                ?: throw IllegalStateException("Context.triggeringAssetEvents: ${labelOf(like)} points at no asset")
            events.filter { it.asset.name == found.name && it.asset.uri == found.uri }
          }
        }
      java.util.Collections.unmodifiableList(matching)
    }

  private fun triggeringEventOf(event: AssetEventDagRunReference): TriggeringAssetEvent =
    TriggeringAssetEvent(
      timestamp = event.timestamp,
      extra = frozen(event.extra),
      asset = AssetEventAsset(event.asset.name, event.asset.uri, null, frozen(event.asset.extra)),
      sourceDagId = event.sourceDagId as? String,
      sourceTaskId = event.sourceTaskId as? String,
      sourceRunId = event.sourceRunId as? String,
      sourceMapIndex = (event.sourceMapIndex as? Number)?.toInt(),
      partitionKey = event.partitionKey as? String,
      sourceAliases = java.util.Collections.unmodifiableList(event.sourceAliases.map { it.name }),
    )

  @Suppress("UNCHECKED_CAST")
  private fun frozen(extra: Map<String, Any?>?): Map<String, Any?> = frozenJson(extra ?: emptyMap<String, Any?>()) as Map<String, Any?>

  /** The `outlet_events` of the final message, as Python's `_serialize_outlet_events` builds them. */
  fun outletEventsPayload(): List<Map<String, Any?>> =
    synchronized(lock) { recorders.values.filter { it.declared }.flatMap { it.events() } }

  private inner class Recorder(
    val key: OutletKey,
    val declared: Boolean,
    private val label: String,
  ) : OutletEventAccessor {
    private var extra: Map<String, Any?> = emptyMap()
    private val partitions = java.util.TreeSet<String>(::compareByCodePoint)
    private val aliasEvents = ArrayList<Map<String, Any?>>()

    override fun setExtra(extra: Map<String, Any?>?) {
      val copy = jsonObject("OutletEventAccessor.setExtra", extra)
      synchronized(lock) { this.extra = copy }
    }

    override fun addPartitions(vararg keys: String) {
      if (key.alias != null) {
        throw IllegalStateException(
          "OutletEventAccessor.addPartitions is not supported on $label: a partition key belongs to a concrete asset",
        )
      }
      keys.forEach(::checkPartitionKey)
      synchronized(lock) { partitions += keys }
    }

    private fun checkPartitionKey(key: String?) {
      val method = "OutletEventAccessor.addPartitions"
      requireNotNull(key) { "$method: a partition key cannot be null" }
      require(!key.all(::isPythonSpace)) { "$method: a partition key must not be empty or only whitespace, got ${quote(key)}" }
      requireEncodable("$method: a partition key", key)
      val length = key.codePointCount(0, key.length)
      val tooLong = "$method: a partition key must be at most $MAX_PARTITION_KEY_LENGTH characters, got $length"
      require(length <= MAX_PARTITION_KEY_LENGTH) { tooLong }
    }

    override fun add(asset: Asset?) = add(asset, null)

    override fun add(
      asset: Asset?,
      extra: Map<String, Any?>?,
    ) {
      val checked = notNull("OutletEventAccessor.add", "asset", asset)
      addEvent(extra) { keyOf(checked).let { (name, uri) -> Triple(name, uri, checked.extra) } }
    }

    override fun add(asset: AssetRef?) = add(asset, null)

    override fun add(
      asset: AssetRef?,
      extra: Map<String, Any?>?,
    ) {
      val ref = notNull("OutletEventAccessor.add", "asset", asset)
      addEvent(extra) { destinationOf(ref) }
    }

    private fun destinationOf(ref: AssetRef): Triple<String, String, Map<String, Any?>> {
      val found = lookUp(Profile.of(ref)) ?: throw IllegalStateException("OutletEventAccessor.add: ${ref.label()} points at no asset")
      return Triple(found.name, found.uri, found.extra)
    }

    /** Records an event for what [destination] finds, on an alias; on another accessor it logs and records nothing. */
    private fun addEvent(
      extra: Map<String, Any?>?,
      destination: () -> Triple<String, String, Map<String, Any?>>,
    ) {
      if (key.alias == null) {
        log.error("Context.outletEvents: add is only for an alias outlet, but this outlet is $label; the event is dropped")
        return
      }
      val own = jsonObject("OutletEventAccessor.add", extra)
      synchronized(lock) {
        val (name, uri, destinationExtra) = destination()
        aliasEvents +=
          linkedMapOf(
            "source_alias_name" to key.alias,
            "dest_asset_key" to linkedMapOf("name" to name, "uri" to uri),
            "dest_asset_extra" to destinationExtra,
            "extra" to own,
          )
      }
    }

    /** The events of this accessor: the asset's, one per partition key when there are any, then the alias events. */
    fun events(): List<Map<String, Any?>> {
      val own =
        if (key.alias != null) {
          emptyList()
        } else {
          val destination = linkedMapOf("name" to key.name, "uri" to key.uri)
          if (partitions.isEmpty()) {
            listOf(linkedMapOf("dest_asset_key" to destination, "extra" to extra))
          } else {
            partitions.map { linkedMapOf("dest_asset_key" to destination, "extra" to extra, "partition_key" to it) }
          }
        }
      return own + aliasEvents
    }
  }

  /** [value] as a JSON object the SDK owns, with `null` as an empty one; an error names [method]. */
  private fun jsonObject(
    method: String,
    value: Map<String, Any?>?,
  ): Map<String, Any?> =
    try {
      @Suppress("UNCHECKED_CAST")
      copyJson("extra", value ?: emptyMap<String, Any?>()) as Map<String, Any?>
    } catch (e: IllegalArgumentException) {
      throw IllegalArgumentException("$method: ${e.message}", e)
    }

  companion object {
    /** The longest partition key Airflow takes, which is the width of its `StringID` column. */
    private const val MAX_PARTITION_KEY_LENGTH = 250

    /**
     * The assets of the run that [request] starts. The run context's `task_assets` come as Airflow stores them.
     * Without them, the assets are what [declared] says, normalized by the supervisor when the task is prepared; a
     * stub handler has none to declare.
     */
    fun of(
      request: StartupDetails,
      declared: DeclaredAssets?,
      requests: Client,
    ): RunAssets {
      // The schema types `task_assets` `TaskAssets or null`, so jsonschema2pojo reads it as an Object that Jackson
      // fills with maps.
      val wire = request.tiContext?.taskAssets as? Map<*, *>
      return if (wire != null) {
        RunAssets(
          profilesOf(wire["inlets"]),
          profilesOf(wire["outlets"]),
          profilesOf(wire["schedule_assets"]),
          normalized = true,
          requests,
          { request.ti.id },
          consumedOf(request),
        )
      } else {
        RunAssets(
          declared?.inlets.orEmpty().map { Profile.of(it) },
          declared?.outlets.orEmpty().map { Profile.of(it) },
          scheduleAssets(declared?.schedule),
          normalized = declared == null,
          requests,
          { request.ti.id },
          consumedOf(request),
        )
      }
    }

    private fun consumedOf(request: StartupDetails): List<AssetEventDagRunReference> =
      request.tiContext
        ?.dagRun
        ?.consumedAssetEvents
        .orEmpty()

    private fun profilesOf(list: Any?): List<Profile> =
      (list as? List<*>).orEmpty().map { item ->
        val fields = item as? Map<*, *> ?: throw IllegalStateException("Airflow sent the task an asset it cannot read: $item")
        Profile.of(
          AssetProfile().also {
            it.type = fields["type"] as? String
            it.name = fields["name"]
            it.uri = fields["uri"]
          },
        )
      }

    /**
     * The concrete assets of the condition a timetable schedules on; references and aliases are left out, as Airflow
     * leaves them out.
     */
    private fun scheduleAssets(schedule: Any?): List<Profile> {
      val condition = (schedule as? TimetableImpl)?.assets ?: return emptyList()
      val found = LinkedHashMap<Profile, Unit>()

      fun walk(expression: AssetExpression) {
        when (expression) {
          is Asset -> found[Profile.of(expression)] = Unit
          is AssetCondition -> expression.objects.forEach(::walk)
          else -> Unit
        }
      }
      walk(condition)
      return found.keys.toList()
    }
  }
}
