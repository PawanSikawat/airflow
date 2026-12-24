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
import org.apache.airflow.sdk.AssetExpression
import org.apache.airflow.sdk.AssetLike
import org.apache.airflow.sdk.AssetRef
import org.apache.airflow.sdk.Timetable
import org.apache.airflow.sdk.execution.comm.AssetProfile
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.internal.TimetableImpl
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
 * The assets of the task that is running: what Airflow says it declares, and the lookups that need the supervisor. The run context carries the task's inlets, outlets and the assets its Dag is scheduled on,
 * with the URIs Airflow stores. The runtime cannot normalize a URI itself, so a URI it builds is sent to the
 * supervisor.
 *
 * It is made before the task's code runs. Every method takes one lock, which is never held while author code runs,
 * though it is held across a request to the supervisor.
 */
internal class RunAssets(
  private var inlets: List<Profile>,
  private var outlets: List<Profile>,
  private var scheduled: List<Profile>,
  /** Whether every URI is as Airflow stores it, which is so when the run context carried the assets. */
  private var normalized: Boolean,
  private val requests: Client,
  private val tiId: UUID,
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
      val inactive = requests.validateInletsAndOutlets(tiId)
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

  companion object {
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
          request.ti.id,
        )
      } else {
        RunAssets(
          declared?.inlets.orEmpty().map { Profile.of(it) },
          declared?.outlets.orEmpty().map { Profile.of(it) },
          scheduleAssets(declared?.schedule),
          normalized = declared == null,
          requests,
          request.ti.id,
        )
      }
    }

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
