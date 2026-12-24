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

package org.apache.airflow.sdk.internal

import com.fasterxml.jackson.core.JsonGenerator
import com.fasterxml.jackson.core.JsonParser
import com.fasterxml.jackson.databind.DeserializationContext
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.SerializerProvider
import com.fasterxml.jackson.databind.deser.std.StdDeserializer
import com.fasterxml.jackson.databind.ser.std.StdSerializer
import org.apache.airflow.sdk.ObjectStoragePath

/**
 * Writes a path as the envelope that Python's serde writes for an `ObjectStoragePath`, with the fields in Python's
 * order. The fields are written one by one, so a mapper that orders map entries by key does not move `__classname__`
 * after `__data__`.
 */
internal class ObjectStoragePathSerializer : StdSerializer<ObjectStoragePath>(ObjectStoragePath::class.java) {
  override fun serialize(
    value: ObjectStoragePath,
    gen: JsonGenerator,
    provider: SerializerProvider,
  ) {
    gen.writeStartObject()
    gen.writeStringField("__classname__", ObjectStoragePath.ENVELOPE_CLASSNAME)
    gen.writeNumberField("__version__", ObjectStoragePath.ENVELOPE_VERSION)
    gen.writeObjectFieldStart("__data__")
    gen.writeStringField("path", value.toString())
    val connId = value.connId()
    if (connId.isPresent) gen.writeStringField("conn_id", connId.get()) else gen.writeNullField("conn_id")
    gen.writeFieldName("kwargs")
    provider.defaultSerializeValue(value.storageOptions(), gen)
    gen.writeEndObject()
    gen.writeEndObject()
  }
}

/**
 * Reads what Python's serde writes for an `ObjectStoragePath`, so that a path that another task returned binds to a
 * parameter of type [ObjectStoragePath].
 *
 * It reads what Python reads: a version of 1 or less, a missing or `null` `kwargs`, and a connection that the URL
 * gives, which wins over the `conn_id` field, as in Python. It refuses what a typed value cannot hold: a bare
 * string, an envelope of another class, one with no version, a path that [ObjectStoragePath.of] would refuse, and a
 * field of the wrong type. A `null` is read as `null`.
 */
internal class ObjectStoragePathDeserializer : StdDeserializer<ObjectStoragePath>(ObjectStoragePath::class.java) {
  override fun deserialize(
    p: JsonParser,
    ctxt: DeserializationContext,
  ): ObjectStoragePath = readEnvelope(p.codec.readTree<JsonNode>(p))

  companion object {
    private const val PREFIX = "ObjectStoragePath"

    /** The path that [node] holds, or an [IllegalArgumentException] that says what is wrong with it. */
    internal fun readEnvelope(node: JsonNode): ObjectStoragePath {
      require(node.isObject && node.get("__classname__")?.takeIf { it.isTextual }?.textValue() == ObjectStoragePath.ENVELOPE_CLASSNAME) {
        "$PREFIX: not an envelope of ${ObjectStoragePath.ENVELOPE_CLASSNAME}"
      }
      val version = node.get("__version__")
      require(version != null && version.isIntegralNumber && version.canConvertToLong()) {
        "$PREFIX: the envelope has no integer \"__version__\""
      }
      require(version.longValue() <= ObjectStoragePath.ENVELOPE_VERSION) {
        "$PREFIX: cannot deserialize version ${version.longValue()} with version ${ObjectStoragePath.ENVELOPE_VERSION}"
      }
      val data = node.get("__data__")
      require(data != null && data.isObject) { "$PREFIX: the envelope has no object \"__data__\"" }
      val raw = data.get("path")
      require(raw != null && raw.isTextual) { "$PREFIX: the envelope has no string \"path\"" }
      val parsed =
        try {
          ObjectStoragePath.parse(raw.textValue())
        } catch (e: IllegalArgumentException) {
          throw IllegalArgumentException("$PREFIX: the envelope \"path\" is not a path: ${e.message}")
        }
      return ObjectStoragePath.assemble(parsed, connIdOf(data.get("conn_id"), parsed.hasUserinfo), optionsOf(data.get("kwargs")), PREFIX)
    }

    /** The connection of the `conn_id` field, or `null` to keep that of the URL. */
    private fun connIdOf(
      field: JsonNode?,
      urlHasUserinfo: Boolean,
    ): String? {
      if (field == null || field.isNull) return null
      require(field.isTextual) { "$PREFIX: the envelope \"conn_id\" is not a string or null" }
      require('/' !in field.textValue()) { "$PREFIX: the envelope \"conn_id\" has a \"/\"" }
      // Python takes the connection of the URL, an empty one too, and the field only when the URL has no "@".
      return if (urlHasUserinfo) null else field.textValue()
    }

    private fun optionsOf(field: JsonNode?): Map<String, Any?> {
      if (field == null || field.isNull) return emptyMap()
      require(field.isObject) { "$PREFIX: the envelope \"kwargs\" is not an object or null" }
      @Suppress("UNCHECKED_CAST")
      val options = plain(field) as Map<String, Any?>
      ObjectStoragePath.reservedOption(options)?.let { reserved ->
        // Python builds the path as ObjectStoragePath(path, conn_id=..., **kwargs), so a key of the same name is a
        // TypeError there, and it would be a second connection here.
        throw IllegalArgumentException("$PREFIX: the envelope \"kwargs\" has \"$reserved\", which Python's ObjectStoragePath refuses")
      }
      return try {
        ObjectStoragePath.copyJsonOptions(options)
      } catch (e: IllegalArgumentException) {
        throw IllegalArgumentException("$PREFIX: the envelope \"kwargs\": storage options must be JSON: ${e.message}")
      }
    }

    /** [node] as the values a task reads: a `Long`, a `BigInteger` beyond it, a `Double`, a map in the order it came in, a list. */
    private fun plain(node: JsonNode): Any? =
      when {
        node.isNull -> null
        node.isBoolean -> node.booleanValue()
        node.isTextual -> node.textValue()
        node.isIntegralNumber -> if (node.canConvertToLong()) node.longValue() else node.bigIntegerValue()
        node.isNumber -> node.doubleValue()
        node.isArray -> node.map(::plain)
        else -> LinkedHashMap<String, Any?>().also { map -> node.fields().forEach { (key, value) -> map[key] = plain(value) } }
      }
  }
}
