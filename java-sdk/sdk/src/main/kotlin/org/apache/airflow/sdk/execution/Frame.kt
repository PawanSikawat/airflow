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

import com.fasterxml.jackson.annotation.JsonInclude
import com.fasterxml.jackson.annotation.JsonProperty
import com.fasterxml.jackson.core.JsonGenerator
import com.fasterxml.jackson.databind.BeanDescription
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.JsonSerializer
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.SerializationConfig
import com.fasterxml.jackson.databind.SerializationFeature
import com.fasterxml.jackson.databind.SerializerProvider
import com.fasterxml.jackson.databind.jsontype.TypeSerializer
import com.fasterxml.jackson.databind.module.SimpleModule
import com.fasterxml.jackson.databind.ser.BeanSerializerModifier
import com.fasterxml.jackson.databind.ser.impl.UnknownSerializer
import com.fasterxml.jackson.databind.ser.std.BeanSerializerBase
import com.fasterxml.jackson.databind.ser.std.StdSerializer
import com.fasterxml.jackson.databind.util.StdDateFormat
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule
import org.apache.airflow.sdk.execution.comm.Discriminator
import org.apache.airflow.sdk.execution.comm.GetXComSequenceSlice
import org.apache.airflow.sdk.execution.comm.PutVariable
import org.apache.airflow.sdk.execution.comm.SetTaskStateStore
import org.apache.airflow.sdk.execution.comm.SetXCom
import org.apache.airflow.sdk.internal.hasLoneSurrogate
import org.apache.airflow.sdk.internal.registerDiscoveredModules
import org.msgpack.core.MessagePack
import org.msgpack.core.MessageUnpacker
import org.msgpack.core.buffer.ArrayBufferInput
import org.msgpack.core.buffer.MessageBuffer
import org.msgpack.core.buffer.MessageBufferInput
import java.nio.ByteBuffer
import java.time.temporal.TemporalAccessor
import java.time.temporal.TemporalAmount
import java.util.Calendar
import java.util.Date

data class RawFrame(
  val id: Int,
  val rawBody: Any?,
  val rawError: Any?,
)

/**
 * jsonschema2pojo stamps every model with `@JsonInclude(NON_NULL)`, so
 * Jackson drops null fields from the wire map. The supervisor requires these
 * fields to be present. When one is missing it fails validation, logs the
 * frame and never replies, so the caller blocks forever.
 */
private val REQUIRED_NULLABLE_REQUESTS =
  setOf(PutVariable::class.java, SetTaskStateStore::class.java, SetXCom::class.java, GetXComSequenceSlice::class.java)

@JsonInclude(JsonInclude.Include.ALWAYS)
private abstract class KeepNullFields

object Frame {
  /** The deepest nesting of an operator argument: Jackson refuses to write JSON nested deeper. */
  private const val MAX_ARGUMENT_DEPTH = 1000
  internal const val MAX_FRAME_LENGTH = 0xFFFF_FFFFL

  private val mapper =
    ObjectMapper().apply {
      configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
      disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
      registerModule(JavaTimeModule())
      registerModule(TimestampToJavaOffsetDateTimeModule())
      setDateFormat(StdDateFormat().withColonInTimeZone(true))
      REQUIRED_NULLABLE_REQUESTS.forEach { addMixIn(it, KeepNullFields::class.java) }
    }

  /**
   * Reads [value], a map that the decoder left in a field the schema types as an object, as a [type] of the schema, as
   * the decoder reads a whole body.
   *
   * @throws IllegalArgumentException if [value] is not the shape of [type].
   */
  internal fun <T> convert(
    value: Any?,
    type: Class<T>,
  ): T = mapper.convertValue(value, type)

  /**
   * Encodes values that task code hands to Airflow, using every Jackson module
   * on the classpath and rejecting objects that have no properties to encode.
   */
  private val userValueMapper: ObjectMapper by lazy {
    mapper.copy().apply {
      registerModule(SimpleModule().setSerializerModifier(RejectEmptyBeans))
      registerDiscoveredModules()
    }
  }

  /**
   * Converts a user value into JSON-shaped data (maps, lists, strings, numbers,
   * booleans, null) with [valueMapper].
   *
   * The value is written as the property of a [UserValue], declared as an
   * Object, as [SetXCom] declares it. Written as the root value instead,
   * Jackson would add a type id to a class annotated with `@JsonTypeInfo`.
   *
   * The tree is read back with [mapper], which has no discovered modules:
   * jackson-module-scala replaces untyped deserialization with Scala
   * collections, which [packAny] cannot send.
   *
   * @throws IllegalArgumentException if [value] is or contains an object with no
   *   properties to encode, or a byte array.
   */
  internal fun encodeUserValue(
    value: Any?,
    valueMapper: ObjectMapper,
  ): Any? =
    value?.let {
      mapper.treeToValue(valueMapper.valueToTree<JsonNode>(UserValue(it)).get("value"), Any::class.java)
    }

  /**
   * [encodeUserValue] with the encoder that a task state value goes through when it is sent, so that a caller that needs
   * the JSON form of a value before it is sent, to compare it or to keep it as it was, reads what Airflow will store.
   * A `null` stays `null`.
   *
   * @throws IllegalArgumentException as [encodeUserValue] does.
   */
  internal fun encodeStateValue(value: Any?): Any? = encodeUserValue(value, userValueMapper)

  /**
   * [userValueMapper] for the arguments of an operator task, which are written into the serialized Dag: map entries are
   * ordered by key and a set is written as a sorted list, so the Dag does not change from one JVM to the next, and a
   * `java.time` or `java.util.Date` value is refused wherever it sits, because JSON has no form for one.
   */
  private val operatorValueMapper: ObjectMapper by lazy {
    userValueMapper.copy().apply {
      enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
      registerModule(OperatorValueModule())
    }
  }

  /**
   * Converts an argument of an operator task into JSON-shaped data, as [encodeUserValue] does, with the rules of
   * [operatorValueMapper].
   *
   * @throws IllegalArgumentException if [value] is or contains something that cannot be sent: an object with no
   *   properties, a byte array, a `java.time` value, or a set whose elements have no fixed order.
   */
  internal fun encodeOperatorValue(value: Any?): Any? {
    val encoded =
      try {
        encodeUserValue(value, operatorValueMapper)
      } catch (e: IllegalArgumentException) {
        // Jackson wraps what a serializer throws, with the path to the value, which says less than the text does.
        val refused = generateSequence<Throwable>(e) { it.cause }.filterIsInstance<OperatorValueRefused>().firstOrNull()
        throw if (refused == null) e else IllegalArgumentException(refused.message)
      }
    checkTree(encoded, 1)
    return encoded
  }

  /**
   * Refuses what [operatorValueMapper] could not see: bytes that a custom serializer wrote, a string with a lone
   * surrogate, a `BigDecimal` or a `BigInteger` that MessagePack cannot hold, and a structure nested past Jackson's
   * own limit for writing JSON, which is 1000 levels. Nothing is left to the stack: the walk keeps its own list.
   */
  private fun checkTree(
    root: Any?,
    depthOfRoot: Int,
  ) {
    val pending = ArrayDeque<Pair<Any?, Int>>()
    pending.addLast(root to depthOfRoot)
    while (pending.isNotEmpty()) {
      val (node, depth) = pending.removeLast()
      when (node) {
        is ByteArray -> throw IllegalArgumentException(
          "holds a byte array, which JSON has no form for; pass a String, or a List of numbers",
        )
        is String -> require(!node.hasLoneSurrogate()) { LONE_SURROGATE_IN_ARGUMENT }
        // MessagePack has no decimal, and rounding one to a double would change what the author wrote.
        is java.math.BigInteger ->
          require(node.bitLength() < Long.SIZE_BITS || node.signum() > 0 && node.bitLength() == Long.SIZE_BITS) {
            "holds the integer $node, which MessagePack cannot hold: it takes -2^63 up to 2^64-1"
          }
        is java.math.BigDecimal -> throw IllegalArgumentException(
          "holds a java.math.BigDecimal, which MessagePack cannot hold; pass a Double, or a String to keep every digit",
        )
        is Map<*, *> -> {
          require(depth <= MAX_ARGUMENT_DEPTH) { "is nested more than $MAX_ARGUMENT_DEPTH levels deep, which JSON cannot carry" }
          node.keys.forEach { require(it !is String || !it.hasLoneSurrogate()) { LONE_SURROGATE_IN_ARGUMENT } }
          node.values.forEach { pending.addLast(it to depth + 1) }
        }
        is Collection<*> -> {
          require(depth <= MAX_ARGUMENT_DEPTH) { "is nested more than $MAX_ARGUMENT_DEPTH levels deep, which JSON cannot carry" }
          node.forEach { pending.addLast(it to depth + 1) }
        }
      }
    }
  }

  private const val LONE_SURROGATE_IN_ARGUMENT = "holds a string with a lone surrogate, which has no UTF-8 encoding"

  fun encodeRequest(
    id: Int,
    body: Any,
  ): List<MessageBuffer> = encodeFrame(id, body)

  /**
   * Decode the structural envelope of a frame, streaming the payload from
   * [input] so a large frame never has to be held in one contiguous array.
   */
  fun decodeRaw(input: MessageBufferInput): RawFrame = MessagePack.newDefaultUnpacker(input).use { decodeRawFrom(it) }

  private fun decodeRawFrom(unpacker: MessageUnpacker): RawFrame {
    val headerSize = unpacker.unpackArrayHeader()
    check(headerSize >= 1) { "Unexpected Task SDK frame arity $headerSize" }

    val id = unpacker.unpackInt()
    val rawBody = if (headerSize >= 2) unpacker.unpackAny() else null
    val rawError = if (headerSize >= 3) unpacker.unpackAny() else null

    return RawFrame(id, rawBody, rawError)
  }

  fun decodeBody(raw: RawFrame): Any? = decodeMessage(raw.rawError) ?: decodeMessage(raw.rawBody)

  fun decode(input: MessageBufferInput): IncomingFrame {
    val raw = decodeRaw(input)
    return IncomingFrame(raw.id, decodeBody(raw))
  }

  fun decode(bytes: ByteArray): IncomingFrame = decode(ArrayBufferInput(bytes))

  fun lengthPrefix(length: UInt) =
    byteArrayOf(
      (length shr 24).toByte(),
      (length shr 16).toByte(),
      (length shr 8).toByte(),
      length.toByte(),
    )

  fun payloadLength(buffers: List<MessageBuffer>): UInt {
    val total = buffers.sumOf { it.size().toLong() }
    require(total <= MAX_FRAME_LENGTH) {
      "Frame payload $total bytes exceeds protocol maximum $MAX_FRAME_LENGTH"
    }
    return total.toUInt()
  }

  fun parseLengthPrefix(prefix: ByteArray): UInt {
    check(prefix.size == 4) { "Need 4 prefix bytes" }
    return prefix.fold(0u) { acc, byte -> (acc shl 8) or (byte.toUInt() and 0xffu) }
  }

  private fun encodeFrame(
    id: Int,
    body: Any?,
  ): List<MessageBuffer> {
    val packer = MessagePack.newDefaultBufferPacker()
    packer.packArrayHeader(2)
    packer.packInt(id)
    packer.packAny(body?.let(::toBody))
    packer.close()
    return packer.toBufferList()
  }

  private fun decodeMessage(raw: Any?): Any? {
    val body = raw as? Map<*, *> ?: return raw
    return mapper.convertValue(body, Discriminator.discriminate(body) ?: return raw)
  }

  @Suppress("UNCHECKED_CAST")
  private fun toBody(value: Any): Map<String, Any?> {
    if (value is Map<*, *>) return value as Map<String, Any?>
    // Encode the user value first, so [mapper] never sees the raw object.
    when (value) {
      is SetXCom -> value.value = encodeUserValue(value.value, userValueMapper)
      is SetTaskStateStore -> value.value = encodeUserValue(value.value, userValueMapper)
    }
    return mapper.convertValue(value, MutableMap::class.java) as MutableMap<String, Any?>
  }
}

/** Holds a user value in a property declared as an Object. See [Frame.encodeUserValue]. */
private class UserValue(
  @get:JsonProperty("value") val value: Any,
)

private object RejectEmptyBeans : BeanSerializerModifier() {
  override fun modifySerializer(
    config: SerializationConfig,
    beanDesc: BeanDescription,
    serializer: JsonSerializer<*>,
  ): JsonSerializer<*> {
    val empty =
      serializer is UnknownSerializer ||
        (serializer is BeanSerializerBase && !serializer.properties().hasNext() && beanDesc.findAnyGetter() == null)
    return if (empty) EmptyBeanSerializer(beanDesc.beanClass) else serializer
  }
}

private class EmptyBeanSerializer(
  private val type: Class<*>,
) : StdSerializer<Any>(Any::class.java) {
  override fun serialize(
    value: Any,
    gen: JsonGenerator,
    provider: SerializerProvider,
  ) {
    provider.reportBadDefinition<Unit>(
      type,
      "Cannot send ${type.name} to Airflow: Jackson finds no properties to encode, so it would be stored as {}. " +
        "Convert it to a java.util.Map, a java.util.List or a JSON scalar, or add a Jackson module for the type " +
        "to the bundle (jackson-module-scala for Scala collections, Option and case classes).",
    )
  }

  // Jackson calls this instead of serialize when the field holding the value declares a type with
  // @JsonTypeInfo; the default fails with "Type id handling not implemented", which hides the
  // message above.
  override fun serializeWithType(
    value: Any,
    gen: JsonGenerator,
    provider: SerializerProvider,
    typeSer: TypeSerializer,
  ) = serialize(value, gen, provider)
}

private fun Discriminator.discriminate(body: Map<*, *>): Class<*>? {
  val name = body["type"] as? String ?: return null
  return types[name] ?: error("Unsupported supervisor message type: $name")
}

/** [Frame.encodeOperatorValue], reachable from outside the object. */
internal fun encodeOperatorValue(value: Any?): Any? = Frame.encodeOperatorValue(value)

/** What [OperatorValueModule]'s serializers throw for a value that an operator argument cannot hold. */
private class OperatorValueRefused(
  message: String,
) : RuntimeException(message)

private class OperatorValueModule : SimpleModule(OperatorValueModule::class.java.name) {
  init {
    listOf(TemporalAccessor::class.java, TemporalAmount::class.java, Date::class.java, Calendar::class.java).forEach {
      addSerializer(it, RefuseTemporal)
    }
    @Suppress("UNCHECKED_CAST")
    addSerializer(Set::class.java as Class<Set<*>>, SortedSetSerializer)
    addSerializer(ByteArray::class.java, RefuseBytes)
    addSerializer(ByteBuffer::class.java, RefuseBytes)
    for (type in listOf(java.lang.Double::class.java, java.lang.Double.TYPE)) addSerializer(type, FiniteNumbers)
    for (type in listOf(java.lang.Float::class.java, java.lang.Float.TYPE)) addSerializer(type, FiniteNumbers)
    // A key is a string, as Python requires of a dict that becomes JSON. Jackson would write the text of any other key, so
    // the types it writes by their text are refused: a time keeps the text of a time, the rest say they are not strings.
    // (A key serializer for Object would also catch every String, because Jackson picks it for a map declared with Object keys.)
    listOf(TemporalAccessor::class.java, TemporalAmount::class.java, Date::class.java, Calendar::class.java).forEach {
      addKeySerializer(it, RefuseKey)
    }
    listOf(
      Number::class.java,
      java.lang.Boolean::class.java,
      Character::class.java,
      Enum::class.java,
      java.util.UUID::class.java,
      Class::class.java,
      java.util.Locale::class.java,
      java.util.Currency::class.java,
      java.net.URI::class.java,
      java.net.URL::class.java,
      java.io.File::class.java,
      java.nio.file.Path::class.java,
    ).forEach { addKeySerializer(it, RefuseKey) }
  }
}

/**
 * Refuses a date, a time or a duration. Python's `_to_json` refuses a datetime inside a list or a dict, and an argument
 * that is one as a whole is converted before this serializer is asked: only a field declared as `Duration`, `Instant` or
 * `OffsetDateTime` is.
 */
private object RefuseTemporal : StdSerializer<Any>(Any::class.java) {
  private fun readResolve(): Any = RefuseTemporal

  override fun serialize(
    value: Any,
    gen: JsonGenerator,
    provider: SerializerProvider,
  ) = throw OperatorValueRefused(
    "holds a ${value.javaClass.name}, which JSON has no form for; an argument is converted only when its field is " +
      "declared as java.time.Duration, java.time.Instant or java.time.OffsetDateTime, so pass a string or a number " +
      "here, or declare the field with one of those types",
  )

  override fun serializeWithType(
    value: Any,
    gen: JsonGenerator,
    provider: SerializerProvider,
    typeSer: TypeSerializer,
  ) = serialize(value, gen, provider)
}

/**
 * Writes a set as a list in the order Python's `sorted(items, key=repr)` gives, which is what Airflow's own serializer
 * does for a set argument: by the text of each element's Python `repr`, so `[10, 2, 9]` sorts as written. A `Set.of` or a
 * `HashSet` would otherwise write a different Dag on each JVM.
 */
private object SortedSetSerializer : StdSerializer<Set<*>>(Set::class.java as Class<Set<*>>) {
  private fun readResolve(): Any = SortedSetSerializer

  override fun serialize(
    value: Set<*>,
    gen: JsonGenerator,
    provider: SerializerProvider,
  ) {
    val mapper = gen.codec as ObjectMapper
    val sorted = value.map { mapper.valueToTree<JsonNode>(it) }.sortedWith { a, b -> compareCodePoints(pythonRepr(a), pythonRepr(b)) }
    gen.writeStartArray()
    sorted.forEach { gen.writeTree(it) }
    gen.writeEndArray()
  }

  private fun compareCodePoints(
    a: String,
    b: String,
  ): Int {
    val left = a.codePoints().toArray()
    val right = b.codePoints().toArray()
    for (i in 0 until minOf(left.size, right.size)) if (left[i] != right[i]) return left[i].compareTo(right[i])
    return left.size.compareTo(right.size)
  }
}

/** The text of Python's `repr` of what [node] becomes there: `None`, `True`, `1.5`, `'text'`, `[1, 2]` and `{'k': 1}`. */
internal fun pythonRepr(node: JsonNode): String =
  when {
    node.isNull -> "None"
    node.isBoolean -> if (node.booleanValue()) "True" else "False"
    node.isIntegralNumber -> node.bigIntegerValue().toString()
    node.isNumber -> pythonFloat(node.doubleValue())
    node.isTextual -> pythonString(node.textValue())
    node.isArray -> node.elements().asSequence().joinToString(", ", "[", "]") { pythonRepr(it) }
    else -> node.fields().asSequence().joinToString(", ", "{", "}") { (key, item) -> "${pythonString(key)}: ${pythonRepr(item)}" }
  }

/** Python's `repr(float)`: the shortest text that reads back, in positional form from 1e-4 up to 1e16 and in scientific form beyond. */
private fun pythonFloat(value: Double): String {
  val exact = java.math.BigDecimal(java.lang.Double.toString(value)).stripTrailingZeros()
  if (exact.signum() == 0) return if (1.0 / value < 0) "-0.0" else "0.0"
  val exponent = exact.precision() - exact.scale() - 1
  val digits = exact.unscaledValue().abs().toString()
  val sign = if (value < 0) "-" else ""
  return if (exponent < -4 || exponent >= 16) {
    val mantissa = if (digits.length == 1) digits else digits[0] + "." + digits.substring(1)
    "$sign${mantissa}e${if (exponent < 0) "-" else "+"}${Math.abs(exponent).toString().padStart(2, '0')}"
  } else {
    val plain = exact.abs().toPlainString()
    sign + (if ('.' in plain) plain else "$plain.0")
  }
}

/** Python's `repr(str)`: single quotes unless the text holds a single quote and no double quote, with the usual escapes. */
private fun pythonString(text: String): String {
  val quote = if ('\'' in text && '"' !in text) '"' else '\''
  val out = StringBuilder().append(quote)
  var i = 0
  while (i < text.length) {
    val point = text.codePointAt(i)
    i += Character.charCount(point)
    when {
      point == quote.code || point == '\\'.code -> out.append('\\').appendCodePoint(point)
      point == '\n'.code -> out.append("\\n")
      point == '\r'.code -> out.append("\\r")
      point == '\t'.code -> out.append("\\t")
      point < 0x20 || point == 0x7f -> out.append(String.format("\\x%02x", point))
      else -> out.appendCodePoint(point)
    }
  }
  return out.append(quote).toString()
}

/** Refuses NaN and the infinities, which JSON cannot carry; Jackson would write them as text. */
private object FiniteNumbers : StdSerializer<Number>(Number::class.java) {
  private fun readResolve(): Any = FiniteNumbers

  override fun serialize(
    value: Number,
    gen: JsonGenerator,
    provider: SerializerProvider,
  ) {
    val double = value.toDouble()
    if (!double.isFinite()) throw OperatorValueRefused("is $value, which JSON cannot carry; pass it as a string")
    if (value is Float) gen.writeNumber(value.toFloat()) else gen.writeNumber(double)
  }
}

/** Refuses a map key that is not a string: Python refuses one, and a time gets the text it gets as a value. */
private object RefuseKey : StdSerializer<Any>(Any::class.java) {
  private fun readResolve(): Any = RefuseKey

  override fun serialize(
    value: Any,
    gen: JsonGenerator,
    provider: SerializerProvider,
  ): Unit =
    when (value) {
      is TemporalAccessor, is TemporalAmount, is Date, is Calendar -> RefuseTemporal.serialize(value, gen, provider)
      else -> throw OperatorValueRefused("has a key of ${value.javaClass.name}, which is not a string; JSON keys are strings")
    }
}

/** Refuses a byte array, which Jackson would write as base64 text, so a Python operator would receive a `str`. */
private object RefuseBytes : StdSerializer<Any>(Any::class.java) {
  private fun readResolve(): Any = RefuseBytes

  override fun serialize(
    value: Any,
    gen: JsonGenerator,
    provider: SerializerProvider,
  ) = throw OperatorValueRefused("holds a byte array or buffer, which JSON has no form for; pass a String, or a List of numbers")
}
