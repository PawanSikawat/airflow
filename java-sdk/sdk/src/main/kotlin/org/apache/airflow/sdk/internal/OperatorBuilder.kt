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

import org.apache.airflow.sdk.Arg
import org.apache.airflow.sdk.LiteralArg
import org.apache.airflow.sdk.MappedTaskRef
import org.apache.airflow.sdk.ObjectStoragePath
import org.apache.airflow.sdk.OperatorArg
import org.apache.airflow.sdk.OperatorTask
import org.apache.airflow.sdk.OperatorTaskImpl
import org.apache.airflow.sdk.TaskRef
import org.apache.airflow.sdk.execution.encodeOperatorValue
import java.math.BigDecimal
import java.math.RoundingMode
import java.time.Duration
import java.time.Instant
import java.time.LocalDateTime
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter

/**
 * @suppress
 *
 * Collects the arguments of one operator task for a generated binding, and checks each when it is given. Public so that
 * generated code can call it; not user-facing API.
 *
 * A value is encoded when it is set, so a value that cannot be sent fails on the call that set it, and a list or map the
 * author changes afterwards does not change the Dag.
 */
class OperatorBuilder<R> private constructor(
  private val spec: OperatorSpec?,
  private val module: String,
  private val pythonClassName: String,
  private val params: List<ParamField>,
  private val bindingName: String,
  private val isSensor: Boolean = false,
) {
  private val args = linkedMapOf<String, OperatorArg>()

  /**
   * Sets the argument of the field [field] to [value].
   *
   * @throws IllegalArgumentException if the operator has no such field, or the value cannot be sent as JSON.
   */
  fun literal(
    field: String,
    value: Any?,
  ): OperatorBuilder<R> {
    val param = param(field)
    args[param.pythonName] = encodeArgument(param, value, "$bindingName argument $field", spec == null)
    return this
  }

  /**
   * Sets the argument of the field [field] to the result of the task [value] stands for, or to the constant it wraps.
   *
   * @throws IllegalArgumentException if the field is not templated, so it cannot take a task result, or the task runs
   *    more than once, or its result is not what the field takes.
   */
  fun resultOf(
    field: String,
    value: Arg<*>,
  ): OperatorBuilder<R> {
    val param = param(field)
    val label = "$bindingName argument $field"
    when (value) {
      is LiteralArg<*> -> args[param.pythonName] = encodeArgument(param, value.value, label, spec == null)
      is MappedTaskRef<*> ->
        throw IllegalArgumentException("$label takes the result of task '${value.def.id}', which runs more than once")
      is TaskRef<*> -> {
        require(param.templated) {
          "$label takes the result of task '${value.def.id}', but only a templated argument can take a task result"
        }
        require(!value.def.isMapped) { "$label takes the result of task '${value.def.id}', which runs more than once" }
        checkResultFits(param, value, label)
        args[param.pythonName] = OperatorArg.Upstream(value)
      }
    }
    return this
  }

  /**
   * Builds the task.
   *
   * @throws IllegalArgumentException if a required argument was not set.
   */
  fun build(): OperatorTask<R> {
    params.firstOrNull { it.required && it.pythonName !in args }?.let { missing ->
      throw IllegalArgumentException(
        "$bindingName needs the argument ${missing.javaName}; set it with .${missing.javaName}(...)",
      )
    }
    val inOrder = params.mapNotNull { param -> args[param.pythonName]?.let { param.pythonName to it } }.toMap(linkedMapOf())
    return OperatorTaskImpl(
      spec,
      module,
      pythonClassName,
      params.filter { it.templated }.map { it.pythonName },
      bindingName,
      inOrder,
      isSensor,
    )
  }

  private fun param(field: String): ParamField =
    requireNotNull(params.firstOrNull { it.javaName == field }) {
      "$bindingName has no argument '$field'; it takes ${params.joinToString { "'" + it.javaName + "'" }}"
    }

  /** The result of the operator or task upstream, when its class is known, has to fit the field, as javac checks for a typed handle. */
  private fun checkResultFits(
    param: ParamField,
    producer: TaskRef<*>,
    label: String,
  ) {
    val produced =
      producer.def.operatorTask
        ?.spec
        ?.resultClass ?: producer.def.resultClass ?: return
    val field = param.rawType.kotlin.javaObjectType
    require(field.isAssignableFrom(produced.kotlin.javaObjectType)) {
      "$label takes the result of task '${producer.def.id}', which is a ${produced.simpleName}, but the field is a " +
        param.rawType.simpleName
    }
  }

  companion object {
    /** A builder for the operator class [operatorClass], which the generated binding named [bindingName] stands for. */
    @JvmStatic
    fun <R> of(
      operatorClass: Class<*>,
      bindingName: String,
    ): OperatorBuilder<R> =
      OperatorSpec.of(operatorClass).let { OperatorBuilder(it, it.module, it.pythonClassName, it.params, bindingName) }

    /**
     * A builder for a binding of a Python operator, which the generated binding named [bindingName] stands for. No
     * class in this SDK implements the operator, so a Python worker runs it: the task has the arguments of [params]
     * and nothing else of the operator.
     *
     * @param module The Python module of the operator.
     * @param name The Python class name of the operator.
     * @param params The operator's arguments, in the order its constructor declares them.
     * @param isSensor Whether the Python class is a sensor, as [OperatorTask.useSensor] says.
     * @throws IllegalArgumentException if [module] or [name] is not a Python name, an argument's Python name is not an
     *    identifier, or two arguments take one Python name or one builder name.
     */
    @JvmStatic
    @JvmOverloads
    fun <R> python(
      module: String,
      name: String,
      bindingName: String,
      params: List<PythonParam>,
      isSensor: Boolean = false,
    ): OperatorBuilder<R> {
      require(module.split('.').all { OperatorNames.PYTHON_IDENTIFIER.matches(it) }) {
        "$bindingName: module '$module' is not a dotted Python module name"
      }
      require(OperatorNames.PYTHON_IDENTIFIER.matches(name)) { "$bindingName: class name '$name' is not a Python identifier" }
      params.forEach {
        require(OperatorNames.PYTHON_IDENTIFIER.matches(it.pythonName)) {
          "$bindingName: argument '${it.javaName}' has the Python name '${it.pythonName}', which is not a Python identifier"
        }
      }
      params.groupBy { it.pythonName }.values.firstOrNull { it.size > 1 }?.let {
        throw IllegalArgumentException(
          "$bindingName: arguments '${it[0].javaName}' and '${it[1].javaName}' both take the Python name '${it[0].pythonName}'",
        )
      }
      params.groupBy { it.javaName }.values.firstOrNull { it.size > 1 }?.let {
        throw IllegalArgumentException("$bindingName: two arguments are named '${it[0].javaName}'")
      }
      val fields = params.map { ParamField(it.javaName, it.type, it.pythonName, it.required, it.templated, null) }
      return OperatorBuilder(null, module, name, fields, bindingName, isSensor)
    }
  }
}

private val DURATION_SECONDS = mapOf("type" to "number", "format" to "duration-seconds")
private val DATE_TIME = mapOf("type" to "string", "format" to "date-time")

/**
 * [value] as the binding Airflow reads: JSON, with the format of its `value_schema` for the three types that a field
 * declares exactly. Any other `java.time` value is refused, nested or not, because JSON carries none of them.
 */
internal fun encodeArgument(
  param: ParamField,
  value: Any?,
  label: String,
  forPython: Boolean = false,
): OperatorArg.Literal =
  try {
    when {
      value == null -> OperatorArg.Literal(null, null)
      param.kind == ParamKind.DURATION && value is Duration -> durationLiteral(value)
      param.kind == ParamKind.INSTANT && value is Instant -> instantLiteral(value)
      param.kind == ParamKind.OFFSET_DATE_TIME && value is OffsetDateTime -> instantLiteral(inPythonRange(value.toInstant()))
      forPython -> OperatorArg.Literal(encodeOperatorArgument(value), null)
      else -> OperatorArg.Literal(encodeOperatorValue(value), null)
    }
  } catch (e: IllegalArgumentException) {
    throw IllegalArgumentException("$label: ${e.message}", e)
  }

/**
 * [value] encoded as an argument of an operator that Python implements, which the worker passes to the operator as it
 * reads it. It refuses an [org.apache.airflow.sdk.ObjectStoragePath] at any depth: a path is written as the serde envelope,
 * and the worker converts only a date-time and a duration, so the operator would get the envelope as a dict and not a
 * path, with none of the object storage connection.
 *
 * @throws IllegalArgumentException if [value] holds a path, or cannot be sent as JSON.
 */
internal fun encodeOperatorArgument(value: Any?): Any? {
  val encoded = encodeOperatorValue(value)
  val pending = ArrayDeque<Any?>()
  pending.addLast(encoded)
  while (pending.isNotEmpty()) {
    when (val node = pending.removeLast()) {
      is Map<*, *> -> {
        require(node["__classname__"] != ObjectStoragePath.ENVELOPE_CLASSNAME) {
          "holds an ObjectStoragePath, which the Python worker would give the operator as a dict and not as a path; " +
            "pass the path as a String, with its toString()"
        }
        node.values.forEach { pending.addLast(it) }
      }
      is Collection<*> -> node.forEach { pending.addLast(it) }
    }
  }
  return encoded
}

/** A [Duration] as the number of seconds, with the schema that tells the worker to read it as a `timedelta`. */
internal fun durationLiteral(value: Duration): OperatorArg.Literal {
  require(value.seconds in MIN_TIMEDELTA_SECONDS..MAX_TIMEDELTA_SECONDS) {
    "is $value, which is outside what Python's timedelta holds (999999999 days either way)"
  }
  return OperatorArg.Literal(secondsOf(value), DURATION_SECONDS)
}

/** An [Instant] as an RFC 3339 UTC string, with the schema that tells the worker to read it as a `datetime`. */
internal fun instantLiteral(value: Instant): OperatorArg.Literal = OperatorArg.Literal(inPythonRange(value).toString(), DATE_TIME)

/** The longest timedelta Python holds: 999999999 days, and 23:59:59 more, forwards and 999999999 days backwards. */
private const val MAX_TIMEDELTA_SECONDS = 999_999_999L * 86_400 + 86_399
private const val MIN_TIMEDELTA_SECONDS = -999_999_999L * 86_400
private val MIN_DATETIME = Instant.parse("0001-01-01T00:00:00Z")
private val MAX_DATETIME = Instant.parse("9999-12-31T23:59:59.999999Z")

/** [instant], which Python's datetime holds only from year 1 to year 9999; it raises an OverflowError for any other. */
internal fun inPythonRange(instant: Instant): Instant {
  require(instant >= MIN_DATETIME && instant <= MAX_DATETIME) {
    "is $instant, which is outside what Python's datetime holds (year 1 to year 9999)"
  }
  return instant
}

/** A [Duration] as the number of seconds Python's `timedelta(seconds=...)` takes, never as nanoseconds. */
private fun secondsOf(duration: Duration): Double = duration.seconds + duration.nano / 1e9

/**
 * Decodes what the Dag recorded for [param], or what Airflow rendered, into a value for the field.
 *
 * @throws IllegalArgumentException if [value] does not fit the field.
 */
internal fun decodeParam(
  param: ParamField,
  value: Any?,
): Any? =
  when {
    value == null -> null
    param.kind == ParamKind.DURATION && value is Number -> durationOfSeconds(value)
    param.kind == ParamKind.INSTANT && value is String -> parseDateTime(value).toInstant()
    param.kind == ParamKind.OFFSET_DATE_TIME && value is String -> parseDateTime(value)
    else -> ArgValues.decode(value, param.type.let { if (it is Class<*> && it.isPrimitive) it.kotlin.javaObjectType else it })
  }

/** A number of seconds as a [Duration], to the nearest nanosecond; NaN, an infinity and a value past `Duration`'s range are refused. */
private fun durationOfSeconds(seconds: Number): Duration {
  val exact =
    when (seconds) {
      is Double, is Float -> {
        val double = seconds.toDouble()
        require(double.isFinite()) { "$seconds is not a finite number of seconds" }
        BigDecimal.valueOf(double)
      }
      is BigDecimal -> seconds
      else -> BigDecimal(seconds.toString())
    }
  val nanos = exact.movePointRight(9).setScale(0, RoundingMode.HALF_EVEN).toBigIntegerExact()
  val parts = nanos.divideAndRemainder(java.math.BigInteger.valueOf(1_000_000_000L))
  require(parts[0].bitLength() < 64) { "$seconds seconds is outside the range of a Duration" }
  return Duration.ofSeconds(parts[0].toLong(), parts[1].toLong())
}

/** An RFC 3339 date-time. One with no offset is UTC, as Airflow reads a datetime Python wrote without a time zone. */
private fun parseDateTime(text: String): OffsetDateTime =
  try {
    when (val parsed = DateTimeFormatter.ISO_DATE_TIME.parseBest(text, OffsetDateTime::from, LocalDateTime::from)) {
      is OffsetDateTime -> parsed
      else -> (parsed as LocalDateTime).atOffset(ZoneOffset.UTC)
    }
  } catch (e: java.time.DateTimeException) {
    throw IllegalArgumentException("'$text' is not an RFC 3339 date-time", e)
  }
