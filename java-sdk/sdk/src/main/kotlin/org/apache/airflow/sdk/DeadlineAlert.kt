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

import org.apache.airflow.sdk.internal.requireEncodable
import java.lang.invoke.MethodHandleInfo
import java.lang.invoke.SerializedLambda
import java.time.Duration

/**
 * What a deadline alert counts its interval from, built by [org.apache.airflow.sdk.deadline.Deadlines] or by
 * [org.apache.airflow.sdk.python.Python.deadlineReferenceRef]. It has no members of its own.
 */
class DeadlineReference internal constructor(
  internal val form: Map<String, Any?>,
)

/** The seconds of 1000000000 days, which a Python `timedelta` cannot hold and its constructor refuses as too large. */
private const val TIMEDELTA_OVERFLOW_SECONDS = 86_400_000_000_000.0

/** [interval] as the form of an alert holds it: seconds, with the fraction as a float. */
private fun seconds(interval: Duration): Double = interval.seconds + interval.nano / 1e9

/**
 * A deadline for a Dag run: Airflow calls the callback when the [reference] time plus the [interval] has passed and
 * the run is still running. It is declared on a Dag with [DagDef.deadline].
 *
 * The callback is a [PythonCallback] or a [PythonAsyncCallback]. The constructors also take a [Callback], a function of
 * this SDK, but they check only that it is not `null`: [DagDef.deadline] refuses an alert that holds one, since a
 * worker runs it through a coordinator and that needs a callback queue this SDK does not take.
 *
 * The interval counts from the reference. Python takes a negative one, which is before the reference, but Airflow's
 * Dag processor does not accept it from a Lang SDK, so it is refused here.
 */
class DeadlineAlert private constructor(
  name: String?,
  nameGiven: Boolean,
  reference: DeadlineReference?,
  interval: Duration?,
  callback: Any?,
) {
  internal val name: String?
  internal val reference: DeadlineReference
  internal val interval: Duration
  internal val callback: Any

  init {
    if (nameGiven) {
      requireNotNull(name) { "DeadlineAlert name must not be null; use the constructor without a name" }
      requireEncodable("DeadlineAlert name", name)
    }
    requireNotNull(reference) { "DeadlineAlert reference must not be null" }
    requireNotNull(interval) { "DeadlineAlert interval must not be null" }
    requireNotNull(callback) { "DeadlineAlert callback must not be null" }
    val label = if (name.isNullOrEmpty()) "A deadline alert" else "Deadline alert '$name'"
    require(!interval.isNegative) {
      "$label has a negative interval ($interval), which Airflow's Dag processor does not accept for a Lang SDK Dag; " +
        "Python allows it"
    }
    // Airflow reads the seconds as a double, so an interval within 8 milliseconds of the longest one rounds up to a value
    // that a timedelta cannot hold.
    require(seconds(interval) < TIMEDELTA_OVERFLOW_SECONDS) { "$label has an interval too large for a Python timedelta" }
    this.name = name?.ifEmpty { null }
    this.reference = reference
    this.interval = interval
    this.callback = callback
  }

  /**
   * An alert without a name, whose callback is a function of this SDK. [DagDef.deadline] refuses it; the other
   * constructors take the callbacks it accepts.
   *
   * @param reference What the interval counts from, from [org.apache.airflow.sdk.deadline.Deadlines] or
   *    [org.apache.airflow.sdk.python.Python.deadlineReferenceRef].
   * @param interval How long after the reference the deadline falls. It cannot be negative.
   * @param callback The function Airflow calls when the deadline is missed.
   * @throws IllegalArgumentException if an argument is `null`, or [interval] is negative or too large for a Python
   *    `timedelta`.
   */
  constructor(reference: DeadlineReference?, interval: Duration?, callback: Callback?) :
    this(null, false, reference, interval, callback)

  /** As the constructor without a name, with the [name] the alert has in the Airflow UI; an empty one is no name. */
  constructor(name: String?, reference: DeadlineReference?, interval: Duration?, callback: Callback?) :
    this(name, true, reference, interval, callback)

  /** As the constructor without a name, with a Python callback of a function, class or notifier. */
  constructor(reference: DeadlineReference?, interval: Duration?, callback: PythonCallback?) :
    this(null, false, reference, interval, callback)

  /** As [DeadlineAlert] with a name and a [PythonCallback]. */
  constructor(name: String?, reference: DeadlineReference?, interval: Duration?, callback: PythonCallback?) :
    this(name, true, reference, interval, callback)

  /** As the constructor without a name, with a Python callback that runs in the triggerer. */
  constructor(reference: DeadlineReference?, interval: Duration?, callback: PythonAsyncCallback?) :
    this(null, false, reference, interval, callback)

  /** As [DeadlineAlert] with a name and a [PythonAsyncCallback]. */
  constructor(name: String?, reference: DeadlineReference?, interval: Duration?, callback: PythonAsyncCallback?) :
    this(name, true, reference, interval, callback)

  /** The interval as the form of the alert holds it: seconds, with the fraction as a float. */
  internal fun intervalSeconds(): Double = seconds(interval)

  /**
   * The function this alert's [Callback] names, as `package.Class.method`, for the runtime to find it. [DagDef.deadline] refuses
   * every alert that holds a [Callback], so only the tests reach this.
   *
   * @param position The position of the alert among the Dag's, which names an alert that has no name in an error.
   * @throws IllegalArgumentException if the callback is a [Callback] that no name can be read from, as the error says.
   */
  internal fun functionPath(position: Int): String = sdkFunctionPath(callback as Callback, label(position))

  /**
   * Refuses a callback that this SDK cannot declare: a [Callback], whatever its method, since a worker runs it through
   * a coordinator and that needs a callback queue this SDK does not take. The refusal is the first and only check of
   * a [Callback], so the author gets the way out and not a rule about a name that would not help.
   *
   * @param position The position of the alert among the Dag's.
   * @throws IllegalArgumentException if the callback is a [Callback], saying why and what to pass instead.
   */
  internal fun checkCallbackDeclared(position: Int) {
    if (callback !is Callback) return
    throw IllegalArgumentException(
      "The callback of ${label(position)} is a function of this SDK, which a worker runs through a coordinator, and " +
        "that needs a callback queue this SDK does not take. Pass a Python.callbackRef or a Python.asyncCallbackRef",
    )
  }

  /** The form of the callback as an alert holds it. */
  internal fun callbackForm(): Map<String, Any?> =
    when (callback) {
      is PythonCallback -> callback.form()
      is PythonAsyncCallback -> callback.form()
      else -> error("A deadline alert with a function of this SDK is refused when it is declared")
    }

  /**
   * The form of the alert as the Dag holds it: its name when it has one, the reference, the interval and the callback.
   */
  internal fun form(): Map<String, Any?> {
    val form = linkedMapOf<String, Any?>()
    name?.let { form["name"] = it }
    form["reference"] = reference.form
    form["interval"] = intervalSeconds()
    form["callback"] = callbackForm()
    return form
  }

  /** How an error names this alert: by its name, or by its position when it has none. */
  internal fun label(position: Int): String = if (name == null) "deadline alert $position" else "deadline alert '$name'"
}

private const val EXAMPLE = "Pass a static method reference, such as Reports::escalate"

/**
 * The name of the static method a [Callback] references, as `package.Class.method`, which is what a deadline alert is
 * found by. A reference to a nested class's method has the nested class's binary name, such as
 * `com.example.Reports$Alerts.escalate`, and a reference to an inherited static method has the declaring class's.
 *
 * Only a static method reference has a name to read. A lambda has one the compiler made up, a bound reference has an
 * object that the name does not hold, an anonymous class has none, and a method with an overload cannot be told from
 * its twin by name. The Kotlin compiler wraps a function reference or a lambda in a method that has a `$` in its name,
 * which no one can name, so a name with one is refused whatever the author wrote.
 *
 * @param label How an error names the alert, such as `deadline alert 'sla'`.
 * @throws IllegalArgumentException if no name can be read, with the reason and what to pass instead.
 */
internal fun sdkFunctionPath(
  callback: Callback,
  label: String,
): String {
  val lambda =
    serializedLambda(callback)
      ?: throw IllegalArgumentException(
        "The callback of $label is not a lambda or a method reference, so its method name cannot be read (an anonymous " +
          "class, or a Kotlin function reference on a Kotlin interface, has none). $EXAMPLE",
      )
  val method = lambda.implMethodName
  val owner = lambda.implClass.replace('/', '.')
  require(!method.startsWith("lambda$")) {
    "The callback of $label is a lambda, so the runtime cannot find it by name. $EXAMPLE"
  }
  require(lambda.implMethodKind == MethodHandleInfo.REF_invokeStatic) {
    if (lambda.capturedArgCount > 0) {
      "The callback of $label is a method reference bound to an object (obj::escalate). $EXAMPLE"
    } else {
      "The callback of $label is not a static method reference ($owner::$method). $EXAMPLE"
    }
  }
  require('$' !in method) {
    "The callback of $label is the compiler-generated function '$method', which the runtime cannot find by name. " +
      "Pass a static Java method reference such as Reports::escalate"
  }
  require(lambda.capturedArgCount == 0) {
    "The callback of $label captures a value, so the runtime cannot find it by name. $EXAMPLE"
  }
  val overloads = declaredMethods(callback, owner).count { it.name == method }
  require(overloads <= 1) {
    "The callback of $label names $owner.$method, which has an overload. The runtime finds the function by its name, " +
      "so give each method its own name"
  }
  return "$owner.$method"
}

/** The `SerializedLambda` behind [callback], or `null` for a class that is not a lambda or a method reference. */
internal fun serializedLambda(callback: Callback): SerializedLambda? =
  try {
    callback.javaClass.getDeclaredMethod("writeReplace").let {
      it.isAccessible = true
      it.invoke(callback) as? SerializedLambda
    }
  } catch (_: NoSuchMethodException) {
    null
  }

private fun declaredMethods(
  callback: Callback,
  owner: String,
): List<java.lang.reflect.Method> =
  try {
    Class.forName(owner, false, callback.javaClass.classLoader).declaredMethods.toList()
  } catch (_: ClassNotFoundException) {
    emptyList()
  }
