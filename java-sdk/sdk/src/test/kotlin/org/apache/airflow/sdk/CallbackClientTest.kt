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
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Method
import java.lang.reflect.Modifier

/** What the client of a callback that runs outside a task's own run does with each public method of [Client]. */
private enum class Row {
  /** The supervisor that hosts the callback serves it. */
  SERVED,

  /** Returns the task's state store, whose methods are refused. */
  STORE,

  /** A write or a call the supervisor does not serve. */
  NOT_SERVED,

  /** A call that needs a task instance. */
  NEEDS_TASK,
}

/** One row for each public method name of [Client]: a method added to it without a row here fails the test below. */
private val ROWS =
  mapOf(
    "getConnection" to Row.SERVED,
    "getVariable" to Row.SERVED,
    "getXCom" to Row.SERVED,
    "getTaskStateStore" to Row.STORE,
    "setVariable" to Row.NOT_SERVED,
    "deleteVariable" to Row.NOT_SERVED,
    "setXCom" to Row.NOT_SERVED,
    "getXComSequence" to Row.NOT_SERVED,
    "getPreviousSuccessfulDagRun" to Row.NEEDS_TASK,
    "updateDagRunNote" to Row.NEEDS_TASK,
    "setRenderedMapIndex" to Row.NEEDS_TASK,
    "inletEvents" to Row.NEEDS_TASK,
    "assetStateStore" to Row.NEEDS_TASK,
  )

private val STORE_METHODS = listOf("get", "set", "delete", "clear")

private fun publicMethods(type: Class<*>): List<Method> =
  type.declaredMethods.filter {
    Modifier.isPublic(it.modifiers) &&
      '$' !in it.name &&
      !it.isSynthetic &&
      !it.isBridge &&
      !Modifier.isStatic(it.modifiers)
  }

/** Arguments of the right types, which a method that refuses before it reads them never looks at. */
private fun argumentsFor(method: Method): Array<Any?> =
  method.parameterTypes
    .map { type ->
      when {
        type == String::class.java -> "x"
        type == Class::class.java -> String::class.java
        type.isAssignableFrom(Asset::class.java) -> Asset("orders", "s3://lake/orders")
        type == AssetRef::class.java -> AssetRef.byName("orders")
        type == Int::class.javaPrimitiveType -> 0
        type == Boolean::class.javaPrimitiveType -> false
        type == Any::class.java -> "x"
        else -> null
      }
    }.toTypedArray()

private fun refusal(
  target: Any,
  method: Method,
): String? =
  try {
    method.invoke(target, *argumentsFor(method))
    null
  } catch (e: InvocationTargetException) {
    check(e.cause is IllegalStateException) { "${method.name} threw ${e.cause}" }
    e.cause!!.message
  }

class CallbackClientTest {
  /** A client whose supervisor is a fake that refuses every call, so a call that is sent fails the test. */
  private val client = Client(CallbackScope("d", "r"), FakeXComTransport())

  @Test
  @DisplayName("Should have a row for every public method of Client, so a method added later says what a callback gets")
  fun everyMethodHasARow() {
    val names = publicMethods(Client::class.java).map { it.name }.toSet()
    assertEquals(emptySet<String>(), names - ROWS.keys, "methods of Client with no row in ROWS")
    assertEquals(emptySet<String>(), ROWS.keys - names, "rows for methods that Client no longer has")
  }

  @Test
  @DisplayName("Should refuse every overload of a method that the supervisor hosting a callback does not serve")
  fun refusesTheMethodsThatAreNotServed() {
    val methods = publicMethods(Client::class.java)
    for ((name, row) in ROWS.filterValues { it == Row.NOT_SERVED || it == Row.NEEDS_TASK }) {
      val overloads = methods.filter { it.name == name }
      assertTrue(overloads.isNotEmpty(), name)
      for (method in overloads) {
        val expected =
          if (row == Row.NOT_SERVED) {
            "$name is not available in a callback that runs outside a task's own run, because the supervisor that hosts it " +
              "serves reads of Variables, Connections and XComs only"
          } else {
            "$name is not available in a callback: it has no task instance"
          }
        assertEquals(expected, refusal(client, method), method.toString())
      }
    }
  }

  @Test
  @DisplayName("Should refuse every method of the state store a callback gets")
  fun refusesTheStoreMethods() {
    val store = client.taskStateStore
    val methods = publicMethods(TaskStateStore::class.java)
    assertEquals(STORE_METHODS.toSet(), methods.map { it.name }.toSet(), "methods of TaskStateStore with no row")
    for (method in methods) {
      val name = "taskStateStore.${method.name}"
      assertEquals(
        "$name is not available in a callback that runs outside a task's own run, because the supervisor that hosts it " +
          "serves reads of Variables, Connections and XComs only",
        refusal(store, method),
        method.toString(),
      )
    }
  }
}
