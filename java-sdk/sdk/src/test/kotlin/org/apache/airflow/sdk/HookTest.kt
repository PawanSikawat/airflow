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
import org.junit.jupiter.api.Assertions.assertNotSame
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

private class RecordingHook(
  client: Client,
  connId: String,
  types: Set<String> = setOf("jdbc"),
) : Hook<String>(client, connId, types) {
  override fun getConn(): String = getConnection().host!!

  fun connection(): Connection = getConnection()
}

class HookTest {
  @Test
  @DisplayName("the connection is read once and each call gets an equal copy")
  fun readOnce() {
    val transport = ConnectionTransport { connectionResult(it) }
    val hook = RecordingHook(hookTestClient(transport), "db")

    val first = hook.connection()

    assertEquals("db", first.id)
    assertEquals("db.example.com", hook.getConn())
    assertEquals(first, hook.connection())
    assertEquals(1, transport.reads.get())
  }

  @Test
  @DisplayName("a change a caller makes to the extra of its connection reaches no other call")
  @Suppress("UNCHECKED_CAST")
  fun extraIsCopied() {
    val transport =
      ConnectionTransport { id ->
        connectionResult(id).also { it.extra = mapOf("nested" to mutableMapOf("k" to listOf(1)), "list" to listOf("a")) }
      }
    val hook = RecordingHook(hookTestClient(transport), "db")

    val first = hook.connection().extra as MutableMap<String, Any?>
    (first["nested"] as MutableMap<String, Any?>)["k"] = "mutated"
    (first["list"] as MutableList<Any?>).add("b")
    first["new"] = 1

    assertEquals(mapOf("nested" to mapOf("k" to listOf(1)), "list" to listOf("a")), hook.connection().extra)
    assertEquals(1, transport.reads.get())
  }

  @Test
  @DisplayName("a failed read is not kept, and the next call reads again")
  fun failureIsNotCached() {
    var fail = true
    val transport =
      ConnectionTransport {
        if (fail) throw ApiError("connection 'db' was not found") else connectionResult(it)
      }
    val hook = RecordingHook(hookTestClient(transport), "db")

    val error = assertThrows(ApiError::class.java) { hook.connection() }
    fail = false

    assertEquals("connection 'db' was not found", error.message)
    assertEquals("db", hook.connection().id)
    assertEquals(2, transport.reads.get())
    hook.connection()
    assertEquals(2, transport.reads.get())
  }

  @Test
  @DisplayName("sixteen threads that ask at once make one read")
  fun concurrentCallsMakeOneRead() {
    val transport =
      ConnectionTransport {
        // Slow enough for every thread to be waiting, so a missing lock would read more than once.
        Thread.sleep(50)
        connectionResult(it)
      }
    val hook = RecordingHook(hookTestClient(transport), "db")
    val start = CountDownLatch(1)
    val pool = Executors.newFixedThreadPool(16)
    try {
      val results = (1..16).map { pool.submit<Connection> { start.await().let { hook.connection() } } }
      start.countDown()
      val connections = results.map { it.get(10, TimeUnit.SECONDS) }
      assertTrue(connections.all { it == connections[0] })
    } finally {
      pool.shutdownNow()
    }
    assertEquals(1, transport.reads.get())
  }

  @Test
  @DisplayName("two hooks for one connection read it twice")
  fun hooksDoNotShare() {
    val transport = ConnectionTransport { connectionResult(it) }
    val client = hookTestClient(transport)

    RecordingHook(client, "db").connection()
    RecordingHook(client, "db").connection()

    assertEquals(2, transport.reads.get())
  }

  @Test
  @DisplayName("a login of null and of the empty string both survive")
  fun loginIsKept() {
    val transport = ConnectionTransport { connectionResult(it, login = if (it == "empty") "" else null) }
    val client = hookTestClient(transport)

    assertNull(RecordingHook(client, "none").connection().login)
    assertEquals("", RecordingHook(client, "empty").connection().login)
  }

  @Test
  @DisplayName("a blank connection ID is refused when the hook is built, and no read is made")
  fun blankConnId() {
    val transport = ConnectionTransport { connectionResult(it) }
    val client = hookTestClient(transport)

    for (id in listOf("", "  ", "\t")) {
      assertEquals("Hook connId is blank", assertThrows(IllegalArgumentException::class.java) { RecordingHook(client, id) }.message)
    }
    assertEquals(0, transport.reads.get())
  }

  @Test
  @DisplayName("a connection ID with a lone surrogate is refused")
  fun loneSurrogate() {
    val client = hookTestClient(ConnectionTransport { connectionResult(it) })

    val error = assertThrows(IllegalArgumentException::class.java) { RecordingHook(client, "db\uD800") }

    assertEquals("Hook connId holds a lone surrogate, which has no UTF-8 encoding", error.message)
  }

  @Test
  @DisplayName("the connection types are copied, so the caller's set cannot change them")
  fun typesAreCopied() {
    val client = hookTestClient(ConnectionTransport { connectionResult(it) })
    val types = linkedSetOf("jdbc", "postgres")

    val hook = RecordingHook(client, "db", types)
    types += "mysql"

    assertEquals(listOf("jdbc", "postgres"), hook.connTypes.toList())
    assertEquals("db", hook.connId)
    assertThrows(UnsupportedOperationException::class.java) { (hook.connTypes as MutableSet<String>).add("x") }
    assertNotSame(types, hook.connTypes)
  }

  @Test
  @DisplayName("a null connection type from Java is refused")
  fun nullType() {
    val client = hookTestClient(ConnectionTransport { connectionResult(it) })
    val types = java.util.HashSet<String?>().also { it += null }

    @Suppress("UNCHECKED_CAST")
    val error = assertThrows(IllegalArgumentException::class.java) { RecordingHook(client, "db", types as Set<String>) }

    assertEquals("Hook connTypes holds a null", error.message)
  }
}
