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

import org.apache.airflow.sdk.internal.hasLoneSurrogate
import kotlin.Throws

/**
 * Turns an Airflow connection into a client for an external system. A provider's hook extends it, and the operators of
 * the provider build the hook for the connection ID an author gave:
 *
 * ```java
 * public class JdbcHook extends Hook<java.sql.Connection> {
 *   public JdbcHook(Client client, String connId) {
 *     super(client, connId, Set.of("jdbc"));
 *   }
 *
 *   @Override
 *   public java.sql.Connection getConn() throws SQLException {
 *     Connection connection = getConnection();
 *     return DriverManager.getConnection(connection.host, connection.login, connection.password);
 *   }
 * }
 * ```
 *
 * The hook reads its Airflow connection once, with the client it was built with, and keeps it for as long as the hook
 * lives. A read that fails is not kept, so the next call reads again. Python's `BaseHook.get_connection` reads each
 * time, so a hook that must see a changed connection is built again. [getConnection] is safe to call from several
 * threads, and they share one read. The hook's own code never runs while the read is in progress. Each call returns a
 * copy, with its own copy of [Connection.extra], so a change a caller makes to it reaches no other call.
 *
 * A connection's [Connection.extra] is the JSON that the supervisor sent: a hook that needs a field of it reads it
 * from there. Airflow masks the connection's password and its `extra` as a whole in the task log; a value a hook
 * derives from `extra` is not masked.
 *
 * @param C What [getConn] returns: the client of the external system.
 * @property connId The ID of the Airflow connection the hook reads.
 * @property connTypes The connection types the hook serves, such as `jdbc`.
 */
abstract class Hook<C> protected constructor(
  private val client: Client,
  val connId: String,
  connTypes: Set<String>,
) {
  val connTypes: Set<String>

  private val lock = Any()
  private var connection: Connection? = null

  init {
    require(connId.isNotBlank()) { "Hook connId is blank" }
    require(!connId.hasLoneSurrogate()) { "Hook connId holds a lone surrogate, which has no UTF-8 encoding" }
    val copy = LinkedHashSet<String>(connTypes.size)
    for (type in connTypes) {
      @Suppress("SENSELESS_COMPARISON")
      require(type != null) { "Hook connTypes holds a null" }
      copy += type
    }
    this.connTypes = java.util.Collections.unmodifiableSet(copy)
  }

  /**
   * The hook's Airflow connection, read through the client on the first call and kept after that. Each call returns a
   * copy of the kept connection, whose [Connection.extra] maps and lists are copies too.
   *
   * @throws ApiError if the connection does not exist or the call fails. The failure is not kept.
   */
  protected fun getConnection(): Connection {
    val kept =
      synchronized(lock) {
        connection ?: client.getConnection(connId).let { it.copy(extra = copyExtra(it.extra)) }.also { connection = it }
      }
    return kept.copy(extra = copyExtra(kept.extra))
  }

  private fun copyExtra(value: Any?): Any? =
    when (value) {
      is Map<*, *> -> value.entries.associateTo(LinkedHashMap()) { (key, item) -> key to copyExtra(item) }
      is List<*> -> value.mapTo(ArrayList(value.size)) { copyExtra(it) }
      else -> value
    }

  /**
   * Makes the client of the external system from [getConnection]. A call makes a new client: the hook keeps the
   * connection and not what it was turned into.
   *
   * @throws Exception when the client cannot be made, as `java.sql.DriverManager.getConnection` throws a
   *    `SQLException`.
   */
  @Throws(Exception::class)
  abstract fun getConn(): C
}
