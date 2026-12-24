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

import org.apache.airflow.sdk.execution.comm.ConnectionResult
import org.apache.airflow.sdk.execution.comm.StartupDetails
import java.util.concurrent.atomic.AtomicInteger

/**
 * A transport that answers every connection read from [read] and counts the reads. A test with a Java caller needs a
 * [Client], whose constructors are internal.
 */
internal class ConnectionTransport(
  private val base: FakeXComTransport = FakeXComTransport(),
  private val read: (String) -> ConnectionResult,
) : org.apache.airflow.sdk.execution.Client by base {
  val reads = AtomicInteger()

  override fun getConnection(id: String): ConnectionResult {
    reads.incrementAndGet()
    return read(id)
  }
}

internal fun connectionResult(
  id: String,
  login: String? = null,
): ConnectionResult =
  ConnectionResult().also {
    it.connId = id
    it.connType = "jdbc"
    it.host = "db.example.com"
    it.login = login
  }

/** A client whose connection reads go to [transport]. */
internal fun hookTestClient(transport: ConnectionTransport): Client = Client(StartupDetails(), transport)

/** What a Java test uses: a client that answers every read with a connection of the ID asked for, and the reads. */
internal class JavaHookClient {
  val transport = ConnectionTransport { connectionResult(it, login = "") }
  val client: Client = hookTestClient(transport)

  fun reads(): Int = transport.reads.get()
}
