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

import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.comm.TIRunContext
import org.apache.airflow.sdk.internal.FileSystem
import org.apache.airflow.sdk.internal.LocalFileSystem
import org.apache.airflow.sdk.internal.StorageBackend
import org.junit.jupiter.api.Assertions.assertEquals
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import org.apache.airflow.sdk.execution.comm.TaskInstance as CommTaskInstance

/** A client that no storage backend of this SDK reads from, since the file backend needs no connection. */
internal fun storageTestClient(): Client =
  Client(
    StartupDetails().also { details ->
      details.ti =
        CommTaskInstance().also {
          it.dagId = "d"
          it.runId = "r"
          it.taskId = "t"
          it.tryNumber = 1
        }
      details.tiContext = TIRunContext()
    },
    FakeXComTransport(),
  )

/** The file system of the file backend. */
internal fun localFileSystem(): FileSystem = LocalFileSystem

/** Whether the tests run as root, who may write any file. */
internal fun runsAsRoot(): Boolean = System.getProperty("user.name") == "root"

internal fun writeFile(
  path: Path,
  content: String,
) {
  Files.write(path, content.toByteArray())
}

internal fun readFile(path: Path): String = String(Files.readAllBytes(path))

/** Asserts that no temporary file that a write leaves is in [dir]. */
internal fun assertNoTemporaryFile(dir: Path) {
  Files.list(dir).use { entries ->
    entries.forEach { assertEquals(false, it.fileName.toString().contains(".tmp"), "a temporary file was left: $it") }
  }
}

internal fun IOException.rootCause(): Throwable = generateSequence<Throwable>(this) { it.cause }.last()

/** A backend whose file system a test hands out. */
internal class StubBackend(
  private val names: Set<String>,
  private val system: FileSystem? = null,
) : StorageBackend {
  override fun schemes() = names

  override fun fileSystem(
    client: Client,
    connId: String,
    storageOptions: Map<String, Any?>,
  ): FileSystem = system ?: throw IOException("stub")
}
