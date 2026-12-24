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
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import java.io.File
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.TimeUnit

/**
 * Writes 96 MiB, then copies the file to a path on the same connection and to one on another connection, in a JVM
 * whose heap is a quarter of that. Anything that held the file in memory would fail with an `OutOfMemoryError`.
 */
object CopyProbe {
  const val MEBIBYTES = 96

  @JvmStatic
  fun main(args: Array<String>) {
    val dir = args.single()
    val context = taskContext()
    val client = storageTestClient()
    val source = ObjectStoragePath.of("file://$dir/source.bin")
    source.openOutputStream(context, client).use { out ->
      val chunk = ByteArray(1 shl 20) { it.toByte() }
      repeat(MEBIBYTES) { out.write(chunk) }
    }
    source.copyTo(context, client, ObjectStoragePath.of("file://$dir/native.bin"))
    source.copyTo(context, client, ObjectStoragePath.of("file://other@$dir/streamed.bin"))
    source.moveTo(context, client, ObjectStoragePath.of("file://other@$dir/moved.bin"))
  }
}

class ObjectStoragePathMemoryTest {
  @Test
  @Timeout(120)
  @DisplayName("a write, a copy by the backend, a copy through the task and a move through it take a few chunks of heap, not the file")
  fun transfersDoNotHoldTheFile(
    @TempDir dir: Path,
  ) {
    val java = File(System.getProperty("java.home"), "bin/java").path
    val process =
      ProcessBuilder(java, "-Xmx24m", "-cp", System.getProperty("java.class.path"), "org.apache.airflow.sdk.CopyProbe", dir.toString())
        .redirectErrorStream(true)
        .start()
    val output = process.inputStream.bufferedReader().readText()

    assertEquals(true, process.waitFor(100, TimeUnit.SECONDS), output)
    assertEquals(0, process.exitValue(), output)
    for (name in listOf("native.bin", "streamed.bin", "moved.bin")) {
      assertEquals(CopyProbe.MEBIBYTES.toLong() shl 20, Files.size(dir.resolve(name)), name)
    }
    assertEquals(false, Files.exists(dir.resolve("source.bin")), "the move removed the source")
  }
}
