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

import org.apache.airflow.sdk.NoStorageBackendException
import org.apache.airflow.sdk.ObjectStoragePath
import org.apache.airflow.sdk.StubBackend
import org.apache.airflow.sdk.storageTestClient
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNotSame
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.io.IOException
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

class StorageRegistryTest {
  @Test
  @DisplayName("a backend serves each of its schemes, in lower case, and they share one registration")
  fun looksUpTheSchemesOfABackend() {
    val backend = StubBackend(setOf("S3", "s3a"))
    val registry = StorageRegistry(backend)

    val s3 = registry.lookup("s3")
    assertSame(backend, s3.backend)
    assertSame(s3, registry.lookup("s3a"))
  }

  /** A backend that is equal to every other of its class, whatever it serves. */
  private class Alike(
    private val names: Set<String>,
  ) : StorageBackend {
    override fun schemes() = names

    override fun fileSystem(
      client: org.apache.airflow.sdk.Client,
      connId: String,
      storageOptions: Map<String, Any?>,
    ): FileSystem = throw IOException("stub")

    override fun equals(other: Any?) = other is Alike

    override fun hashCode() = 1
  }

  @Test
  @DisplayName("two backends that are equal as values stay two registrations, so a copy tells them apart by identity")
  fun registrationIsByIdentity() {
    val registry = StorageRegistry(Alike(setOf("s3")), Alike(setOf("gs")))

    assertEquals(registry.lookup("s3").backend, registry.lookup("gs").backend)
    assertNotEquals(registry.lookup("s3"), registry.lookup("gs"))
    assertNotSame(registry.lookup("s3"), registry.lookup("gs"))
  }

  @Test
  @DisplayName("a scheme with no backend is a NoStorageBackendException that names the scheme and says what this build serves")
  fun withoutABackend() {
    val registry = StorageRegistry(StubBackend(setOf("s3")))

    val error = assertThrows(NoStorageBackendException::class.java) { registry.lookup("gs") }

    assertEquals("gs", error.scheme())
    assertEquals("No storage backend for \"gs://\". This SDK build serves only the file and local schemes.", error.message)
    assertTrue(error is IOException)
  }

  @Test
  @DisplayName("two backends for one scheme are refused, and the backend that failed to register serves nothing")
  fun refusesTwoBackendsForOneScheme() {
    val registry = StorageRegistry(StubBackend(setOf("s3")))

    val error = assertThrows(IllegalArgumentException::class.java) { registry.register(StubBackend(setOf("gs", "S3"))) }

    assertEquals(
      "The storage scheme \"s3\" of org.apache.airflow.sdk.StubBackend is already served by org.apache.airflow.sdk.StubBackend",
      error.message,
    )
    assertThrows(NoStorageBackendException::class.java) { registry.lookup("gs") }
  }

  @Test
  @DisplayName("a backend with no scheme is refused")
  fun refusesABackendWithNoScheme() {
    assertEquals(
      "The storage backend org.apache.airflow.sdk.StubBackend serves no scheme",
      assertThrows(IllegalArgumentException::class.java) { StorageRegistry(StubBackend(emptySet())) }.message,
    )
  }

  @Test
  @DisplayName("lookups are served while backends are being registered")
  fun servesLookupsWhileARegistration() {
    val registry = StorageRegistry(StubBackend(setOf("s3")))
    val pool = Executors.newFixedThreadPool(8)
    val done = CountDownLatch(40)
    val failures = java.util.concurrent.ConcurrentLinkedQueue<Throwable>()
    for (i in 0 until 20) {
      pool.execute {
        try {
          registry.lookup("s3")
        } catch (e: Throwable) {
          failures += e
        }
        done.countDown()
      }
      pool.execute {
        try {
          registry.register(StubBackend(setOf("scheme$i")))
        } catch (e: Throwable) {
          failures += e
        }
        done.countDown()
      }
    }
    assertTrue(done.await(30, TimeUnit.SECONDS))
    pool.shutdown()
    assertEquals(emptyList<Throwable>(), failures.toList())
  }

  @Test
  @DisplayName("the built-in backends serve file and local only")
  fun builtInBackendsServeFileAndLocalOnly() {
    for (scheme in listOf("file", "local")) assertSame(FileBackend, StorageRegistry.default.lookup(scheme).backend)
    for (scheme in listOf("s3", "s3a", "gs", "abfs", "memory", "")) {
      assertThrows(NoStorageBackendException::class.java, { StorageRegistry.default.lookup(scheme) }, scheme)
    }
  }

  @Test
  @DisplayName("a path picks the file system of its scheme, and one written with no scheme is a file")
  fun pathPicksTheFileSystemOfItsScheme() {
    val client = storageTestClient()

    for (url in listOf("/tmp/x", "file:///tmp/x", "local:///tmp/x", "file://c@/tmp/x", "/", "file:///")) {
      assertSame(LocalFileSystem, ObjectStoragePath.of(url).fileSystem(client), url)
    }
  }

  @Test
  @DisplayName("a path with no backend fails on the first use, not when it is built")
  fun pathWithoutABackendFailsOnTheFirstUse() {
    val path = ObjectStoragePath.of("s3://c@b/k")

    assertEquals(
      "No storage backend for \"s3://\". This SDK build serves only the file and local schemes.",
      assertThrows(NoStorageBackendException::class.java) { path.fileSystem(storageTestClient()) }.message,
    )
  }

  @Test
  @DisplayName("the file backend ignores the connection of the path and refuses its options")
  fun fileBackendIgnoresTheConnectionAndRefusesOptions() {
    val client = storageTestClient()

    assertSame(LocalFileSystem, ObjectStoragePath.of("file:///tmp/x", "anything", null).fileSystem(client))
    assertEquals(
      "The file storage backend takes no storage options, but the path has \"a\"",
      assertThrows(IOException::class.java) { ObjectStoragePath.of("/tmp/x", null, mapOf("b" to 1, "a" to 2)).fileSystem(client) }.message,
    )
  }
}
