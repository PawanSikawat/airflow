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

import org.apache.airflow.sdk.execution.Cancellation
import org.apache.airflow.sdk.internal.STOPPED_MESSAGE
import org.apache.airflow.sdk.internal.TRANSFER_CHUNK
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNotSame
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import sun.misc.Signal
import java.io.IOException
import java.nio.file.AccessDeniedException
import java.nio.file.FileAlreadyExistsException
import java.nio.file.FileSystemException
import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.util.OptionalLong
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

class ObjectStoragePathIoTest {
  private val context = taskContext()
  private val client = storageTestClient()

  private fun urls(path: ObjectStoragePath): List<String> =
    path.list(client).use { stream ->
      stream
        .map {
          it.toString()
        }.toArray()
        .map { it as String }
    }

  @Test
  @DisplayName("the file system gets container, a slash and the key, and the root of a container as container/")
  fun handsTheFileSystemItsPathString() {
    val rows =
      mapOf(
        "fake://b/k/x" to "b/k/x",
        "fake://b" to "b/",
        "fake://b/" to "b/",
        "fake://b/a/b/" to "b/a/b",
        "fake://c@b/k" to "b/k",
      )
    for ((url, want) in rows) {
      FakeStore.with("fake") { store ->
        val path = ObjectStoragePath.of(url)

        path.exists(client)
        runCatching { path.stat(client) }
        path.mkdir(client, true)

        assertEquals(listOf("exists $want", "stat $want", "mkdir(existOk=true) $want"), store.calls, url)
      }
    }
  }

  @Test
  @DisplayName("the backend gets the connection and a copy of the storage options of the path")
  fun givesTheBackendItsConnectionAndOptions() {
    FakeStore.with("fake") { store ->
      val options = mapOf("x" to 1, "nested" to mapOf("y" to "z"))
      val path = ObjectStoragePath.of("fake://c@b/k", null, options)

      path.exists(client)
      ObjectStoragePath.of("fake://b/k").exists(client)

      assertEquals(listOf("c", ""), store.connIds)
      assertEquals(mapOf("nested" to mapOf("y" to "z"), "x" to 1), store.options[0])
      assertEquals(emptyMap<String, Any?>(), store.options[1])
    }
  }

  @Test
  @DisplayName("exists is false for a path that is not there, however the backend says so, and an error of the store is thrown")
  fun exists() {
    FakeStore.with("fake") { store ->
      store.put("b/k", "x")

      assertTrue(ObjectStoragePath.of("fake://b/k").exists(client))
      assertFalse(ObjectStoragePath.of("fake://b/missing").exists(client), "a missing object is no error")
      store.failOn["exists b/gone"] = NoSuchFileException("b/gone")
      assertFalse(ObjectStoragePath.of("fake://b/gone").exists(client))
      val denied = AccessDeniedException("b/denied")
      store.failOn["exists b/denied"] = denied
      assertSame(denied, assertThrows(AccessDeniedException::class.java) { ObjectStoragePath.of("fake://b/denied").exists(client) })
    }
  }

  @Test
  @DisplayName("stat describes an object, a directory marker and the root of a container, and a missing path is an error")
  fun stat() {
    FakeStore.with("fake") { store ->
      store.put("b/dir/k", "hello")
      store.objects["b/dir/sub"] = null

      val info = ObjectStoragePath.of("fake://b/dir/k").stat(client)
      assertEquals(FileInfo("b/dir/k", OptionalLong.of(5), false, info.lastModified()), info)
      assertTrue(info.lastModified().isPresent)
      val marker = ObjectStoragePath.of("fake://b/dir/sub").stat(client)
      assertEquals(FileInfo("b/dir/sub", OptionalLong.empty(), true, marker.lastModified()), marker)
      assertEquals(FileInfo("b/", OptionalLong.empty(), true, java.util.Optional.empty()), ObjectStoragePath.of("fake://b").stat(client))
      assertThrows(NoSuchFileException::class.java) { ObjectStoragePath.of("fake://b/missing").stat(client) }
    }
  }

  @Test
  @DisplayName("list gives the direct children with the connection and options of the path, a marker once, not the directory itself")
  fun list() {
    FakeStore.with("fake") { store ->
      store.put("b/dir/b.txt", "b")
      store.put("b/dir/a.txt", "a")
      store.objects["b/dir/sub"] = null
      store.put("b/dir/sub/deep.txt", "deep")
      store.put("b/other/x.txt", "x")
      store.put("b/dir2/x.txt", "x")

      val dir = ObjectStoragePath.of("fake://c@b/dir", null, mapOf("o" to 1))
      val children =
        dir.list(client).use { stream ->
          stream.collect(
            java.util.stream.Collectors
              .toList(),
          )
        }

      assertEquals(listOf("fake://c@b/dir/a.txt", "fake://c@b/dir/b.txt", "fake://c@b/dir/sub"), children.map { it.toString() })
      for (child in children) {
        assertEquals(java.util.Optional.of("c"), child.connId())
        assertEquals(mapOf("o" to 1), child.storageOptions())
      }
      assertEquals(3, urls(ObjectStoragePath.of("fake://c@b/dir/")).size, "a slash at the end of the prefix gives the same list")
      assertTrue("list b/dir" in store.calls)
    }
  }

  @Test
  @DisplayName("list of nothing is empty, and of the root of a container is its children")
  fun listOfNothingAndOfTheRoot() {
    FakeStore.with("fake") { store ->
      assertEquals(emptyList<String>(), urls(ObjectStoragePath.of("fake://b/empty")))
      assertEquals(emptyList<String>(), urls(ObjectStoragePath.of("fake://b")))
      store.put("b/a.txt", "a")
      store.put("b/dir/x.txt", "x")
      store.objects["b/dir"] = null

      assertEquals(listOf("fake://b/a.txt", "fake://b/dir"), urls(ObjectStoragePath.of("fake://b")))
      assertTrue("list b/" in store.calls)
    }
  }

  @Test
  @DisplayName("list throws the error of the backend when it is called")
  fun listThrowsTheErrorOfTheBackend() {
    FakeStore.with("fake") { store ->
      val denied = AccessDeniedException("b/dir")
      store.failOn["list b/dir"] = denied

      assertSame(denied, assertThrows(AccessDeniedException::class.java) { ObjectStoragePath.of("fake://b/dir").list(client) })
    }
  }

  @Test
  @DisplayName("closing the stream of list closes the stream of the backend")
  fun listClosesTheStreamOfTheBackend() {
    val closed =
      java.util.concurrent.atomic
        .AtomicBoolean()
    val backend =
      object : org.apache.airflow.sdk.internal.StorageBackend {
        override fun schemes() = setOf("closing")

        override fun fileSystem(
          client: Client,
          connId: String,
          storageOptions: Map<String, Any?>,
        ) = object : org.apache.airflow.sdk.internal.FileSystem by FakeStore(setOf("closing")).fileSystem(client, connId, storageOptions) {
          override fun list(path: String) =
            java.util.stream.Stream
              .of(
                FileInfo("b/d/a", OptionalLong.of(1), false, java.util.Optional.empty()),
              ).onClose { closed.set(true) }
        }
      }
    org.apache.airflow.sdk.internal.StorageRegistry.default
      .register(backend)
    try {
      ObjectStoragePath.of("closing://b/d").list(client).use { assertEquals(1, it.count()) }
    } finally {
      org.apache.airflow.sdk.internal.StorageRegistry.default
        .unregister("closing")
    }

    assertTrue(closed.get())
  }

  @Test
  @DisplayName("list fails naming the child that a path cannot hold, after the children before it, and the stream closes")
  fun listFailsForAChildThatAPathCannotHold() {
    FakeStore.with("fake") { store ->
      store.put("b/d/a", "x")
      store.put("b/d/b?c", "x")
      store.put("b/d/c", "x")

      val got = mutableListOf<String>()
      val error =
        assertThrows(IllegalArgumentException::class.java) {
          ObjectStoragePath.of("fake://b/d").list(client).use { stream -> stream.forEach { got += it.toString() } }
        }

      assertEquals(listOf("fake://b/d/a"), got)
      assertEquals("ObjectStoragePath.list: \"fake://b/d\" has a child named \"b?c\", which a path cannot hold", error.message)
      assertEquals(
        "ObjectStoragePath.resolve: \"b?c\" has a \"?\" or \"#\"; an object key cannot hold them",
        error.cause!!.message,
      )
    }
  }

  @Test
  @DisplayName("list of a directory on the disk fails naming a child with a tab, which a path cannot hold, and not for ? or #")
  fun listFailsForAFileWithATab(
    @TempDir dir: Path,
  ) {
    writeFile(dir.resolve("a?b#c"), "x")
    writeFile(dir.resolve("plain"), "x")
    assertEquals(listOf("$dir/a?b#c", "$dir/plain"), urls(ObjectStoragePath.of("$dir")))

    writeFile(dir.resolve("tab\there"), "x")
    val error = assertThrows(IllegalArgumentException::class.java) { urls(ObjectStoragePath.of("file://$dir")) }

    assertEquals("ObjectStoragePath.list: \"file://$dir\" has a child named \"tab\\there\", which a path cannot hold", error.message)
  }

  @Test
  @DisplayName("readBytes reads the whole object, an empty one as an empty array, and a missing one is an error")
  fun readBytes() {
    FakeStore.with("fake") { store ->
      store.put("b/k", "hello")
      store.put("b/empty", "")

      assertArrayEquals("hello".toByteArray(), ObjectStoragePath.of("fake://b/k").readBytes(context, client))
      assertArrayEquals(ByteArray(0), ObjectStoragePath.of("fake://b/empty").readBytes(context, client))
      assertThrows(NoSuchFileException::class.java) { ObjectStoragePath.of("fake://b/missing").readBytes(context, client) }
      assertEquals(store.readers, store.closedReaders, "every reader was closed")
    }
  }

  @Test
  @DisplayName("writeBytes writes the whole object, replaces one that is there, and writes an empty one")
  fun writeBytes() {
    FakeStore.with("fake") { store ->
      val path = ObjectStoragePath.of("fake://b/k")

      path.writeBytes(context, client, "first".toByteArray())
      assertEquals("first", store.get("b/k"))
      path.writeBytes(context, client, "second".toByteArray())
      assertEquals("second", store.get("b/k"))
      path.writeBytes(context, client, ByteArray(0))
      assertEquals("", store.get("b/k"))
      assertEquals(
        "ObjectStoragePath.writeBytes: data cannot be null",
        assertThrows(IllegalArgumentException::class.java) { path.writeBytes(context, client, null) }.message,
      )
    }
  }

  @Test
  @DisplayName("a write that fails is not committed, whether the failure is the store's or the task's")
  fun writeBytesThatFailsCommitsNothing() {
    FakeStore.with("fake") { store ->
      store.put("b/k", "old")
      val full = IOException("disk full")
      store.beforeWrite = { throw full }

      val error =
        assertThrows(IOException::class.java) { ObjectStoragePath.of("fake://b/k").writeBytes(context, client, "new".toByteArray()) }

      assertSame(full, error, "the error of the write is the one that is thrown, with no second one beside it")
      assertEquals(emptyList<Throwable>(), error.suppressed.toList())
      assertEquals("old", store.get("b/k"))
      assertTrue("abort-write b/k" in store.calls)
      assertFalse("close-write b/k" in store.calls)
    }
  }

  @Test
  @DisplayName("writeBytes fails when the commit fails")
  fun writeBytesFailsWhenCloseFails() {
    FakeStore.with("fake") { store ->
      val failed = IOException("commit failed")
      store.failOn["close-write b/k"] = failed

      assertSame(
        failed,
        assertThrows(IOException::class.java) {
          ObjectStoragePath.of("fake://b/k").writeBytes(context, client, "x".toByteArray())
        },
      )
    }
  }

  @Test
  @DisplayName("a write in a task that was asked to stop commits nothing, before the call and between two chunks")
  fun writeBytesStoppedByTheTaskCommitsNothing() {
    val big = ByteArray(3 * TRANSFER_CHUNK + 5)
    FakeStore.with("fake") { store ->
      store.put("b/k", "old")
      withStoppableContext { stoppable, stop ->
        stop()

        val before = assertThrows(IOException::class.java) { ObjectStoragePath.of("fake://b/k").writeBytes(stoppable, client, big) }

        assertEquals(STOPPED_MESSAGE, before.message)
        assertEquals("old", store.get("b/k"))
        assertEquals(emptyList<String>(), store.calls, "the store was not asked for anything")
      }
    }
    FakeStore.with("fake") { store ->
      store.put("b/k", "old")
      withStoppableContext { stoppable, stop ->
        val chunks = mutableListOf<Int>()
        store.beforeWrite = { chunk ->
          chunks += chunk.size
          if (chunks.size == 2) stop()
        }

        val between = assertThrows(IOException::class.java) { ObjectStoragePath.of("fake://b/k").writeBytes(stoppable, client, big) }

        assertEquals(STOPPED_MESSAGE, between.message)
        assertEquals(listOf(TRANSFER_CHUNK, TRANSFER_CHUNK), chunks, "the stream is written in 1 MiB chunks")
        assertEquals("old", store.get("b/k"), "nothing was committed")
        assertTrue("abort-write b/k" in store.calls)
      }
    }
  }

  @Test
  @DisplayName("a stream whose task is asked to stop before the close is aborted, and the close throws once")
  fun writerIsAbortedWhenTheTaskStopsBeforeClose() {
    FakeStore.with("fake") { store ->
      store.put("b/k", "old")
      withStoppableContext { stoppable, stop ->
        val out = ObjectStoragePath.of("fake://b/k").openOutputStream(stoppable, client)
        out.write("partial".toByteArray())
        stop()

        assertEquals(STOPPED_MESSAGE, assertThrows(IOException::class.java) { out.close() }.message)
        assertEquals("old", store.get("b/k"))
        out.close()
      }
    }
  }

  @Test
  @DisplayName("a stream that failed keeps failing with the same error, and no later write reaches the store")
  fun writerFailsEveryWriteAfterAFailure() {
    FakeStore.with("fake") { store ->
      val full = IOException("disk full")
      var writes = 0
      store.beforeWrite = {
        writes++
        throw full
      }

      val out = ObjectStoragePath.of("fake://b/k").openOutputStream(context, client)

      assertSame(full, assertThrows(IOException::class.java) { out.write("a".toByteArray()) })
      assertSame(full, assertThrows(IOException::class.java) { out.write("b".toByteArray()) })
      assertEquals(1, writes)
      val closed = assertThrows(IOException::class.java) { out.close() }
      assertEquals("The write failed earlier; nothing was committed", closed.message)
      assertSame(full, closed.cause)
      assertNotSame(full, closed, "the error of the close is not the error of the write")
      assertNull(store.get("b/k"), "closing after a failed write commits nothing")
      assertTrue("abort-write b/k" in store.calls)
      assertEquals(1, store.calls.count { it.startsWith("abort-write") }, "the write is discarded once")
      out.close()
    }
  }

  @Test
  @DisplayName("a body that catches the error of a write cannot let the task succeed: the close throws, and the write is not committed")
  fun closeAfterACaughtWriteFailureThrows() {
    FakeStore.with("fake") { store ->
      store.put("b/k", "old")
      val full = IOException("disk full")
      store.beforeWrite = { throw full }
      val out = ObjectStoragePath.of("fake://b/k").openOutputStream(context, client)

      // What a body that swallows the error does.
      try {
        out.write("new".toByteArray())
      } catch (swallowed: IOException) {
      }

      assertSame(full, assertThrows(IOException::class.java) { out.close() }.cause)
      assertEquals("old", store.get("b/k"))
    }
  }

  @Test
  @DisplayName("try with resources reports the error of the write with the error of the close beside it, never a self-suppression")
  fun closeAfterAFailureInATryWithResources() {
    FakeStore.with("fake") { store ->
      val full = IOException("disk full")
      store.beforeWrite = { throw full }

      val thrown =
        assertThrows(IOException::class.java) {
          ObjectStoragePath.of("fake://b/k").openOutputStream(context, client).use { it.write("a".toByteArray()) }
        }

      assertSame(full, thrown)
      assertEquals(listOf("The write failed earlier; nothing was committed"), thrown.suppressed.map { it.message })
      assertSame(full, thrown.suppressed.single().cause)
      assertNull(store.get("b/k"))
    }
    // A stream that only a stop ended has a body that did not fail, so the close is what reports it.
    FakeStore.with("fake") { _ ->
      withStoppableContext { stoppable, stop ->
        val thrown =
          assertThrows(IOException::class.java) {
            ObjectStoragePath.of("fake://b/k").openOutputStream(stoppable, client).use {
              it.write("a".toByteArray())
              stop()
            }
          }
        assertEquals(STOPPED_MESSAGE, thrown.message)
        assertEquals(emptyList<Throwable>(), thrown.suppressed.toList())
      }
    }
  }

  @Test
  @DisplayName("the stream commits on close, and not before")
  fun writerCommitsOnClose() {
    FakeStore.with("fake") { store ->
      val out = ObjectStoragePath.of("fake://b/k").openOutputStream(context, client)
      out.write("he".toByteArray())
      out.write("llo".toByteArray())
      out.write('!'.code)

      assertNull(store.get("b/k"), "nothing is committed before close")
      out.close()
      assertEquals("hello!", store.get("b/k"))
    }
  }

  @Test
  @DisplayName("a write to a closed stream is an error, and a bad range is refused")
  fun writeToAClosedStream() {
    FakeStore.with("fake") { _ ->
      val out = ObjectStoragePath.of("fake://b/k").openOutputStream(context, client)
      out.close()

      assertEquals("Stream closed", assertThrows(IOException::class.java) { out.write(1) }.message)
      assertThrows(IndexOutOfBoundsException::class.java) {
        ObjectStoragePath.of("fake://b/j").openOutputStream(context, client).write(ByteArray(2), 1, 5)
      }
    }
  }

  @Test
  @DisplayName("a read in a task that was asked to stop fails, and a read moves at most 1 MiB")
  fun readerStopsWhenTheTaskStops() {
    FakeStore.with("fake") { store ->
      store.put("b/k", "x".repeat(10))
      store.put("b/big", "y".repeat(3 * TRANSFER_CHUNK))
      withStoppableContext { stoppable, stop ->
        val input = ObjectStoragePath.of("fake://b/k").openInputStream(stoppable, client)
        val buffer = ByteArray(4)
        assertEquals(4, input.read(buffer))
        assertEquals('x'.code, input.read())

        val big = ObjectStoragePath.of("fake://b/big").openInputStream(stoppable, client)
        assertEquals(TRANSFER_CHUNK, big.read(ByteArray(3 * TRANSFER_CHUNK)))

        stop()
        assertEquals(STOPPED_MESSAGE, assertThrows(IOException::class.java) { input.read(buffer) }.message)
        assertEquals(STOPPED_MESSAGE, assertThrows(IOException::class.java) { input.read() }.message)
        input.close()
        big.close()
        assertEquals(store.readers, store.closedReaders)
      }
    }
  }

  @Test
  @DisplayName("readBytes in a task that was asked to stop fails before the store is asked for anything")
  fun readBytesStopsWhenTheTaskStops() {
    FakeStore.with("fake") { store ->
      store.put("b/k", "x")
      withStoppableContext { stoppable, stop ->
        stop()

        assertEquals(
          STOPPED_MESSAGE,
          assertThrows(IOException::class.java) {
            ObjectStoragePath.of("fake://b/k").readBytes(stoppable, client)
          }.message,
        )
        assertEquals(emptyList<String>(), store.calls)
      }
    }
  }

  @Test
  @DisplayName("onKill, which the stop request runs, can write and read through a path, while the task's own context refuses")
  fun onKillCanUsePaths(
    @TempDir dir: Path,
  ) {
    val path = ObjectStoragePath.of("file://$dir/marker.bin")
    val done = CountDownLatch(1)
    val outcome = AtomicReference<Result<Pair<ByteArray, Boolean>>>()
    org.apache.airflow.sdk.execution.withSignalRecorder("TERM") { _ ->
      Cancellation().use { cancellation ->
        val context = contextWith(cancellation)
        cancellation.hold(
          { killContext ->
            outcome.set(
              runCatching {
                path.writeBytes(killContext, client, "killed".toByteArray())
                path.readBytes(killContext, client) to killContext.isCancelled()
              },
            )
            done.countDown()
          },
          context,
        )
        Signal.raise(Signal("TERM"))
        assertTrue(done.await(10, TimeUnit.SECONDS), "onKill ran")
        cancellation.finish()

        assertEquals("killed", String(outcome.get().getOrThrow().first))
        assertTrue(outcome.get().getOrThrow().second, "isCancelled still answers true to onKill")
        assertEquals(STOPPED_MESSAGE, assertThrows(IOException::class.java) { path.readBytes(context, client) }.message)
      }
    }
  }

  @Test
  @DisplayName("a stream the task opened and onKill closes commits nothing, as the task's own close would")
  fun onKillClosingTheTaskStreamCommitsNothing(
    @TempDir dir: Path,
  ) {
    val path = ObjectStoragePath.of("file://$dir/partial.bin")
    val done = CountDownLatch(1)
    val closed = AtomicReference<Result<Unit>>()
    org.apache.airflow.sdk.execution.withSignalRecorder("TERM") { _ ->
      Cancellation().use { cancellation ->
        val context = contextWith(cancellation)
        val stream = path.openOutputStream(context, client)
        stream.write("part".toByteArray())
        cancellation.hold(
          { _ ->
            closed.set(runCatching { stream.close() })
            done.countDown()
          },
          context,
        )
        Signal.raise(Signal("TERM"))
        assertTrue(done.await(10, TimeUnit.SECONDS), "onKill ran")
        cancellation.finish()

        assertEquals(STOPPED_MESSAGE, (closed.get().exceptionOrNull() as IOException).message)
        assertFalse(path.exists(client), "nothing was committed")
      }
    }
  }

  @Test
  @DisplayName("a task that cannot see a stop request transfers a multi-chunk stream without error, as a plain task does")
  fun plainTaskTransfersWithoutError(
    @TempDir dir: Path,
  ) {
    val data = ByteArray(3 * TRANSFER_CHUNK + 7) { it.toByte() }
    // A context that has a Cancellation which holds nothing is the context of a plain Task.
    for (plain in listOf(context, contextWith(Cancellation()))) {
      val path = ObjectStoragePath.of("file://$dir/plain.bin")

      path.writeBytes(plain, client, data)

      assertArrayEquals(data, path.readBytes(plain, client))
    }
    // The public check is not what the streams ask: it throws for a task that cannot see the request.
    assertThrows(IllegalStateException::class.java) { contextWith(Cancellation()).isCancelled() }
  }

  @Test
  @DisplayName("mkdir makes a directory, refuses one that is there without existOk, and delete removes what is below it with recursive")
  fun mkdirAndDelete() {
    FakeStore.with("fake") { store ->
      store.put("b/d/f", "x")
      store.objects["b/d"] = null

      ObjectStoragePath.of("fake://b/new").mkdir(client, false)
      assertThrows(FileAlreadyExistsException::class.java) { ObjectStoragePath.of("fake://b/new").mkdir(client, false) }
      ObjectStoragePath.of("fake://b/new").mkdir(client, true)
      ObjectStoragePath.of("fake://b").mkdir(client, true)
      ObjectStoragePath.of("fake://b").mkdir(client, false)

      ObjectStoragePath.of("fake://b/d").delete(client, true)
      assertNull(store.get("b/d/f"), "recursive removes what is below")
      assertThrows(NoSuchFileException::class.java) { ObjectStoragePath.of("fake://b/d").delete(client, false) }
      assertTrue("delete(recursive=true) b/d" in store.calls)
      assertTrue("delete(recursive=false) b/d" in store.calls)
    }
  }

  @Test
  @DisplayName("every method fails the same way for a scheme that no backend serves, on its first use")
  fun withoutABackendEveryMethodFails() {
    val path = ObjectStoragePath.of("s3://aws_default@bucket/k")
    val calls =
      mapOf<String, () -> Any?>(
        "exists" to { path.exists(client) },
        "stat" to { path.stat(client) },
        "list" to { path.list(client) },
        "openInputStream" to { path.openInputStream(context, client) },
        "openOutputStream" to { path.openOutputStream(context, client) },
        "readBytes" to { path.readBytes(context, client) },
        "writeBytes" to { path.writeBytes(context, client, "x".toByteArray()) },
        "mkdir" to { path.mkdir(client, true) },
        "delete" to { path.delete(client, false) },
      )
    for ((name, call) in calls) {
      val error = assertThrows(NoStorageBackendException::class.java, { call() }, name)
      assertEquals("No storage backend for \"s3://\". This SDK build serves only the file and local schemes.", error.message, name)
      assertEquals("s3", error.scheme())
    }
  }

  @Test
  @DisplayName("the file backend through the methods of a path, for a file URL, a local URL and an absolute path")
  fun onTheFileBackend(
    @TempDir dir: Path,
  ) {
    for ((name, base) in mapOf("file-URL" to "file://$dir", "local-URL" to "local://$dir", "absolute-path" to "$dir")) {
      val root = ObjectStoragePath.of(base).resolve(name)
      root.mkdir(client, false)
      val file = root.resolve("data.txt")

      assertFalse(file.exists(client))
      assertThrows(NoSuchFileException::class.java) { file.readBytes(context, client) }
      assertThrows(NoSuchFileException::class.java) { file.stat(client) }

      file.writeBytes(context, client, "hello".toByteArray())
      file.writeBytes(context, client, "hello again".toByteArray())

      assertEquals("hello again", String(file.readBytes(context, client)))
      val info = file.stat(client)
      assertEquals(OptionalLong.of(11), info.size())
      assertEquals(file.fsPath(), info.path())
      root.resolve("sub").mkdir(client, false)
      assertEquals(listOf(file.toString(), root.resolve("sub").toString()), urls(root))

      file.delete(client, false)
      assertThrows(NoSuchFileException::class.java) { file.delete(client, false) }
      root.delete(client, true)
      assertFalse(
        Files.exists(
          java.nio.file.Paths
            .get(root.fsPath()),
        ),
      )
    }
  }

  @Test
  @DisplayName("a connection of a file path is ignored, and a storage option is an error that names it and creates nothing")
  fun fileBackendWithOptionsOrAConnection(
    @TempDir dir: Path,
  ) {
    ObjectStoragePath.of("file://$dir", "ignored", null).resolve("f").writeBytes(context, client, "x".toByteArray())

    val error =
      assertThrows(IOException::class.java) {
        ObjectStoragePath.of("file://$dir", null, mapOf("a" to 1)).resolve("g").writeBytes(context, client, "x".toByteArray())
      }

    assertEquals("The file storage backend takes no storage options, but the path has \"a\"", error.message)
    assertFalse(Files.exists(dir.resolve("g")))
  }

  @Test
  @DisplayName("a .. in a key is handed to the disk as written: it walks up, whatever the author meant")
  fun dotDotOnTheFileBackendWalksUp(
    @TempDir dir: Path,
  ) {
    Files.createDirectory(dir.resolve("sub"))

    ObjectStoragePath.of("file://$dir").resolve("sub", "..", "escaped.txt").writeBytes(context, client, "x".toByteArray())

    assertTrue(Files.exists(dir.resolve("escaped.txt")))
  }

  @Test
  @DisplayName("a path below a file is answered with a Not a directory error that is not a missing file, and exists is false")
  fun belowAFileIsNotADirectory(
    @TempDir dir: Path,
  ) {
    writeFile(dir.resolve("f"), "x")
    val below = ObjectStoragePath.of("$dir/f/x")

    assertFalse(below.exists(client))
    val errors =
      mapOf<String, () -> Unit>(
        "stat" to { below.stat(client) },
        "readBytes" to { below.readBytes(context, client) },
        "delete" to { below.delete(client, false) },
      )
    for ((name, call) in errors) {
      val error = assertThrows(FileSystemException::class.java, { call() }, name)
      assertFalse(error is NoSuchFileException, name)
      assertNotNull(error.message, name)
    }
  }
}
