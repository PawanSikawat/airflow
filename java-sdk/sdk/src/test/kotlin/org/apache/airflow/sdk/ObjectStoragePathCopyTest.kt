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
import org.apache.airflow.sdk.internal.FileSystem
import org.apache.airflow.sdk.internal.STOPPED_MESSAGE
import org.apache.airflow.sdk.internal.StorageBackend
import org.apache.airflow.sdk.internal.StorageOutput
import org.apache.airflow.sdk.internal.StorageRegistry
import org.apache.airflow.sdk.internal.TRANSFER_CHUNK
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.ByteArrayInputStream
import java.io.IOException
import java.io.InputStream
import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.util.stream.Stream

/** What copyTo and moveTo do, so each test runs for both. */
private class Transfer(
  val name: String,
  val moves: Boolean,
  val operation: (ObjectStoragePath, Context, Client, ObjectStoragePath) -> Unit,
)

private val transfers =
  listOf(
    Transfer("copyTo", false) { src, context, client, dst -> src.copyTo(context, client, dst) },
    Transfer("moveTo", true) { src, context, client, dst -> src.moveTo(context, client, dst) },
  )

class ObjectStoragePathCopyTest {
  private val context = taskContext()
  private val client = storageTestClient()

  private fun Transfer.run(
    src: String,
    dst: String,
    inContext: Context = context,
  ) = operation(ObjectStoragePath.of(src), inContext, client, ObjectStoragePath.of(dst))

  private fun verb(transfer: Transfer) = if (transfer.moves) "move" else "copy"

  @Test
  @DisplayName("both ends have the same backend and the same connection: the backend copies or moves itself")
  fun withinOneBackendIsNative() {
    for (transfer in transfers) {
      FakeStore.with("fake", "fakea") { store ->
        store.put("b/k", "payload")

        // fakea is another scheme of the same backend, so it is the same store.
        transfer.run("fake://c@b/k", "fakea://c@b2/k2")

        assertEquals(listOf("${verb(transfer)} b/k b2/k2"), store.calls, "one native call, and no stream")
        assertEquals("payload", store.get("b2/k2"))
        assertEquals(!transfer.moves, store.get("b/k") != null)
      }
    }
  }

  @Test
  @DisplayName("two connections are two stores even when the backend is one: the bytes go through the task")
  fun betweenConnectionsStreams() {
    for (transfer in transfers) {
      FakeStore.with("fake") { store ->
        store.put("b/k", "payload")

        transfer.run("fake://one@b/k", "fake://two@b/k2")

        assertTrue("open-read b/k" in store.calls)
        assertTrue("open-write b/k2" in store.calls)
        assertTrue("close-write b/k2" in store.calls)
        assertFalse("copy b/k b/k2" in store.calls || "move b/k b/k2" in store.calls)
        assertEquals(listOf("one", "two"), store.connIds)
        assertEquals("payload", store.get("b/k2"))
        assertEquals(!transfer.moves, store.get("b/k") != null)
        assertEquals(store.readers, store.closedReaders, "the reader is closed")
      }
    }
  }

  @Test
  @DisplayName("a connection and none are two stores, so the bytes are streamed")
  fun betweenOneConnectionAndNoneStreams() {
    FakeStore.with("fake") { store ->
      store.put("b/k", "payload")

      ObjectStoragePath.of("fake://one@b/k").copyTo(context, client, ObjectStoragePath.of("fake://b/k2"))

      assertFalse("copy b/k b/k2" in store.calls)
      assertEquals("payload", store.get("b/k2"))
    }
  }

  @Test
  @DisplayName("no connection and an empty one are one connection, so a transfer between them is native and a move renames")
  fun noConnectionAndAnEmptyOneAreOneStore(
    @TempDir dir: Path,
  ) {
    for (transfer in transfers) {
      FakeStore.with("fake") { store ->
        store.put("b/k", "payload")

        transfer.operation(ObjectStoragePath.of("fake://b/k"), context, client, ObjectStoragePath.of("fake://b/k2", "", null))

        assertTrue("${verb(transfer)} b/k b/k2" in store.calls, store.calls.toString())
        assertFalse("open-read b/k" in store.calls)
      }
      val work = Files.createDirectory(dir.resolve(transfer.name))
      writeFile(work.resolve("src.txt"), "payload")
      val inode = Files.readAttributes(work.resolve("src.txt"), "unix:ino")["ino"]

      transfer.operation(
        ObjectStoragePath.of("$work/src.txt"),
        context,
        client,
        ObjectStoragePath.of("$work/dst.txt", "", null),
      )

      assertEquals("payload", readFile(work.resolve("dst.txt")))
      if (transfer.moves) assertEquals(inode, Files.readAttributes(work.resolve("dst.txt"), "unix:ino")["ino"], "a rename keeps the inode")
    }
  }

  @Test
  @DisplayName("two backends stream, a move deletes the source and a copy keeps it")
  fun betweenTwoBackendsStreams() {
    for (transfer in transfers) {
      FakeStore.with("fromfake") { from ->
        FakeStore.with("tofake") { to ->
          val content = "0123456789".repeat(300_000)
          from.put("b/k", content)

          transfer.run("fromfake://b/k", "tofake://b2/k2")

          assertEquals(content, to.get("b2/k2"))
          assertEquals(!transfer.moves, from.get("b/k") != null)
          assertEquals(transfer.moves, "delete(recursive=false) b/k" in from.calls)
        }
      }
    }
  }

  @Test
  @DisplayName("a move deletes the source only once the destination is committed")
  fun moveDeletesTheSourceAfterTheDestinationCloses() {
    FakeStore.with("fromfake") { from ->
      FakeStore.with("tofake") { _ ->
        from.put("b/k", "payload")

        ObjectStoragePath.of("fromfake://b/k").moveTo(context, client, ObjectStoragePath.of("tofake://b2/k2"))

        val order = FakeStore.order
        val closed = order.indexOf("tofake: close-write b2/k2")
        val deleted = order.indexOf("fromfake: delete(recursive=false) b/k")
        assertTrue(closed >= 0 && deleted >= 0, order.toString())
        assertTrue(closed < deleted)
      }
    }
  }

  @Test
  @DisplayName("a missing source fails, streamed or native, and the destination is not opened")
  fun missingSourceFails() {
    for (transfer in transfers) {
      FakeStore.with("fromfake") { from ->
        FakeStore.with("tofake") { to ->
          assertThrows(NoSuchFileException::class.java) { transfer.run("fromfake://b/missing", "tofake://b/k") }

          assertTrue(to.objects.isEmpty(), "nothing is written")
          assertEquals(emptyList<String>(), to.calls, "the destination was not opened")
          assertTrue(from.objects.isEmpty())
        }
      }
      FakeStore.with("fake") { _ ->
        assertThrows(NoSuchFileException::class.java) { transfer.run("fake://b/missing", "fake://b/k") }
      }
    }
  }

  @Test
  @DisplayName("the source is kept when the destination fails to open, to write or to commit, and the destination is as it was")
  fun keepsTheSourceWhenTheDestinationFails() {
    val full = IOException("disk full")
    val failures =
      mapOf<String, (FakeStore) -> Unit>(
        "a write fails" to { to -> to.beforeWrite = { throw full } },
        "the commit fails" to { to -> to.failOn["close-write b2/k2"] = full },
        "the destination fails" to { to -> to.failOn["open-write b2/k2"] = full },
      )
    for ((name, fail) in failures) {
      for (transfer in transfers) {
        FakeStore.with("fromfake") { from ->
          FakeStore.with("tofake") { to ->
            from.put("b/k", "payload")
            to.put("b2/k2", "old")
            fail(to)

            val error =
              assertThrows(IOException::class.java, { transfer.run("fromfake://b/k", "tofake://b2/k2") }, "$name ${transfer.name}")

            assertSame(full, error, "$name ${transfer.name}")
            assertEquals("payload", from.get("b/k"), "the source is kept")
            if (name != "the commit fails") assertEquals("old", to.get("b2/k2"), "the destination is as it was")
            assertEquals(from.readers, from.closedReaders, "the reader is closed")
          }
        }
      }
    }
  }

  @Test
  @DisplayName("a source that breaks in the middle of a stream commits nothing, and a move keeps the source")
  fun keepsEverythingWhenTheSourceBreaks() {
    val reset = IOException("connection reset")
    for (transfer in transfers) {
      FakeStore.with("fromfake") { from ->
        FakeStore.with("tofake") { to ->
          from.put("b/k", "payload")
          from.readError = reset
          to.put("b2/k2", "old")

          assertSame(reset, assertThrows(IOException::class.java) { transfer.run("fromfake://b/k", "tofake://b2/k2") })

          assertEquals("old", to.get("b2/k2"))
          assertTrue("abort-write b2/k2" in to.calls)
          assertFalse("close-write b2/k2" in to.calls)
          assertEquals("payload", from.get("b/k"))
        }
      }
    }
  }

  @Test
  @DisplayName("a task that was asked to stop transfers nothing, and no store is asked for anything")
  fun transferOfAStoppedTaskDoesNothing() {
    FakeStore.with("fake") { store ->
      store.put("b/k", "x")
      withStoppableContext { stoppable, stop ->
        stop()
        for (transfer in transfers) {
          assertEquals(
            STOPPED_MESSAGE,
            assertThrows(IOException::class.java) { transfer.run("fake://b/k", "fake://b/k2", stoppable) }.message,
          )
        }
      }
      assertEquals(emptyList<String>(), store.calls)
    }
  }

  @Test
  @DisplayName("a move whose source cannot be deleted fails, and the object is at both paths")
  fun moveFailsWhenTheSourceCannotBeDeleted() {
    FakeStore.with("fromfake") { from ->
      FakeStore.with("tofake") { to ->
        from.put("b/k", "payload")
        val denied = java.nio.file.AccessDeniedException("b/k")
        from.failOn["delete(recursive=false) b/k"] = denied

        assertSame(
          denied,
          assertThrows(IOException::class.java) {
            ObjectStoragePath.of("fromfake://b/k").moveTo(context, client, ObjectStoragePath.of("tofake://b2/k2"))
          },
        )

        assertEquals("payload", to.get("b2/k2"), "the copy is made, and the source is still there")
      }
    }
  }

  @Test
  @DisplayName("the error of a native copy or move passes through")
  fun nativeErrorsPassThrough() {
    for (transfer in transfers) {
      FakeStore.with("fake") { store ->
        store.put("b/k", "x")
        val denied = java.nio.file.AccessDeniedException("b/k")
        store.failOn["${verb(transfer)} b/k b/k2"] = denied

        assertSame(denied, assertThrows(IOException::class.java) { transfer.run("fake://b/k", "fake://b/k2") })
      }
    }
  }

  @Test
  @DisplayName("a streamed transfer that the task is asked to stop commits nothing, and keeps the source")
  fun transferStoppedByTheTaskCommitsNothing() {
    for (transfer in transfers) {
      FakeStore.with("fromfake") { from ->
        FakeStore.with("tofake") { to ->
          withStoppableContext { stoppable, stop ->
            from.put("b/k", "x".repeat(5 shl 20))
            to.put("b2/k2", "old")
            to.beforeWrite = { stop() }

            val error = assertThrows(IOException::class.java) { transfer.run("fromfake://b/k", "tofake://b2/k2", stoppable) }

            assertEquals(STOPPED_MESSAGE, error.message)
            assertEquals("old", to.get("b2/k2"), "nothing was committed")
            assertEquals("x".repeat(5 shl 20), from.get("b/k"))
            assertTrue("abort-write b2/k2" in to.calls)
            assertEquals(from.readers, from.closedReaders)
          }
        }
      }
    }
  }

  @Test
  @DisplayName("a transfer needs a backend for both ends, checked before any file system is asked for")
  fun needsABackendForBothEnds() {
    FakeStore.with("fake") { store ->
      store.put("b/k", "x")
      for (transfer in transfers) {
        assertThrows(NoStorageBackendException::class.java) { transfer.run("fake://b/k", "s3://b/k") }
        assertThrows(NoStorageBackendException::class.java) { transfer.run("s3://b/k", "fake://b/k") }
      }

      assertEquals(emptyList<String>(), store.calls)
      assertEquals(emptyList<String>(), store.connIds, "no file system was asked for before both ends were checked")
      assertEquals("x", store.get("b/k"))
    }
  }

  @Test
  @DisplayName("a null destination is refused with what it was for")
  fun nullDestination() {
    val src = ObjectStoragePath.of("/tmp/x")

    assertEquals(
      "ObjectStoragePath.copyTo: dst cannot be null",
      assertThrows(IllegalArgumentException::class.java) {
        src.copyTo(context, client, null)
      }.message,
    )
    assertEquals(
      "ObjectStoragePath.moveTo: dst cannot be null",
      assertThrows(IllegalArgumentException::class.java) {
        src.moveTo(context, client, null)
      }.message,
    )
  }

  @Test
  @DisplayName("on the file backend the same backend and connection rename or copy, and another connection streams the bytes")
  fun onTheFileBackend(
    @TempDir dir: Path,
  ) {
    for (transfer in transfers) {
      val work = Files.createDirectory(dir.resolve(transfer.name))
      writeFile(work.resolve("src.txt"), "payload")

      transfer.run("$work/src.txt", "file://$work/dst.txt")
      assertEquals("payload", readFile(work.resolve("dst.txt")))
      assertEquals(transfer.moves, !Files.exists(work.resolve("src.txt")))

      // Another connection id is another store, so the bytes are streamed.
      transfer.run("file://$work/dst.txt", "file://other@$work/streamed.txt")
      assertEquals("payload", readFile(work.resolve("streamed.txt")))
      assertEquals(transfer.moves, !Files.exists(work.resolve("dst.txt")))
    }
  }

  @Test
  @DisplayName("a file and an object store have two backends, so the bytes are streamed")
  fun betweenAFileAndAStore(
    @TempDir dir: Path,
  ) {
    FakeStore.with("fake") { store ->
      writeFile(dir.resolve("up.txt"), "up")
      store.put("b/down", "down")

      ObjectStoragePath.of("$dir/up.txt").moveTo(context, client, ObjectStoragePath.of("fake://b/up"))
      ObjectStoragePath.of("fake://b/down").copyTo(context, client, ObjectStoragePath.of("$dir/down.txt"))

      assertEquals("up", store.get("b/up"))
      assertFalse(Files.exists(dir.resolve("up.txt")))
      assertEquals("down", readFile(dir.resolve("down.txt")))
      assertEquals("down", store.get("b/down"))
    }
  }

  @Test
  @DisplayName("a directory is not copied: the file backend says so")
  fun directoryOnTheFileBackend(
    @TempDir dir: Path,
  ) {
    Files.createDirectory(dir.resolve("d"))

    val error =
      assertThrows(IOException::class.java) { ObjectStoragePath.of("$dir/d").copyTo(context, client, ObjectStoragePath.of("$dir/e")) }

    assertEquals("Cannot copy $dir/d: it is a directory, and the file storage backend takes files only", error.message)
  }

  @Test
  @DisplayName("a copy or a move of a file onto itself is refused whatever the connection of either path, and the file is kept")
  fun ontoItselfKeepsTheFile(
    @TempDir tmp: Path,
  ) {
    val connections = listOf("" to "", "" to "c", "c" to "", "c" to "c", "c" to "d")
    for (transfer in transfers) {
      for ((from, to) in connections) {
        val dir = Files.createDirectory(tmp.resolve("${transfer.name}-$from-$to"))
        val path = dir.resolve("s")
        writeFile(path, "payload")
        val src = ObjectStoragePath.of("file://$path", from, null)
        val dst = ObjectStoragePath.of("file://$path", to, null)

        val error = assertThrows(IOException::class.java) { transfer.operation(src, context, client, dst) }

        assertEquals(
          "Cannot ${verb(transfer)} $src to $dst: the source and the destination are the same object",
          error.message,
          "${transfer.name} $from>$to",
        )
        assertEquals("payload", readFile(path))
        assertEquals(1, Files.list(dir).use { it.count() }, "no temporary file is left")
      }
    }
  }

  @Test
  @DisplayName("two names of one file are one object, a link or a hard link")
  fun ontoALinkOfItselfKeepsTheFile(
    @TempDir tmp: Path,
  ) {
    for (transfer in transfers) {
      for (kind in listOf("symlink", "hard link")) {
        val dir = Files.createDirectory(tmp.resolve("${transfer.name}-${kind.replace(' ', '-')}"))
        writeFile(dir.resolve("s"), "payload")
        if (kind ==
          "symlink"
        ) {
          Files.createSymbolicLink(dir.resolve("l"), dir.resolve("s"))
        } else {
          Files.createLink(dir.resolve("l"), dir.resolve("s"))
        }

        val error = assertThrows(IOException::class.java) { transfer.run("$dir/s", "$dir/l") }

        assertTrue(error.message!!.contains("the source and the destination are the same object"), "${transfer.name} $kind")
        assertEquals("payload", readFile(dir.resolve("s")))
      }
    }
  }

  @Test
  @DisplayName("the same path under two connections is one store only for a backend that gives every connection the same objects")
  fun ontoTheSamePathUnderAnotherConnection() {
    for (transfer in transfers) {
      FakeStore.with("fake") { store ->
        store.put("b/k", "payload")

        val error = assertThrows(IOException::class.java) { transfer.run("fake://c@b/k", "fake://c@b/k") }

        assertTrue(error.message!!.contains("the source and the destination are the same object"))
        assertEquals("payload", store.get("b/k"))
        assertEquals(listOf("stat b/k"), store.calls, "the source was looked up, and nothing was read, written or deleted")
      }
      FakeStore.with("fake") { store ->
        store.put("b/k", "payload")

        transfer.run("fake://one@b/k", "fake://two@b/k")

        assertTrue("open-read b/k" in store.calls)
        assertTrue("open-write b/k" in store.calls)
      }
      FakeStore.with("fake", sameConnection = true) { store ->
        store.put("b/k", "payload")

        val error = assertThrows(IOException::class.java) { transfer.run("fake://one@b/k", "fake://two@b/k") }

        assertTrue(error.message!!.contains("the source and the destination are the same object"))
        assertEquals("payload", store.get("b/k"))
      }
    }
  }

  @Test
  @DisplayName("a storage option of the destination that its backend refuses fails the copy that the backend would make itself")
  fun checksTheDestinationFileSystemOnTheNativeBranch(
    @TempDir dir: Path,
  ) {
    for (transfer in transfers) {
      val work = Files.createDirectory(dir.resolve(transfer.name))
      writeFile(work.resolve("src.txt"), "payload")
      val dst = ObjectStoragePath.of("file://$work/dst.txt", null, mapOf("auto_mkdir" to true))

      val error = assertThrows(IOException::class.java) { transfer.operation(ObjectStoragePath.of("$work/src.txt"), context, client, dst) }

      assertEquals("The file storage backend takes no storage options, but the path has \"auto_mkdir\"", error.message)
      assertFalse(Files.exists(work.resolve("dst.txt")))
      assertTrue(Files.exists(work.resolve("src.txt")))
    }
  }

  @Test
  @DisplayName("a copy through the task moves 1 MiB at a time, which is the chunk of the stop check")
  fun streamedTransferMovesOneMebibyteChunks() {
    FakeStore.with("fromfake") { from ->
      FakeStore.with("tofake") { to ->
        from.put("b/k", "x".repeat(3 * TRANSFER_CHUNK + 5))
        val chunks = mutableListOf<Int>()
        to.beforeWrite = { chunks += it.size }

        ObjectStoragePath.of("fromfake://b/k").copyTo(context, client, ObjectStoragePath.of("tofake://b2/k2"))

        assertEquals(listOf(TRANSFER_CHUNK, TRANSFER_CHUNK, TRANSFER_CHUNK, 5), chunks)
      }
    }
  }

  @Test
  @DisplayName("a transfer whose destination backend cannot build its file system fails with that error, having read nothing")
  fun passesOnTheDestinationFileSystemError() {
    for (transfer in transfers) {
      FakeStore.with("fromfake") { from ->
        from.put("b/k", "payload")
        StorageRegistry.default.register(StubBackend(setOf("failing")))
        try {
          val error = assertThrows(IOException::class.java) { transfer.run("fromfake://b/k", "failing://b/k2") }

          assertEquals("stub", error.message)
          assertFalse("open-read b/k" in from.calls)
          assertEquals("payload", from.get("b/k"))
        } finally {
          StorageRegistry.default.unregister("failing")
        }
      }
    }
  }

  /** A backend that is equal to every other of its class, which records what is done to its file systems. */
  private class ValueBackend(
    private val names: Set<String>,
    private val calls: MutableList<String>,
  ) : StorageBackend {
    override fun schemes() = names

    override fun fileSystem(
      client: Client,
      connId: String,
      storageOptions: Map<String, Any?>,
    ): FileSystem =
      object : FileSystem {
        override fun stat(path: String): FileInfo = throw UnsupportedOperationException()

        override fun exists(path: String): Boolean = throw UnsupportedOperationException()

        override fun list(path: String): Stream<FileInfo> = throw UnsupportedOperationException()

        override fun openInputStream(path: String): InputStream {
          calls += "stream"
          return ByteArrayInputStream(ByteArray(0))
        }

        override fun openOutputStream(path: String): StorageOutput =
          object : StorageOutput() {
            override fun write(b: Int) = Unit

            override fun abort() = Unit
          }

        override fun delete(
          path: String,
          recursive: Boolean,
        ) = throw UnsupportedOperationException()

        override fun mkdir(
          path: String,
          existOk: Boolean,
        ) = throw UnsupportedOperationException()

        override fun copy(
          src: String,
          dst: String,
          stopped: () -> Boolean,
        ) {
          calls += "copy $src $dst"
        }

        override fun move(
          src: String,
          dst: String,
          stopped: () -> Boolean,
        ) = throw UnsupportedOperationException()
      }

    override fun equals(other: Any?) = other is ValueBackend

    override fun hashCode() = 1
  }

  @Test
  @DisplayName("the two ends are compared by the registration and not by the value of the backend")
  fun comparesTheRegistrationAndNotTheBackendValue() {
    val calls = mutableListOf<String>()
    StorageRegistry.default.register(ValueBackend(setOf("sa", "sb"), calls))
    StorageRegistry.default.register(ValueBackend(setOf("sc"), calls))
    try {
      ObjectStoragePath.of("sa://b/k").copyTo(context, client, ObjectStoragePath.of("sb://b/k2"))
      assertEquals(listOf("copy b/k b/k2"), calls, "one backend under two schemes")

      calls.clear()
      ObjectStoragePath.of("sa://b/k").copyTo(context, client, ObjectStoragePath.of("sc://b/k2"))
      assertFalse("copy b/k b/k2" in calls, "two backends, though their values are equal")
      assertEquals(listOf("stream"), calls)
    } finally {
      StorageRegistry.default.unregister("sa", "sb", "sc")
    }
  }

  @Test
  @DisplayName("closing the stream of a path closes the stream of the backend under it, once")
  fun readerCloseClosesTheBackendReader() {
    FakeStore.with("fake") { store ->
      store.put("b/k", "x")

      val input = ObjectStoragePath.of("fake://b/k").openInputStream(context, client)
      assertEquals(0, store.closedReaders)
      input.close()

      assertEquals(1, store.closedReaders)
    }
  }

  @Test
  @DisplayName("a task that cannot see a stop request copies a multi-chunk object between stores without error")
  fun plainTaskCopiesWithoutError() {
    for (plain in listOf(context, contextWith(Cancellation()))) {
      FakeStore.with("fromfake") { from ->
        FakeStore.with("tofake") { to ->
          val data = ByteArray(2 * TRANSFER_CHUNK + 3) { it.toByte() }
          from.objects["b/k"] = data

          ObjectStoragePath.of("fromfake://b/k").copyTo(plain, client, ObjectStoragePath.of("tofake://b2/k2"))

          assertNotNull(to.objects["b2/k2"])
          assertArrayEquals(data, to.objects["b2/k2"])
        }
      }
    }
  }

  @Test
  @DisplayName("a missing source is not found even when the destination is the same path, as in Python, where the same object comes second")
  fun missingSourceOntoItselfIsNotFound(
    @TempDir dir: Path,
  ) {
    for (transfer in transfers) {
      for (url in listOf("$dir/missing", "file://$dir/missing", "local://$dir/missing")) {
        assertThrows(NoSuchFileException::class.java, { transfer.run(url, "$dir/missing") }, "${transfer.name} $url")
      }
      FakeStore.with("fake") { store ->
        assertThrows(NoSuchFileException::class.java) { transfer.run("fake://b/missing", "fake://b/missing") }
        assertEquals(listOf("stat b/missing"), store.calls)
      }
    }
    // An object that is there is still refused as the same object, and the message is the one of every other case.
    writeFile(dir.resolve("there"), "x")
    for (transfer in transfers) {
      assertTrue(assertThrows(IOException::class.java) { transfer.run("$dir/there", "$dir/there") }.message!!.contains("the same object"))
    }
  }

  @Test
  @DisplayName("a move onto a path that is not there from a source that is missing is an error for the file backend")
  fun missingSourceOnTheFileBackend(
    @TempDir dir: Path,
  ) {
    for (transfer in transfers) {
      assertThrows(NoSuchFileException::class.java) { transfer.run("$dir/missing", "$dir/dst") }
      assertFalse(Files.exists(dir.resolve("dst")))
    }
  }
}
