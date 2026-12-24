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
import org.apache.airflow.sdk.internal.StorageBackend
import org.apache.airflow.sdk.internal.StorageOutput
import org.apache.airflow.sdk.internal.StorageRegistry
import sun.misc.Signal
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.io.InputStream
import java.nio.file.FileAlreadyExistsException
import java.nio.file.NoSuchFileException
import java.time.Instant
import java.util.Optional
import java.util.OptionalLong
import java.util.stream.Stream

/**
 * An object store in memory: a backend for a scheme that no real one serves, so the tests of the path methods and of
 * copy and move across stores run the code of production.
 */
internal class FakeStore(
  private val names: Set<String>,
  /** Makes the store give every connection the same objects, as the file backend does. */
  private val sameConnection: Boolean = false,
) : StorageBackend {
  /** Maps a path, as the file system takes it, to its content. A directory is a key with no content, as a marker object. */
  val objects = linkedMapOf<String, ByteArray?>()
  val calls = mutableListOf<String>()

  /** What each [fileSystem] call got. */
  val connIds = mutableListOf<String>()
  val options = mutableListOf<Map<String, Any?>>()

  /** Maps a call, as `op path`, to the error that it throws. */
  val failOn = HashMap<String, IOException>()
  var readers = 0
  var closedReaders = 0

  /** Ends every reader after its first byte with this error, as a broken connection does. */
  var readError: IOException? = null

  /** Runs for every write of a stream with the chunk written, and what it throws fails the write. */
  var beforeWrite: ((ByteArray) -> Unit)? = null

  /** A failure of building the file system, for a store that refuses its options. */
  var fileSystemError: IOException? = null

  override fun schemes() = names

  override fun ignoresConnId() = sameConnection

  override fun fileSystem(
    client: Client,
    connId: String,
    storageOptions: Map<String, Any?>,
  ): FileSystem {
    connIds += connId
    options += storageOptions
    fileSystemError?.let { throw it }
    return Fs()
  }

  fun put(
    path: String,
    content: String,
  ) {
    objects[path] = content.toByteArray()
  }

  fun get(path: String): String? = objects[path]?.let { String(it) }

  private inner class Fs : FileSystem {
    /** Records a call, and throws the error that the test set for it. */
    fun begin(
      op: String,
      path: String,
    ) {
      val call = "$op $path"
      calls += call
      order += "${names.first()}: $call"
      failOn[call]?.let { throw it }
    }

    override fun stat(path: String): FileInfo {
      begin("stat", path)
      return info(path)
    }

    private fun info(path: String): FileInfo {
      if (path.endsWith("/") && path.trimEnd('/').count { it == '/' } == 0) {
        // The root of a container always exists.
        return FileInfo(path, OptionalLong.empty(), true, Optional.empty())
      }
      if (path !in objects) throw NoSuchFileException(path, null, "fake store: not found")
      val content = objects[path]
      return FileInfo(
        path,
        if (content == null) OptionalLong.empty() else OptionalLong.of(content.size.toLong()),
        content == null,
        Optional.of(Instant.ofEpochSecond(1_800_000_000)),
      )
    }

    override fun exists(path: String): Boolean {
      begin("exists", path)
      return try {
        info(path)
        true
      } catch (e: NoSuchFileException) {
        false
      }
    }

    override fun list(path: String): Stream<FileInfo> {
      begin("list", path)
      val prefix = path.trimEnd('/') + "/"
      return objects
        .filter { (name, _) -> name.startsWith(prefix) && name.length > prefix.length && '/' !in name.substring(prefix.length) }
        .toSortedMap()
        .map { (name, content) ->
          FileInfo(
            name,
            if (content ==
              null
            ) {
              OptionalLong.empty()
            } else {
              OptionalLong.of(content.size.toLong())
            },
            content == null,
            Optional.empty(),
          )
        }.stream()
    }

    override fun openInputStream(path: String): InputStream {
      begin("open-read", path)
      val content = objects[path] ?: if (path in objects) ByteArray(0) else throw NoSuchFileException(path, null, "fake store: not found")
      readers++
      val failing = readError
      val source: InputStream =
        if (failing == null) {
          ByteArrayInputStream(content)
        } else {
          object : InputStream() {
            private var served = 0

            override fun read(): Int {
              if (served >= minOf(1, content.size)) throw failing
              return content[served++].toInt() and 0xff
            }
          }
        }
      return object : InputStream() {
        override fun read(): Int = source.read()

        override fun read(
          b: ByteArray,
          off: Int,
          len: Int,
        ): Int = source.read(b, off, len)

        override fun close() {
          closedReaders++
        }
      }
    }

    override fun openOutputStream(path: String): StorageOutput {
      begin("open-write", path)
      return object : StorageOutput() {
        private val buffer = ByteArrayOutputStream()
        private var done = false

        override fun write(b: Int) = write(byteArrayOf(b.toByte()), 0, 1)

        override fun write(
          b: ByteArray,
          off: Int,
          len: Int,
        ) {
          val chunk = b.copyOfRange(off, off + len)
          beforeWrite?.invoke(chunk)
          buffer.write(chunk)
        }

        override fun close() {
          if (done) return
          done = true
          begin("close-write", path)
          objects[path] = buffer.toByteArray()
        }

        override fun abort() {
          done = true
          begin("abort-write", path)
        }
      }
    }

    override fun delete(
      path: String,
      recursive: Boolean,
    ) {
      begin("delete(recursive=$recursive)", path)
      if (path !in objects) throw NoSuchFileException(path, null, "fake store: not found")
      objects.remove(path)
      if (recursive) objects.keys.removeAll { it.startsWith("$path/") }
    }

    override fun mkdir(
      path: String,
      existOk: Boolean,
    ) {
      begin("mkdir(existOk=$existOk)", path)
      if (path in objects && !existOk) throw FileAlreadyExistsException(path, null, "fake store: file exists")
      if (path !in objects && !path.endsWith("/")) objects[path] = null
    }

    override fun copy(
      src: String,
      dst: String,
      stopped: () -> Boolean,
    ) {
      begin("copy", "$src $dst")
      objects[dst] = (objects[src] ?: throw NoSuchFileException(src, null, "fake store: not found")).clone()
    }

    override fun move(
      src: String,
      dst: String,
      stopped: () -> Boolean,
    ) {
      begin("move", "$src $dst")
      objects[dst] = objects[src] ?: throw NoSuchFileException(src, null, "fake store: not found")
      objects.remove(src)
    }
  }

  companion object {
    /** The calls of every fake store, in the order they were made. */
    val order = mutableListOf<String>()

    /** Registers a fake store for [schemes] in the registry of the build, runs [block] and takes the store out again. */
    fun <T> with(
      vararg schemes: String,
      sameConnection: Boolean = false,
      block: (FakeStore) -> T,
    ): T {
      val store = FakeStore(schemes.toSet(), sameConnection)
      StorageRegistry.default.register(store)
      order.clear()
      try {
        return block(store)
      } finally {
        StorageRegistry.default.unregister(*schemes)
      }
    }
  }
}

/**
 * Runs [block] with the context of a running task that can see a stop request, and a call that raises it, as Airflow
 * does with SIGTERM. [stop] returns once the context sees the request.
 */
internal fun <T> withStoppableContext(block: (context: Context, stop: () -> Unit) -> T): T {
  var result: T? = null
  org.apache.airflow.sdk.execution.withSignalRecorder("TERM") { _ ->
    Cancellation().use { cancellation ->
      val context = contextWith(cancellation)
      cancellation.hold({}, context)
      val stop = {
        Signal.raise(Signal("TERM"))
        val deadline = System.nanoTime() + 10_000_000_000L
        while (!context.isCancelled() && System.nanoTime() < deadline) Thread.sleep(2)
        check(context.isCancelled()) { "the stop request did not reach the context" }
      }
      result = block(context, stop)
      cancellation.finish()
    }
  }
  @Suppress("UNCHECKED_CAST")
  return result as T
}
