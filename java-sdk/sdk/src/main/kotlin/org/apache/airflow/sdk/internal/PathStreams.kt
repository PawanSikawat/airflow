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

import org.apache.airflow.sdk.Context
import java.io.IOException
import java.io.InputStream
import java.io.OutputStream
import java.util.Objects

/** What [GuardedOutputStream.close] says when an earlier write failed. */
internal const val WRITE_FAILED_MESSAGE = "The write failed earlier; nothing was committed"

/** Fails with the error of a stopped task if Airflow asked [context]'s task to stop. */
internal fun failIfStopped(context: Context) {
  if (context.stopRequested()) throw IOException(STOPPED_MESSAGE)
}

/**
 * Reads from [input] until the task is asked to stop, and then fails with an [IOException]. The stream is checked
 * before each read, which takes at most [TRANSFER_CHUNK] bytes.
 */
internal class GuardedInputStream(
  private val context: Context,
  private val input: InputStream,
) : InputStream() {
  override fun read(): Int {
    failIfStopped(context)
    return input.read()
  }

  override fun read(
    b: ByteArray,
    off: Int,
    len: Int,
  ): Int {
    Objects.checkFromIndexSize(off, len, b.size)
    failIfStopped(context)
    return input.read(b, off, minOf(len, TRANSFER_CHUNK))
  }

  override fun available(): Int = input.available()

  override fun close() = input.close()
}

/**
 * Writes to [out] in chunks of at most [TRANSFER_CHUNK] bytes, and commits only if no write failed and the task was
 * not asked to stop. A stream that onKill opened is judged by the stop as onKill's thread sees it, so it commits when
 * onKill's thread writes and closes it.
 *
 * A write that fails or finds the task stopped throws, and every later write throws the same error. [close] then
 * discards the write, commits nothing and throws an [IOException] of its own, with the error of the write as its
 * cause, so a body that caught the error cannot let the task succeed with nothing committed. A wrapper that swallows
 * the exceptions of its own `close`, as `PrintWriter` does, still can: its `checkError` says so. It is a new exception because a `try` with resources adds the error of [close] to the one that the body
 * threw, and an exception cannot be added to itself. A task asked to stop between the last write and [close] makes
 * [close] throw the stop. A second [close] does nothing.
 */
internal class GuardedOutputStream(
  private val context: Context,
  private val out: StorageOutput,
) : OutputStream() {
  private var failure: IOException? = null
  private var closed = false

  // A stream is opened only before a stop request or by onKill after one, so this says which. onKill's own stream
  // commits; a stream of the task that onKill closes discards what was written, as the task's own close would.
  private val openedByOnKill = context.stopRequestedForTask() && !context.stopRequested()

  private fun stopped(): Boolean = if (openedByOnKill) context.stopRequested() else context.stopRequestedForTask()

  override fun write(b: Int) = write(byteArrayOf(b.toByte()), 0, 1)

  override fun write(
    b: ByteArray,
    off: Int,
    len: Int,
  ) {
    Objects.checkFromIndexSize(off, len, b.size)
    if (closed) throw IOException("Stream closed")
    failure?.let { throw it }
    var position = off
    var left = len
    while (left > 0) {
      if (stopped()) fail(IOException(STOPPED_MESSAGE))
      val chunk = minOf(left, TRANSFER_CHUNK)
      try {
        out.write(b, position, chunk)
      } catch (e: IOException) {
        fail(e)
      }
      position += chunk
      left -= chunk
    }
  }

  private fun fail(error: IOException): Nothing {
    failure = error
    throw error
  }

  override fun flush() {
    if (!closed) out.flush()
  }

  override fun close() {
    if (closed) return
    closed = true
    failure?.let { failed ->
      discard()
      throw IOException(WRITE_FAILED_MESSAGE, failed)
    }
    if (stopped()) {
      val stopped = IOException(STOPPED_MESSAGE)
      discard(stopped)
      throw stopped
    }
    out.close()
  }

  /** Discards the write. It does nothing for a stream that was closed, and closing the stream afterwards does nothing. */
  fun abort() {
    if (closed) return
    closed = true
    discard()
  }

  /** Discards the write. The error of discarding it is [reported]'s to carry, and is dropped when there is none. */
  private fun discard(reported: IOException? = null) {
    try {
      out.abort()
    } catch (e: IOException) {
      reported?.addSuppressed(e)
    }
  }
}

/**
 * Copies an object between two file systems through the task. Both streams are closed on every path, and the
 * destination is committed only if every byte arrived. The streams check for a stopped task before each chunk.
 */
internal fun streamObject(
  context: Context,
  source: FileSystem,
  src: String,
  destination: FileSystem,
  dst: String,
) {
  source.openInputStream(src).use { opened ->
    val input = GuardedInputStream(context, opened)
    val output = GuardedOutputStream(context, destination.openOutputStream(dst))
    try {
      val buffer = ByteArray(TRANSFER_CHUNK)
      while (true) {
        val read = input.read(buffer)
        if (read < 0) break
        output.write(buffer, 0, read)
      }
    } catch (e: Throwable) {
      output.abort()
      throw e
    }
    output.close()
  }
}
