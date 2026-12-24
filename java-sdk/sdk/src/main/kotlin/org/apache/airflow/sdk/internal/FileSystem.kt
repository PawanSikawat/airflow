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

import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.FileInfo
import java.io.IOException
import java.io.InputStream
import java.io.OutputStream
import java.util.stream.Stream

/**
 * What a [StorageBackend] returns for one connection. Every path is `container/key`, as in fsspec, built by
 * [org.apache.airflow.sdk.ObjectStoragePath.fsPath].
 *
 * Nothing here is public, so the shape can change before a storage library is chosen.
 */
internal interface FileSystem {
  /** Describes the object or the directory at [path]; throws `NoSuchFileException` for one that is not there. */
  @Throws(IOException::class)
  fun stat(path: String): FileInfo

  /**
   * Whether an object or a directory is at [path]. A path that is not there is `false`, not an error, and a backend
   * for a disk says `false` for any failure to look the path up, as Python's `os.path.exists` does.
   */
  @Throws(IOException::class)
  fun exists(path: String): Boolean

  /**
   * The direct children of the directory at [path], and never the directory itself. The caller closes the stream. A
   * failure while it is read is an `UncheckedIOException`.
   */
  @Throws(IOException::class)
  fun list(path: String): Stream<FileInfo>

  @Throws(IOException::class)
  fun openInputStream(path: String): InputStream

  /**
   * A stream that commits the object when it is closed. A failed or stopped transfer calls [StorageOutput.abort] in
   * place of `close`, so that nothing is committed.
   */
  @Throws(IOException::class)
  fun openOutputStream(path: String): StorageOutput

  @Throws(IOException::class)
  fun delete(
    path: String,
    recursive: Boolean,
  )

  @Throws(IOException::class)
  fun mkdir(
    path: String,
    existOk: Boolean,
  )

  /** Copies the object at [src] to [dst]; [stopped] says whether the task was asked to stop, which ends the copy. */
  @Throws(IOException::class)
  fun copy(
    src: String,
    dst: String,
    stopped: () -> Boolean,
  )

  @Throws(IOException::class)
  fun move(
    src: String,
    dst: String,
    stopped: () -> Boolean,
  )

  /**
   * Whether [src] and [dst] are one object, which a link or a hard link makes of two names. A file system that cannot
   * tell says no, and the paths are compared by their text.
   */
  fun sameObject(
    src: String,
    dst: String,
  ): Boolean = false
}

/**
 * A stream that a [FileSystem] writes an object through. `close` commits the object, and [abort] discards what was
 * written and commits nothing. A backend whose store cannot discard a write leaves the object as the failed write left
 * it, and says so in its own documentation.
 */
internal abstract class StorageOutput : OutputStream() {
  /** Discards what was written. It does nothing for a stream that was closed or aborted. */
  @Throws(IOException::class)
  abstract fun abort()
}

/** Serves one storage service. [schemes] lists its aliases, such as `s3`, `s3a` and `s3n`. */
internal interface StorageBackend {
  fun schemes(): Set<String>

  /** The file system for one connection and one set of storage options. */
  @Throws(IOException::class)
  fun fileSystem(
    client: Client,
    connId: String,
    storageOptions: Map<String, Any?>,
  ): FileSystem

  /** Whether every connection gives the same storage, as for the disk of the machine. A copy then needs no connection. */
  fun ignoresConnId(): Boolean = false
}
