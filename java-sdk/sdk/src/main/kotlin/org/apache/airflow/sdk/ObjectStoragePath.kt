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

import com.fasterxml.jackson.databind.annotation.JsonDeserialize
import com.fasterxml.jackson.databind.annotation.JsonSerialize
import org.apache.airflow.sdk.internal.FileSystem
import org.apache.airflow.sdk.internal.GuardedInputStream
import org.apache.airflow.sdk.internal.GuardedOutputStream
import org.apache.airflow.sdk.internal.ObjectStoragePathDeserializer
import org.apache.airflow.sdk.internal.ObjectStoragePathSerializer
import org.apache.airflow.sdk.internal.RegisteredBackend
import org.apache.airflow.sdk.internal.StorageRegistry
import org.apache.airflow.sdk.internal.copyJson
import org.apache.airflow.sdk.internal.failIfStopped
import org.apache.airflow.sdk.internal.hasLoneSurrogate
import org.apache.airflow.sdk.internal.streamObject
import java.io.IOException
import java.io.InputStream
import java.io.OutputStream
import java.nio.file.NoSuchFileException
import java.util.stream.Stream

/**
 * A path in an object store, such as `s3://aws_default@bucket/key`, or a file on the machine the task runs on.
 * [of] builds one.
 *
 * A path is a value: no method changes it, and [resolve] and [parent] return new paths. Building a path reads
 * nothing from the store and needs no connection. Two paths are equal when they have the same protocol, the same
 * connection and the same text, as Python's `ObjectStoragePath` compares them; the storage options do not take part.
 *
 * A URL reads like Python's `ObjectStoragePath`: the scheme is lower-cased, the container is not, the key keeps
 * empty segments and `.` and `..` segments as written, `%` is not decoded, and the slashes at the start of the key
 * stay in the text of the path. The slashes at the end of the key are dropped for `s3`, `s3a`, `memory`, `file` and
 * `local` and kept for the other schemes, as Python's installed version does, so `s3://bucket/dir/` is
 * `s3://bucket/dir` and `gs://bucket/dir/` is not changed. The text of a path that has a connection is the
 * exception, see [toString]. An absolute path with no scheme reads as `pathlib` reads it: empty and `.` segments
 * are dropped.
 *
 * Python's `ObjectStoragePath` is the model for everything a path does, and the differences are these. A URL that is
 * empty or relative, has no container, names a host for a file, or has no path for a file is refused, where Python
 * reads it against the working directory or as a path with no bucket. A URL with a tab, a carriage return, a line feed
 * or a lone surrogate is refused, where Python drops the first three without a word. A `?` or a `#` in the URL of a
 * store, in a part that [resolve] appends to one and in a connection ID for one is refused, because Python keeps it in
 * the text and drops it from the key, so the object that Python reads is not the one the text names; in a `file`,
 * `local` or scheme-less path they are part of the name, as in Python. The text of a path reads back as the same
 * path, except that a path with no scheme and a path with an empty connection ID have no connection in their text, so
 * only the JSON form carries it. A scheme with no storage backend in this SDK builds a path and fails when it is read or written, where
 * Python refuses it when the path is built. The storage options `conn_id` and `protocol` are refused, because Python's
 * `ObjectStoragePath` takes them as arguments of its own and cannot read an envelope that has them.
 *
 * Wherever the SDK writes a value as JSON, which includes a task's result and [Client.setXCom], a path is written as
 * Python's serde writes an `ObjectStoragePath`, so that a task of any language reads it back as a path:
 * `{"__classname__": "airflow.sdk.io.path.ObjectStoragePath", "__version__": 1, "__data__": {"path": the text of the
 * path, "conn_id": the connection or `null`, "kwargs": the storage options in key order}}`. `kwargs` is always
 * written, as Python writes it, so the bytes of a path are the ones Python writes for it. A `float` option is written
 * as a float, as Python writes it. A path is read back wherever the SDK reads a value as a type: a task parameter, a
 * field of a bean or a record, [Client.getXCom] with the class, and an element of an [XComSequence]. A value read with
 * no type is the map, as for any other value.
 */
@JsonSerialize(using = ObjectStoragePathSerializer::class)
@JsonDeserialize(using = ObjectStoragePathDeserializer::class)
class ObjectStoragePath private constructor(
  private val protocol: String,
  private val connId: String?,
  private val container: String,
  /**
   * The text after the container and its slash. For a file it never starts or ends with a slash, except that a path
   * with no scheme that begins with exactly two slashes keeps one at the start of the key. For a store it keeps the
   * slashes at the start, as Python's text of the path does, and those at the end for the schemes that keep them.
   */
  private val key: String,
  private val options: Map<String, Any?>,
) {
  /** The scheme of the path in lower case, such as `s3`. It is empty for an absolute path written with no scheme. */
  fun protocol(): String = protocol

  /**
   * The Airflow connection that gives access to the path, or an empty `Optional` when it has none. An empty ID is a
   * connection too.
   */
  fun connId(): java.util.Optional<String> = java.util.Optional.ofNullable(connId)

  /** The bucket, or the account for a service that has one. It is empty for a file path. */
  fun container(): String = container

  /**
   * The path inside the container, without the slashes at its start, as Python's `key` does. It keeps the slashes at
   * its end for a scheme that keeps them, such as `gs`. It is empty for the root of a container.
   */
  fun key(): String = key.trimStart('/')

  /** The options of the storage service, as an unmodifiable map that is empty when there are none. */
  fun storageOptions(): Map<String, Any?> = options

  /**
   * The last segment of the key, as Python's `name`. It is empty for the root of a container, and for a key that ends
   * in a slash on `http` and `https`, where the slash ends an empty segment. The name of the root of a bucket in
   * `memory` is the bucket.
   */
  fun name(): String = if (protocol == "memory" && key.isEmpty()) container else splitKey(protocol, key).second

  /**
   * The path of the directory that holds this path, as Python's `parent`, with one difference: the parent of the root
   * of a container is the root. Python's parent of the root of a bucket in `memory` is `memory://`, which has no
   * bucket and is no path of this SDK. On `http` and `https` the parent of `http://h/a/` is `http://h/a`, as in
   * Python.
   */
  fun parent(): ObjectStoragePath = withKey(cleanKey(protocol, splitKey(protocol, key).first))

  /**
   * The path that appends [parts], as Python's `/` does. An empty part adds nothing, except that it ends the key of a
   * `gs`, `gcs`, `abfs`, `abfss`, `az`, `http` or `https` path in one slash, which the path keeps as it does for such
   * a URL: `s3://b/dir` resolved with `""` is `s3://b/dir`, and `gs://b/dir` is `gs://b/dir/`. A part may hold several
   * segments, and `..` and `.` are segments like any other, because an object key is not a file tree. A part that
   * starts with a slash adds an empty segment, as it does for a store in Python: `s3://bucket` resolved with `"/x"` is
   * `s3://bucket//x`. On `abfss` and `memory` such a part replaces the path, as in Python: `abfss://b/dir` resolved
   * with `"/x"` is `abfss://b/x`, and `memory://b/dir` is `memory://x`, where the first segment is the bucket. A part that leaves no
   * bucket, such as `"/"`, is allowed when a later part gives one, so `memory://b` resolved with `"/"` and `"x"` is
   * `memory://x`, and is refused when none does. On `http` and `https` the part is appended to the key as it is and
   * every slash is kept, as in Python: `http://h/a//` resolved with `"b"` is `http://h/a//b`, and one slash is added
   * only when the key has none at its end. Nothing
   * is checked against the store. On a file path `..` reaches the parent directory, and the author owns that. On a
   * `file`, `local` or scheme-less path a part is only appended, where Python's `/` replaces the path for a part that
   * starts with a slash.
   *
   * The path that comes back reads back from its text: a part is refused when its text would name another object.
   *
   * @param parts The segments to append.
   * @return The new path, with the connection and the storage options of this one.
   * @throws NullPointerException if a Java caller passes a `null` array, which the Kotlin runtime refuses as it does
   *    for every vararg of this SDK.
   * @throws IllegalArgumentException if a part is `null`, or holds a tab, a carriage return, a line feed or a lone
   *    surrogate, which a path cannot hold, or a `?` or a `#` on a store, where Python reads what follows as no part
   *    of the key, or parts that would leave a path in `memory` with no bucket, such as `"/"` alone.
   */
  fun resolve(vararg parts: String?): ObjectStoragePath {
    val checked =
      parts.mapIndexed { index, part ->
        requireNotNull(part) { "ObjectStoragePath.resolve: part ${index + 1} is null" }
        requireWritable(RESOLVE, part)
        require(isFileScheme(protocol) || protocol.isEmpty() || part.none { it == '?' || it == '#' }) { queryMessage(RESOLVE, part) }
        part
      }
    var container = this.container
    var joined = key
    // The part that left a path in memory with no bucket, which a later part may still give one, as in Python.
    var noBucket: String? = null
    for (part in checked) {
      val absolute = part.startsWith("/")
      if (protocol == "memory" && (absolute || noBucket != null)) {
        // Python reads the part as the whole path: the first segment is the bucket. With no bucket yet, it is the path.
        val rest = if (absolute) part.trimStart('/') else part
        if (rest.isEmpty()) {
          if (absolute) noBucket = part
          container = ""
          joined = ""
        } else {
          noBucket = null
          container = rest.substringBefore('/')
          joined = rest.substringAfter('/', "")
        }
        continue
      }
      joined =
        when {
          absolute && protocol == "abfss" -> part.substring(1)
          // Python appends to the key as it is, so every slash is kept: one is added only when the key has none at its end.
          protocol == "http" || protocol == "https" -> if (joined.isEmpty() || joined.endsWith("/")) joined + part else "$joined/$part"
          part == "" && keepsTrailingSlash(protocol) ->
            // Python ends the key of such a path in one slash, and the root has none.
            joined.trimEnd('/').let { if (it.isNotEmpty()) "$it/" else "" }
          part == "" -> joined
          // A key of slashes only is the root, as in Python.
          joined.trimEnd('/').isEmpty() -> part
          else -> joined.trimEnd('/') + "/" + part
        }
    }
    require(noBucket == null) {
      "$RESOLVE: ${quoted(noBucket.orEmpty())} leaves the path in memory with no bucket, which this SDK has no path for"
    }
    return ObjectStoragePath(protocol, connId, container, cleanKey(protocol, joined), options)
  }

  // Every method below reads or writes through the storage backend of the scheme. A scheme with no backend fails with
  // a NoStorageBackendException on the first use, and a failure of the store comes back as the backend gave it. The
  // errors of a missing object, an object that exists and a denied access are NoSuchFileException,
  // FileAlreadyExistsException and AccessDeniedException. A method that takes a Context moves bytes, and fails with an
  // IOException once Airflow asked the task to stop.

  /**
   * Whether an object or a directory is at the path. A path that is not there is `false`, not an error. On the disk it
   * is `false` for any failure to look the path up, such as a path the task may not look up, one that loops through
   * symbolic links, a name that is too long or an I/O error, as Python's `exists` is, so an I/O error reads as `false`;
   * [stat] and the reads say why.
   *
   * @param client The client of the running task, which a backend reads connections through.
   * @throws IOException if the store fails, or no backend serves the scheme.
   */
  @Throws(IOException::class)
  fun exists(client: Client): Boolean =
    try {
      fileSystem(client).exists(fsPath())
    } catch (e: NoSuchFileException) {
      false
    }

  /**
   * Describes the object or the directory at the path. A path that is not there is a [NoSuchFileException]. A path
   * below a file, such as `/tmp/file/x`, is not there either, but the disk answers it with a "Not a directory" error,
   * as Python's `NotADirectoryError` says, and that is not a [NoSuchFileException]; [exists] is `false` for it, and
   * [openInputStream] and [delete] give the same error as this method.
   *
   * @param client The client of the running task.
   * @throws IOException if the path is not there, the store fails, or no backend serves the scheme.
   */
  @Throws(IOException::class)
  fun stat(client: Client): FileInfo = fileSystem(client).stat(fsPath())

  /**
   * The direct children of the directory at the path, as paths on the same connection with the same storage options,
   * in the order the store lists them. It never lists the directory itself, and a directory marker is one child. The
   * caller closes the stream. A failure while it is read is an [java.io.UncheckedIOException].
   *
   * @param client The client of the running task.
   * @throws IOException if the store cannot list the path, or no backend serves the scheme.
   * @throws IllegalArgumentException from the stream, naming the child, for a child whose name [resolve] refuses: one
   *    that holds a tab, a carriage return, a line feed or a lone surrogate, or on a store a `?` or a `#`. The
   *    children before it have been delivered, and the stream is to be closed.
   */
  @Throws(IOException::class)
  fun list(client: Client): Stream<ObjectStoragePath> {
    // Closing the stream that map returns closes the stream of the backend, since the two share their close handlers.
    return fileSystem(client).list(fsPath()).map { info -> child(lastSegment(info.path())) }
  }

  /** The path of the child [name] of this directory, or an error that names it when a path cannot hold it. */
  private fun child(name: String): ObjectStoragePath =
    try {
      resolve(name)
    } catch (e: IllegalArgumentException) {
      val message = "ObjectStoragePath.list: ${quoted(toString())} has a child named ${quoted(name)}, which a path cannot hold"
      throw IllegalArgumentException(message, e)
    }

  /**
   * Opens the object at the path for reading. The caller closes the stream. A read fails with an [IOException] once
   * the task is asked to stop, and it moves at most 1 MiB at a time.
   *
   * @param context The context of the running task, which says whether Airflow asked it to stop.
   * @param client The client of the running task.
   * @throws IOException if the object cannot be opened, the task was asked to stop, or no backend serves the scheme.
   */
  @Throws(IOException::class)
  fun openInputStream(
    context: Context,
    client: Client,
  ): InputStream {
    failIfStopped(context)
    return GuardedInputStream(context, fileSystem(client).openInputStream(fsPath()))
  }

  /**
   * Opens the object at the path for writing, which replaces an object that is there. The object is committed when the
   * stream is closed. The caller closes it.
   *
   * A write that fails, and a task that is asked to stop before the stream is closed, commit nothing: the object is as
   * it was, a failed write throws from the call, and a stop between the last write and the close throws from `close`.
   * Closing the stream after a failed write discards the write and throws an [IOException] that says so, with the
   * error of the write as its cause, so a body that caught that error cannot let the task succeed with nothing
   * committed. A `try` with resources reports it beside the error of the write. A body that gives up on the stream
   * after it caught the error of a write closes it and ignores the exception of that close. The one exception is a file path whose
   * target exists and is not a regular file, such as a named pipe, which is written in place and keeps what was
   * written. A write moves at most 1 MiB at a time, with a check for a stopped task before each.
   *
   * A write to a file path follows a symbolic link, as opening a file for writing does, and refuses a file that the
   * task may not write without touching it. The new content is written to a temporary file in the directory of the
   * target, named `.<name>.<number>.tmp` with at most the first 64 bytes of the name, and renamed over the target at
   * the close, so a reader sees the old content or the new. A temporary file shows up in [list] until then, and a
   * task that is killed leaves it behind. Ownership, hard links and extended attributes of a file that is replaced
   * are not kept, and the directory must be writable, which Python does not need to write to a file that exists.
   *
   * @param context The context of the running task.
   * @param client The client of the running task.
   * @throws IOException if the object cannot be opened for writing, the task was asked to stop, or no backend serves
   *    the scheme.
   */
  @Throws(IOException::class)
  fun openOutputStream(
    context: Context,
    client: Client,
  ): OutputStream {
    failIfStopped(context)
    return GuardedOutputStream(context, fileSystem(client).openOutputStream(fsPath()))
  }

  /**
   * The whole object at the path. An empty object is an empty array.
   *
   * @param context The context of the running task.
   * @param client The client of the running task.
   * @throws IOException if the object cannot be read, the task was asked to stop, or no backend serves the scheme.
   */
  @Throws(IOException::class)
  fun readBytes(
    context: Context,
    client: Client,
  ): ByteArray = openInputStream(context, client).use { it.readAllBytes() }

  /**
   * Writes [data] as the whole object at the path, replacing one that is there. Nothing is committed when it fails,
   * with the exception that [openOutputStream] names.
   *
   * @param context The context of the running task.
   * @param client The client of the running task.
   * @param data The content of the object.
   * @throws IOException if the object cannot be written, the task was asked to stop, or no backend serves the scheme.
   * @throws IllegalArgumentException if [data] is `null`.
   */
  @Throws(IOException::class)
  fun writeBytes(
    context: Context,
    client: Client,
    data: ByteArray?,
  ) {
    val bytes = notNull("ObjectStoragePath.writeBytes", "data", data)
    val out = openOutputStream(context, client)
    try {
      out.write(bytes)
    } catch (e: Throwable) {
      // The stream is discarded, and the error of the write is the one that is thrown, with none beside it: the close
      // of a stream that failed throws one of its own.
      try {
        out.close()
      } catch (ignored: IOException) {
        // It says only that the write failed earlier, which the error that is thrown says.
      }
      throw e
    }
    out.close()
  }

  /**
   * Makes the directory at the path, and the directories above it. The root of a container exists, so it is made with
   * [existOk] and refused without. With [existOk] `false` an existing path is a
   * [java.nio.file.FileAlreadyExistsException].
   *
   * @param client The client of the running task.
   * @param existOk Whether a directory that is already there is no error.
   * @throws IOException if the directory cannot be made, or no backend serves the scheme.
   */
  @Throws(IOException::class)
  fun mkdir(
    client: Client,
    existOk: Boolean,
  ) = fileSystem(client).mkdir(fsPath(), existOk)

  /**
   * Deletes the object or the directory at the path. A directory with children is deleted only with [recursive], and a
   * path that is not there is a [NoSuchFileException].
   *
   * @param client The client of the running task.
   * @param recursive Whether to delete what is below a directory.
   * @throws IOException if the path cannot be deleted, or no backend serves the scheme.
   */
  @Throws(IOException::class)
  fun delete(
    client: Client,
    recursive: Boolean,
  ) = fileSystem(client).delete(fsPath(), recursive)

  /**
   * Copies the object at the path to [dst], which is the exact path of the copy: a path with a slash at the end names
   * no directory to copy into. It replaces an object that is at [dst], and leaves the source as it is. Only an object
   * is copied, and what a store does with a directory is its own error.
   *
   * When both paths have the same storage backend and the same connection, the backend copies the object itself, as
   * the file backend does between a file and a local path. Otherwise the bytes are streamed through the task, in
   * chunks of at most 1 MiB with a check for a stopped task before each, and a copy that fails or is stopped commits
   * nothing, except onto a target that [openOutputStream] writes in place.
   *
   * A copy or a move of an object onto itself is refused and changes nothing. Python's copy raises `SameFileError`
   * there. Its move on the disk goes through `shutil.move`, which does nothing for the same path or for a hard link,
   * and replaces a symbolic link with the moved file. This SDK refuses both the copy and the move, because a move that
   * streamed the file onto itself and then deleted the source would lose it. The two paths are one object when they
   * are the same path under one connection, when they are two names of one file, such as a link, and, for a backend
   * that gives every connection the same objects, as the file backend does, when they are the same path under any
   * two connections. A backend that gives each connection its own storage has two objects there, and the bytes are
   * streamed from one to the other. Storage options are not compared, as in Python's `samestore`: two paths that
   * differ only in their options are one object.
   *
   * @param context The context of the running task.
   * @param client The client of the running task.
   * @param dst The path to copy to.
   * @throws IOException if the object cannot be copied, the task was asked to stop, or no backend serves a scheme.
   * @throws IllegalArgumentException if [dst] is `null`.
   */
  @Throws(IOException::class)
  fun copyTo(
    context: Context,
    client: Client,
    dst: ObjectStoragePath?,
  ) = transfer(context, client, notNull("ObjectStoragePath.copyTo", "dst", dst), false)

  /**
   * Moves the object at the path to [dst], as [copyTo] copies it, and refuses a move onto the same object as it
   * refuses a copy, where Python's move on the disk does nothing or replaces a link. A move between two stores
   * deletes the source only after the destination is committed, so a failure leaves the source. If the delete itself
   * fails, the object is at both paths and the error says why.
   *
   * @param context The context of the running task.
   * @param client The client of the running task.
   * @param dst The path to move to.
   * @throws IOException if the object cannot be moved, the task was asked to stop, or no backend serves a scheme.
   * @throws IllegalArgumentException if [dst] is `null`.
   */
  @Throws(IOException::class)
  fun moveTo(
    context: Context,
    client: Client,
    dst: ObjectStoragePath?,
  ) = transfer(context, client, notNull("ObjectStoragePath.moveTo", "dst", dst), true)

  private fun transfer(
    context: Context,
    client: Client,
    dst: ObjectStoragePath,
    move: Boolean,
  ) {
    failIfStopped(context)
    val srcBackend = registration()
    val dstBackend = dst.registration()
    val srcFileSystem = fileSystem(client)
    // The destination file system is built before the branch is chosen, so that a storage option that its backend
    // refuses fails a copy by the backend as it fails a stream.
    val dstFileSystem = dst.fileSystem(client)
    // No connection and an empty one are one connection for the backend, which is given an empty ID for both.
    val sameConnection = connId.orEmpty() == dst.connId.orEmpty() || srcBackend.backend.ignoresConnId()
    if (srcBackend === dstBackend && sameConnection && sameObject(srcFileSystem, fsPath(), dst.fsPath())) {
      // A source that is not there is not found, as in Python, where the missing file comes before the same one.
      srcFileSystem.stat(fsPath())
      throw IOException("Cannot ${if (move) "move" else "copy"} $this to $dst: the source and the destination are the same object")
    }
    if (srcBackend === dstBackend && connId.orEmpty() == dst.connId.orEmpty()) {
      val stopped = { context.stopRequested() }
      if (move) srcFileSystem.move(fsPath(), dst.fsPath(), stopped) else srcFileSystem.copy(fsPath(), dst.fsPath(), stopped)
      return
    }
    streamObject(context, srcFileSystem, fsPath(), dstFileSystem, dst.fsPath())
    if (move) srcFileSystem.delete(fsPath(), false)
  }

  /** Whether two paths of one file system name one object: equal paths do, and a file system that can tell says so. */
  private fun sameObject(
    system: FileSystem,
    src: String,
    dst: String,
  ): Boolean = src == dst || system.sameObject(src, dst)

  /**
   * The URL of the path: `scheme://[conn_id@]container/key`, with a `/` after the container when the key is empty, as
   * Python writes it. An absolute path written with no scheme is returned as an absolute path.
   *
   * Python writes a path that has a connection from the path of its file system, so there the slashes at the end of
   * the key are dropped for every scheme but `http` and `https`, and a path in `memory` has a slash before the
   * container. Python's text of an `http` path with a connection, such as `http://c@http://h/a`, does not read back
   * as the same path, so this SDK writes `http://c@h/a`.
   */
  override fun toString(): String {
    if (protocol.isEmpty()) return "/$key"
    val text = StringBuilder(protocol).append("://")
    var tail = key
    if (!connId.isNullOrEmpty()) {
      text.append(connId).append('@')
      if (protocol != "http" && protocol != "https") tail = tail.trimEnd('/')
    }
    if (protocol == "memory") {
      // Python writes the root of a bucket in memory with no slash after it.
      if (!connId.isNullOrEmpty()) text.append('/')
      text.append(container)
      if (tail.isNotEmpty()) text.append('/').append(tail)
    } else {
      text.append(container).append('/').append(tail)
    }
    return text.toString()
  }

  /** Two paths are equal when their protocol, connection and text are, as in Python. The storage options are not compared. */
  override fun equals(other: Any?): Boolean =
    other is ObjectStoragePath && protocol == other.protocol && connId == other.connId && toString() == other.toString()

  override fun hashCode(): Int = toString().hashCode()

  /** The Python serde envelope of the path, as the maps and values that [ObjectStoragePathSerializer] writes. */
  internal fun toEnvelope(): Map<String, Any?> =
    linkedMapOf(
      "__classname__" to ENVELOPE_CLASSNAME,
      "__version__" to ENVELOPE_VERSION,
      "__data__" to linkedMapOf("path" to toString(), "conn_id" to connId, "kwargs" to options),
    )

  /** The backend that serves this path, which is the `file` backend for a path written with no scheme. */
  internal fun registration(): RegisteredBackend = StorageRegistry.default.lookup(protocol.ifEmpty { "file" })

  /** The file system that serves this path, for its connection and its storage options. */
  @Throws(IOException::class)
  internal fun fileSystem(client: Client): FileSystem = registration().backend.fileSystem(client, connId.orEmpty(), options)

  private fun withKey(key: String) = ObjectStoragePath(protocol, connId, container, key, options)

  /**
   * The string that a file system takes: the container, a slash and the key, with the slashes at its start as they
   * are and none at its end. It is how Python builds a path's `path`, so the root of a container is `bucket/`, the
   * key of `s3://bucket//x` is `bucket//x`, and a file path `/tmp/x` is `/tmp/x`.
   */
  internal fun fsPath(): String = "$container/${key.trimEnd('/')}"

  companion object {
    /** What Python's serde writes for the class of a path, and the version of the layout it writes. */
    internal const val ENVELOPE_CLASSNAME = "airflow.sdk.io.path.ObjectStoragePath"
    internal const val ENVELOPE_VERSION = 1

    /**
     * The path for [url], which is `scheme://[conn_id@]container/key`, such as `s3://aws_default@bucket/key`, or an
     * absolute file path such as `/tmp/x`. The part before the last `@` of the authority is the connection, and a path
     * without one names no connection.
     *
     * @param url The URL or the absolute path.
     * @throws IllegalArgumentException if [url] is `null`, or is one the class description says is refused.
     */
    @JvmStatic
    fun of(url: String?): ObjectStoragePath = of(url, null, null)

    /**
     * The path for [url] as [of] builds it, with a connection and storage options of its own.
     *
     * [connId] replaces the connection of the URL, and an empty one is a connection of its own, as in Python, where it
     * is written as `""` and the path is not the one that has no connection; `null` keeps that of the URL. The
     * options must be JSON: strings, booleans, `null`, finite numbers, lists and maps with string keys. A number must
     * fit a `long`, a `float` stays a `float`, and a `BigDecimal` is refused. The path holds a copy, written in key
     * order, so a later change to what was passed does not reach it. A backend that cannot use an option fails on it,
     * naming it, and the `file` backend takes none.
     *
     * @param url The URL or the absolute path.
     * @param connId The connection that gives access to the path, or `null` to keep that of the URL.
     * @param storageOptions The options of the storage service, or `null` for none.
     * @throws IllegalArgumentException if [url] is `null` or is refused, [connId] has a `/`, a tab, a carriage return,
     *    a line feed or a lone surrogate, or a `?` or `#` on a store, which the URL does not take either, or
     *    [storageOptions] holds something that is not JSON, or the key `conn_id` or `protocol`.
     */
    @JvmStatic
    fun of(
      url: String?,
      connId: String?,
      storageOptions: Map<String, @JvmSuppressWildcards Any?>?,
    ): ObjectStoragePath {
      val parsed = parse(notNull("ObjectStoragePath.of", "url", url))
      return assemble(parsed, connId, copyStorageOptions(storageOptions), OF)
    }

    /**
     * The path that [parsed] read, with [connId] in place of the connection of the URL unless it is `null`, and
     * [options]. [connId] gets the checks of a URL, with the errors in the spelling of [type].
     */
    internal fun assemble(
      parsed: Parsed,
      connId: String?,
      options: Map<String, Any?>,
      type: String,
    ): ObjectStoragePath {
      connId?.let { checkConnId(type, it, parsed.path.protocol) }
      return with(parsed.path) { ObjectStoragePath(protocol, connId ?: this.connId, container, key, options) }
    }

    private const val OF = "ObjectStoragePath.of"
    private const val RESOLVE = "ObjectStoragePath.resolve"

    /** The message of text that holds a `?` or a `#` on a store, in the spelling of [type]. */
    private fun queryMessage(
      type: String,
      raw: String,
    ) = "$type: ${quoted(raw)} has a \"?\" or \"#\"; an object key cannot hold them"

    /** What [parse] reads: the path with no options, and whether the authority had an `@`, even with no connection before it. */
    internal class Parsed(
      val path: ObjectStoragePath,
      val hasUserinfo: Boolean,
    )

    /** The message of a URL that is not one, in the spelling of [OF]. */
    private fun notUrl(raw: String) =
      "$OF: ${quoted(raw)} is not an object storage URL; use scheme://[conn_id@]container/key or an absolute path"

    /** [text] in double quotes, with a backslash, a quote and the characters the URL check names written as escapes. */
    internal fun quoted(text: String): String =
      text
        .replace("\\", "\\\\")
        .replace("\"", "\\\"")
        .replace("\t", "\\t")
        .replace("\r", "\\r")
        .replace("\n", "\\n")
        .let { "\"$it\"" }

    /**
     * Reads a URL, or an absolute path, into a path with no storage options.
     *
     * @throws IllegalArgumentException with the text that [of] fails with.
     */
    internal fun parse(raw: String): Parsed {
      require(raw.isNotEmpty()) { notUrl(raw) }
      requireWritable(OF, raw)
      var protocol = ""
      var connId: String? = null
      var container = ""
      var hasUserinfo = false
      val key: String
      if (raw.startsWith("/")) {
        key = bareKey(raw.substring(1))
      } else {
        val separator = raw.indexOf("://")
        require(separator >= 0 && isScheme(raw.substring(0, separator))) { notUrl(raw) }
        protocol = raw.substring(0, separator).lowercase(java.util.Locale.ROOT)
        val file = isFileScheme(protocol)
        require(file || raw.none { it == '?' || it == '#' }) {
          queryMessage(OF, raw)
        }
        val rest = raw.substring(separator + 3)
        val slash = rest.indexOf('/')
        var authority = if (slash < 0) rest else rest.substring(0, slash)
        var path = if (slash < 0) "" else rest.substring(slash + 1)
        val at = authority.lastIndexOf('@')
        if (at >= 0) {
          connId = authority.substring(0, at).ifEmpty { null }
          authority = authority.substring(at + 1)
          hasUserinfo = true
        }
        container = authority
        if (protocol == "memory" && container.isEmpty()) {
          // Python's text of a path in memory with a connection is memory://c@/bucket/key, and it reads
          // memory:///bucket/key as the same path as memory://bucket/key.
          val inner = path.indexOf('/')
          container = if (inner < 0) path else path.substring(0, inner)
          path = if (inner < 0) "" else path.substring(inner + 1)
        }
        require(!(file && container.isNotEmpty())) {
          "$OF: ${quoted(raw)} names a host; write $protocol:///path for a file on this machine"
        }
        require(!(file && slash < 0)) {
          "$OF: ${quoted(raw)} has no path; write $protocol:///path for a file on this machine"
        }
        require(file || container.isNotEmpty()) { "$OF: ${quoted(raw)} has no container" }
        key = cleanKey(protocol, path)
      }
      return Parsed(ObjectStoragePath(protocol, connId, container, key, emptyMap()), hasUserinfo)
    }

    /** Refuses a connection ID that a URL of [protocol] could not hold, so that the text of the path reads back. */
    private fun checkConnId(
      type: String,
      connId: String,
      protocol: String,
    ) {
      require('/' !in connId) { "$type: the connection ID ${quoted(connId)} has a \"/\"" }
      requireNoControl(type, connId)
      require(!connId.hasLoneSurrogate()) { "$type: the connection ID holds a lone surrogate, which has no UTF-8 encoding" }
      require(protocol.isEmpty() || isFileScheme(protocol) || connId.none { it == '?' || it == '#' }) {
        "$type: the connection ID ${quoted(connId)} has a \"?\" or \"#\", which the URL of a store cannot hold"
      }
    }

    /** Whether Python keeps the slashes at the end of the key of a URL with this scheme. */
    private fun keepsTrailingSlash(protocol: String): Boolean =
      when (protocol) {
        "", "file", "local", "s3", "s3a", "memory" -> false
        else -> true
      }

    /**
     * [key] as a path with this scheme stores it. A file key has no slash at either end. The key of a store keeps the
     * slashes at its start, and those at its end when the scheme keeps them.
     */
    private fun cleanKey(
      protocol: String,
      key: String,
    ): String =
      when {
        protocol.isEmpty() -> bareKey(key)
        isFileScheme(protocol) -> key.trim('/')
        keepsTrailingSlash(protocol) -> key
        else -> key.trimEnd('/')
      }

    /** Whether [text] is a URL scheme: a letter, then letters, digits and `+`, `-`, `.`. */
    private fun isScheme(text: String): Boolean =
      text.isNotEmpty() &&
        text.withIndex().all { (index, c) ->
          c in 'a'..'z' || c in 'A'..'Z' || (index > 0 && (c in '0'..'9' || c == '+' || c == '-' || c == '.'))
        }

    /** The part of [path] after its last slash, ignoring a slash at the end. */
    private fun lastSegment(path: String): String = path.trimEnd('/').substringAfterLast('/')

    /** Whether [protocol] names files on the machine of the task. Such a URL has no container. */
    private fun isFileScheme(protocol: String) = protocol == "file" || protocol == "local"

    /**
     * The key of an absolute path that is written with no scheme, from the text after its first slash, as `pathlib`
     * reads it: the empty segments and the `.` segments are dropped, `..` stays, and a path that starts with exactly
     * two slashes keeps them, which the key shows as a slash at its start.
     */
    private fun bareKey(key: String): String {
      val doubled = key.startsWith("/") && !key.startsWith("//")
      val joined = key.split('/').filter { it.isNotEmpty() && it != "." }.joinToString("/")
      return if (doubled && joined.isNotEmpty()) "/$joined" else joined
    }

    /**
     * The directory part of [key] and its last segment. The slashes at the end of [key] belong to neither, and the
     * directory keeps any slashes before the segment, as Python's `parent` does for a scheme that keeps slashes at the
     * end. For `http` and `https` they belong to the segment, which is then empty, as in Python.
     */
    private fun splitKey(
      protocol: String,
      key: String,
    ): Pair<String, String> {
      if (protocol == "http" || protocol == "https") {
        // Python keeps the slash at the end of the key, which ends an empty segment: its name is empty.
        val last = key.lastIndexOf('/')
        return if (last < 0) "" to key else key.substring(0, last) to key.substring(last + 1)
      }
      val trimmed = key.trimEnd('/')
      val slash = trimmed.lastIndexOf('/')
      return if (slash < 0) "" to trimmed else trimmed.substring(0, slash) to trimmed.substring(slash + 1)
    }

    /** Refuses text that a path cannot hold: a tab, a carriage return or a line feed, and a lone surrogate. */
    internal fun requireWritable(
      type: String,
      text: String,
    ) {
      requireNoControl(type, text)
      require(!text.hasLoneSurrogate()) {
        "$type: ${quoted(text)} holds a lone surrogate, which has no UTF-8 encoding and would be stored as `?`"
      }
    }

    /** Refuses a tab, a carriage return or a line feed, which Python drops from a path without a word. */
    private fun requireNoControl(
      type: String,
      text: String,
    ) = require(text.none { it == '\t' || it == '\r' || it == '\n' }) {
      "$type: ${quoted(text)} has a tab, a carriage return or a line feed, which Python drops without a word; remove it"
    }

    private val reservedOptions =
      mapOf(
        "conn_id" to "pass the connection as connId",
        "protocol" to "the protocol is the scheme of the URL",
      )

    /** The first key of [options] that Python's `ObjectStoragePath` takes as an argument of its own, or `null`. */
    internal fun reservedOption(options: Map<String, Any?>): String? = reservedOptions.keys.firstOrNull { it in options }

    internal fun reservedOptionHint(key: String): String = reservedOptions.getValue(key)

    /** [options] copied as JSON, sorted by key, and with no key that Python's `ObjectStoragePath` takes as its own. */
    internal fun copyStorageOptions(options: Map<String, Any?>?): Map<String, Any?> {
      if (options.isNullOrEmpty()) return emptyMap()
      reservedOption(options)?.let { reserved ->
        throw IllegalArgumentException("$OF: the storage options have \"$reserved\"; ${reservedOptionHint(reserved)}")
      }
      return try {
        copyJsonOptions(options)
      } catch (e: IllegalArgumentException) {
        throw IllegalArgumentException("$OF: storage options must be JSON: ${e.message}")
      }
    }

    /** [options] copied as JSON and sorted by key. */
    internal fun copyJsonOptions(options: Map<String, Any?>): Map<String, Any?> {
      @Suppress("UNCHECKED_CAST")
      return copyJson("storage options", options) as Map<String, Any?>
    }
  }
}
