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
import org.apache.airflow.sdk.ObjectStoragePath
import java.io.IOException
import java.io.InputStream
import java.io.UncheckedIOException
import java.nio.file.AccessDeniedException
import java.nio.file.AtomicMoveNotSupportedException
import java.nio.file.FileAlreadyExistsException
import java.nio.file.FileSystemException
import java.nio.file.FileVisitResult
import java.nio.file.Files
import java.nio.file.InvalidPathException
import java.nio.file.LinkOption
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.nio.file.Paths
import java.nio.file.SimpleFileVisitor
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption
import java.nio.file.attribute.BasicFileAttributes
import java.nio.file.attribute.PosixFilePermission
import java.util.Optional
import java.util.OptionalLong
import java.util.concurrent.ThreadLocalRandom
import java.util.stream.Stream

/** How much of a stream moves between two checks for a stopped task. */
internal const val TRANSFER_CHUNK = 1 shl 20

/** The message of the error that a transfer fails with once the task was asked to stop. */
internal const val STOPPED_MESSAGE = "The task was asked to stop"

/**
 * Serves the `file` and `local` schemes from the disk of the machine that runs the task, as the file and local file
 * systems of Python's `ObjectStoragePath` do. It is built in and needs no connection.
 */
internal object FileBackend : StorageBackend {
  override fun schemes(): Set<String> = setOf("file", "local")

  /** The disk is the same whatever the connection of the path. */
  override fun ignoresConnId(): Boolean = true

  /**
   * Ignores the connection, as Python's does. It refuses a storage option, because Python forwards them to fsspec's
   * `LocalFileSystem` and this backend cannot honour them.
   */
  override fun fileSystem(
    client: Client,
    connId: String,
    storageOptions: Map<String, Any?>,
  ): FileSystem {
    if (storageOptions.isNotEmpty()) {
      val first = storageOptions.keys.minWithOrNull(::compareByCodePoint)!!
      throw IOException("The file storage backend takes no storage options, but the path has ${ObjectStoragePath.quoted(first)}")
    }
    return LocalFileSystem
  }
}

/**
 * The file system of the disk. A path is the absolute path of the file, as text: it is handed to the disk as written,
 * so `dir/link/..` reaches the parent of what the link points at, as the disk resolves it.
 */
internal object LocalFileSystem : FileSystem {
  /** How many symbolic links a write follows before it gives up. */
  private const val MAX_LINKS = 255

  /**
   * How much of the name of the target a temporary name keeps, in bytes. A name of more than 255 bytes is refused by
   * the disk, and the temporary name adds a dot, a number and a suffix to the name of the target.
   */
  private const val MAX_TEMP_BASE = 64

  /** What the disk says for a loop of links, which the JDK follows with more words when it is a lookup. */
  private const val LOOP_REASON = "Too many levels of symbolic links"

  /** Renames a file, which a test replaces to model a move between two disks. */
  internal var rename: (Path, Path) -> Unit = { from, to -> Files.move(from, to, StandardCopyOption.ATOMIC_MOVE) }

  private fun pathOf(path: String): Path =
    try {
      Paths.get(path)
    } catch (e: InvalidPathException) {
      throw RefusedPath(path, "Invalid path: ${e.reason}")
    }

  private fun infoOf(
    path: String,
    attributes: BasicFileAttributes,
  ): FileInfo =
    FileInfo(
      if (path == "/") path else path.trimEnd('/'),
      if (attributes.isDirectory) OptionalLong.empty() else OptionalLong.of(attributes.size()),
      attributes.isDirectory,
      Optional.of(attributes.lastModifiedTime().toInstant()),
    )

  override fun stat(path: String): FileInfo = infoOf(path, Files.readAttributes(pathOf(path), BasicFileAttributes::class.java))

  /**
   * Is `false` for any failure of the disk to look the path up: a path that is not there, one below a file, one the
   * task may not look up, one that loops through links, a name that is too long, or an I/O error. Python's
   * `os.path.exists` is `false` for every `OSError`. A path that the SDK itself refuses is an error.
   */
  override fun exists(path: String): Boolean =
    try {
      Files.readAttributes(pathOf(path), BasicFileAttributes::class.java)
      true
    } catch (e: RefusedPath) {
      throw e
    } catch (e: IOException) {
      false
    }

  /** A link reads as what it points at, as fsspec's `info` does, and one that cannot be followed is listed as itself. */
  override fun list(path: String): Stream<FileInfo> {
    val names =
      Files.newDirectoryStream(pathOf(path)).use { entries -> entries.map { it.fileName.toString() } }.sortedWith(::compareByCodePoint)
    return names
      .stream()
      .map { name -> childInfo(path.trimEnd('/') + "/" + name) }
      .filter { it != null }
      .map { it!! }
  }

  /** The info of [child], or `null` for an entry that went away. */
  private fun childInfo(child: String): FileInfo? {
    val childPath = pathOf(child)
    try {
      return infoOf(child, Files.readAttributes(childPath, BasicFileAttributes::class.java))
    } catch (e: IOException) {
      // A link to nothing, or one that loops or cannot be followed, is listed as the link that it is, so that it does
      // not hide the entries after it. An entry that went away is left out.
      if (!Files.isSymbolicLink(childPath) && e !is NoSuchFileException) throw UncheckedIOException(e)
    }
    return try {
      infoOf(child, Files.readAttributes(childPath, BasicFileAttributes::class.java, LinkOption.NOFOLLOW_LINKS))
    } catch (e: NoSuchFileException) {
      null
    } catch (e: IOException) {
      throw UncheckedIOException(e)
    }
  }

  override fun openInputStream(path: String): InputStream {
    val file = pathOf(path)
    if (Files.isDirectory(file)) throw FileSystemException(path, null, "Is a directory")
    return Files.newInputStream(file)
  }

  /**
   * Writes through a symbolic link, as opening a file for writing does, and refuses a file that the task may not
   * write, with the error that opening it gives. The new content replaces the file when the stream is closed. A file
   * that exists and is not a regular file, such as a named pipe or a device, is written in place, as Python opens it,
   * and that write is not atomic.
   */
  override fun openOutputStream(path: String): StorageOutput {
    val target = followLinks(pathOf(path), path)
    // Null for a file that is new, which keeps the mode that creating a file gives it.
    var permissions: Set<PosixFilePermission>? = null
    val existing =
      try {
        Files.readAttributes(target, BasicFileAttributes::class.java)
      } catch (e: IOException) {
        null
      }
    if (existing != null) {
      if (existing.isDirectory) throw FileSystemException(path, null, "Is a directory")
      if (!existing.isRegularFile) {
        // Replacing a pipe or a device with a regular file would not write to it.
        return InPlaceOutput(namedAs(path) { Files.newOutputStream(target, StandardOpenOption.WRITE) })
      }
      // Opening for writing, without truncating, refuses what the task may not write and leaves the file as it is. The
      // rename below would replace such a file, which a write must not do.
      namedAs(path) { Files.newOutputStream(target, StandardOpenOption.WRITE).close() }
      permissions = Files.getPosixFilePermissions(target)
    }
    val directory = target.parent ?: throw FileSystemException(path, null, "Is a directory")
    val (temp, stream) = namedAs(path) { createTemp(directory, target.fileName.toString()) }
    return AtomicOutput(stream, temp, target, permissions, path)
  }

  /**
   * The file that a write to [path] reaches: [path] itself, or what a chain of symbolic links at its end points to,
   * which may not exist. A link that loops fails with the path that the author wrote, [written].
   */
  private fun followLinks(
    path: Path,
    written: String,
  ): Path {
    var current = path
    repeat(MAX_LINKS) {
      if (!Files.isSymbolicLink(current)) return current
      val to = Files.readSymbolicLink(current)
      current = if (to.isAbsolute) to else (current.parent ?: current).resolve(to)
    }
    throw FileSystemException(written, null, LOOP_REASON)
  }

  /**
   * Creates a file next to the one it will replace, in the mode that creating a file gives it, which the umask limits.
   * The name keeps the start of the name of the target, cut at a character, so that it is never too long.
   */
  private fun createTemp(
    directory: Path,
    base: String,
  ): Pair<Path, java.io.OutputStream> {
    val kept = StringBuilder()
    var bytes = 0
    for (codePoint in base.codePoints().toArray()) {
      val width = String(Character.toChars(codePoint)).toByteArray(Charsets.UTF_8).size
      if (bytes + width > MAX_TEMP_BASE) break
      kept.appendCodePoint(codePoint)
      bytes += width
    }
    while (true) {
      val temp = directory.resolve(".$kept.${java.lang.Long.toUnsignedString(ThreadLocalRandom.current().nextLong())}.tmp")
      try {
        return temp to Files.newOutputStream(temp, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)
      } catch (e: FileAlreadyExistsException) {
        continue
      }
    }
  }

  override fun delete(
    path: String,
    recursive: Boolean,
  ) {
    val file = pathOf(path)
    Files.readAttributes(file, BasicFileAttributes::class.java, LinkOption.NOFOLLOW_LINKS)
    if (!recursive) return Files.delete(file)
    Files.walkFileTree(
      file,
      object : SimpleFileVisitor<Path>() {
        override fun visitFile(
          file: Path,
          attrs: BasicFileAttributes,
        ): FileVisitResult {
          Files.delete(file)
          return FileVisitResult.CONTINUE
        }

        override fun postVisitDirectory(
          dir: Path,
          exc: IOException?,
        ): FileVisitResult {
          if (exc != null) throw exc
          Files.delete(dir)
          return FileVisitResult.CONTINUE
        }
      },
    )
  }

  override fun mkdir(
    path: String,
    existOk: Boolean,
  ) {
    val directory = pathOf(path)
    val existing =
      try {
        Files.readAttributes(directory, BasicFileAttributes::class.java)
      } catch (e: NoSuchFileException) {
        null
      }
    if (existing != null) {
      if (existing.isDirectory && existOk) return
      throw FileAlreadyExistsException(path)
    }
    Files.createDirectories(directory)
  }

  override fun copy(
    src: String,
    dst: String,
    stopped: () -> Boolean,
  ) {
    mustBeAFile("copy", src)
    openInputStream(src).use { input ->
      val output = openOutputStream(dst)
      try {
        val buffer = ByteArray(TRANSFER_CHUNK)
        while (true) {
          if (stopped()) throw IOException(STOPPED_MESSAGE)
          val read = input.read(buffer)
          if (read < 0) break
          output.write(buffer, 0, read)
        }
        // The task may have been stopped after the last read, and then nothing is committed.
        if (stopped()) throw IOException(STOPPED_MESSAGE)
      } catch (e: Throwable) {
        try {
          output.abort()
        } catch (suppressed: IOException) {
          e.addSuppressed(suppressed)
        }
        throw e
      }
      output.close()
    }
  }

  /** Renames the file, and copies it and removes the original when the two are on different disks. */
  override fun move(
    src: String,
    dst: String,
    stopped: () -> Boolean,
  ) {
    mustBeAFile("move", src)
    try {
      rename(pathOf(src), pathOf(dst))
    } catch (e: AtomicMoveNotSupportedException) {
      copy(src, dst, stopped)
      Files.delete(pathOf(src))
    }
  }

  /** Whether the two paths are one file, which a link or a hard link makes of two names. */
  override fun sameObject(
    src: String,
    dst: String,
  ): Boolean =
    try {
      Files.readAttributes(pathOf(src), BasicFileAttributes::class.java)
      Files.readAttributes(pathOf(dst), BasicFileAttributes::class.java)
      Files.isSameFile(pathOf(src), pathOf(dst))
    } catch (e: IOException) {
      false
    }

  /** Refuses a missing path with the error that [stat] gives, and a directory, which this backend does not copy or move. */
  private fun mustBeAFile(
    verb: String,
    path: String,
  ) {
    if (stat(path).isDir()) {
      throw IOException("Cannot $verb $path: it is a directory, and the file storage backend takes files only")
    }
  }
}

/** A path that the SDK refuses before it asks the disk, which [FileBackend.exists] reports instead of reading as `false`. */
private class RefusedPath(
  path: String,
  reason: String,
) : FileSystemException(path, null, reason)

/**
 * Returns what [block] does, or its error with the path that the author wrote, when it names another file. The other
 * file of the error is dropped, because a rename onto the target would make the text `path -> path`.
 */
private fun <T> namedAs(
  written: String,
  block: () -> T,
): T =
  try {
    block()
  } catch (e: FileSystemException) {
    throw when (e) {
      is NoSuchFileException -> NoSuchFileException(written, null, e.reason)
      is AccessDeniedException -> AccessDeniedException(written, null, e.reason)
      is FileAlreadyExistsException -> FileAlreadyExistsException(written, null, e.reason)
      else -> FileSystemException(written, null, e.reason)
    }
  }

/**
 * Writes to a file that is not a regular file, such as a named pipe or a device, which a temporary file cannot stand
 * in for. What was written stays, whether it is closed or aborted.
 */
private class InPlaceOutput(
  private val stream: java.io.OutputStream,
) : StorageOutput() {
  override fun write(b: Int) = stream.write(b)

  override fun write(
    b: ByteArray,
    off: Int,
    len: Int,
  ) = stream.write(b, off, len)

  override fun close() = stream.close()

  /** Closes the file, and cannot take back what was written. */
  override fun abort() = stream.close()
}

/**
 * Writes to a temporary file next to its target and renames it over the target when it is closed, so a reader sees the
 * old content or the new, and a write that fails or is aborted leaves the target as it was.
 */
internal class AtomicOutput(
  internal val stream: java.io.OutputStream,
  internal val temp: Path,
  private val target: Path,
  /** The permissions of the file that is replaced, or `null` when there is none. */
  private val permissions: Set<PosixFilePermission>?,
  /** The path that the author wrote, which the errors of the commit name in place of the temporary file. */
  private val written: String,
) : StorageOutput() {
  /** The first error of a write, which stops [close] from committing. */
  private var failed: IOException? = null
  private var closed = false

  override fun write(b: Int) = guarded { stream.write(b) }

  override fun write(
    b: ByteArray,
    off: Int,
    len: Int,
  ) = guarded { stream.write(b, off, len) }

  private fun guarded(block: () -> Unit) {
    try {
      block()
    } catch (e: IOException) {
      if (failed == null) failed = e
      throw e
    }
  }

  /** Commits the file, unless a write failed or the file was aborted. The error of a failed write is the one that is thrown. */
  override fun close() {
    if (closed) return
    failed?.let { error ->
      abort()
      throw error
    }
    closed = true
    try {
      stream.close()
      namedAs(written) {
        permissions?.let { Files.setPosixFilePermissions(temp, it) }
        Files.move(temp, target, StandardCopyOption.ATOMIC_MOVE)
      }
    } catch (e: IOException) {
      try {
        Files.deleteIfExists(temp)
      } catch (suppressed: IOException) {
        e.addSuppressed(suppressed)
      }
      throw e
    }
  }

  /** Discards what was written and leaves the target as it was. */
  override fun abort() {
    if (closed) return
    closed = true
    var error: IOException? = null
    try {
      stream.close()
    } catch (e: IOException) {
      error = e
    }
    try {
      Files.delete(temp)
    } catch (e: IOException) {
      if (error == null) error = e else error.addSuppressed(e)
    }
    error?.let { throw it }
  }
}
