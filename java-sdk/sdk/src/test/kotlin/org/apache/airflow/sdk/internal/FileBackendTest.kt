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

import org.apache.airflow.sdk.FileInfo
import org.apache.airflow.sdk.assertNoTemporaryFile
import org.apache.airflow.sdk.localFileSystem
import org.apache.airflow.sdk.readFile
import org.apache.airflow.sdk.runsAsRoot
import org.apache.airflow.sdk.storageTestClient
import org.apache.airflow.sdk.writeFile
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Assumptions.assumeFalse
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import java.io.IOException
import java.nio.file.AccessDeniedException
import java.nio.file.AtomicMoveNotSupportedException
import java.nio.file.DirectoryNotEmptyException
import java.nio.file.FileAlreadyExistsException
import java.nio.file.FileSystemException
import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.NotDirectoryException
import java.nio.file.Path
import java.nio.file.attribute.PosixFilePermission
import java.nio.file.attribute.PosixFilePermissions
import java.util.OptionalLong
import java.util.concurrent.TimeUnit

class FileBackendTest {
  private val fsys = localFileSystem()

  private fun list(path: String): List<FileInfo> =
    fsys.list(path).use {
      it.collect(
        java.util.stream.Collectors
          .toList(),
      )
    }

  private fun names(path: String) = list(path).map { it.path().substringAfterLast('/') }

  private fun writeAll(
    path: String,
    content: String,
  ) {
    val out = fsys.openOutputStream(path)
    out.write(content.toByteArray())
    out.close()
  }

  private fun stoppedNever() = { false }

  @Test
  @DisplayName("stat describes a file and a directory, with no slash at the end of the path, and the root")
  fun stat(
    @TempDir dir: Path,
  ) {
    writeFile(dir.resolve("f.txt"), "hello")
    Files.createDirectory(dir.resolve("d"))

    val file = fsys.stat("$dir/f.txt")
    assertEquals(FileInfo("$dir/f.txt", OptionalLong.of(5), false, file.lastModified()), file)
    assertTrue(file.lastModified().isPresent)
    val directory = fsys.stat("$dir/d")
    assertEquals(FileInfo("$dir/d", OptionalLong.empty(), true, directory.lastModified()), directory)
    assertEquals("$dir/d", fsys.stat("$dir/d/").path(), "a directory has no slash at the end")
    val root = fsys.stat("/")
    assertEquals(FileInfo("/", OptionalLong.empty(), true, root.lastModified()), root)
    assertThrows(NoSuchFileException::class.java) { fsys.stat("$dir/missing") }
  }

  @Test
  @DisplayName("exists is false for a path that is not there and for one below a file, which the disk answers with ENOTDIR")
  fun exists(
    @TempDir dir: Path,
  ) {
    writeFile(dir.resolve("f.txt"), "x")

    val rows =
      mapOf(
        "$dir" to true,
        "$dir/f.txt" to true,
        "$dir/missing" to false,
        "$dir/missing/deeper" to false,
        "$dir/f.txt/below" to false,
        "$dir/f.txt/below/two" to false,
      )
    for ((path, want) in rows) assertEquals(want, fsys.exists(path), path)
    // Stat does not hide it: the disk's answer for a path below a file is not a missing file.
    assertFalse(NoSuchFileException::class.java.isInstance(assertThrows(FileSystemException::class.java) { fsys.stat("$dir/f.txt/below") }))
  }

  @Test
  @DisplayName("exists is false for any failure of the disk, as Python's is, but a path the SDK refuses is an error")
  fun existsIsFalseForAnyFailureOfTheDisk(
    @TempDir dir: Path,
  ) {
    // ENAMETOOLONG is a FileSystemException with no reason that the SDK knows.
    assertFalse(fsys.exists("$dir/" + "x".repeat(300)))
    assertFalse(fsys.exists("$dir/" + "x".repeat(300) + "/deeper"))
    // Stat still says why.
    assertThrows(FileSystemException::class.java) { fsys.stat("$dir/" + "x".repeat(300)) }
    val refused = assertThrows(FileSystemException::class.java) { fsys.exists("$dir/a\u0000b") }
    assertTrue(refused.message!!.contains("Invalid path"), refused.message)
  }

  @Test
  @DisplayName("exists is false for a path the task may not look up and for one that loops, as Python's is, and not an error")
  fun existsIsFalseWhenTheDiskRefuses(
    @TempDir dir: Path,
  ) {
    assumeFalse(runsAsRoot(), "root may look up any path")
    writeFile(dir.resolve("f"), "x")
    Files.createDirectory(dir.resolve("locked"))
    writeFile(dir.resolve("locked/inside"), "x")
    Files.setPosixFilePermissions(dir.resolve("locked"), PosixFilePermissions.fromString("---------"))
    Files.createSymbolicLink(dir.resolve("self"), dir.resolve("self"))
    Files.createSymbolicLink(dir.resolve("a"), dir.resolve("b"))
    Files.createSymbolicLink(dir.resolve("b"), dir.resolve("a"))
    try {
      val rows =
        mapOf(
          "$dir/f" to true,
          "$dir/locked" to true,
          "$dir/locked/inside" to false,
          "$dir/locked/missing" to false,
          "$dir/self" to false,
          "$dir/self/x" to false,
          "$dir/a" to false,
          "$dir/b/x" to false,
        )
      for ((path, want) in rows) assertEquals(want, fsys.exists(path), path)
      // Stat and a read still say why.
      assertThrows(AccessDeniedException::class.java) { fsys.stat("$dir/locked/inside") }
      val loop = assertThrows(FileSystemException::class.java) { fsys.stat("$dir/self") }
      assertTrue(loop.message!!.contains("Too many levels of symbolic links"), loop.message)
    } finally {
      Files.setPosixFilePermissions(dir.resolve("locked"), PosixFilePermissions.fromString("rwx------"))
    }
  }

  @Test
  @DisplayName("list gives the direct children in order, and not the directory itself or what is below them")
  fun list(
    @TempDir dir: Path,
  ) {
    writeFile(dir.resolve("b.txt"), "bb")
    writeFile(dir.resolve("a.txt"), "a")
    Files.createDirectories(dir.resolve("sub/inner"))
    writeFile(dir.resolve("sub/inner/deep.txt"), "deep")
    Files.createDirectory(dir.resolve("empty"))
    Files.createDirectory(dir.resolve("Z"))

    val infos = list("$dir")

    assertEquals(listOf("$dir/Z", "$dir/a.txt", "$dir/b.txt", "$dir/empty", "$dir/sub"), infos.map { it.path() })
    assertEquals(OptionalLong.of(1), infos[1].size())
    assertTrue(infos[3].isDir())
    assertEquals(infos, list("$dir/"), "a slash at the end of the directory changes nothing")
    assertEquals(emptyList<FileInfo>(), list("$dir/empty"))
  }

  @Test
  @DisplayName("list orders names by code point, as the disk's bytes order UTF-8")
  fun listOrder(
    @TempDir dir: Path,
  ) {
    for (name in listOf("～b", "😀", "a", "é")) writeFile(dir.resolve(name), "x")

    assertEquals(listOf("a", "é", "～b", "😀"), names("$dir"))
  }

  @Test
  @DisplayName("list of a path that is missing, or is a file, fails when it is called")
  fun listFailures(
    @TempDir dir: Path,
  ) {
    writeFile(dir.resolve("f.txt"), "x")

    assertThrows(NoSuchFileException::class.java) { fsys.list("$dir/missing") }
    assertThrows(NotDirectoryException::class.java) { fsys.list("$dir/f.txt") }
  }

  @Test
  @DisplayName("list reads a link as what it points at, and a link to nothing as a file")
  fun listReadsALinkAsWhatItPointsAt(
    @TempDir dir: Path,
  ) {
    Files.createDirectory(dir.resolve("real"))
    Files.createSymbolicLink(dir.resolve("link"), dir.resolve("real"))
    Files.createSymbolicLink(dir.resolve("broken"), dir.resolve("nothing"))

    val byPath = list("$dir").associateBy { it.path() }

    assertTrue(byPath.getValue("$dir/link").isDir())
    assertFalse(byPath.getValue("$dir/broken").isDir(), "a link to nothing is listed, as a file")
    assertEquals(3, byPath.size)
  }

  @Test
  @DisplayName("list goes on after a link that loops or cannot be followed, and lists it as the link that it is")
  fun listGoesOnAfterALinkThatCannotBeFollowed(
    @TempDir dir: Path,
  ) {
    Files.createSymbolicLink(dir.resolve("a_loop1"), dir.resolve("loop2"))
    Files.createSymbolicLink(dir.resolve("loop2"), dir.resolve("a_loop1"))
    Files.createSymbolicLink(
      dir.resolve("b_through_the_loop"),
      java.nio.file.Paths
        .get("a_loop1/x"),
    )
    writeFile(dir.resolve("c_after.txt"), "x")

    assertEquals(listOf("a_loop1", "b_through_the_loop", "c_after.txt", "loop2"), names("$dir"))
  }

  @Test
  @DisplayName("list leaves out an entry that went away while it ran, and lists the others")
  fun listLeavesOutAnEntryThatWentAway(
    @TempDir dir: Path,
  ) {
    for (name in listOf("a", "b", "c")) writeFile(dir.resolve(name), "x")

    val seen = mutableListOf<String>()
    fsys.list("$dir").use { stream ->
      for (info in stream.iterator()) {
        seen += info.path().substringAfterLast('/')
        if (seen.size == 1) Files.delete(dir.resolve("b"))
      }
    }

    assertEquals(listOf("a", "c"), seen)
  }

  @Test
  @DisplayName("a stream that is not read to the end can be closed, and reads no more")
  fun listStopsWhenTheCallerStops(
    @TempDir dir: Path,
  ) {
    for (name in listOf("a", "b", "c")) writeFile(dir.resolve(name), name)

    val first = fsys.list("$dir").use { it.findFirst().get() }

    assertEquals("$dir/a", first.path())
  }

  @Test
  @DisplayName("a file is read as it was written, and a second close is no error")
  fun readsWhatItWrites(
    @TempDir dir: Path,
  ) {
    val out = fsys.openOutputStream("$dir/f.txt")
    out.write("hello ".toByteArray())
    out.write("world".toByteArray())
    out.close()
    out.close()

    assertEquals("hello world", fsys.openInputStream("$dir/f.txt").use { String(it.readAllBytes()) })
  }

  @Test
  @DisplayName("an empty object is written and read")
  fun writesAnEmptyObject(
    @TempDir dir: Path,
  ) {
    writeAll("$dir/empty", "")

    assertEquals(OptionalLong.of(0), fsys.stat("$dir/empty").size())
  }

  @Test
  @DisplayName("reading a missing path or a directory fails, and so does writing below a missing directory or onto one")
  fun openFailures(
    @TempDir dir: Path,
  ) {
    assertThrows(NoSuchFileException::class.java) { fsys.openInputStream("$dir/missing") }
    assertEquals("$dir: Is a directory", assertThrows(FileSystemException::class.java) { fsys.openInputStream("$dir") }.message)
    assertThrows(NoSuchFileException::class.java) { fsys.openOutputStream("$dir/missing/f.txt") }
    assertEquals("$dir: Is a directory", assertThrows(FileSystemException::class.java) { fsys.openOutputStream("$dir") }.message)
  }

  @Test
  @DisplayName("a reader sees the old content until close, and then the new, never a part of it")
  fun writeIsAtomic(
    @TempDir dir: Path,
  ) {
    val target = dir.resolve("f.txt")
    writeFile(target, "old")

    val out = fsys.openOutputStream("$target")
    out.write("new content".toByteArray())
    assertEquals("old", readFile(target), "nothing is committed before close")

    out.close()
    assertEquals("new content", readFile(target))
    assertNoTemporaryFile(dir)
  }

  @Test
  @DisplayName("an aborted write commits nothing, for a file that exists and for one that does not, and a close after it is no error")
  fun abortedWriteCommitsNothing(
    @TempDir dir: Path,
  ) {
    val existing = dir.resolve("existing.txt")
    writeFile(existing, "old")

    for (target in listOf(existing, dir.resolve("fresh.txt"))) {
      val out = fsys.openOutputStream("$target")
      out.write("partial".toByteArray())
      out.abort()
      out.close()
    }

    assertEquals("old", readFile(existing))
    assertFalse(Files.exists(dir.resolve("fresh.txt")))
    assertNoTemporaryFile(dir)
  }

  @Test
  @DisplayName("a write that failed is not committed, and close throws the error of the failed write")
  fun failedWriteIsNotCommitted(
    @TempDir dir: Path,
  ) {
    val target = dir.resolve("f.txt")
    writeFile(target, "old")
    val out = fsys.openOutputStream("$target") as AtomicOutput
    // A write fails once the file under it is closed, as a write to a full disk does.
    out.stream.close()
    val failure = assertThrows(IOException::class.java) { out.write("new".toByteArray()) }

    assertEquals(failure, assertThrows(IOException::class.java) { out.close() }, "close throws the error of the failed write")
    assertEquals("old", readFile(target))
    assertNoTemporaryFile(dir)
  }

  @Test
  @DisplayName("a new file gets the mode that a plain write would give it, and one that exists keeps its mode")
  fun writeModes(
    @TempDir dir: Path,
  ) {
    val plain = Files.createFile(dir.resolve("plain"))
    writeAll("$dir/new", "x")
    assertEquals(Files.getPosixFilePermissions(plain), Files.getPosixFilePermissions(dir.resolve("new")))

    writeFile(dir.resolve("old"), "x")
    Files.setPosixFilePermissions(dir.resolve("old"), PosixFilePermissions.fromString("rw-r-----"))
    writeAll("$dir/old", "y")
    assertEquals(PosixFilePermissions.fromString("rw-r-----"), Files.getPosixFilePermissions(dir.resolve("old")))
    assertEquals("y", readFile(dir.resolve("old")))
  }

  @Test
  @DisplayName("delete removes a file and an empty directory, a tree only with recursive, and a missing path is an error")
  fun delete(
    @TempDir dir: Path,
  ) {
    writeFile(dir.resolve("f.txt"), "x")
    Files.createDirectory(dir.resolve("empty"))
    Files.createDirectories(dir.resolve("tree/sub"))
    writeFile(dir.resolve("tree/sub/f.txt"), "x")

    fsys.delete("$dir/f.txt", false)
    assertFalse(Files.exists(dir.resolve("f.txt")))
    fsys.delete("$dir/empty", false)
    assertFalse(Files.exists(dir.resolve("empty")))

    assertThrows(DirectoryNotEmptyException::class.java) { fsys.delete("$dir/tree", false) }
    assertTrue(Files.isDirectory(dir.resolve("tree")), "a directory with files is kept without recursive")
    fsys.delete("$dir/tree", true)
    assertFalse(Files.exists(dir.resolve("tree")))

    for (recursive in listOf(false, true)) {
      assertThrows(NoSuchFileException::class.java, { fsys.delete("$dir/missing", recursive) }, "recursive $recursive")
    }
  }

  @Test
  @DisplayName("a recursive delete of a link removes the link and not what it points at")
  fun deleteOfALinkKeepsTheTarget(
    @TempDir dir: Path,
  ) {
    Files.createDirectory(dir.resolve("real"))
    writeFile(dir.resolve("real/f"), "x")
    Files.createSymbolicLink(dir.resolve("link"), dir.resolve("real"))

    fsys.delete("$dir/link", true)

    assertFalse(Files.exists(dir.resolve("link"), java.nio.file.LinkOption.NOFOLLOW_LINKS))
    assertEquals("x", readFile(dir.resolve("real/f")))
  }

  @Test
  @DisplayName("mkdir makes the parents, accepts an existing directory with existOk, and refuses a file either way")
  fun mkdir(
    @TempDir dir: Path,
  ) {
    writeFile(dir.resolve("f.txt"), "x")

    fsys.mkdir("$dir/a/b/c", false)
    assertTrue(Files.isDirectory(dir.resolve("a/b/c")))
    fsys.mkdir("$dir/a", true)
    assertThrows(FileAlreadyExistsException::class.java) { fsys.mkdir("$dir/a", false) }
    for (existOk in listOf(false, true)) {
      assertThrows(FileAlreadyExistsException::class.java, { fsys.mkdir("$dir/f.txt", existOk) }, "existOk $existOk")
    }
  }

  @Test
  @DisplayName("the root of the file system always exists, as the root of a container does for an object store")
  fun mkdirOnTheRoot() {
    fsys.mkdir("/", true)
    assertThrows(FileAlreadyExistsException::class.java) { fsys.mkdir("/", false) }
    assertTrue(fsys.stat("/").isDir())
  }

  @Test
  @DisplayName("copy replaces an existing file, leaves the source, and copies a file onto itself intact")
  fun copy(
    @TempDir dir: Path,
  ) {
    val big = "0123456789abcdef".repeat(1 shl 18)
    writeFile(dir.resolve("src.txt"), big)
    writeFile(dir.resolve("old.txt"), "old")

    fsys.copy("$dir/src.txt", "$dir/dst.txt", stoppedNever())
    assertEquals(big, readFile(dir.resolve("dst.txt")))
    assertEquals(big, readFile(dir.resolve("src.txt")), "the source stays")
    fsys.copy("$dir/src.txt", "$dir/old.txt", stoppedNever())
    assertEquals(big, readFile(dir.resolve("old.txt")), "an existing file is replaced")
    fsys.copy("$dir/src.txt", "$dir/src.txt", stoppedNever())
    assertEquals(big, readFile(dir.resolve("src.txt")), "a file copied onto itself is intact")
    assertNoTemporaryFile(dir)
  }

  @Test
  @DisplayName("copy fails for a missing source, a directory, a missing parent and a directory as the destination")
  fun copyFailures(
    @TempDir dir: Path,
  ) {
    writeFile(dir.resolve("src.txt"), "x")
    Files.createDirectory(dir.resolve("d"))

    assertThrows(NoSuchFileException::class.java) { fsys.copy("$dir/missing", "$dir/dst", stoppedNever()) }
    assertFalse(Files.exists(dir.resolve("dst")))
    assertEquals(
      "Cannot copy $dir/d: it is a directory, and the file storage backend takes files only",
      assertThrows(IOException::class.java) { fsys.copy("$dir/d", "$dir/dst", stoppedNever()) }.message,
    )
    assertThrows(NoSuchFileException::class.java) { fsys.copy("$dir/src.txt", "$dir/no/dst", stoppedNever()) }
    assertEquals(
      "$dir/d: Is a directory",
      assertThrows(FileSystemException::class.java) {
        fsys.copy("$dir/src.txt", "$dir/d", stoppedNever())
      }.message,
    )
    assertNoTemporaryFile(dir)
  }

  @Test
  @DisplayName("a copy that the task was asked to stop commits nothing: the destination is as it was")
  fun copyStoppedCommitsNothing(
    @TempDir dir: Path,
  ) {
    writeFile(dir.resolve("src.txt"), "x".repeat(1 shl 20))
    writeFile(dir.resolve("dst.txt"), "old")

    assertEquals(STOPPED_MESSAGE, assertThrows(IOException::class.java) { fsys.copy("$dir/src.txt", "$dir/dst.txt") { true } }.message)
    assertEquals("old", readFile(dir.resolve("dst.txt")))
    assertThrows(IOException::class.java) { fsys.copy("$dir/src.txt", "$dir/fresh.txt") { true } }
    assertFalse(Files.exists(dir.resolve("fresh.txt")))
    assertNoTemporaryFile(dir)
  }

  @Test
  @DisplayName("a copy whose task is stopped after the last read and before the commit commits nothing")
  fun copyStoppedBeforeTheCommitCommitsNothing(
    @TempDir dir: Path,
  ) {
    writeFile(dir.resolve("src.txt"), "payload")
    writeFile(dir.resolve("dst.txt"), "old")
    // The task is asked for each of the two reads, the data and the end, and then before the commit.
    var asked = 0

    assertThrows(IOException::class.java) { fsys.copy("$dir/src.txt", "$dir/dst.txt") { ++asked > 2 } }

    assertEquals(3, asked)
    assertEquals("old", readFile(dir.resolve("dst.txt")))
    assertNoTemporaryFile(dir)
  }

  @Test
  @DisplayName("a copy moves a file in chunks of 1 MiB, with a check for a stopped task before each")
  fun copyChecksBeforeEachChunk(
    @TempDir dir: Path,
  ) {
    writeFile(dir.resolve("src.txt"), "x".repeat(3 * (1 shl 20) + 1))
    var asked = 0

    fsys.copy("$dir/src.txt", "$dir/dst.txt") { asked++ >= 0 && false }

    // Four reads of data, one that finds the end, and the check before the commit.
    assertEquals(6, asked)
  }

  @Test
  @DisplayName("move renames a file, replaces an existing one, and leaves nothing at the source")
  fun move(
    @TempDir dir: Path,
  ) {
    writeFile(dir.resolve("src.txt"), "payload")
    writeFile(dir.resolve("old.txt"), "old")

    fsys.move("$dir/src.txt", "$dir/dst.txt", stoppedNever())
    assertEquals("payload", readFile(dir.resolve("dst.txt")))
    assertFalse(Files.exists(dir.resolve("src.txt")))
    fsys.move("$dir/dst.txt", "$dir/old.txt", stoppedNever())
    assertEquals("payload", readFile(dir.resolve("old.txt")), "an existing file is replaced")
  }

  @Test
  @DisplayName("move fails for a missing source and a directory, and leaves the directory")
  fun moveFailures(
    @TempDir dir: Path,
  ) {
    Files.createDirectory(dir.resolve("d"))

    assertThrows(NoSuchFileException::class.java) { fsys.move("$dir/missing", "$dir/dst", stoppedNever()) }
    assertEquals(
      "Cannot move $dir/d: it is a directory, and the file storage backend takes files only",
      assertThrows(IOException::class.java) { fsys.move("$dir/d", "$dir/dst", stoppedNever()) }.message,
    )
    assertTrue(Files.isDirectory(dir.resolve("d")))
  }

  @Test
  @DisplayName("a move between two disks cannot be renamed, so the file is copied and the original removed")
  fun moveAcrossDisks(
    @TempDir dir: Path,
  ) {
    writeFile(dir.resolve("src.txt"), "payload")
    var renames = 0
    LocalFileSystem.rename = { _, _ ->
      renames++
      throw AtomicMoveNotSupportedException("a", "b", "Invalid cross-device link")
    }
    try {
      fsys.move("$dir/src.txt", "$dir/dst.txt", stoppedNever())
    } finally {
      LocalFileSystem.rename = { from, to -> Files.move(from, to, java.nio.file.StandardCopyOption.ATOMIC_MOVE) }
    }

    assertEquals(1, renames)
    assertEquals("payload", readFile(dir.resolve("dst.txt")))
    assertFalse(Files.exists(dir.resolve("src.txt")))
  }

  @Test
  @DisplayName("the source stays when the copy of a move across disks fails")
  fun moveAcrossDisksKeepsTheSourceWhenTheCopyFails(
    @TempDir dir: Path,
  ) {
    writeFile(dir.resolve("src.txt"), "payload")
    LocalFileSystem.rename = { _, _ -> throw AtomicMoveNotSupportedException("a", "b", "Invalid cross-device link") }
    try {
      assertThrows(NoSuchFileException::class.java) { fsys.move("$dir/src.txt", "$dir/no/dst.txt", stoppedNever()) }
    } finally {
      LocalFileSystem.rename = { from, to -> Files.move(from, to, java.nio.file.StandardCopyOption.ATOMIC_MOVE) }
    }

    assertEquals("payload", readFile(dir.resolve("src.txt")))
  }

  @Test
  @DisplayName("the key of a path is handed to the disk as written, so a .. walks up as it would for any file")
  fun handsDotDotToTheDisk(
    @TempDir dir: Path,
  ) {
    Files.createDirectory(dir.resolve("sub"))

    writeAll("$dir/sub/../f.txt", "x")

    assertTrue(Files.exists(dir.resolve("f.txt")))
  }

  @Test
  @DisplayName("a write to a link reaches the file that the link points at, and the link stays; a link to nothing creates its target")
  fun writesThroughALink(
    @TempDir dir: Path,
  ) {
    writeFile(dir.resolve("real"), "old")
    Files.createSymbolicLink(dir.resolve("link"), dir.resolve("real"))
    Files.createSymbolicLink(
      dir.resolve("relative"),
      java.nio.file.Paths
        .get("real"),
    )
    Files.createSymbolicLink(dir.resolve("chain"), dir.resolve("link"))
    Files.createSymbolicLink(dir.resolve("dangling"), dir.resolve("nowhere"))

    for (name in listOf("link", "relative", "chain")) {
      writeAll("$dir/$name", "new via $name")

      assertEquals("new via $name", readFile(dir.resolve("real")), name)
      assertTrue(Files.isSymbolicLink(dir.resolve(name)), "$name is still a link")
    }
    writeAll("$dir/dangling", "created")
    assertEquals("created", readFile(dir.resolve("nowhere")))
    assertTrue(Files.isSymbolicLink(dir.resolve("dangling")))
    assertNoTemporaryFile(dir)
  }

  @Test
  @DisplayName("a link that loops cannot be written, and the error names the path that the author wrote")
  fun writeThroughALoopingLinkFails(
    @TempDir dir: Path,
  ) {
    Files.createSymbolicLink(dir.resolve("a"), dir.resolve("b"))
    Files.createSymbolicLink(dir.resolve("b"), dir.resolve("a"))

    val error = assertThrows(FileSystemException::class.java) { fsys.openOutputStream("$dir/a") }

    assertEquals("$dir/a: Too many levels of symbolic links", error.message)
    assertNoTemporaryFile(dir)
  }

  @Test
  @DisplayName("a write through a link to a file that the task may not write is refused naming the author's path")
  fun writeThroughALinkNamesThePathOfTheAuthor(
    @TempDir dir: Path,
  ) {
    assumeFalse(runsAsRoot(), "root may write any file")
    writeFile(dir.resolve("readonly.txt"), "x")
    Files.setPosixFilePermissions(dir.resolve("readonly.txt"), PosixFilePermissions.fromString("r--r--r--"))
    Files.createSymbolicLink(dir.resolve("link"), dir.resolve("readonly.txt"))

    val error = assertThrows(AccessDeniedException::class.java) { fsys.openOutputStream("$dir/link") }

    assertEquals("$dir/link", error.file)
    assertEquals("x", readFile(dir.resolve("readonly.txt")))
  }

  @Test
  @DisplayName("the disk resolves .. after a link to a directory as the parent of what the link points at")
  fun writeResolvesDotDotAfterALinkToADirectoryAsTheDiskDoes(
    @TempDir dir: Path,
  ) {
    Files.createDirectories(dir.resolve("real/inner"))
    Files.createSymbolicLink(dir.resolve("sub"), dir.resolve("real/inner"))
    writeFile(dir.resolve("real/target"), "old")
    writeFile(dir.resolve("target"), "not this one")
    Files.createSymbolicLink(
      dir.resolve("real/link"),
      java.nio.file.Paths
        .get("target"),
    )

    // sub/.. is real, not dir, so real/link is the link and it points at real/target.
    writeAll("$dir/sub/../link", "new")

    assertEquals("new", readFile(dir.resolve("real/target")))
    assertEquals("not this one", readFile(dir.resolve("target")))
    assertTrue(Files.isSymbolicLink(dir.resolve("real/link")), "the link is still a link")
    assertNoTemporaryFile(dir)
    assertNoTemporaryFile(dir.resolve("real"))
  }

  @Test
  @DisplayName("a file that the task may not write is refused, and keeps its content and mode")
  fun writeRefusesAFileThatIsNotWritable(
    @TempDir dir: Path,
  ) {
    assumeFalse(runsAsRoot(), "root may write a read-only file, as in Python")
    writeFile(dir.resolve("ro"), "old")
    Files.setPosixFilePermissions(dir.resolve("ro"), PosixFilePermissions.fromString("r--r--r--"))
    Files.createSymbolicLink(dir.resolve("link"), dir.resolve("ro"))

    for (name in listOf("ro", "link")) {
      assertThrows(AccessDeniedException::class.java, { fsys.openOutputStream("$dir/$name") }, name)
      assertEquals("old", readFile(dir.resolve("ro")), name)
    }
    assertEquals(PosixFilePermissions.fromString("r--r--r--"), Files.getPosixFilePermissions(dir.resolve("ro")))
    assertNoTemporaryFile(dir)
  }

  @Test
  @DisplayName("a very long name is written, and a directory that cannot be written is an error that names the target")
  fun writeOfAVeryLongNameAndOfADirectoryThatCannotBeWritten(
    @TempDir dir: Path,
  ) {
    for (name in listOf("a".repeat(250), "é".repeat(120))) {
      writeAll("$dir/$name", "x")

      assertEquals("x", readFile(dir.resolve(name)), "${name.toByteArray().size} bytes")
    }
    assertNoTemporaryFile(dir)

    assumeFalse(runsAsRoot())
    Files.createDirectory(dir.resolve("locked"), PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("r-xr-xr-x")))
    try {
      val error = assertThrows(AccessDeniedException::class.java) { fsys.openOutputStream("$dir/locked/target.txt") }
      assertEquals("$dir/locked/target.txt", error.file, "the error names the target")
    } finally {
      Files.setPosixFilePermissions(dir.resolve("locked"), PosixFilePermissions.fromString("rwxr-xr-x"))
    }
  }

  private fun mkfifo(path: Path) {
    val process = ProcessBuilder("mkfifo", path.toString()).start()
    assertTrue(process.waitFor(10, TimeUnit.SECONDS) && process.exitValue() == 0, "mkfifo")
  }

  /** A reader of a pipe that does not block when the pipe is empty: the channel is open for reading and writing. */
  private fun holdPipe(pipe: Path) =
    java.nio.channels.FileChannel
      .open(pipe, java.nio.file.StandardOpenOption.READ, java.nio.file.StandardOpenOption.WRITE)

  private fun readPipe(
    channel: java.nio.channels.FileChannel,
    bytes: Int,
  ): String {
    val buffer = java.nio.ByteBuffer.allocate(bytes)
    while (buffer.hasRemaining()) channel.read(buffer)
    return String(buffer.array())
  }

  @Test
  @Timeout(30)
  @DisplayName("a path that exists and is not a regular file is written in place, not replaced by a regular file")
  fun writesInPlaceToAFileThatIsNotRegular(
    @TempDir dir: Path,
  ) {
    val pipe = dir.resolve("pipe")
    mkfifo(pipe)
    holdPipe(pipe).use { reader ->
      writeAll("$pipe", "through the pipe")

      assertEquals("through the pipe", readPipe(reader, "through the pipe".length))
      assertTrue(Files.readAttributes(pipe, java.nio.file.attribute.BasicFileAttributes::class.java).isOther, "the pipe was not replaced")
    }
    assertNoTemporaryFile(dir)

    writeAll("/dev/null", "discarded")
    assertTrue(
      Files
        .readAttributes(
          java.nio.file.Paths
            .get("/dev/null"),
          java.nio.file.attribute.BasicFileAttributes::class.java,
        ).isOther,
    )

    Files.createSymbolicLink(
      dir.resolve("null"),
      java.nio.file.Paths
        .get("/dev/null"),
    )
    writeAll("$dir/null", "discarded")
    assertTrue(Files.isSymbolicLink(dir.resolve("null")))
    assertNoTemporaryFile(dir)
  }

  @Test
  @Timeout(30)
  @DisplayName("an abort of a write in place leaves what was written, and a second abort does nothing")
  fun abortOfAnInPlaceWriteLeavesWhatWasWritten(
    @TempDir dir: Path,
  ) {
    val pipe = dir.resolve("abortpipe")
    mkfifo(pipe)
    holdPipe(pipe).use { reader ->
      val out = fsys.openOutputStream("$pipe")
      out.write("partial".toByteArray())

      out.abort()

      assertEquals("partial", readPipe(reader, "partial".length))
      out.abort()
    }
  }

  @Test
  @DisplayName("a close that fails removes the temporary file and throws the error, and a second close does nothing")
  fun closeThatFailsRemovesTheTemporaryFile(
    @TempDir dir: Path,
  ) {
    // Chmod: the temporary file is gone, so giving a replaced file its mode back fails.
    writeFile(dir.resolve("target"), "old")
    val chmod = fsys.openOutputStream("$dir/target") as AtomicOutput
    Files.delete(chmod.temp)
    val chmodError = assertThrows(NoSuchFileException::class.java) { chmod.close() }
    assertEquals("$dir/target", chmodError.file, "the error names the path of the author, not the temporary file")
    assertFalse(Files.exists(chmod.temp))
    chmod.close()

    // Rename: a directory now stands where the file is to go.
    Files.delete(dir.resolve("target"))
    val rename = fsys.openOutputStream("$dir/target") as AtomicOutput
    Files.createDirectories(dir.resolve("target/full"))
    val renameError = assertThrows(FileSystemException::class.java) { rename.close() }
    assertEquals("$dir/target", renameError.file, "the error names the path of the author, not the temporary file")
    assertFalse(renameError.message!!.contains(".tmp"), renameError.message)
    assertNull(renameError.otherFile, "the error has no second path, which the text would write as `x -> x`")
    assertFalse(renameError.message!!.contains(" -> "), renameError.message)
    assertFalse(Files.exists(rename.temp), "the temporary file is removed")
    assertNoTemporaryFile(dir)
    rename.close()
  }

  @Test
  @DisplayName("abort twice is no error, and it throws the error of removing the temporary file")
  fun abortIsIdempotentAndThrowsItsError(
    @TempDir dir: Path,
  ) {
    val first = fsys.openOutputStream("$dir/f")
    first.abort()
    first.abort()
    assertNoTemporaryFile(dir)

    val second = fsys.openOutputStream("$dir/g") as AtomicOutput
    Files.delete(second.temp)

    assertThrows(NoSuchFileException::class.java) { second.abort() }
    second.abort()
  }

  @Test
  @DisplayName("the file backend ignores the connection and takes no storage option, naming the first in key order")
  fun ignoresTheConnectionAndRefusesOptions() {
    val client = storageTestClient()

    assertEquals(LocalFileSystem, FileBackend.fileSystem(client, "anything", emptyMap()))
    assertEquals(
      "The file storage backend takes no storage options, but the path has \"a\"",
      assertThrows(IOException::class.java) { FileBackend.fileSystem(client, "", mapOf("b" to 1, "a" to 2)) }.message,
    )
    assertTrue(FileBackend.ignoresConnId())
    assertEquals(setOf("file", "local"), FileBackend.schemes())
  }

  @Test
  @DisplayName("two paths are one object when they are two names of one file, and a path that is not there is none")
  fun sameObject(
    @TempDir dir: Path,
  ) {
    writeFile(dir.resolve("f"), "x")
    Files.createSymbolicLink(dir.resolve("link"), dir.resolve("f"))
    Files.createLink(dir.resolve("hard"), dir.resolve("f"))
    writeFile(dir.resolve("other"), "x")

    assertTrue(fsys.sameObject("$dir/f", "$dir/link"))
    assertTrue(fsys.sameObject("$dir/f", "$dir/hard"))
    assertTrue(fsys.sameObject("$dir/f", "$dir//f"))
    assertFalse(fsys.sameObject("$dir/f", "$dir/other"))
    assertFalse(fsys.sameObject("$dir/missing", "$dir//missing"), "a path that is not there is no object")
  }

  @Test
  @DisplayName("permissions of a file that is replaced are set on the new one before it is renamed over")
  fun permissionsAreKept(
    @TempDir dir: Path,
  ) {
    writeFile(dir.resolve("f"), "x")
    val mode = setOf(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE)
    Files.setPosixFilePermissions(dir.resolve("f"), mode)

    writeAll("$dir/f", "y")

    assertEquals(mode, Files.getPosixFilePermissions(dir.resolve("f")))
  }
}
