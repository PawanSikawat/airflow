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

// "native" is a Java keyword, so the native Dags live in "nativedag".
package org.apache.airflow.e2e.nativedag;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.airflow.e2e.NativeBundleBuilder.QUEUE;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.management.ManagementFactory;
import java.math.BigInteger;
import java.nio.file.NoSuchFileException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;
import org.apache.airflow.sdk.*;

/**
 * Passes {@link ObjectStoragePath} values between tasks, reads and writes files, and fails on a scheme that no backend
 * serves. The worker of the e2e stack is one container, so a Python task and a Java task see the same files. The
 * end-to-end test asserts the whole value of each task. {@code largeCopy} reads the memory of the thread, which a task
 * of your own has no reason to do, so it is not an example to copy.
 */
@Airflow.Dag(
    id = "java_object_storage",
    catchup = false,
    queue = QUEUE,
    tags = {"java-sdk", "native", "e2e", "object-storage"})
public class ObjectStorageDag {
  static final String ROOT = "file:///tmp/java_object_storage";

  /** What a run ID may hold but a directory name should not: a colon and a plus, for one. */
  private static final Pattern UNSAFE_IN_PATH = Pattern.compile("[^A-Za-z0-9._-]");

  /** The name of the directory of the Dag run with this run ID. */
  static String runDirName(String runId) {
    return UNSAFE_IN_PATH.matcher(runId).replaceAll("_");
  }

  /** The directory of one Dag run, so that a rerun does not read what an earlier run left. */
  static ObjectStoragePath workDir(Context context) {
    return ObjectStoragePath.of(ROOT).resolve(runDirName(context.dagRun.runId));
  }

  /** Writes a file and returns its path, which Airflow stores as the ObjectStoragePath that Python writes. */
  @Airflow.Task(id = "makePath")
  public ObjectStoragePath makePath(Context context, Client client) throws IOException {
    var dir = workDir(context);
    dir.mkdir(client, true);
    var path = dir.resolve("data.txt");
    path.writeBytes(context, client, "hello from java".getBytes(UTF_8));
    return path;
  }

  /** Takes the path that makePath returned, and reads what it names. */
  @Airflow.Task(id = "readPath")
  public Map<String, Object> readPath(ObjectStoragePath source, Context context, Client client)
      throws IOException {
    var content = source.readBytes(context, client);
    var info = source.stat(client);
    var report = new LinkedHashMap<String, Object>();
    report.put("path", source.toString());
    report.put("name", source.name());
    report.put("parent", source.parent().toString());
    report.put("content", new String(content, UTF_8));
    report.put("size", info.size().getAsLong());
    return report;
  }

  /** Reads the path of makePath with the class, as a task that is written against the interface does. */
  @Airflow.Task(id = "typedRead")
  public Map<String, Object> typedRead(Context context, Client client) throws IOException {
    var dagId = context.dagRun.dagId;
    var path = client.getXCom(ObjectStoragePath.class, "return_value", dagId, "makePath");
    var untyped = client.getXCom("return_value", dagId, "makePath");
    var report = new LinkedHashMap<String, Object>();
    report.put("name", path.name());
    report.put("content", new String(path.readBytes(context, client), UTF_8));
    report.put("untyped_is_map", untyped instanceof Map);
    return report;
  }

  /** Takes the literal path of the Dag and returns its parts. */
  @Airflow.Task(id = "describePath")
  public Map<String, Object> describePath(ObjectStoragePath path) {
    var report = new LinkedHashMap<String, Object>();
    report.put("path", path.toString());
    report.put("protocol", path.protocol());
    report.put("conn_id", path.connId().orElse(null));
    report.put("container", path.container());
    report.put("key", path.key());
    report.put("options", path.storageOptions());
    return report;
  }

  /** Returns paths in a list and a map, which Airflow stores as one value with an envelope at each place. */
  @Airflow.Task(id = "nestedPaths")
  public Map<String, Object> nestedPaths() {
    var report = new LinkedHashMap<String, Object>();
    report.put("primary", ObjectStoragePath.of("s3://c@b/a", null, Map.of("n", 1)));
    report.put(
        "many",
        List.of(
            ObjectStoragePath.of("gs://b/x/"),
            ObjectStoragePath.of("/tmp/y"),
            // With a connection Python writes the path without the slash at its end.
            ObjectStoragePath.of("gs://c@b/x/")));
    report.put("by_name", Map.of("k", ObjectStoragePath.of("file:///tmp/z")));
    report.put("missing", null);
    return report;
  }

  private static List<String> names(ObjectStoragePath dir, Client client) throws IOException {
    var names = new ArrayList<String>();
    try (var children = dir.list(client)) {
      children.forEach(child -> names.add(child.name()));
    }
    return names;
  }

  /** Runs every method on the file backend, and returns what each saw. */
  @Airflow.Task(id = "fileOperations")
  public Map<String, Object> fileOperations(Context context, Client client) throws IOException {
    var dir = workDir(context).resolve("ops");
    dir.mkdir(client, true);
    dir.resolve("a.txt").writeBytes(context, client, "alpha".getBytes(UTF_8));
    dir.resolve("b.txt").writeBytes(context, client, "beta".getBytes(UTF_8));
    // A retry writes the same file again.
    dir.resolve("a.txt").writeBytes(context, client, "alpha".getBytes(UTF_8));
    var before = names(dir, client);
    dir.resolve("a.txt").copyTo(context, client, dir.resolve("c.txt"));
    dir.resolve("b.txt").moveTo(context, client, dir.resolve("d.txt"));
    dir.resolve("a.txt").delete(client, false);
    var after = names(dir, client);
    var contents = new TreeMap<String, String>();
    for (var name : after) {
      contents.put(name, new String(dir.resolve(name).readBytes(context, client), UTF_8));
    }
    var report = new LinkedHashMap<String, Object>();
    report.put("before", before);
    report.put("after", after);
    report.put("contents", contents);
    report.put("copy_exists", dir.resolve("c.txt").exists(client));
    report.put("moved_source_exists", dir.resolve("b.txt").exists(client));
    return report;
  }

  /** Reads a file that is not there, and shows which error is the one to test for. */
  @Airflow.Task(id = "missingFile")
  public Map<String, Object> missingFile(Context context, Client client) {
    var missing = workDir(context).resolve("no", "such.txt");
    var report = new LinkedHashMap<String, Object>();
    report.put("read_is_not_exist", failsWith(() -> missing.readBytes(context, client)));
    report.put("stat_is_not_exist", failsWith(() -> missing.stat(client)));
    boolean exists = false;
    boolean existsFailed = false;
    try {
      exists = missing.exists(client);
    } catch (IOException e) {
      existsFailed = true;
    }
    report.put("exists", exists);
    report.put("exists_error", existsFailed);
    return report;
  }

  private interface IoCall {
    void run() throws IOException;
  }

  private static boolean failsWith(IoCall call) {
    try {
      call.run();
      return false;
    } catch (NoSuchFileException e) {
      return true;
    } catch (IOException e) {
      return false;
    }
  }

  /** Writes to a scheme that this build does not serve, and returns the error. */
  @Airflow.Task(id = "missingBackend")
  public Map<String, Object> missingBackend(Context context, Client client) throws IOException {
    try {
      ObjectStoragePath.of("s3://aws_default@bucket/key")
          .writeBytes(context, client, "x".getBytes(UTF_8));
    } catch (NoStorageBackendException e) {
      var report = new LinkedHashMap<String, Object>();
      report.put("is_no_backend", true);
      report.put("scheme", e.scheme());
      report.put("message", e.getMessage());
      return report;
    }
    throw new IllegalStateException("writing to an s3 path succeeded");
  }

  private static final int CHUNKS = 64;
  private static final int CHUNK_SIZE = 1 << 20;

  /**
   * Writes 64 MiB, then copies it to a path on the same connection and to one on another connection, and returns the
   * checksums of the three files and how much the task thread allocated on the heap, which is a few chunks when
   * nothing holds the file: a copy that read the whole file would allocate it at least once. The file backend serves
   * both copies, and a task cannot tell which of the two branches of copyTo ran: the unit tests of the SDK prove that
   * the second streams through the task, in 1 MiB chunks. The 64 MiB are removed when the task ends.
   */
  @Airflow.Task(id = "largeCopy")
  public Map<String, Object> largeCopy(Context context, Client client)
      throws IOException, NoSuchAlgorithmException {
    var dir = workDir(context).resolve("large");
    dir.mkdir(client, true);
    try {
      var threads = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
      long before = threads.getThreadAllocatedBytes(Thread.currentThread().getId());

      var source = dir.resolve("source.bin");
      var expected = MessageDigest.getInstance("SHA-256");
      try (OutputStream out = source.openOutputStream(context, client)) {
        var chunk = new byte[CHUNK_SIZE];
        for (int i = 0; i < CHUNKS; i++) {
          for (int j = 0; j < chunk.length; j++) {
            chunk[j] = (byte) (i + j);
          }
          expected.update(chunk);
          out.write(chunk);
        }
      }
      var nativeCopy = dir.resolve("native.bin");
      source.copyTo(context, client, nativeCopy);
      var otherConnection =
          ObjectStoragePath.of(dir.toString(), "streamed", null).resolve("streamed.bin");
      source.copyTo(context, client, otherConnection);

      var checksums = new LinkedHashMap<String, String>();
      checksums.put("expected", hex(expected));
      checksums.put("source", checksum(context, client, source));
      checksums.put("native", checksum(context, client, nativeCopy));
      checksums.put("streamed", checksum(context, client, otherConnection));
      long after = threads.getThreadAllocatedBytes(Thread.currentThread().getId());
      var report = new LinkedHashMap<String, Object>();
      report.put("bytes", (long) CHUNKS * CHUNK_SIZE);
      report.put("checksums", checksums);
      report.put("allocated_mb", (after - before) >> 20);
      return report;
    } finally {
      dir.delete(client, true);
    }
  }

  private static String hex(MessageDigest digest) {
    return String.format("%064x", new BigInteger(1, digest.digest()));
  }

  private static String checksum(Context context, Client client, ObjectStoragePath path)
      throws IOException, NoSuchAlgorithmException {
    var digest = MessageDigest.getInstance("SHA-256");
    var buffer = new byte[CHUNK_SIZE];
    try (InputStream in = path.openInputStream(context, client)) {
      for (int read; (read = in.read(buffer)) >= 0; ) {
        digest.update(buffer, 0, read);
      }
    }
    return hex(digest);
  }

  @Airflow.Deps
  static class Wiring implements ObjectStorageDagDeps {
    void depends() {
      var made = makePath();
      readPath(made);
      typedRead().after(made);
      // A path that the Dag builds, which no store has: it travels as a literal and is never read.
      describePath(
          lit(
              ObjectStoragePath.of(
                  "s3://aws_default@bucket/some/key", null, Map.of("anon", true))));
      nestedPaths();
      fileOperations();
      missingFile();
      missingBackend();
      largeCopy();
    }
  }
}
