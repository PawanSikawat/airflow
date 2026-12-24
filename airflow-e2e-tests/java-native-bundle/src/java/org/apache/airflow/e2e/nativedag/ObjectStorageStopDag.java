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

import static org.apache.airflow.e2e.NativeBundleBuilder.QUEUE;

import java.io.IOException;
import java.io.OutputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import org.apache.airflow.sdk.*;

/**
 * {@code java_object_storage_stop} writes a file slowly, until someone marks its task instance failed. The write is
 * stopped with the task, so the target is never committed, and no temporary file is left. The tasks set Variables as
 * markers for the test, which a task of your own has no reason to do, so they are not an example to copy.
 */
public class ObjectStorageStopDag {
  static final String DAG_ID = "java_object_storage_stop";

  /** How long {@link CheckNothingCommitted} waits for {@link SlowWrite} to end its write, and how often it looks. */
  static final Duration WAIT = Duration.ofMinutes(2);

  static final Duration POLL = Duration.ofMillis(500);

  private static final int CHUNK_SIZE = 1 << 20;

  /** Names a Variable that {@link SlowWrite} sets for the Dag run of the context. */
  static String marker(Context context, String what) {
    return "java_object_storage_slow_"
        + what
        + "_"
        + ObjectStorageDag.runDirName(context.dagRun.runId);
  }

  static ObjectStoragePath slowDir(Context context) {
    return ObjectStorageDag.workDir(context).resolve("slow");
  }

  /**
   * Writes 1 MiB every 200 ms for ten minutes, after telling the test that it has started. It is a {@link
   * StoppableTask}, so the streams of a path see the stop request. When the write is stopped it discards it, and then
   * records in a Variable that it has, so that the task after it reads the directory once the write is over, and not
   * while the stop is on its way.
   */
  public static class SlowWrite implements StoppableTask {
    @Override
    public void execute(Context context, Client client) throws Exception {
      var dir = slowDir(context);
      dir.mkdir(client, true);
      var chunk = new byte[CHUNK_SIZE];
      var out = dir.resolve("target.bin").openOutputStream(context, client);
      try {
        for (int i = 0; i < 3000; i++) {
          try {
            out.write(chunk);
          } catch (IOException stopped) {
            discard(out);
            client.setVariable(marker(context, "ended"), "ended", "");
            throw new IllegalStateException(
                "stopped after " + i + " chunks: " + stopped.getMessage(), stopped);
          }
          if (i == 2) {
            client.setVariable(marker(context, "started"), "started", "");
          }
          Thread.sleep(200);
        }
      } finally {
        // A write that was not stopped is committed here, and one that was stopped has been closed.
        out.close();
      }
    }

    /** Closes a stream whose write failed: that discards the write, and the close then says the write failed. */
    private static void discard(OutputStream out) {
      try {
        out.close();
      } catch (IOException failedEarlier) {
        // The error that stopped the write is the one that is thrown.
      }
    }

    /** The streams ask the context, so there is nothing to do here. */
    @Override
    public void onKill(Context context) {}
  }

  /** Runs after the slow write was stopped, and returns what it left behind. */
  public static class CheckNothingCommitted implements Task {
    @Override
    public void execute(Context context, Client client) throws Exception {
      // Marking the task instance failed reaches the worker at its next heartbeat, and this task is
      // queued at once.
      // Wait until SlowWrite says that its write is over. A SlowWrite that was killed never sets
      // the marker, and
      // the wait then fails the check, so that a hard kill cannot pass as a clean stop.
      var ended = marker(context, "ended");
      var deadline = System.nanoTime() + WAIT.toNanos();
      while (!"ended".equals(client.getVariable(ended))) {
        if (System.nanoTime() > deadline) {
          throw new IllegalStateException("SlowWrite did not end its write within " + WAIT);
        }
        Thread.sleep(POLL.toMillis());
      }
      var dir = slowDir(context);
      var target = dir.resolve("target.bin").exists(client);
      var left = new ArrayList<String>();
      try (var children = dir.list(client)) {
        children.forEach(child -> left.add(child.name()));
      }
      Collections.sort(left);
      // The two markers have done their work, and a Variable outlives the run.
      for (var what : List.of("started", "ended")) {
        client.deleteVariable(marker(context, what));
      }
      var report = new LinkedHashMap<String, Object>();
      report.put("write_ended", true);
      report.put("target_exists", target);
      report.put("left", left);
      report.put("temporary", left.stream().anyMatch(name -> name.endsWith(".tmp")));
      client.setXCom(report);
    }
  }

  public static DagDef build() {
    var dag =
        new DagDef(DAG_ID)
            .config("catchup", false)
            .config("tags", List.of("java-sdk", "native", "e2e", "object-storage"))
            .config("queue", QUEUE);
    var slow = dag.task("slowWrite", SlowWrite.class);
    dag.task("checkNothingCommitted", CheckNothingCommitted.class)
        .config("trigger_rule", "all_done")
        .after(slow);
    return dag;
  }
}
