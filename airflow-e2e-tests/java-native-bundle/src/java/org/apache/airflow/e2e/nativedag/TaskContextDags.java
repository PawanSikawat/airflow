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

import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.airflow.sdk.*;

/**
 * Native Java Dags that report what the task context holds, for a test to compare with what the
 * REST API says about the run: {@code java_native_task_context_e2e} (the whole context), {@code
 * java_native_task_context_retry_e2e} (a task that sets the Dag run note on a try that fails),
 * {@code java_native_previous_run_e2e} (a task that reads the previous successful Dag run) and
 * {@code java_native_dag_run_note_e2e} (a task that sets, removes or over-fills the note).
 */
public class TaskContextDags {
  /** An RFC 3339 string in UTC, or null, so that the JSON value is null for no time. */
  static String format(OffsetDateTime time) {
    return time == null
        ? null
        : time.withOffsetSameInstant(ZoneOffset.UTC).format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
  }

  /** Reports the task instance and the Dag run as plain values. The times are RFC 3339 strings. */
  public static class ReportContext implements Task {
    @Override
    public void execute(Context context, Client client) {
      var ti = context.ti;
      var dagRun = ti.getDagRun();
      var tiReport = new LinkedHashMap<String, Object>();
      tiReport.put("task_id", ti.taskId);
      // Airflow sends -1 for a task that is not mapped.
      tiReport.put("map_index", ti.mapIndex == null || ti.mapIndex < 0 ? null : ti.mapIndex);
      tiReport.put("try_number", ti.tryNumber);
      tiReport.put("max_tries", ti.getMaxTries());
      tiReport.put("start_date", format(ti.getStartDate()));
      // context.dagRun and context.ti.getDagRun() are one Dag run.
      tiReport.put("dag_run_is_actx_dag_run", dagRun == context.dagRun);
      var runReport = new LinkedHashMap<String, Object>();
      runReport.put("dag_id", dagRun.dagId);
      runReport.put("run_id", dagRun.runId);
      runReport.put(
          "run_type",
          dagRun.runType == null ? null : dagRun.runType.name().toLowerCase(Locale.ROOT));
      runReport.put("run_after", format(dagRun.runAfter));
      runReport.put("logical_date", format(dagRun.logicalDate));
      runReport.put("data_interval_start", format(dagRun.dataIntervalStart));
      runReport.put("data_interval_end", format(dagRun.dataIntervalEnd));
      runReport.put("conf", dagRun.conf);
      runReport.put("start_date", format(dagRun.getStartDate()));
      runReport.put("clear_number", dagRun.getClearNumber());
      runReport.put("partition_key", dagRun.getPartitionKey());
      runReport.put("partition_date", format(dagRun.getPartitionDate()));
      runReport.put("triggering_user_name", dagRun.getTriggeringUserName());
      runReport.put("note", dagRun.getNote());
      var report = new LinkedHashMap<String, Object>();
      report.put("ti", tiReport);
      report.put("dag_run", runReport);
      client.setXCom(report);
    }
  }

  /**
   * Sets the note on each try, to say what the try started with, and fails the first. DagRun.note
   * is the note as the try started, so the read after the update shows the note from before it, and
   * the second try shows what the first set. The note is the only thing that carries a try's
   * evidence to the next: Airflow clears a task instance's XComs when it starts a try.
   */
  public static class Retried implements Task {
    @Override
    public void execute(Context context, Client client) {
      var ti = context.ti;
      var atStart = context.dagRun.getNote();
      client.updateDagRunNote("try " + ti.tryNumber + " started with: " + atStart);
      var seen = new LinkedHashMap<String, Object>();
      seen.put("try_number", ti.tryNumber);
      seen.put("max_tries", ti.getMaxTries());
      seen.put("note_at_start", atStart);
      seen.put("note_after_update", context.dagRun.getNote());
      if (ti.tryNumber == 1) {
        throw new IllegalStateException("the first try fails, to be retried");
      }
      client.setXCom(seen);
    }
  }

  /** Fails when the run's conf says so, and otherwise reports the previous successful Dag run. */
  public static class Previous implements Task {
    @Override
    public void execute(Context context, Client client) {
      if (Boolean.TRUE.equals(context.dagRun.conf.get("fail"))) {
        throw new IllegalStateException("this run is told to fail");
      }
      var previous = client.getPreviousSuccessfulDagRun();
      var report = new LinkedHashMap<String, Object>();
      report.put("found", previous != null);
      if (previous != null) {
        report.put("data_interval_start", format(previous.dataIntervalStart));
        report.put("data_interval_end", format(previous.dataIntervalEnd));
        report.put("start_date", format(previous.startDate));
        report.put("end_date", format(previous.endDate));
      }
      client.setXCom(report);
    }
  }

  /**
   * Sets, replaces or removes the Dag run note as the run's conf says: {@code note} is the note to
   * set, and {@code long} is a number of characters for a note of that length, which is refused
   * above 1000.
   */
  public static class UpdateNote implements Task {
    @Override
    public void execute(Context context, Client client) {
      var conf = context.dagRun.conf;
      var count = conf.get("long");
      var note = conf.get("note");
      if (count instanceof Number && ((Number) count).intValue() > 0) {
        client.updateDagRunNote("x".repeat(((Number) count).intValue()));
      } else if (note instanceof String) {
        client.updateDagRunNote((String) note);
      } else {
        throw new IllegalStateException("the conf needs \"note\" or \"long\"");
      }
    }
  }

  private static DagDef dag(String id) {
    return new DagDef(id)
        .config("catchup", false)
        .config("tags", List.of("java-sdk", "native", "e2e"))
        .config("queue", QUEUE);
  }

  public static List<DagDef> build() {
    var context = dag("java_native_task_context_e2e");
    context.task("report_context", ReportContext.class);
    var retry = dag("java_native_task_context_retry_e2e");
    retry
        .task("retried", Retried.class)
        .config("retries", 1)
        .config("retry_delay", Duration.ofSeconds(5));
    var previous = dag("java_native_previous_run_e2e");
    previous.task("previous", Previous.class);
    var note = dag("java_native_dag_run_note_e2e");
    note.task("update_note", UpdateNote.class);
    return List.of(context, retry, previous, note);
  }
}
