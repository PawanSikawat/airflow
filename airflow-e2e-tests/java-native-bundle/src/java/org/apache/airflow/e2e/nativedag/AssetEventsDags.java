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

package org.apache.airflow.e2e.nativedag;

import static org.apache.airflow.e2e.NativeBundleBuilder.QUEUE;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.airflow.sdk.Asset;
import org.apache.airflow.sdk.AssetAlias;
import org.apache.airflow.sdk.AssetEvent;
import org.apache.airflow.sdk.AssetStateStore;
import org.apache.airflow.sdk.Client;
import org.apache.airflow.sdk.Context;
import org.apache.airflow.sdk.DagDef;
import org.apache.airflow.sdk.Task;
import org.apache.airflow.sdk.TriggeringAssetEvent;
import org.apache.airflow.sdk.schedule.Schedules;

/**
 * Dags that use their assets while they run, for a test to compare with what Airflow records:
 *
 * <ul>
 *   <li>{@code java_native_asset_producer_e2e} records an event for an outlet and an alias event, and gets the accessor
 *       of an asset that is not an outlet;
 *   <li>{@code java_native_asset_consumer_e2e} runs when the producer's asset has an event, and reports what it reads of
 *       the events and the asset state store;
 *   <li>{@code java_native_asset_partitions_e2e} adds partition keys;
 *   <li>{@code java_native_asset_failing_e2e} records an event and then fails.
 * </ul>
 */
public class AssetEventsDags {
  public static final List<String> TAGS = List.of("java-sdk", "native", "e2e", "asset-events");

  public static final Asset ORDERS = new Asset("java_e2e_events_orders", "file:///tmp/java_e2e/events/orders");
  public static final AssetAlias EXPORTS = new AssetAlias("java_e2e_events_exports", "sales");
  public static final Asset EXPORT_FILE =
      new Asset("java_e2e_events_export_file", "FILE:///tmp/java_e2e/events/Export.csv");
  public static final Asset PARTITIONED = new Asset("java_e2e_events_partitioned", "file:///tmp/java_e2e/events/partitioned");
  public static final Asset FAILED = new Asset("java_e2e_events_failed", "file:///tmp/java_e2e/events/failed");
  public static final Asset STRAY = new Asset("java_e2e_events_stray", "file:///tmp/java_e2e/events/stray");

  static String format(OffsetDateTime time) {
    return time == null
        ? null
        : time.withOffsetSameInstant(ZoneOffset.UTC).format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
  }

  /** Records an event for {@code ORDERS} and an alias event, and gets the accessor of an asset that is no outlet. */
  public static class Produce implements Task {
    @Override
    public void execute(Context context, Client client) {
      Object rows = context.dagRun.conf.getOrDefault("rows", 0);
      Map<String, Object> extra = new LinkedHashMap<>();
      extra.put("rows", rows);
      extra.put("source", "producer");
      extra.put("run_id", context.dagRun.runId);
      context.outletEvents(ORDERS).setExtra(extra);
      context.outletEvents(EXPORTS).add(EXPORT_FILE, Map.of("rows", rows));
      // STRAY is no outlet of this task: the SDK logs an error and drops the event.
      context.outletEvents(STRAY).setExtra(Map.of("dropped", true));
    }
  }

  /** The values of an event of an inlet, as plain JSON. */
  static Map<String, Object> describe(AssetEvent event) {
    if (event == null) {
      return null;
    }
    Map<String, Object> report = new LinkedHashMap<>();
    report.put("id", event.getId());
    report.put("timestamp", format(event.getTimestamp()));
    report.put("extra", event.getExtra());
    report.put("asset_name", event.getAsset().getName());
    report.put("asset_uri", event.getAsset().getUri());
    report.put("asset_group", event.getAsset().getGroup());
    report.put("source_dag_id", event.getSourceDagId());
    report.put("source_task_id", event.getSourceTaskId());
    report.put("source_run_id", event.getSourceRunId());
    report.put("source_map_index", event.getSourceMapIndex());
    report.put("partition_key", event.getPartitionKey());
    return report;
  }

  static List<Map<String, Object>> describe(List<AssetEvent> events) {
    return events.stream().map(AssetEventsDags::describe).collect(Collectors.toList());
  }

  /** The values of an event that caused the run, as plain JSON. */
  static Map<String, Object> describe(TriggeringAssetEvent event) {
    Map<String, Object> report = new LinkedHashMap<>();
    report.put("timestamp", format(event.getTimestamp()));
    report.put("extra", event.getExtra());
    report.put("asset_name", event.getAsset().getName());
    report.put("asset_uri", event.getAsset().getUri());
    report.put("asset_group", event.getAsset().getGroup());
    report.put("source_dag_id", event.getSourceDagId());
    report.put("source_task_id", event.getSourceTaskId());
    report.put("source_run_id", event.getSourceRunId());
    report.put("source_map_index", event.getSourceMapIndex());
    report.put("partition_key", event.getPartitionKey());
    report.put("source_aliases", event.getSourceAliases());
    return report;
  }

  /**
   * Reads what the producer recorded: the events that caused the run, the events of its inlets, and the state it keeps
   * for {@code ORDERS} across runs.
   */
  public static class Consume implements Task {
    @Override
    public void execute(Context context, Client client) {
      Map<String, Object> report = new LinkedHashMap<>();
      report.put(
          "triggering",
          context.triggeringAssetEvents(ORDERS).stream()
              .map(AssetEventsDags::describe)
              .collect(Collectors.toList()));
      var inlet = client.inletEvents(ORDERS);
      List<AssetEvent> events = inlet.query();
      report.put("inlet_events", describe(events));
      report.put("newest_first_limit_one", describe(inlet.query(p -> p.ascending(false).limit(1))));
      report.put("first", describe(inlet.first()));
      report.put("last", describe(inlet.last()));
      report.put("by_extra", describe(inlet.query(p -> p.extra("source", "producer"))));
      report.put("by_other_extra", describe(inlet.query(p -> p.extra("source", "nobody"))));
      report.put("alias_events", describe(client.inletEvents(EXPORTS).query()));

      AssetStateStore store = client.assetStateStore(ORDERS);
      report.put("watermark_before", store.get("watermark"));
      Map<String, Object> watermark = new LinkedHashMap<>();
      watermark.put("last_event_id", events.get(events.size() - 1).getId());
      watermark.put("run_id", context.dagRun.runId);
      store.set("watermark", watermark);
      store.set("scratch", List.of(1, "two", Map.of("three", 3.5)));
      report.put("scratch", store.get("scratch"));
      store.delete("scratch");
      report.put("scratch_after_delete", store.get("scratch"));
      report.put("watermark_after", store.get("watermark"));
      client.setXCom(report);
    }
  }

  public static class Partitions implements Task {
    @Override
    public void execute(Context context, Client client) {
      var accessor = context.outletEvents(PARTITIONED);
      accessor.setExtra(Map.of("source", "partitions"));
      accessor.addPartitions("2026-11-23", "2026-11-22", "2026-11-22");
    }
  }

  public static class Fail implements Task {
    @Override
    public void execute(Context context, Client client) {
      context.outletEvents(FAILED).setExtra(Map.of("source", "failing"));
      context.outletEvents(STRAY).setExtra(Map.of("dropped", true));
      throw new IllegalStateException("expected failure of the Dag that records an event first");
    }
  }

  private static DagDef dag(String id) {
    return new DagDef(id)
        .config("description", "Asset event Dags of the Airflow E2E tests")
        .config("catchup", false)
        .config("tags", TAGS)
        .config("queue", QUEUE);
  }

  public static List<DagDef> build() {
    var dags = new ArrayList<DagDef>();
    var producer = dag("java_native_asset_producer_e2e");
    producer.<Void>task("produce", Produce.class).outlets(ORDERS, EXPORTS);
    var consumer = dag("java_native_asset_consumer_e2e").schedule(Schedules.asset(ORDERS));
    consumer.<Void>task("consume", Consume.class).inlets(ORDERS, EXPORTS);
    var partitions = dag("java_native_asset_partitions_e2e");
    partitions.<Void>task("partitions", Partitions.class).outlets(PARTITIONED);
    var failing = dag("java_native_asset_failing_e2e");
    failing.<Void>task("fail", Fail.class).outlets(FAILED, STRAY);
    dags.add(producer);
    dags.add(consumer);
    dags.add(partitions);
    dags.add(failing);
    return dags;
  }
}
