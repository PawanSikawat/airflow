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

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.apache.airflow.sdk.Asset;
import org.apache.airflow.sdk.AssetAlias;
import org.apache.airflow.sdk.Client;
import org.apache.airflow.sdk.Context;
import org.apache.airflow.sdk.DagDef;
import org.apache.airflow.sdk.Task;
import org.apache.airflow.sdk.Timetable;
import org.apache.airflow.sdk.schedule.Mappers;
import org.apache.airflow.sdk.schedule.Schedules;

/**
 * Dags that declare assets and schedule on them and on timetables, to check that Airflow reads each as the timetable and
 * the asset condition that the Python twin in {@code java-test-bundle} builds. The tasks declare inlets and outlets and do
 * nothing: the tests read the parsed Dags.
 */
public class AssetsDags {
  public static final List<String> TAGS = List.of("java-sdk", "native", "e2e", "assets");

  static final Asset ORDERS = new Asset("java_e2e_orders", "file:///tmp/java_e2e/orders");
  static final Asset CUSTOMERS = new Asset("java_e2e_customers", "file:///tmp/java_e2e/Customers/");
  static final AssetAlias EXPORTS = new AssetAlias("java_e2e_exports", "sales");

  /** A task that does nothing. */
  public static class Noop implements Task {
    @Override
    public void execute(Context context, Client client) {}
  }

  private static DagDef dag(String id, Timetable timetable) {
    var dag =
        new DagDef(id)
            .schedule(timetable)
            .config("description", "Asset and timetable Dags of the Airflow E2E tests")
            .config("catchup", false)
            .config("tags", TAGS)
            .config("queue", QUEUE);
    dag.<Void>task("work", Noop.class).inlets(CUSTOMERS).outlets(ORDERS, EXPORTS);
    return dag;
  }

  public static List<DagDef> build() {
    var dags = new ArrayList<DagDef>();
    dags.add(
        dag(
            "java_native_assets_cron_e2e",
            Schedules.cron("0 3 * * *", "Europe/Amsterdam", o -> o.interval(Duration.ofHours(1)))));
    dags.add(dag("java_native_assets_delta_e2e", Schedules.delta(Duration.ofHours(6), Duration.ofMinutes(5))));
    dags.add(dag("java_native_assets_any_e2e", Schedules.asset(Asset.any(ORDERS, CUSTOMERS))));
    dags.add(dag("java_native_assets_all_e2e", Schedules.asset(ORDERS.and(CUSTOMERS))));
    dags.add(
        dag(
            "java_native_assets_or_time_e2e",
            Schedules.assetOrTime(ORDERS, Schedules.cron("0 0 * * *", "UTC"))));
    dags.add(
        dag(
            "java_native_assets_partitioned_e2e",
            Schedules.partitionedAsset(
                ORDERS, o -> o.defaultMapper(Mappers.startOfDay(t -> t.timezone("UTC"))))));
    dags.add(new DagDef("java_native_assets_string_e2e").schedule("@daily").config("queue", QUEUE).config("tags", TAGS));
    dags.get(dags.size() - 1).<Void>task("work", Noop.class);
    return dags;
  }
}
