// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package main

import (
	"time"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/mapper"
	"github.com/apache/airflow/go-sdk/schedule"
)

// The Dags of assets.go declare assets and schedule on them and on timetables, to check that Airflow
// reads each as the timetable and the asset condition that the Python twin in dags/go_examples.py
// builds. The tasks declare inlets and outlets and do nothing: the tests read the parsed Dags.
var (
	e2eOrders    = airflow.Asset{Name: "go_e2e_orders", URI: "file:///tmp/go_e2e/orders"}
	e2eCustomers = airflow.Asset{
		Name: "go_e2e_customers", URI: "file:///tmp/go_e2e/Customers/",
	}
	e2eExports = airflow.AssetAlias{Name: "go_e2e_exports", Group: "sales"}
)

// assetsNoop is the task of every Dag here.
func assetsNoop(airflow.Context) error { return nil }

func newAssetsDag(id string, timetable airflow.Timetable) *airflow.DagRef {
	catchup := false
	dag := airflow.Dag(id, airflow.DagSpec{
		Description: "Asset and timetable Dags of the Airflow E2E tests",
		Timetable:   timetable,
		Catchup:     &catchup,
		Tags:        []string{"go-sdk", "native", "e2e", "assets"},
		Queue:       "golang",
	})
	dag.Task(assetsNoop, airflow.TaskSpec{
		TaskID:  "work",
		Inlets:  []airflow.AssetLike{e2eCustomers},
		Outlets: []airflow.AssetLike{e2eOrders, e2eExports},
	})
	return dag
}

func newAssetsDags() []airflow.Registerable {
	return []airflow.Registerable{
		newAssetsDag("go_native_assets_cron_e2e", schedule.Cron(
			"0 3 * * *", "Europe/Amsterdam", schedule.CronOptions{Interval: time.Hour})),
		newAssetsDag("go_native_assets_delta_e2e", schedule.Delta(
			6*time.Hour, schedule.DeltaOptions{Interval: 5 * time.Minute})),
		newAssetsDag(
			"go_native_assets_any_e2e",
			schedule.Asset(airflow.AnyOf(e2eOrders, e2eCustomers)),
		),
		newAssetsDag(
			"go_native_assets_all_e2e",
			schedule.Asset(airflow.AllOf(e2eOrders, e2eCustomers)),
		),
		newAssetsDag("go_native_assets_or_time_e2e", schedule.AssetOrTime(
			e2eOrders, schedule.Cron("0 0 * * *", "UTC"))),
		newAssetsDag("go_native_assets_partitioned_e2e", schedule.PartitionedAsset(
			e2eOrders, schedule.PartitionedAssetOptions{
				DefaultMapper: mapper.StartOfDay(mapper.TemporalOptions{Timezone: "UTC"}),
			})),
		newAssetsDag("go_native_assets_string_e2e", schedule.Literal("@daily")),
	}
}
