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

// Package assetevents holds the task handler that a Python Dag's stub task runs to use the assets of
// the stub: it reads the events of an inlet, records an event for an outlet and an alias event, and
// keeps state for them, all through the assets that the Python Dag declares.
package assetevents

import (
	"errors"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/sdk"
)

// The assets of the Python Dag go_assets_stub in dags/go_examples.py, by the same names and URIs.
var (
	orders = airflow.Asset{Name: "go_e2e_events_orders", URI: "file:///tmp/go_e2e/events/orders"}
	out    = airflow.Asset{Name: "go_e2e_stub_out", URI: "file:///tmp/go_e2e/stub/out"}
	// exports is an outlet alias of the stub task.
	exports    = airflow.AssetAlias{Name: "go_e2e_stub_exports"}
	exportFile = airflow.Asset{
		Name: "go_e2e_stub_export_file",
		URI:  "file:///tmp/go_e2e/stub/export.csv",
	}
)

// Report uses the assets of the stub task and returns what it saw.
func Report(actx airflow.Context) (map[string]any, error) {
	report := map[string]any{"triggering": len(actx.TriggeringAssetEvents(orders))}
	events, err := airflow.InletEvents(actx, orders).Query(actx)
	if err != nil {
		return nil, err
	}
	ids := make([]int, len(events))
	for i, event := range events {
		ids[i] = event.ID
	}
	report["inlet_event_ids"] = ids

	extra := airflow.AssetExtra{"source": "stub", "run_id": actx.DagRun().RunID, "seen": len(ids)}
	if err := actx.OutletEvents(out).SetExtra(extra); err != nil {
		return nil, err
	}
	if err := actx.OutletEvents(exports).Add(exportFile, airflow.AssetExtra{"from": "stub"}); err != nil {
		return nil, err
	}

	store := airflow.AssetStateStore(actx, out)
	if err := store.Set(actx, "seen", len(ids)); err != nil {
		return nil, err
	}
	if report["seen"], err = store.Get(actx, "seen"); err != nil {
		return nil, err
	}
	if err := store.Clear(actx); err != nil {
		return nil, err
	}
	// A key that was cleared reads as not found, and the report says so with nil.
	if _, err = store.Get(actx, "seen"); !errors.Is(err, sdk.AssetStateNotFound) {
		if err == nil {
			err = errors.New("the key survived Clear")
		}
		return nil, err
	}
	report["seen_after_clear"] = nil
	report["consumer_watermark"], err = airflow.AssetStateStore(actx, orders).Get(actx, "watermark")
	if err != nil && !errors.Is(err, sdk.AssetStateNotFound) {
		return nil, err
	}
	return report, nil
}
