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
	"errors"
	"fmt"
	"time"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/schedule"
	"github.com/apache/airflow/go-sdk/sdk"
)

// The Dags of asset_events.go use their assets while they run, for a test to compare with what Airflow
// records:
//
//   - go_native_events_producer_e2e records an event for an outlet and an alias event, and gets the
//     accessor of an asset that is not an outlet;
//   - go_native_events_consumer_e2e runs when the producer's asset has an event, and reports what it reads
//     of the events and the asset state store;
//   - go_native_events_partitions_e2e adds partition keys;
//   - go_native_events_failing_e2e records an event and then fails.
var (
	eventsOrders = airflow.Asset{
		Name: "go_e2e_events_orders",
		URI:  "file:///tmp/go_e2e/events/orders",
	}
	eventsExport = airflow.AssetAlias{Name: "go_e2e_events_exports", Group: "sales"}
	// eventsExportFile has an upper-case scheme, which Airflow normalizes.
	eventsExportFile = airflow.Asset{
		Name: "go_e2e_events_export_file", URI: "FILE:///tmp/go_e2e/events/Export.csv",
	}
	eventsPartitioned = airflow.Asset{
		Name: "go_e2e_events_partitioned", URI: "file:///tmp/go_e2e/events/partitioned",
	}
	eventsFailed = airflow.Asset{
		Name: "go_e2e_events_failed",
		URI:  "file:///tmp/go_e2e/events/failed",
	}
	eventsStray = airflow.Asset{
		Name: "go_e2e_events_stray",
		URI:  "file:///tmp/go_e2e/events/stray",
	}
)

// formatEventTime writes an instant in UTC with microseconds, as the REST API does, or nil for none.
func formatEventTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t.UTC().Format("2006-01-02T15:04:05.000000Z07:00")
}

// orNil returns nil for an empty string, which Airflow reports as null.
func orNil(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func mapIndex(index *int) any {
	if index == nil {
		return nil
	}
	return *index
}

// produceEvents records an event for eventsOrders and an alias event, and gets the accessor of an asset
// that is no outlet.
func produceEvents(actx airflow.Context) error {
	rows := actx.DagRun().Conf["rows"]
	if rows == nil {
		rows = 0
	}
	extra := airflow.AssetExtra{"rows": rows, "source": "producer", "run_id": actx.DagRun().RunID}
	if err := actx.OutletEvents(eventsOrders).SetExtra(extra); err != nil {
		return err
	}
	if err := actx.OutletEvents(eventsExport).Add(
		eventsExportFile, airflow.AssetExtra{"rows": rows},
	); err != nil {
		return err
	}
	// eventsStray is no outlet of this task: the SDK logs an error and drops the event.
	return actx.OutletEvents(eventsStray).SetExtra(airflow.AssetExtra{"dropped": true})
}

// describeEvents writes the events of an inlet as plain JSON.
func describeEvents(events []sdk.AssetEvent) []any {
	described := make([]any, len(events))
	for i := range events {
		described[i] = describeEvent(&events[i])
	}
	return described
}

// describeEvent writes an event of an inlet as plain JSON, or nil for none.
func describeEvent(event *sdk.AssetEvent) any {
	if event == nil {
		return nil
	}
	return map[string]any{
		"id":               event.ID,
		"timestamp":        formatEventTime(event.Timestamp),
		"extra":            event.Extra,
		"asset_name":       event.Asset.Name,
		"asset_uri":        event.Asset.URI,
		"asset_group":      event.Asset.Group,
		"source_dag_id":    orNil(event.SourceDagID),
		"source_task_id":   orNil(event.SourceTaskID),
		"source_run_id":    orNil(event.SourceRunID),
		"source_map_index": mapIndex(event.SourceMapIndex),
		"partition_key":    orNil(event.PartitionKey),
	}
}

// describeTriggering writes an event that caused the run as plain JSON. Airflow reports it without an id
// and without the group of its asset.
func describeTriggering(events []sdk.TriggeringAssetEvent) []any {
	described := make([]any, len(events))
	for i, event := range events {
		described[i] = map[string]any{
			"timestamp":        formatEventTime(event.Timestamp),
			"extra":            event.Extra,
			"asset_name":       event.Asset.Name,
			"asset_uri":        event.Asset.URI,
			"asset_group":      orNil(event.Asset.Group),
			"source_dag_id":    orNil(event.SourceDagID),
			"source_task_id":   orNil(event.SourceTaskID),
			"source_run_id":    orNil(event.SourceRunID),
			"source_map_index": mapIndex(event.SourceMapIndex),
			"partition_key":    orNil(event.PartitionKey),
			"source_aliases":   event.SourceAliases,
		}
	}
	return described
}

// readState reads a key of the asset state store, with nil for one that is not there.
func readState(actx airflow.Context, store sdk.AssetStateStore, key string) (any, error) {
	value, err := store.Get(actx, key)
	if errors.Is(err, sdk.AssetStateNotFound) {
		return nil, nil
	}
	return value, err
}

// consumeEvents reads what the producer recorded: the events that caused the run, the events of its
// inlets, and the state it keeps for eventsOrders across runs. Its return value is the report.
func consumeEvents(actx airflow.Context) (map[string]any, error) {
	report := map[string]any{
		"triggering": describeTriggering(actx.TriggeringAssetEvents(eventsOrders)),
	}
	inlet := airflow.InletEvents(actx, eventsOrders)
	events, err := inlet.Query(actx)
	if err != nil {
		return nil, err
	}
	report["inlet_events"] = describeEvents(events)
	for key, params := range map[string]airflow.InletEventQueryParams{
		"newest_first_limit_one": {Order: airflow.Descending, Limit: 1},
		"by_extra":               {Extra: map[string]string{"source": "producer"}},
		"by_other_extra":         {Extra: map[string]string{"source": "nobody"}},
	} {
		found, err := inlet.Query(actx, params)
		if err != nil {
			return nil, err
		}
		report[key] = describeEvents(found)
	}
	first, err := inlet.First(actx)
	if err != nil {
		return nil, err
	}
	last, err := inlet.Last(actx)
	if err != nil {
		return nil, err
	}
	report["first"], report["last"] = describeEvent(first), describeEvent(last)
	exported, err := airflow.InletEvents(actx, eventsExport).Query(actx)
	if err != nil {
		return nil, err
	}
	report["alias_events"] = describeEvents(exported)

	store := airflow.AssetStateStore(actx, eventsOrders)
	if report["watermark_before"], err = readState(actx, store, "watermark"); err != nil {
		return nil, err
	}
	watermark := map[string]any{
		"last_event_id": events[len(events)-1].ID, "run_id": actx.DagRun().RunID,
	}
	if err := store.Set(actx, "watermark", watermark); err != nil {
		return nil, err
	}
	scratch := []any{1, "two", map[string]any{"three": 3.5}}
	if err := store.Set(actx, "scratch", scratch); err != nil {
		return nil, err
	}
	if report["scratch"], err = readState(actx, store, "scratch"); err != nil {
		return nil, err
	}
	if err := store.Delete(actx, "scratch"); err != nil {
		return nil, err
	}
	if report["scratch_after_delete"], err = readState(actx, store, "scratch"); err != nil {
		return nil, err
	}
	if report["watermark_after"], err = readState(actx, store, "watermark"); err != nil {
		return nil, err
	}
	return report, nil
}

func addPartitions(actx airflow.Context) error {
	accessor := actx.OutletEvents(eventsPartitioned)
	if err := accessor.SetExtra(airflow.AssetExtra{"source": "partitions"}); err != nil {
		return err
	}
	return accessor.AddPartitions("2026-11-23", "2026-11-22", "2026-11-22")
}

func failAfterEvent(actx airflow.Context) error {
	if err := actx.OutletEvents(eventsFailed).SetExtra(airflow.AssetExtra{"source": "failing"}); err != nil {
		return err
	}
	if err := actx.OutletEvents(eventsStray).SetExtra(airflow.AssetExtra{"dropped": true}); err != nil {
		return err
	}
	return fmt.Errorf("expected failure of the Dag that records an event first")
}

func newAssetEventsDag(id string, timetable airflow.Timetable) *airflow.DagRef {
	catchup := false
	return airflow.Dag(id, airflow.DagSpec{
		Description: "Asset event Dags of the Airflow E2E tests",
		Timetable:   timetable,
		Catchup:     &catchup,
		Tags:        []string{"go-sdk", "native", "e2e", "asset-events"},
		Queue:       "golang",
	})
}

func newAssetEventsDags() []airflow.Registerable {
	producer := newAssetEventsDag("go_native_events_producer_e2e", nil)
	producer.Task(produceEvents, airflow.TaskSpec{
		TaskID: "produce", Outlets: []airflow.AssetLike{eventsOrders, eventsExport},
	})
	consumer := newAssetEventsDag("go_native_events_consumer_e2e", schedule.Asset(eventsOrders))
	consumer.Task(consumeEvents, airflow.TaskSpec{
		TaskID: "consume", Inlets: []airflow.AssetLike{eventsOrders, eventsExport},
	})
	partitions := newAssetEventsDag("go_native_events_partitions_e2e", nil)
	partitions.Task(addPartitions, airflow.TaskSpec{
		TaskID: "partitions", Outlets: []airflow.AssetLike{eventsPartitioned},
	})
	failing := newAssetEventsDag("go_native_events_failing_e2e", nil)
	failing.Task(failAfterEvent, airflow.TaskSpec{
		TaskID: "fail", Outlets: []airflow.AssetLike{eventsFailed, eventsStray},
	})
	return []airflow.Registerable{producer, consumer, partitions, failing}
}
