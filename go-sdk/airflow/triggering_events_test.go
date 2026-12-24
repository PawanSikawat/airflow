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

package airflow_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/schedule"
	"github.com/apache/airflow/go-sdk/sdk"
)

var (
	eventTime   = time.Date(2026, 12, 20, 10, 30, 0, 0, time.UTC)
	consumedOne = genmodels.AssetEventDagRunReference{
		Asset: genmodels.AssetReferenceAssetEventDagRun{
			Name: "orders", URI: "s3://lake/orders", Extra: genmodels.Extra{"owner": "sales"},
		},
		Extra: genmodels.Extra{
			"rows": int64(7),
			"nested": map[string]any{
				"list": []any{int64(1), "a", map[string]any{"deep": []any{"x"}}},
			},
		},
		PartitionKey: "2026-12-20",
		SourceAliases: []genmodels.AssetAliasReferenceAssetEventDagRun{
			{Name: "exports"},
			{Name: "more"},
		},
		SourceDagID:    "producer",
		SourceMapIndex: -1,
		SourceRunID:    "run1",
		SourceTaskID:   "write",
		Timestamp:      genmodels.Time(eventTime),
	}
)

// consumed returns the event of an asset as the run context lists it.
func consumed(name, uri string, aliases ...string) genmodels.AssetEventDagRunReference {
	event := consumedOne
	event.Asset = genmodels.AssetReferenceAssetEventDagRun{
		Name:  name,
		URI:   uri,
		Extra: genmodels.Extra{},
	}
	event.SourceAliases = nil
	for _, alias := range aliases {
		event.SourceAliases = append(
			event.SourceAliases,
			genmodels.AssetAliasReferenceAssetEventDagRun{Name: alias},
		)
	}
	return event
}

// withConsumed makes the run context list these events.
func withConsumed(events ...genmodels.AssetEventDagRunReference) func(*genmodels.StartupDetails) {
	return func(d *genmodels.StartupDetails) { d.TIContext.DagRun.ConsumedAssetEvents = events }
}

// recovered runs fn and returns what it panicked with, or nil.
func recovered(fn func()) (value any) {
	defer func() { value = recover() }()
	fn()
	return nil
}

func TestTriggeringEventsOfAnAssetCarryEveryFieldAndKeepTheirOrder(t *testing.T) {
	var got []sdk.TriggeringAssetEvent
	b := oneTask(func(actx airflow.Context) error {
		got = actx.TriggeringAssetEvents(evOrders)
		return nil
	}, list(evOrders), nil)
	second := consumed("orders", "s3://lake/orders")
	second.PartitionKey = nil
	second.SourceDagID, second.SourceTaskID, second.SourceRunID, second.SourceMapIndex = nil, nil, nil, nil

	run := runDagTask(t, b, "d", "t", nil, withConsumed(
		consumedOne, consumed("other", "s3://lake/other"), second,
	))

	assert.IsType(t, genmodels.SucceedTask{}, run.result)
	require.Len(t, got, 2)
	index := -1
	assert.Equal(t, sdk.TriggeringAssetEvent{
		Timestamp: eventTime,
		Extra: sdk.AssetExtra{
			"rows": int64(7),
			"nested": map[string]any{
				"list": []any{int64(1), "a", map[string]any{"deep": []any{"x"}}},
			},
		},
		Asset: sdk.AssetInfo{
			Name: "orders", URI: "s3://lake/orders", Extra: sdk.AssetExtra{"owner": "sales"},
		},
		SourceDagID: "producer", SourceTaskID: "write", SourceRunID: "run1", SourceMapIndex: &index,
		SourceAliases: []string{"exports", "more"}, PartitionKey: "2026-12-20",
	}, got[0])
	// An event no task made has no source, and the empty extra is an empty map.
	assert.Equal(t, sdk.TriggeringAssetEvent{
		Timestamp: eventTime, Extra: got[1].Extra,
		Asset: sdk.AssetInfo{
			Name:  "orders",
			URI:   "s3://lake/orders",
			Extra: sdk.AssetExtra{},
		},
		SourceAliases: []string{},
	}, got[1])
	assert.Equal(t, []string{"ValidateInletsAndOutlets"}, run.types())
}

func TestTriggeringEventsAreNilWhenThereAreNone(t *testing.T) {
	var none, other []sdk.TriggeringAssetEvent
	b := oneTask(func(actx airflow.Context) error {
		none = actx.TriggeringAssetEvents(evOrders)
		other = actx.TriggeringAssetEvents(evExports)
		return nil
	}, list(evOrders), nil)

	for name, adjust := range map[string]func(*genmodels.StartupDetails){
		"no events":                   nil,
		"the events of another asset": withConsumed(consumed("other", "s3://lake/other", "more")),
	} {
		none, other = []sdk.TriggeringAssetEvent{{}}, []sdk.TriggeringAssetEvent{{}}
		run := runDagTask(t, b, "d", "t", nil, adjust)

		assert.IsType(t, genmodels.SucceedTask{}, run.result, name)
		assert.Nil(t, none, name)
		assert.Nil(t, other, name)
	}
}

func TestTriggeringEventsAreTheTasksOwnCopiesAtEveryDepth(t *testing.T) {
	var first, second []sdk.TriggeringAssetEvent
	b := oneTask(func(actx airflow.Context) error {
		first = actx.TriggeringAssetEvents(evOrders)
		first[0].Extra["rows"] = "changed"
		list := first[0].Extra["nested"].(map[string]any)["list"].([]any)
		list[0] = "changed"
		list[2].(map[string]any)["deep"].([]any)[0] = "changed"
		first[0].Asset.Extra["owner"] = "changed"
		first[0].SourceAliases[0] = "changed"
		*first[0].SourceMapIndex = 99
		first[0].PartitionKey = "changed"
		second = actx.TriggeringAssetEvents(evOrders)
		return nil
	}, list(evOrders), nil)

	runDagTask(t, b, "d", "t", nil, withConsumed(consumedOne))

	require.Len(t, second, 1)
	assert.Equal(
		t,
		sdk.AssetExtra{
			"rows": int64(7),
			"nested": map[string]any{
				"list": []any{int64(1), "a", map[string]any{"deep": []any{"x"}}},
			},
		},
		second[0].Extra,
	)
	assert.Equal(t, sdk.AssetExtra{"owner": "sales"}, second[0].Asset.Extra)
	assert.Equal(t, []string{"exports", "more"}, second[0].SourceAliases)
	assert.Equal(t, -1, *second[0].SourceMapIndex)
	assert.Equal(t, "2026-12-20", second[0].PartitionKey)
}

func TestTriggeringEventsOfAnAliasAreThoseThatCameThroughIt(t *testing.T) {
	var viaAlias, viaOther []sdk.TriggeringAssetEvent
	b := oneTask(func(actx airflow.Context) error {
		viaAlias = actx.TriggeringAssetEvents(airflow.AssetAlias{Name: "exports"})
		viaOther = actx.TriggeringAssetEvents(airflow.AssetAlias{Name: "more", Group: "g"})
		return nil
	}, list(evOrders), nil)

	runDagTask(t, b, "d", "t", nil, withConsumed(
		consumed("orders", "s3://lake/orders", "exports"),
		consumed("other", "s3://lake/other", "exports", "more"),
		consumed("third", "s3://lake/third"),
	))

	require.Len(t, viaAlias, 2)
	assert.Equal(t, "orders", viaAlias[0].Asset.Name)
	assert.Equal(t, "other", viaAlias[1].Asset.Name)
	require.Len(t, viaOther, 1)
	assert.Equal(t, "other", viaOther[0].Asset.Name)
}

func TestAnAssetOfTheSameNameAndAnotherURIHasNoEventsOfTheDeclaredOne(t *testing.T) {
	var got, declared []sdk.TriggeringAssetEvent
	b := oneTask(func(actx airflow.Context) error {
		got = actx.TriggeringAssetEvents(
			airflow.Asset{Name: "orders", URI: "S3://Lake/Other-Orders"},
		)
		declared = actx.TriggeringAssetEvents(
			airflow.Asset{Name: "orders", URI: "s3://lake/orders"},
		)
		return nil
	}, list(evOrders), nil)

	run := runDagTask(
		t,
		b,
		"d",
		"t",
		normalizing(),
		withConsumed(consumed("orders", "s3://lake/orders")),
	)

	assert.Empty(t, got)
	assert.Len(t, declared, 1)
	assert.Equal(t, 1, len(run.requestsOf("NormalizeAssetUris")))
}

func TestAnAssetThatOnlyTheScheduleNamesIsKnownWithoutARequestAndAnUnknownOneIsNormalizedOnce(
	t *testing.T,
) {
	scheduled := airflow.Asset{Name: "scheduled", URI: "s3://lake/scheduled"}
	var viaSchedule, unknown, again []sdk.TriggeringAssetEvent
	dag := airflow.Dag("d", airflow.DagSpec{Timetable: schedule.Asset(scheduled)})
	dag.Task(func(actx airflow.Context) error {
		viaSchedule = actx.TriggeringAssetEvents(scheduled)
		unknown = actx.TriggeringAssetEvents(airflow.Asset{Name: "x", URI: "S3://X"})
		again = actx.TriggeringAssetEvents(airflow.Asset{Name: "y", URI: "S3://X"})
		return nil
	}, airflow.TaskSpec{TaskID: "t"})
	b := airflow.Bundle()
	b.Register(dag)

	run := runDagTask(t, b, "d", "t", normalizing(), withConsumed(
		consumed(
			"scheduled",
			"s3://lake/scheduled",
		),
		consumed("x", "s3://x"),
		consumed("y", "s3://x"),
	))

	assert.Len(t, viaSchedule, 1)
	assert.Len(t, unknown, 1)
	assert.Len(t, again, 1)
	// The URI of the unknown asset is normalized once, though two assets use it.
	assert.Len(t, run.requestsOf("NormalizeAssetUris"), 1)
}

func TestTriggeringEventsOfAReferenceAreThoseOfTheAssetItPointsAt(t *testing.T) {
	var byName, byURI, again []sdk.TriggeringAssetEvent
	b := oneTask(func(actx airflow.Context) error {
		byName = actx.TriggeringAssetEvents(evRefName)
		again = actx.TriggeringAssetEvents(evRefName)
		byURI = actx.TriggeringAssetEvents(airflow.AssetRef{URI: "s3://lake/found"})
		return nil
	}, nil, nil)
	reply := answer("GetAssetByName", assetResultBody("by_name", "s3://lake/found", nil))

	run := runDagTask(t, b, "d", "t", reply, withConsumed(
		consumed("by_name", "s3://lake/found"), consumed("by_name", "s3://lake/different"),
	))

	assert.Len(t, byName, 1)
	assert.Len(t, again, 1)
	assert.Len(t, byURI, 1)
	assert.Equal(t, 1, len(run.requestsOf("GetAssetByName")))
	assert.Empty(t, run.requestsOf("GetAssetByUri"))
}

func TestTriggeringEventsPanicWhereTheyCannotAnswer(t *testing.T) {
	panics := map[string]any{}
	b := oneTask(func(actx airflow.Context) error {
		panics["a missing reference"] = recovered(func() { actx.TriggeringAssetEvents(evRefName) })
		panics["a failed lookup"] = recovered(
			func() { actx.TriggeringAssetEvents(airflow.AssetRef{URI: "s3://lake/x"}) },
		)
		panics["nil"] = recovered(func() { actx.TriggeringAssetEvents(nil) })
		panics["typed nil"] = recovered(
			func() { actx.TriggeringAssetEvents((*airflow.AssetAlias)(nil)) },
		)
		panics["an invalid asset"] = recovered(
			func() { actx.TriggeringAssetEvents(airflow.Asset{}) },
		)
		panics["a normalization that fails"] = recovered(func() {
			actx.TriggeringAssetEvents(airflow.Asset{Name: "n", URI: "bad"})
		})
		return nil
	}, nil, nil)
	reply := replyAll(
		refuse("GetAssetByName", "ASSET_NOT_FOUND"),
		refuse("GetAssetByUri", "GENERIC_ERROR"),
		refuse("NormalizeAssetUris", "GENERIC_ERROR"),
	)

	runDagTask(t, b, "d", "t", reply, nil)

	assert.Equal(t, map[string]any{
		"a missing reference": `airflow.TriggeringAssetEvents: airflow.AssetRef{Name: "by_name"} points at no asset`,
		"a failed lookup":     `airflow.TriggeringAssetEvents: airflow.AssetRef{URI: "s3://lake/x"}: GENERIC_ERROR`,
		"nil":                 "airflow.TriggeringAssetEvents: asset cannot be nil",
		"typed nil":           "airflow.TriggeringAssetEvents: asset cannot be nil",
		"an invalid asset":    "airflow.Asset: set Name or URI",
		"a normalization that fails": `airflow.TriggeringAssetEvents: airflow.Asset{Name: "n", URI: "bad"}: ` +
			"normalizing the asset URIs: GENERIC_ERROR",
	}, panics)
}

func TestAPanicOfTriggeringEventsEndsTheTaskAsFailed(t *testing.T) {
	b := oneTask(func(actx airflow.Context) error {
		actx.TriggeringAssetEvents(evRefName)
		return nil
	}, nil, nil)

	run := runDagTask(t, b, "d", "t", refuse("GetAssetByName", "ASSET_NOT_FOUND"), nil)

	assert.IsType(t, genmodels.TaskState{}, run.result)
	assert.Equal(t, genmodels.TaskStateStateFailed, run.result.(genmodels.TaskState).State)
}

func TestTriggeringEventsOfAContextTheRuntimeDidNotMakeAreNil(t *testing.T) {
	actx := airflow.NewContext(
		context.Background(),
		slog.New(slog.DiscardHandler),
		noClient{},
		airflow.TaskInstance{},
		airflow.DagRun{},
	)

	assert.Nil(t, actx.TriggeringAssetEvents(evOrders))
	assert.Nil(t, airflow.Context{}.TriggeringAssetEvents(evOrders))
	assert.Panics(t, func() { actx.TriggeringAssetEvents(nil) })
}
