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
	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/internal/fakesupervisor"
	"github.com/apache/airflow/go-sdk/pkg/execution"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/schedule"
	"github.com/apache/airflow/go-sdk/sdk"
)

func runsNothing(airflow.Context) error { return nil }

var (
	rtOrders    = airflow.Asset{Name: "orders", URI: "S3://lake/orders"}
	rtReports   = airflow.Asset{Name: "reports", URI: "S3://lake/reports"}
	rtNameOnly  = airflow.Asset{Name: "name_only"}
	rtURIOnly   = airflow.Asset{URI: "s3://uri_only"}
	rtByName    = airflow.AssetRef{Name: "by_name"}
	rtByURI     = airflow.AssetRef{URI: "s3://by_uri"}
	rtAlias     = airflow.AssetAlias{Name: "exports"}
	rtScheduled = airflow.Asset{Name: "scheduled", URI: "S3://lake/scheduled"}
)

// runtimeDag registers a Dag whose tasks declare assets, scheduled on a condition over assets.
func runtimeDag(t *testing.T) *airflow.BundleRef {
	t.Helper()
	dag := airflow.Dag("rt", airflow.DagSpec{
		Timetable: schedule.Asset(airflow.AllOf(
			rtScheduled, airflow.AnyOf(rtOrders, rtByName, rtAlias, rtScheduled), rtNameOnly,
		)),
	})
	dag.Task(runsNothing, airflow.TaskSpec{
		TaskID:  "all_kinds",
		Inlets:  []airflow.AssetLike{rtOrders, rtNameOnly, rtByName, rtByURI, rtAlias},
		Outlets: []airflow.AssetLike{rtReports, rtURIOnly, rtByName},
	})
	dag.Task(runsNothing, airflow.TaskSpec{TaskID: "none"})
	b := airflow.Bundle()
	b.Register(
		dag,
		airflow.Dag("plain", airflow.DagSpec{Timetable: schedule.Cron("@daily", "UTC")}),
	)
	return b
}

func TestTheBundleTellsTheRuntimeWhatATaskDeclaresAndWhatItsDagSchedulesOn(t *testing.T) {
	lookup, ok := airflow.Source(runtimeDag(t)).(bundle.AssetLookup)
	require.True(t, ok)

	declared, ok := lookup.DeclaredAssets("rt", "all_kinds")

	require.True(t, ok)
	// An asset that has only a name or only a URI has taken it for both, as in Python, and the URI is
	// as the author typed it.
	assert.Equal(t, []sdk.AssetKey{
		{Name: "orders", URI: "S3://lake/orders"},
		{Name: "name_only", URI: "name_only"},
		{Name: "by_name"},
		{URI: "s3://by_uri"},
		{AliasName: "exports"},
	}, declared.Inlets)
	assert.Equal(t, []sdk.AssetKey{
		{Name: "reports", URI: "S3://lake/reports"},
		{Name: "s3://uri_only", URI: "s3://uri_only"},
		{Name: "by_name"},
	}, declared.Outlets)
	// The concrete assets of the condition, once each, in the order they appear: no reference and no
	// alias.
	assert.Equal(t, []sdk.AssetKey{
		{Name: "scheduled", URI: "S3://lake/scheduled"},
		{Name: "orders", URI: "S3://lake/orders"},
		{Name: "name_only", URI: "name_only"},
	}, declared.Schedule)

	none, ok := lookup.DeclaredAssets("rt", "none")
	require.True(t, ok)
	assert.Empty(t, none.Inlets)
	assert.Empty(t, none.Outlets)
	assert.NotEmpty(t, none.Schedule)
	plain, ok := lookup.DeclaredAssets("plain", "any")
	assert.False(t, ok)
	assert.Empty(t, plain.Schedule)
	_, ok = lookup.DeclaredAssets("rt", "missing")
	assert.False(t, ok)
	_, ok = lookup.DeclaredAssets("missing", "all_kinds")
	assert.False(t, ok)
}

func TestATaskHandlerOfAPythonDagDeclaresNoAssets(t *testing.T) {
	b := airflow.Bundle()
	b.Register(airflow.TaskHandler("py_dag", "stub", runsNothing))

	_, ok := airflow.Source(b).(bundle.AssetLookup).DeclaredAssets("py_dag", "stub")

	assert.False(t, ok)
}

func TestAScheduleThatIsNotAnAssetConditionSchedulesOnNoAsset(t *testing.T) {
	for name, timetable := range map[string]airflow.Timetable{
		"a string":      schedule.Literal("@daily"),
		"cron":          schedule.Cron("0 1 * * *", "UTC"),
		"none":          schedule.None(),
		"asset or time": schedule.AssetOrTime(rtOrders, schedule.CronDataInterval("0 1 * * *", "UTC")),
	} {
		t.Run(name, func(t *testing.T) {
			dag := airflow.Dag("d", airflow.DagSpec{Timetable: timetable})
			dag.Task(
				runsNothing,
				airflow.TaskSpec{TaskID: "t", Outlets: []airflow.AssetLike{rtReports}},
			)
			b := airflow.Bundle()
			b.Register(dag)

			declared, ok := airflow.Source(b).(bundle.AssetLookup).DeclaredAssets("d", "t")

			require.True(t, ok)
			if name == "asset or time" {
				assert.Equal(
					t,
					[]sdk.AssetKey{{Name: "orders", URI: "S3://lake/orders"}},
					declared.Schedule,
				)
			} else {
				assert.Empty(t, declared.Schedule)
			}
		})
	}
}

func details(dagID, taskID string) *genmodels.StartupDetails {
	mapIndex := -1
	return &genmodels.StartupDetails{
		TI: genmodels.TaskInstance{
			ID: "550e8400-e29b-41d4-a716-446655440000", DagID: dagID, TaskID: taskID,
			RunID: "run1", TryNumber: 1, MapIndex: &mapIndex,
		},
		StartDate:  genmodels.Time(time.Date(2026, 12, 1, 8, 30, 0, 0, time.UTC)),
		BundleInfo: genmodels.BundleInfo{Name: "test", Version: "1.0"},
	}
}

func discard() *slog.Logger { return slog.New(slog.DiscardHandler) }

func TestATaskOfADagFromGoSendsWhatItDeclaresForNormalizationWhenTheRunContextHasNoAssets(
	t *testing.T,
) {
	supervisor := &fakesupervisor.Supervisor{
		Reply: func(request map[string]any) (map[string]any, map[string]any) {
			switch request["type"] {
			case "NormalizeAssetUris":
				uris := map[string]any{}
				for _, uri := range request["uris"].([]any) {
					uris[uri.(string)] = "normalized:" + uri.(string)
				}
				return map[string]any{"type": "NormalizedAssetUris", "uris": uris}, nil
			case "GetAssetByName":
				return map[string]any{
					"type": "AssetResult", "name": "by_name", "uri": "x", "group": "asset", "extra": map[string]any{},
				}, nil
			case "GetAssetByUri":
				return map[string]any{
					"type": "AssetResult", "name": "y", "uri": "s3://by_uri", "group": "asset", "extra": map[string]any{},
				}, nil
			case "ValidateInletsAndOutlets":
				return map[string]any{
					"type":            "InactiveAssetsResult",
					"inactive_assets": []any{},
				}, nil
			}
			return nil, nil
		},
	}
	b := runtimeDag(t)

	result := execution.RunTask(
		context.Background(),
		airflow.Source(b),
		details("rt", "all_kinds"),
		supervisor.Comm(t),
		discard(),
	)

	assert.IsType(t, genmodels.SucceedTask{}, result)
	var types []string
	for _, request := range supervisor.Requests() {
		types = append(types, request["type"].(string))
	}
	// One normalization of every distinct concrete URI the task and its Dag's schedule declare.
	assert.Equal(t, []string{
		"NormalizeAssetUris", "GetAssetByName", "GetAssetByUri", "ValidateInletsAndOutlets",
	}, types)
	assert.Equal(t, []any{
		"S3://lake/orders", "name_only", "S3://lake/reports", "s3://uri_only", "S3://lake/scheduled",
	}, supervisor.Requests()[0]["uris"])
}

func TestATaskOfADagFromGoUsesTheAssetsOfTheRunContextWhenItHasThem(t *testing.T) {
	supervisor := &fakesupervisor.Supervisor{
		Reply: func(request map[string]any) (map[string]any, map[string]any) {
			if request["type"] == "ValidateInletsAndOutlets" {
				return map[string]any{
					"type":            "InactiveAssetsResult",
					"inactive_assets": []any{},
				}, nil
			}
			return nil, nil
		},
	}
	run := details("rt", "all_kinds")
	run.TIContext.TaskAssets = &genmodels.TaskAssets{
		Outlets: []genmodels.AssetProfile{
			{Type: "Asset", Name: "reports", URI: "s3://lake/reports"},
		},
	}

	result := execution.RunTask(
		context.Background(), airflow.Source(runtimeDag(t)), run, supervisor.Comm(t), discard(),
	)

	assert.IsType(t, genmodels.SucceedTask{}, result)
	require.Len(t, supervisor.Requests(), 1)
	assert.Equal(t, "ValidateInletsAndOutlets", supervisor.Requests()[0]["type"])
}
