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

package execution

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
)

// assetBundle is a bundle whose tasks declare assets, as the tasks of a Dag from airflow.Dag do.
type assetBundle struct {
	testBundle
	declared map[string]bundle.DeclaredAssets
}

func (b assetBundle) DeclaredAssets(dagID, taskID string) (bundle.DeclaredAssets, bool) {
	declared, ok := b.declared[dagID+"/"+taskID]
	return declared, ok
}

// wireAsset is an asset profile as Airflow sends it.
func wireAsset(kind string, name, uri any) genmodels.AssetProfile {
	return genmodels.AssetProfile{Type: kind, Name: name, URI: uri}
}

func taskAssetsOf(inlets, outlets, schedule []genmodels.AssetProfile) *genmodels.TaskAssets {
	return &genmodels.TaskAssets{Inlets: inlets, Outlets: outlets, ScheduleAssets: schedule}
}

// replies answers a request by its type with the body that replies holds for it, and any other
// request with an empty response.
type replies map[string]func(request map[string]any) (body, errBody map[string]any)

func (r replies) answer(request map[string]any) (map[string]any, map[string]any) {
	if reply, ok := r[request["type"].(string)]; ok {
		return reply(request)
	}
	return nil, nil
}

func body(fields map[string]any) func(map[string]any) (map[string]any, map[string]any) {
	return func(map[string]any) (map[string]any, map[string]any) { return fields, nil }
}

func refusal(
	code string,
	detail map[string]any,
) func(map[string]any) (map[string]any, map[string]any) {
	return func(map[string]any) (map[string]any, map[string]any) {
		return nil, errorResponse(code, detail)
	}
}

func noInactiveAssets() map[string]any {
	return map[string]any{"type": "InactiveAssetsResult", "inactive_assets": []any{}}
}

// assetResult is the supervisor's answer to a lookup of an asset.
func assetResult(name, uri string, extra map[string]any) map[string]any {
	return map[string]any{
		"type": "AssetResult", "name": name, "uri": uri, "group": "asset", "extra": extra,
	}
}

func normalizedURIs(uris map[string]any) map[string]any {
	return map[string]any{"type": "NormalizedAssetUris", "uris": uris}
}

// assetRun is one run of a task that has assets.
type assetRun struct {
	fn          any
	assets      *genmodels.TaskAssets
	declared    *bundle.DeclaredAssets
	shouldRetry bool
	adjust      func(*genmodels.StartupDetails)
	replies     replies
}

// run runs the task and returns its terminal body, its log and the supervisor.
func (r assetRun) run(t *testing.T) (any, *logRecorder, *lifecycleSupervisor) {
	t.Helper()
	b := assetBundle{
		testBundle: testBundle{"test_dag": testDag{"task": newTask(t, r.fn)}},
		declared:   map[string]bundle.DeclaredAssets{},
	}
	if r.declared != nil {
		b.declared["test_dag/task"] = *r.declared
	}
	details := newStartupDetails("task")
	details.TIContext.ShouldRetry = r.shouldRetry
	details.TIContext.TaskAssets = r.assets
	if r.adjust != nil {
		r.adjust(details)
	}
	supervisor := &lifecycleSupervisor{reply: r.replies.answer}
	recorder := &logRecorder{}
	result := RunTask(context.Background(), b, details, supervisor.comm(t), recorder.logger())
	return result, recorder, supervisor
}

// requireFailed asserts that result ends the task as failed, with a retry when retry is set, and
// returns the message the task logged for its failure.
func requireFailed(t *testing.T, result any, retry bool) {
	t.Helper()
	if retry {
		require.IsType(t, genmodels.RetryTask{}, result)
		return
	}
	require.IsType(t, genmodels.TaskState{}, result)
	require.Equal(t, genmodels.TaskStateStateFailed, result.(genmodels.TaskState).State)
}
