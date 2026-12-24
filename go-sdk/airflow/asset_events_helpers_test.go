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
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/internal/assetkey"
	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/internal/fakesupervisor"
	"github.com/apache/airflow/go-sdk/pkg/execution"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

// logCapture keeps what a run logs.
type logCapture struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logCapture) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *logCapture) logger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(l, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// errors returns the message of each record that the run logged at error level, in order.
func (l *logCapture) errors(t *testing.T) []string {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	var messages []string
	if l.buf.Len() == 0 {
		return messages
	}
	for _, line := range bytes.Split(bytes.TrimSpace(l.buf.Bytes()), []byte("\n")) {
		var record map[string]any
		require.NoError(t, json.Unmarshal(line, &record))
		if record["level"] == "ERROR" {
			messages = append(messages, record["msg"].(string))
		}
	}
	return messages
}

// wireProfileOf is the profile that Airflow sends for a key.
func wireProfileOf(key sdk.AssetKey) genmodels.AssetProfile {
	switch assetkey.KindOf(key) {
	case assetkey.NameRef:
		return genmodels.AssetProfile{Type: "AssetNameRef", Name: key.Name}
	case assetkey.URIRef:
		return genmodels.AssetProfile{Type: "AssetUriRef", URI: key.URI}
	case assetkey.Alias:
		return genmodels.AssetProfile{Type: "AssetAlias", Name: key.AliasName}
	}
	return genmodels.AssetProfile{Type: "Asset", Name: key.Name, URI: key.URI}
}

// taskAssetsFor is the run context's task_assets of a task, as Airflow builds it from what the task
// declares. The URIs of the tests are already normalized, so it takes them as they are.
func taskAssetsFor(b *airflow.BundleRef, dagID, taskID string) *genmodels.TaskAssets {
	declared, _ := airflow.Source(b).(bundle.AssetLookup).DeclaredAssets(dagID, taskID)
	wire := &genmodels.TaskAssets{}
	for _, key := range declared.Inlets {
		wire.Inlets = append(wire.Inlets, wireProfileOf(key))
	}
	for _, key := range declared.Outlets {
		wire.Outlets = append(wire.Outlets, wireProfileOf(key))
	}
	for _, key := range declared.Schedule {
		wire.ScheduleAssets = append(wire.ScheduleAssets, wireProfileOf(key))
	}
	return wire
}

// supervisorReply answers a request with a body and an error body, or says it did not handle it.
type supervisorReply func(request map[string]any) (body, errBody map[string]any, handled bool)

// runResult is what a run of a task gave.
type runResult struct {
	result   any
	requests []map[string]any
	logs     *logCapture
}

// types returns the type of each request the task sent, in order.
func (r runResult) types() []string {
	var types []string
	for _, request := range r.requests {
		types = append(types, request["type"].(string))
	}
	return types
}

// requestsOf returns the requests of one type, in order.
func (r runResult) requestsOf(kind string) []map[string]any {
	var found []map[string]any
	for _, request := range r.requests {
		if request["type"] == kind {
			found = append(found, request)
		}
	}
	return found
}

// reported returns the task_outlets of a task that succeeded, and its outlet_events as JSON.
func (r runResult) reported(t *testing.T) (outlets genmodels.TaskOutlets, events string) {
	t.Helper()
	succeeded, ok := r.result.(genmodels.SucceedTask)
	require.True(t, ok, "the task ended as %T, not as a success", r.result)
	require.NotNil(t, succeeded.TaskOutlets)
	require.NotNil(t, succeeded.OutletEvents)
	e, err := json.Marshal(succeeded.OutletEvents)
	require.NoError(t, err)
	return *succeeded.TaskOutlets, string(e)
}

// requireEvents asserts the outlet_events of a task that succeeded.
func (r runResult) requireEvents(t *testing.T, want string) {
	t.Helper()
	_, events := r.reported(t)
	assert.JSONEq(t, want, events)
}

// runDagTask runs a task of a Dag from airflow.Dag, with the assets that Airflow would send for it
// and a supervisor that answers reply, then the default answers of an active asset.
func runDagTask(
	t *testing.T,
	b *airflow.BundleRef,
	dagID, taskID string,
	reply supervisorReply,
	adjust func(*genmodels.StartupDetails),
) runResult {
	t.Helper()
	run := details(dagID, taskID)
	run.TIContext.TaskAssets = taskAssetsFor(b, dagID, taskID)
	if adjust != nil {
		adjust(run)
	}
	supervisor := &fakesupervisor.Supervisor{
		Reply: func(request map[string]any) (map[string]any, map[string]any) {
			if reply != nil {
				if body, errBody, handled := reply(request); handled {
					return body, errBody
				}
			}
			if request["type"] == "ValidateInletsAndOutlets" {
				return map[string]any{
					"type":            "InactiveAssetsResult",
					"inactive_assets": []any{},
				}, nil
			}
			return nil, nil
		},
	}
	logs := &logCapture{}
	result := execution.RunTask(
		context.Background(), airflow.Source(b), run, supervisor.Comm(t), logs.logger(),
	)
	return runResult{result: result, requests: supervisor.Requests(), logs: logs}
}

// answer builds a supervisorReply that gives body for one request type.
func answer(kind string, body map[string]any) supervisorReply {
	return func(request map[string]any) (map[string]any, map[string]any, bool) {
		if request["type"] != kind {
			return nil, nil, false
		}
		return body, nil, true
	}
}

// refuse builds a supervisorReply that refuses one request type with an error code.
func refuse(kind, code string) supervisorReply {
	return func(request map[string]any) (map[string]any, map[string]any, bool) {
		if request["type"] != kind {
			return nil, nil, false
		}
		return nil, map[string]any{"type": "ErrorResponse", "error": code}, true
	}
}

// replyAll tries each reply in turn.
func replyAll(replies ...supervisorReply) supervisorReply {
	return func(request map[string]any) (map[string]any, map[string]any, bool) {
		for _, reply := range replies {
			if body, errBody, handled := reply(request); handled {
				return body, errBody, true
			}
		}
		return nil, nil, false
	}
}

// oneTask registers a Dag with one task, which runs fn, with the inlets and the outlets given.
func oneTask(
	fn func(airflow.Context) error,
	inlets, outlets []airflow.AssetLike,
) *airflow.BundleRef {
	dag := airflow.Dag("d")
	dag.Task(fn, airflow.TaskSpec{TaskID: "t", Inlets: inlets, Outlets: outlets})
	b := airflow.Bundle()
	b.Register(dag)
	return b
}

// assetOutlets is a list of outlets.
func assetOutlets(items ...airflow.AssetLike) []airflow.AssetLike { return items }

func assetResultBody(name, uri string, extra map[string]any) map[string]any {
	return map[string]any{
		"type": "AssetResult", "name": name, "uri": uri, "group": "asset", "extra": extra,
	}
}
