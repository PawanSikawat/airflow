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
	"bytes"
	"context"
	"errors"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

// callbackBundle is a bundle that holds callbacks of Dags from airflow.Dag, by dag_id and task_id.
type callbackBundle struct {
	testBundle
	dags  map[string]bundle.DagCallbacks
	tasks map[[2]string]bundle.TaskCallbacks
	// infos describes the tasks that send TaskStarted.
	infos map[[2]string]bundle.TaskInfo
}

var _ bundle.CallbackLookup = callbackBundle{}

func (b callbackBundle) LookupDagCallbacks(dagID string) (bundle.DagCallbacks, bool) {
	callbacks, ok := b.dags[dagID]
	return callbacks, ok
}

func (b callbackBundle) LookupTaskCallbacks(dagID, taskID string) (bundle.TaskCallbacks, bool) {
	callbacks, ok := b.tasks[[2]string{dagID, taskID}]
	return callbacks, ok
}

func (b callbackBundle) DescribeTask(dagID, taskID string) (bundle.TaskInfo, bool) {
	info, ok := b.infos[[2]string{dagID, taskID}]
	return info, ok
}

// callRecorder records the calls of the callback functions it makes, in order.
type callRecorder struct {
	mu    sync.Mutex
	calls []recordedCall
}

type recordedCall struct {
	name string
	env  bundle.CallbackEnv
}

func (r *callRecorder) callback(
	name string,
	do func(context.Context, bundle.CallbackEnv) error,
) bundle.Callback {
	return bundle.Callback{
		Name: name,
		Run: func(ctx context.Context, env bundle.CallbackEnv) error {
			r.mu.Lock()
			r.calls = append(r.calls, recordedCall{name, env})
			r.mu.Unlock()
			if do == nil {
				return nil
			}
			return do(ctx, env)
		},
	}
}

func (r *callRecorder) names() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	names := make([]string, len(r.calls))
	for i, call := range r.calls {
		names[i] = call.name
	}
	return names
}

// logBuffer returns a logger that writes its lines as text to the buffer.
func logBuffer() (*slog.Logger, *bytes.Buffer) {
	var buf bytes.Buffer
	return slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})), &buf
}

func taskCallbackDetails(
	state genmodels.TaskCallbackStartupDetailsState,
) *genmodels.TaskCallbackStartupDetails {
	return &genmodels.TaskCallbackStartupDetails{
		DagID: "d", RunID: "r", State: state,
		TI: genmodels.TaskInstance{
			ID: "550e8400-e29b-41d4-a716-446655440000", DagID: "d", TaskID: "t", RunID: "r", TryNumber: 2,
		},
	}
}

func dagCallbackDetails(
	state genmodels.DagCallbackStartupDetailsState,
) *genmodels.DagCallbackStartupDetails {
	return &genmodels.DagCallbackStartupDetails{DagID: "d", RunID: "r", State: state}
}

func deadlineDetails(path string) *genmodels.DeadlineCallbackStartupDetails {
	return &genmodels.DeadlineCallbackStartupDetails{
		DagID: "d", RunID: "r", Path: path,
		DagRun: genmodels.DagRun{DagID: "d", RunID: "r"},
		Deadline: genmodels.DeadlineInfo{
			ID:           "dl1",
			DeadlineTime: genmodels.Time(time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)),
		},
	}
}

// runRequest runs a callback request against a comm that has no supervisor behind it.
func runRequest(
	t *testing.T,
	ctx context.Context,
	b bundle.Bundle,
	body any,
) (error, string) {
	t.Helper()
	comm, _ := newScriptedComm(t)
	logger, logs := logBuffer()
	err := runCallbackRequest(ctx, b, body, comm, logger)
	return err, logs.String()
}

func TestCallbackRequestRunsTheFunctionsInOrder(t *testing.T) {
	rec := &callRecorder{}
	list := func(names ...string) (callbacks []bundle.Callback) {
		for _, name := range names {
			callbacks = append(callbacks, rec.callback(name, nil))
		}
		return callbacks
	}
	b := callbackBundle{
		dags: map[string]bundle.DagCallbacks{"d": {
			OnSuccess: list("s1", "s2"),
			OnFailure: list("f1", "f2", "f3"),
			Deadline: []bundle.DeadlineCallback{
				{Path: "main.late", Callback: rec.callback("late", nil)},
				{Path: "main.later", Callback: rec.callback("later", nil)},
			},
		}},
		tasks: map[[2]string]bundle.TaskCallbacks{{"d", "t"}: {
			OnFailure: list("tf1", "tf2"), OnRetry: list("tr1"), OnSuccess: list("never"),
		}},
	}
	tests := []struct {
		name string
		body any
		want []string
	}{
		{
			"Dag success",
			dagCallbackDetails(genmodels.DagCallbackStartupDetailsStateSuccess),
			[]string{"s1", "s2"},
		},
		{
			"Dag failure",
			dagCallbackDetails(genmodels.DagCallbackStartupDetailsStateFailed),
			[]string{"f1", "f2", "f3"},
		},
		{
			"task failed",
			taskCallbackDetails(genmodels.TaskCallbackStartupDetailsStateFailed),
			[]string{"tf1", "tf2"},
		},
		{
			"task up for retry",
			taskCallbackDetails(genmodels.TaskCallbackStartupDetailsStateUpForRetry),
			[]string{"tr1"},
		},
		{"deadline picks the alert by path", deadlineDetails("main.later"), []string{"later"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec.calls = nil
			err, logs := runRequest(t, t.Context(), b, tc.body)
			require.NoError(t, err)
			assert.Equal(t, tc.want, rec.names())
			assert.Contains(t, logs, "Callbacks finished")
		})
	}
}

func TestCallbackRequestWithNoFunctionSucceeds(t *testing.T) {
	b := callbackBundle{
		dags:  map[string]bundle.DagCallbacks{"d": {}},
		tasks: map[[2]string]bundle.TaskCallbacks{{"d", "t"}: {}},
	}
	for _, body := range []any{
		dagCallbackDetails(genmodels.DagCallbackStartupDetailsStateSuccess),
		taskCallbackDetails(genmodels.TaskCallbackStartupDetailsStateFailed),
	} {
		err, logs := runRequest(t, t.Context(), b, body)
		require.NoError(t, err)
		assert.Contains(t, logs, "No callback function to run")
	}
}

func TestCallbackRequestFailuresDoNotStopTheOthers(t *testing.T) {
	rec := &callRecorder{}
	b := callbackBundle{dags: map[string]bundle.DagCallbacks{"d": {OnFailure: []bundle.Callback{
		rec.callback("first", nil),
		rec.callback(
			"returns",
			func(context.Context, bundle.CallbackEnv) error { return errors.New("boom") },
		),
		rec.callback("panics", func(context.Context, bundle.CallbackEnv) error { panic("kaboom") }),
		rec.callback("last", nil),
	}}}}
	err, logs := runRequest(t, t.Context(), b,
		dagCallbackDetails(genmodels.DagCallbackStartupDetailsStateFailed))
	require.EqualError(t, err, "2 of 4 callbacks failed")
	assert.Equal(t, []string{"first", "returns", "panics", "last"}, rec.names())
	assert.Contains(t, logs, "callback=returns error=boom")
	assert.Contains(t, logs, "callback=panics error=\"panic: kaboom\"")
	assert.Contains(t, logs, "stack=")
}

func TestCallbackRequestStopsWhenTheContextIsCancelled(t *testing.T) {
	rec := &callRecorder{}
	ctx, cancel := context.WithCancel(t.Context())
	b := callbackBundle{dags: map[string]bundle.DagCallbacks{"d": {OnSuccess: []bundle.Callback{
		rec.callback(
			"first",
			func(context.Context, bundle.CallbackEnv) error { cancel(); return nil },
		),
		rec.callback("second", nil),
		rec.callback("third", nil),
	}}}}
	err, logs := runRequest(
		t,
		ctx,
		b,
		dagCallbackDetails(genmodels.DagCallbackStartupDetailsStateSuccess),
	)
	require.EqualError(t, err, `Callbacks stopped by SIGTERM before "second"`)
	assert.Equal(t, []string{"first"}, rec.names())
	assert.Contains(t, logs, "Callbacks stopped by SIGTERM")
}

func TestCallbackRequestCannotRun(t *testing.T) {
	rec := &callRecorder{}
	b := callbackBundle{
		dags: map[string]bundle.DagCallbacks{"d": {
			Deadline: []bundle.DeadlineCallback{
				{Path: "main.late", Callback: rec.callback("late", nil)},
			},
		}},
		tasks: map[[2]string]bundle.TaskCallbacks{
			{"d", "t"}: {OnSuccess: []bundle.Callback{rec.callback("x", nil)}},
		},
	}
	tests := []struct {
		name string
		b    bundle.Bundle
		body any
		want string
	}{
		{
			"a bundle that cannot look callbacks up",
			testBundle{},
			dagCallbackDetails(genmodels.DagCallbackStartupDetailsStateSuccess),
			"callback requests need a bundle that can look up callbacks",
		},
		{
			"Dag missing", b,
			&genmodels.DagCallbackStartupDetails{DagID: "other", RunID: "r", State: "success"},
			`Dag "other" is not registered in this bundle`,
		},
		{
			"task missing, or a task handler", b,
			&genmodels.TaskCallbackStartupDetails{
				DagID: "d", RunID: "r", State: "failed",
				TI: genmodels.TaskInstance{
					ID:        "i",
					DagID:     "d",
					TaskID:    "gone",
					RunID:     "r",
					TryNumber: 1,
				},
			},
			`Task "gone" is not a task of Dag "d" in this bundle`,
		},
		{
			"a state a task callback does not run for", b,
			taskCallbackDetails("success"),
			`A task callback runs for a failed or retried task, not "success"`,
		},
		{
			"deadline path that matches no alert", b,
			deadlineDetails("main.other"),
			`Dag "d" has no deadline alert that calls a function named "main.other"`,
		},
		{
			"deadline of a Dag that is missing", b,
			&genmodels.DeadlineCallbackStartupDetails{DagID: "other", RunID: "r", Path: "p"},
			`Dag "other" is not registered in this bundle`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err, logs := runRequest(t, t.Context(), tc.b, tc.body)
			require.EqualError(t, err, tc.want)
			assert.Contains(t, logs, "Cannot run the callbacks")
			assert.Empty(t, rec.names())
		})
	}
}

func TestCallbackRequestContext(t *testing.T) {
	rec := &callRecorder{}
	start := time.Date(2026, 12, 1, 7, 0, 0, 0, time.UTC)
	logical := genmodels.Time(time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC))
	b := callbackBundle{
		dags: map[string]bundle.DagCallbacks{"d": {
			OnFailure: []bundle.Callback{rec.callback("dag", nil)},
			Deadline: []bundle.DeadlineCallback{
				{Path: "main.late", Callback: rec.callback("late", nil)},
			},
		}},
		tasks: map[[2]string]bundle.TaskCallbacks{{"d", "t"}: {
			OnFailure: []bundle.Callback{rec.callback("task", nil)},
		}},
	}
	run := func(body any) bundle.CallbackEnv {
		rec.calls = nil
		err, _ := runRequest(t, t.Context(), b, body)
		require.NoError(t, err)
		require.Len(t, rec.calls, 1)
		return rec.calls[0].env
	}

	t.Run("task with a run context", func(t *testing.T) {
		details := taskCallbackDetails(genmodels.TaskCallbackStartupDetailsStateFailed)
		details.Error = "it broke"
		details.TI.MapIndex = ptr(3)
		details.TIContext = &genmodels.TIRunContext{
			MaxTries:  4,
			StartDate: genmodels.TimePtr(start),
			DagRun:    genmodels.DagRun{LogicalDate: &logical, RunType: "manual"},
		}
		env := run(details)
		assert.Equal(t, bundle.CallbackSourceTask, env.Source)
		assert.Equal(t, "it broke", env.Error)
		assert.Empty(t, env.Reason)
		assert.Nil(t, env.DagRun)
		assert.Nil(t, env.Deadline)
		require.NotNil(t, env.TaskInstance)
		ti := *env.TaskInstance
		require.NotNil(t, ti.DagRun)
		assert.Equal(t, sdk.DagRun{
			DagID: "d", RunID: "r", LogicalDate: ptr(time.Time(logical)), RunType: "manual",
		}, *ti.DagRun)
		ti.DagRun = nil
		assert.Equal(t, sdk.TaskInstance{
			DagID: "d", RunID: "r", TaskID: "t", MapIndex: ptr(3), TryNumber: 2, MaxTries: 4, StartDate: start,
		}, ti)
	})

	t.Run("task without a run context, as the triggerer sends it", func(t *testing.T) {
		env := run(taskCallbackDetails(genmodels.TaskCallbackStartupDetailsStateFailed))
		require.NotNil(t, env.TaskInstance)
		assert.Nil(t, env.TaskInstance.DagRun)
		assert.True(t, env.TaskInstance.StartDate.IsZero())
		assert.Empty(t, env.Error, "no error is an empty text")
	})

	t.Run("Dag with and without its run", func(t *testing.T) {
		details := dagCallbackDetails(genmodels.DagCallbackStartupDetailsStateFailed)
		details.Reason = "task_failure"
		env := run(details)
		assert.Equal(t, bundle.CallbackSourceDag, env.Source)
		assert.Equal(t, "task_failure", env.Reason)
		assert.Nil(t, env.DagRun)
		assert.Nil(t, env.TaskInstance)

		details.DagRun = &genmodels.DagRun{DagID: "d", RunID: "r", LogicalDate: &logical}
		env = run(details)
		require.NotNil(t, env.DagRun)
		assert.Equal(t, ptr(time.Time(logical)), env.DagRun.LogicalDate)
	})

	t.Run("deadline", func(t *testing.T) {
		env := run(deadlineDetails("main.late"))
		assert.Equal(t, bundle.CallbackSourceDeadline, env.Source)
		assert.Equal(t, &bundle.DeadlineInfo{
			ID: "dl1", DeadlineTime: time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC),
		}, env.Deadline)
		require.NotNil(t, env.DagRun)
		assert.Equal(t, "r", env.DagRun.RunID)
		assert.Nil(t, env.TaskInstance)
	})
}

// callbackClientContract says, for each method of sdk.Client and of the task state store, whether a
// callback that runs through execute_callback gets it served or refused. A method that sdk.Client
// gains needs a row here before it merges.
var callbackClientContract = map[string]string{
	"GetVariable":                         "served",
	"UnmarshalJSONVariable":               "served",
	"GetConnection":                       "served",
	"GetXCom":                             "served",
	"SetVariable":                         "refused",
	"DeleteVariable":                      "refused",
	"PushXCom":                            "refused",
	"TaskStateStore":                      "store",
	"TaskStateStore().Get":                "refused",
	"TaskStateStore().UnmarshalJSONValue": "refused",
	"TaskStateStore().Set":                "refused",
	"TaskStateStore().Delete":             "refused",
	"TaskStateStore().Clear":              "refused",
}

func methodNames(t reflect.Type, prefix string) []string {
	var names []string
	for i := range t.NumMethod() {
		names = append(names, prefix+t.Method(i).Name)
	}
	return names
}

func TestCallbackClientCoversEveryMethodOfTheClient(t *testing.T) {
	got := methodNames(reflect.TypeFor[sdk.Client](), "")
	got = append(got, methodNames(reflect.TypeFor[sdk.TaskStateStore](), "TaskStateStore().")...)
	for _, name := range got {
		assert.Contains(t, callbackClientContract, name,
			"sdk.Client has a method with no row in the callback client contract")
	}
	for name := range callbackClientContract {
		assert.True(
			t,
			slices.Contains(got, name),
			"the contract has a row for %s, which sdk.Client lacks",
			name,
		)
	}
}

func TestCallbackClientServesReadsAndRefusesWrites(t *testing.T) {
	const refused = "airflow: %s is not available in a callback that runs outside a task's own run, " +
		"because the supervisor that hosts it serves reads of Variables, Connections and XComs only"
	ctx := t.Context()

	t.Run("reads go to the supervisor with no task instance", func(t *testing.T) {
		comm, sent := newScriptedComm(
			t,
			okReply(map[string]any{"type": "VariableResult", "key": "k", "value": "\"v\""}),
			okReply(map[string]any{"type": "VariableResult", "key": "j", "value": "[1]"}),
			okReply(
				map[string]any{"type": "ConnectionResult", "conn_id": "c", "conn_type": "http"},
			),
			okReply(map[string]any{"type": "XComResult", "key": "return_value", "value": 7}),
		)
		client := newCallbackClient(comm)
		assert.Empty(t, client.reads.tiID, "a callback has no task instance")
		value, err := client.GetVariable(ctx, "callback_client_test_key")
		require.NoError(t, err)
		assert.Equal(t, `"v"`, value)
		var list []int
		require.NoError(t, client.UnmarshalJSONVariable(ctx, "callback_client_test_json", &list))
		assert.Equal(t, []int{1}, list)
		conn, err := client.GetConnection(ctx, "c")
		require.NoError(t, err)
		assert.Equal(t, "http", conn.Type)
		got, err := client.GetXCom(ctx, "d", "r", "t", nil, "return_value", nil)
		require.NoError(t, err)
		assert.EqualValues(t, 7, got)

		var types []any
		for _, request := range sent() {
			types = append(types, request["type"])
			assert.NotContains(t, request, "ti_id", "a callback has no task instance")
		}
		assert.Equal(t, []any{"GetVariable", "GetVariable", "GetConnection", "GetXCom"}, types)
	})

	t.Run("writes are refused and nothing is sent", func(t *testing.T) {
		comm, sent := newScriptedComm(t)
		client := newCallbackClient(comm)
		store := client.TaskStateStore()
		for name, err := range map[string]error{
			"SetVariable":                         client.SetVariable(ctx, "k", "v", ""),
			"DeleteVariable":                      client.DeleteVariable(ctx, "k"),
			"PushXCom":                            client.PushXCom(ctx, sdk.TaskInstance{}, "k", 1),
			"TaskStateStore().UnmarshalJSONValue": store.UnmarshalJSONValue(ctx, "k", new(int)),
			"TaskStateStore().Set":                store.Set(ctx, "k", 1),
			"TaskStateStore().Delete":             store.Delete(ctx, "k"),
			"TaskStateStore().Clear":              store.Clear(ctx),
		} {
			assert.EqualError(t, err, strings.Replace(refused, "%s", name, 1), name)
		}
		_, err := store.Get(ctx, "k")
		assert.EqualError(t, err, strings.Replace(refused, "%s", "TaskStateStore().Get", 1))
		assert.Empty(t, sent())
	})
}

// wireOf returns the msgpack body of msg as the supervisor sends it, with its type stamped.
func wireOf(t *testing.T, msg any) msgpack.RawMessage {
	t.Helper()
	raw, err := msgpack.Marshal(genmodels.EnsureType(msg))
	require.NoError(t, err)
	return raw
}

func TestDecodeCallbackStartupDetails(t *testing.T) {
	logical := genmodels.Time(time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC))

	t.Run("a task callback, with and without its run context", func(t *testing.T) {
		for _, state := range []genmodels.TaskCallbackStartupDetailsState{
			genmodels.TaskCallbackStartupDetailsStateFailed,
			genmodels.TaskCallbackStartupDetailsStateUpForRetry,
		} {
			sent := taskCallbackDetails(state)
			sent.Error = "boom"
			got, err := decodeIncomingBody(wireOf(t, sent))
			require.NoError(t, err)
			msg, ok := got.(*genmodels.TaskCallbackStartupDetails)
			require.True(t, ok, "%T", got)
			assert.Equal(t, state, msg.State)
			assert.Equal(t, "boom", msg.Error)
			assert.Nil(t, msg.TIContext)

			sent.TIContext = &genmodels.TIRunContext{
				MaxTries: 3, DagRun: genmodels.DagRun{DagID: "d", RunID: "r", LogicalDate: &logical},
			}
			got, err = decodeIncomingBody(wireOf(t, sent))
			require.NoError(t, err)
			msg = got.(*genmodels.TaskCallbackStartupDetails)
			require.NotNil(t, msg.TIContext)
			assert.Equal(t, 3, msg.TIContext.MaxTries)
		}
	})

	t.Run("a Dag callback, with and without its run", func(t *testing.T) {
		for _, state := range []genmodels.DagCallbackStartupDetailsState{
			genmodels.DagCallbackStartupDetailsStateSuccess,
			genmodels.DagCallbackStartupDetailsStateFailed,
		} {
			sent := dagCallbackDetails(state)
			sent.Reason = "task_failure"
			got, err := decodeIncomingBody(wireOf(t, sent))
			require.NoError(t, err)
			msg, ok := got.(*genmodels.DagCallbackStartupDetails)
			require.True(t, ok, "%T", got)
			assert.Equal(t, state, msg.State)
			assert.Equal(t, "task_failure", msg.Reason)
			assert.Nil(t, msg.DagRun)

			sent.DagRun = &genmodels.DagRun{DagID: "d", RunID: "r", LogicalDate: &logical}
			got, err = decodeIncomingBody(wireOf(t, sent))
			require.NoError(t, err)
			require.NotNil(t, got.(*genmodels.DagCallbackStartupDetails).DagRun)
		}
	})

	t.Run("a deadline callback", func(t *testing.T) {
		got, err := decodeIncomingBody(wireOf(t, deadlineDetails("main.late")))
		require.NoError(t, err)
		msg, ok := got.(*genmodels.DeadlineCallbackStartupDetails)
		require.True(t, ok, "%T", got)
		assert.Equal(t, "main.late", msg.Path)
		assert.Equal(t, "dl1", msg.Deadline.ID)
		assert.Equal(t, "r", msg.DagRun.RunID)
	})
}

func TestDecodeCallbackStartupDetailsValidation(t *testing.T) {
	task := func(change func(*genmodels.TaskCallbackStartupDetails)) any {
		msg := taskCallbackDetails("failed")
		change(msg)
		return msg
	}
	dag := func(change func(*genmodels.DagCallbackStartupDetails)) any {
		msg := dagCallbackDetails("failed")
		change(msg)
		return msg
	}
	deadline := func(change func(*genmodels.DeadlineCallbackStartupDetails)) any {
		msg := deadlineDetails("main.late")
		change(msg)
		return msg
	}
	tests := []struct {
		name string
		msg  any
		want string
	}{
		{
			"task without ti.id", task(func(m *genmodels.TaskCallbackStartupDetails) { m.TI.ID = "" }),
			"decoding TaskCallbackStartupDetails: ti.id: missing or empty",
		},
		{
			"task without ti.dag_id", task(func(m *genmodels.TaskCallbackStartupDetails) { m.TI.DagID = "" }),
			"decoding TaskCallbackStartupDetails: ti.dag_id: missing or empty",
		},
		{
			"task without ti.task_id", task(func(m *genmodels.TaskCallbackStartupDetails) { m.TI.TaskID = "" }),
			"decoding TaskCallbackStartupDetails: ti.task_id: missing or empty",
		},
		{
			"task without ti.run_id", task(func(m *genmodels.TaskCallbackStartupDetails) { m.TI.RunID = "" }),
			"decoding TaskCallbackStartupDetails: ti.run_id: missing or empty",
		},
		{
			"task with try_number 0", task(func(m *genmodels.TaskCallbackStartupDetails) { m.TI.TryNumber = 0 }),
			"decoding TaskCallbackStartupDetails: ti.try_number: missing or invalid (0)",
		},
		{
			"Dag without dag_id", dag(func(m *genmodels.DagCallbackStartupDetails) { m.DagID = "" }),
			"decoding DagCallbackStartupDetails: dag_id: missing or empty",
		},
		{
			"Dag without run_id", dag(func(m *genmodels.DagCallbackStartupDetails) { m.RunID = "" }),
			"decoding DagCallbackStartupDetails: run_id: missing or empty",
		},
		{
			"Dag without state", dag(func(m *genmodels.DagCallbackStartupDetails) { m.State = "" }),
			"decoding DagCallbackStartupDetails: state: missing or empty",
		},
		{
			"Dag with an unknown state", dag(func(m *genmodels.DagCallbackStartupDetails) { m.State = "queued" }),
			`decoding DagCallbackStartupDetails: state: invalid ("queued")`,
		},
		{
			"deadline without dag_id", deadline(func(m *genmodels.DeadlineCallbackStartupDetails) { m.DagID = "" }),
			"decoding DeadlineCallbackStartupDetails: dag_id: missing or empty",
		},
		{
			"deadline without run_id", deadline(func(m *genmodels.DeadlineCallbackStartupDetails) { m.RunID = "" }),
			"decoding DeadlineCallbackStartupDetails: run_id: missing or empty",
		},
		{
			"deadline without path", deadline(func(m *genmodels.DeadlineCallbackStartupDetails) { m.Path = "" }),
			"decoding DeadlineCallbackStartupDetails: path: missing or empty",
		},
		{
			"deadline without deadline.id", deadline(func(m *genmodels.DeadlineCallbackStartupDetails) { m.Deadline.ID = "" }),
			"decoding DeadlineCallbackStartupDetails: deadline.id: missing or empty",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := decodeIncomingBody(wireOf(t, tc.msg))
			assert.EqualError(t, err, tc.want)
		})
	}

	t.Run("a type an older supervisor never sends is still unknown", func(t *testing.T) {
		_, err := decodeIncomingBody(
			msgpack.RawMessage(mustPack(t, map[string]any{"type": "SomethingElse"})),
		)
		assert.EqualError(t, err, `unknown message type "SomethingElse"`)
	})
}

func mustPack(t *testing.T, v any) []byte {
	t.Helper()
	raw, err := msgpack.Marshal(v)
	require.NoError(t, err)
	return raw
}

// serveCallbackRequest runs Serve against a supervisor that sends body as its first frame, answers
// the requests the runtime makes with reply, and returns what Serve returned, the requests, and
// the frames the runtime sent that are not requests it waits on.
func serveCallbackRequest(
	t *testing.T,
	b bundle.Bundle,
	body any,
	reply func(request map[string]any) map[string]any,
) (served error, requests []map[string]any, frames int) {
	t.Helper()
	commAddr, logsAddr, commCh, logsCh, cleanup := startSupervisor(t)
	defer cleanup()
	done := make(chan error, 1)
	go func() { done <- Serve(b, commAddr, logsAddr) }()
	commConn := <-commCh
	defer commConn.Close()
	logsConn := <-logsCh
	defer logsConn.Close()
	require.NoError(t, commConn.SetDeadline(time.Now().Add(10*time.Second)))

	payload, err := encodeRequest(0, body)
	require.NoError(t, err)
	require.NoError(t, writeFrame(commConn, payload))
	for {
		frame, err := readFrame(commConn)
		if err != nil {
			break // the runtime closed the comm: no final frame
		}
		frames++
		request := rawToMap(t, frame.Body)
		requests = append(requests, request)
		response, err := encodeRequest(frame.ID, reply(request))
		require.NoError(t, err)
		require.NoError(t, writeFrame(commConn, response))
	}
	select {
	case served = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return")
	}
	return served, requests, frames
}

func TestServeRunsACallbackRequestAndSendsNoFinalFrame(t *testing.T) {
	var gotVariable string
	read := bundle.Callback{
		Name: "read",
		Run: func(ctx context.Context, env bundle.CallbackEnv) error {
			var err error
			gotVariable, err = env.Client.GetVariable(ctx, "callback_serve_test_key")
			return err
		},
	}
	b := callbackBundle{
		dags: map[string]bundle.DagCallbacks{"d": {OnFailure: []bundle.Callback{read}}},
	}
	body := dagCallbackDetails(genmodels.DagCallbackStartupDetailsStateFailed)

	t.Run("every function ran", func(t *testing.T) {
		served, requests, frames := serveCallbackRequest(t, b, genmodels.EnsureType(body),
			func(map[string]any) map[string]any {
				return map[string]any{
					"type":  "VariableResult",
					"key":   "k",
					"value": "from the supervisor",
				}
			})
		require.NoError(t, served)
		assert.Equal(t, "from the supervisor", gotVariable)
		require.Equal(t, 1, frames, "the one request of the callback, and no final frame")
		assert.Equal(t, "GetVariable", requests[0]["type"])
	})

	t.Run("a function failed, so Serve fails and still sends nothing", func(t *testing.T) {
		served, _, frames := serveCallbackRequest(t, b, genmodels.EnsureType(body),
			func(map[string]any) map[string]any {
				return map[string]any{"type": "ErrorResponse", "error": "GENERIC_ERROR"}
			})
		require.ErrorContains(t, served, "running callbacks: 1 of 1 callbacks failed")
		assert.Equal(t, 1, frames)
	})

	t.Run("a Dag that is not registered", func(t *testing.T) {
		missing := &genmodels.DagCallbackStartupDetails{DagID: "other", RunID: "r", State: "failed"}
		served, _, frames := serveCallbackRequest(t, b, genmodels.EnsureType(missing), nil)
		require.EqualError(
			t,
			served,
			`running callbacks: Dag "other" is not registered in this bundle`,
		)
		assert.Zero(t, frames)
	})
}
