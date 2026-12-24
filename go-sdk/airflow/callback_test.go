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

package airflow

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/pyref"
)

type callbackKey struct{}

func newTestCallbackContext(t *testing.T, change func(*callbackValues)) CallbackContext {
	t.Helper()
	logger, client, _, _ := testValues()
	values := callbackValues{logger: logger, client: client, source: SourceDag}
	if change != nil {
		change(&values)
	}
	return newCallbackContext(context.WithValue(t.Context(), callbackKey{}, "kept"), values)
}

func TestACallbackContextIsTheContextItWasBuiltOnAndWhatTheSourceGives(t *testing.T) {
	logger, client, _, _ := testValues()
	missed := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	dagRun := DagRun{DagID: "d", RunID: "r", Conf: map[string]any{"k": "v"}}
	ti := TaskInstance{DagID: "d", RunID: "r", TaskID: "t", TryNumber: 2, DagRun: &dagRun}

	tests := []struct {
		name         string
		values       callbackValues
		wantTI       bool
		wantDagRun   bool
		wantDeadline bool
	}{
		{
			name: "a task callback", wantTI: true,
			values: callbackValues{source: SourceTask, ti: ti, hasTI: true, errorMessage: "boom"},
		},
		{
			name: "a Dag callback", wantDagRun: true,
			values: callbackValues{
				source:    SourceDag,
				dagRun:    dagRun,
				hasDagRun: true,
				reason:    "task_failure",
			},
		},
		{
			name:   "a Dag callback with no Dag run",
			values: callbackValues{source: SourceDag, reason: "all_tasks_deadlocked"},
		},
		{
			name: "a deadline callback", wantDagRun: true, wantDeadline: true,
			values: callbackValues{
				source: SourceDeadline, dagRun: dagRun, hasDagRun: true,
				deadline: DeadlineInfo{ID: "dl-1", DeadlineTime: missed}, hasDeadline: true,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.values.logger, tt.values.client = logger, client

			cctx := newCallbackContext(
				context.WithValue(t.Context(), callbackKey{}, "kept"),
				tt.values,
			)

			assert.Equal(
				t,
				"kept",
				cctx.Value(callbackKey{}),
				"it is a context on the one it was built from",
			)
			assert.Same(t, logger, cctx.Logger())
			assert.Same(t, client, cctx.Client().(*fakeClient))
			assert.Equal(t, tt.values.source, cctx.Source())
			gotTI, ok := cctx.TaskInstance()
			assert.Equal(t, tt.wantTI, ok)
			if tt.wantTI {
				assert.Equal(t, "t", gotTI.TaskID)
				assert.Equal(t, dagRun, *gotTI.DagRun)
			} else {
				assert.Equal(t, TaskInstance{}, gotTI)
			}
			gotRun, ok := cctx.DagRun()
			assert.Equal(t, tt.wantDagRun, ok)
			if !tt.wantDagRun {
				assert.Equal(t, DagRun{}, gotRun)
			}
			assert.Equal(t, tt.values.errorMessage, cctx.ErrorMessage())
			assert.Equal(t, tt.values.reason, cctx.Reason())
			info, ok := cctx.MissedDeadline()
			assert.Equal(t, tt.wantDeadline, ok)
			assert.Equal(t, tt.values.deadline, info)
		})
	}
}

func TestACallbackContextGivesAContextForAHookAndAPath(t *testing.T) {
	logger, client, _, _ := testValues()
	dagRun := DagRun{DagID: "d", RunID: "r"}
	ti := TaskInstance{DagID: "d", RunID: "r", TaskID: "t", TryNumber: 2, DagRun: &dagRun}
	tests := []struct {
		name   string
		values callbackValues
		wantTI string
	}{
		{"a task callback", callbackValues{source: SourceTask, ti: ti, hasTI: true}, "t"},
		{"a Dag callback", callbackValues{source: SourceDag, dagRun: dagRun, hasDagRun: true}, ""},
		{
			"a deadline callback",
			callbackValues{source: SourceDeadline, dagRun: dagRun, hasDagRun: true},
			"",
		},
		{"a Dag callback with no Dag run", callbackValues{source: SourceDag}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.values.logger, tt.values.client = logger, client
			ctx, cancel := context.WithCancel(context.WithValue(t.Context(), callbackKey{}, "kept"))
			cctx := newCallbackContext(ctx, tt.values)

			actx := cctx.AsContext()

			assert.Same(t, logger, actx.Logger())
			assert.Same(t, client, actx.Client().(*fakeClient))
			assert.Equal(t, tt.wantTI, actx.TaskInstance().TaskID)
			assert.Equal(t, "kept", actx.Value(callbackKey{}))
			if tt.values.hasDagRun || tt.values.hasTI {
				assert.Equal(t, "r", actx.DagRun().RunID)
			}
			found, ok := FromContext(actx)
			assert.True(t, ok)
			assert.Same(t, client, found.Client().(*fakeClient))
			cancel()
			<-actx.Done()
		})
	}
}

func TestACallbackAsContextReadsAConnectionForAHook(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	client := newConnectionClient()
	cctx := newCallbackContext(
		t.Context(),
		callbackValues{logger: logger, client: client, source: SourceDag},
	)
	hook := &Hook{ConnID: "db", ConnTypes: []string{"postgres"}}

	conn, err := hook.Connection(cctx.AsContext())

	require.NoError(t, err)
	assert.Equal(t, "postgres", conn.Type)
}

func TestACallbackContextDoesNotStopForWhatItsCallerDoesAfterwards(t *testing.T) {
	dagRun := DagRun{DagID: "d", RunID: "r"}
	ti := TaskInstance{TaskID: "t", DagRun: &dagRun}
	cctx := newTestCallbackContext(t, func(v *callbackValues) { v.ti, v.hasTI = ti, true })

	got, _ := cctx.TaskInstance()
	got.DagRun.RunID = "changed"
	dagRun.DagID = "changed"

	again, _ := cctx.TaskInstance()
	assert.Equal(
		t,
		DagRun{DagID: "d", RunID: "r"},
		*again.DagRun,
		"the task instance holds its own Dag run",
	)
}

func TestATaskCallbackOfATaskThatEndedInTheTriggererHasNoDagRun(t *testing.T) {
	cctx := newTestCallbackContext(t, func(v *callbackValues) {
		v.source, v.ti, v.hasTI = SourceTask, TaskInstance{TaskID: "t"}, true
	})

	ti, ok := cctx.TaskInstance()

	assert.True(t, ok)
	assert.Nil(t, ti.DagRun)
}

func TestACallbackContextNeedsAContextALoggerAndAClient(t *testing.T) {
	logger, client, _, _ := testValues()

	assert.PanicsWithValue(t, "airflow: nil context.Context for a callback", func() {
		//nolint:staticcheck // the nil context is the case.
		newCallbackContext(nil, callbackValues{logger: logger, client: client})
	})
	assert.PanicsWithValue(t, "airflow: nil logger for a callback", func() {
		newCallbackContext(t.Context(), callbackValues{client: client})
	})
	assert.PanicsWithValue(t, "airflow: nil client for a callback", func() {
		newCallbackContext(t.Context(), callbackValues{logger: logger})
	})
}

func TestACallbackContextStopsWhenItsContextDoes(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	logger, client, _, _ := testValues()
	cctx := newCallbackContext(ctx, callbackValues{logger: logger, client: client})

	cancel()

	require.ErrorIs(t, cctx.Err(), context.Canceled)
}

type otherCallback struct{}

func (otherCallback) CallbackJSON() map[string]any { return nil }

type pointerCallback struct{}

func (*pointerCallback) CallbackJSON() map[string]any { return nil }

type mapCallback map[string]any

func (mapCallback) CallbackJSON() map[string]any { return nil }

func TestACallbackIsToldApartByItsTypeAndNeverCalled(t *testing.T) {
	python := &pyref.Callback{Path: "a.b"}
	tests := []struct {
		name     string
		callback Callback
		want     callbackKind
	}{
		{"nil", nil, callbackNil},
		{"a nil pointer of ours", (*pyref.Callback)(nil), callbackNil},
		{"a nil pointer of another type", (*pointerCallback)(nil), callbackNil},
		{"a nil map of another type", mapCallback(nil), callbackNil},
		{"a nil function", CallbackFunc(nil), callbackNilFunc},
		{"a function", CallbackFunc(func(CallbackContext) error { return nil }), callbackFunction},
		{"a Python callback", python, callbackPython},
		{"another type", otherCallback{}, callbackForeign},
		{"a pointer of another type", &pointerCallback{}, callbackForeign},
		{"a map of another type", mapCallback{}, callbackForeign},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			kind, ref := classifyCallback(tt.callback)

			assert.Equal(t, tt.want, kind)
			if tt.want == callbackPython {
				assert.Same(t, python, ref)
			} else {
				assert.Nil(t, ref)
			}
		})
	}
}

func TestACallbackFunctionHasNoFormBecauseTheRuntimeRunsIt(t *testing.T) {
	assert.Nil(t, CallbackFunc(func(CallbackContext) error { return nil }).CallbackJSON())
	assert.Nil(t, CallbackFunc(nil).CallbackJSON())
}
