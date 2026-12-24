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
	"encoding/json"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/python"
	"github.com/apache/airflow/go-sdk/schedule"
	"github.com/apache/airflow/go-sdk/sdk"
)

func lookupFirst(airflow.CallbackContext) error  { return nil }
func lookupSecond(airflow.CallbackContext) error { return nil }
func lookupLate(airflow.CallbackContext) error   { return nil }

func nameOf(callback bundle.Callback) string { return callback.Name }

func TestLookupDagCallbacksReturnsOnlyTheFunctionsInOrder(t *testing.T) {
	dag := airflow.Dag("etl", airflow.DagSpec{
		OnSuccessCallback: []airflow.Callback{
			airflow.CallbackFunc(lookupFirst),
			python.CallbackRef("a.b", nil),
			airflow.CallbackFunc(lookupSecond),
		},
		OnFailureCallback: []airflow.Callback{
			python.CallbackRef("a.c", nil),
			airflow.CallbackFunc(lookupSecond),
		},
	})
	dag.Task(cbTask)
	b := airflow.Bundle()
	b.Register(dag, airflow.TaskHandler("py_etl", "load", cbTask))
	source := airflow.Source(b).(bundle.CallbackLookup)

	got, ok := source.LookupDagCallbacks("etl")
	require.True(t, ok)
	assert.Equal(
		t,
		[]string{
			"github.com/apache/airflow/go-sdk/airflow_test.lookupFirst",
			"github.com/apache/airflow/go-sdk/airflow_test.lookupSecond",
		},
		mapNames(got.OnSuccess),
	)
	assert.Equal(
		t,
		[]string{"github.com/apache/airflow/go-sdk/airflow_test.lookupSecond"},
		mapNames(got.OnFailure),
	)
	assert.Empty(t, got.Deadline)

	for _, id := range []string{"py_etl", "unknown"} {
		_, ok := source.LookupDagCallbacks(id)
		assert.False(t, ok, "%s is not a airflow.Dag from airflow.Dag", id)
	}
}

func mapNames(callbacks []bundle.Callback) []string {
	names := make([]string, len(callbacks))
	for i, callback := range callbacks {
		names[i] = nameOf(callback)
	}
	return names
}

func TestLookupTaskCallbacksFindsEachListOfTheTask(t *testing.T) {
	dag := airflow.Dag("etl")
	dag.Task(cbTask, airflow.TaskSpec{
		TaskID:            "extract",
		OnExecuteCallback: []airflow.Callback{airflow.CallbackFunc(lookupFirst)},
		OnSuccessCallback: []airflow.Callback{airflow.CallbackFunc(lookupSecond)},
		OnFailureCallback: []airflow.Callback{
			python.CallbackRef("a.b", nil),
			airflow.CallbackFunc(lookupFirst),
			airflow.CallbackFunc(lookupSecond),
		},
		OnRetryCallback:   []airflow.Callback{airflow.CallbackFunc(lookupLate)},
		OnSkippedCallback: nil,
	})
	dag.Task(cbTask, airflow.TaskSpec{TaskID: "plain"})
	b := airflow.Bundle()
	b.Register(dag, airflow.TaskHandler("py_etl", "load", cbTask))
	source := airflow.Source(b).(bundle.CallbackLookup)

	got, ok := source.LookupTaskCallbacks("etl", "extract")
	require.True(t, ok)
	const pkg = "github.com/apache/airflow/go-sdk/airflow_test."
	assert.Equal(t, []string{pkg + "lookupFirst"}, mapNames(got.OnExecute))
	assert.Equal(t, []string{pkg + "lookupSecond"}, mapNames(got.OnSuccess))
	assert.Equal(t, []string{pkg + "lookupFirst", pkg + "lookupSecond"}, mapNames(got.OnFailure))
	assert.Equal(t, []string{pkg + "lookupLate"}, mapNames(got.OnRetry))
	assert.Empty(t, got.OnSkipped)

	plain, ok := source.LookupTaskCallbacks("etl", "plain")
	require.True(t, ok)
	assert.Equal(t, bundle.TaskCallbacks{}, plain)

	for _, id := range [][2]string{{"etl", "gone"}, {"py_etl", "load"}, {"unknown", "extract"}} {
		_, ok := source.LookupTaskCallbacks(id[0], id[1])
		assert.False(t, ok, "%s.%s", id[0], id[1])
	}
}

func TestDeadlineFuncsFindEachAlertByTheNameOfItsFunction(t *testing.T) {
	alerts := []airflow.DeadlineAlert{
		{Callback: python.CallbackRef("a.b", nil)},
		{Callback: airflow.CallbackFunc(lookupLate)},
		{Callback: airflow.CallbackFunc(nil)},
		{Callback: airflow.CallbackFunc(func(airflow.CallbackContext) error { return nil })},
		{Callback: airflow.CallbackFunc(lookupFirst)},
	}
	got := airflow.DeadlineFuncs(alerts)
	require.Len(
		t,
		got,
		2,
		"a closure has no name to find it by, and a Python reference runs in Python",
	)
	assert.Equal(t, "airflow_test.lookupLate", got[0].Path)
	assert.Equal(t, "airflow_test.lookupFirst", got[1].Path)
}

func TestWrappedCallbackBuildsTheContextOfItsSource(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	var client sdk.Client
	start := time.Date(2026, 12, 1, 7, 0, 0, 0, time.UTC)
	dagRun := sdk.DagRun{DagID: "etl", RunID: "r", Conf: map[string]any{"k": "v"}}
	var seen airflow.CallbackContext
	wrapped := airflow.WrapCallback(
		func(ctx airflow.CallbackContext) error { seen = ctx; return nil },
	)
	client = nilClient{}

	require.NoError(t, wrapped.Run(t.Context(), bundle.CallbackEnv{
		Source: bundle.CallbackSourceTask,
		TaskInstance: &sdk.TaskInstance{
			DagID:     "etl",
			RunID:     "r",
			TaskID:    "t",
			StartDate: start,
			DagRun:    &dagRun,
		},
		Error:  "boom",
		Client: client,
		Logger: logger,
	}))
	assert.Equal(t, airflow.SourceTask, seen.Source())
	ti, ok := seen.TaskInstance()
	require.True(t, ok)
	assert.Equal(t, "t", ti.TaskID)
	require.NotNil(t, ti.DagRun)
	assert.Equal(t, "r", ti.DagRun.RunID)
	assert.Equal(t, "boom", seen.ErrorMessage())
	_, hasRun := seen.DagRun()
	assert.False(t, hasRun, "a task callback reads its run from the task instance")
	_, hasDeadline := seen.MissedDeadline()
	assert.False(t, hasDeadline)
	assert.Same(t, logger, seen.Logger())

	require.NoError(t, wrapped.Run(t.Context(), bundle.CallbackEnv{
		Source: bundle.CallbackSourceDeadline, DagRun: &dagRun, Client: client, Logger: logger,
		Deadline: &bundle.DeadlineInfo{ID: "dl", DeadlineTime: start},
	}))
	assert.Equal(t, airflow.SourceDeadline, seen.Source())
	_, hasTI := seen.TaskInstance()
	assert.False(t, hasTI)
	missed, ok := seen.MissedDeadline()
	require.True(t, ok)
	assert.Equal(t, airflow.DeadlineInfo{ID: "dl", DeadlineTime: start}, missed)
	run, ok := seen.DagRun()
	require.True(t, ok)
	assert.Equal(t, "r", run.RunID)

	require.NoError(t, wrapped.Run(t.Context(), bundle.CallbackEnv{
		Source: bundle.CallbackSourceDag, Reason: "task_failure", Client: client, Logger: logger,
	}))
	assert.Equal(t, airflow.SourceDag, seen.Source())
	assert.Equal(t, "task_failure", seen.Reason())
	_, hasRun = seen.DagRun()
	assert.False(t, hasRun, "a airflow.Dag callback without a run has none")
}

// nilClient is a client with no behaviour, for a context that is never used to call it.
type nilClient struct{ sdk.Client }

func describer(t *testing.T, dags ...*airflow.DagRef) bundle.CallbackLookup {
	t.Helper()
	b := airflow.Bundle()
	b.Register(dags[0], airflow.TaskHandler("py_etl", "load", cbTask))
	for _, dag := range dags[1:] {
		b.Register(dag)
	}
	return airflow.Source(b).(bundle.CallbackLookup)
}

func TestDescribeTaskReportsWhatAListenerReads(t *testing.T) {
	dag := airflow.Dag("etl", airflow.DagSpec{Tags: []string{"b", "a", "b"}, Schedule: "0 3 * * *"})
	dag.Task(cbTask, airflow.TaskSpec{TaskID: "extract", Owner: "etl"})
	dag.Task(cbTask, airflow.TaskSpec{TaskID: "load", Owner: "ops"})
	dag.Task(cbTask, airflow.TaskSpec{TaskID: "audit", Owner: "etl"})
	dag.Task(cbTask, airflow.TaskSpec{TaskID: "plain"})
	dag.Task(
		airflow.TriggerDagRun(airflow.TriggerDagRunSpec{DagID: "down"}),
		airflow.TaskSpec{TaskID: "trigger"},
	)
	lookup := describer(t, dag)

	got, ok := lookup.DescribeTask("etl", "extract")
	require.True(t, ok)
	assert.Equal(t, bundle.TaskInfo{
		TaskType: "GoOperator",
		Owner:    "etl",
		DagOwner: "airflow, etl, ops",
		Tags:     []string{"a", "b"},
		Timetable: map[string]any{
			"__type": "airflow.timetables.trigger.CronTriggerTimetable",
			"__var": map[string]any{
				"expression": "0 3 * * *", "timezone": "UTC", "interval": 0.0, "run_immediately": false,
			},
		},
	}, got)

	plain, _ := lookup.DescribeTask("etl", "plain")
	assert.Equal(t, "airflow", plain.Owner, "a task with no owner has Python's default")
	trigger, _ := lookup.DescribeTask("etl", "trigger")
	assert.Equal(t, "TriggerDagRunOperator", trigger.TaskType)

	for _, id := range [][2]string{{"etl", "gone"}, {"py_etl", "load"}, {"unknown", "extract"}} {
		_, ok := lookup.DescribeTask(id[0], id[1])
		assert.False(t, ok, "%s.%s", id[0], id[1])
	}
}

func TestDescribeTaskTypeIsTheTaskTypeTheSerializerWrites(t *testing.T) {
	dag := airflow.Dag("etl")
	dag.Task(cbTask, airflow.TaskSpec{TaskID: "plain"})
	dag.Task(
		airflow.TriggerDagRun(airflow.TriggerDagRunSpec{DagID: "down"}),
		airflow.TaskSpec{TaskID: "trigger"},
	)
	lookup := describer(t, dag)
	wire := serializedOf
	data := serialized(t, dag)
	for _, id := range []string{"plain", "trigger"} {
		info, ok := lookup.DescribeTask("etl", id)
		require.True(t, ok)
		assert.Equal(t, wire(t, data, id)["task_type"], info.TaskType, id)
	}
}

func TestDescribeTaskTimetableByScheduleKind(t *testing.T) {
	stored := func(class string, data map[string]any) map[string]any {
		return map[string]any{"__type": "airflow.timetables." + class, "__var": data}
	}
	cron := func(expression string) map[string]any {
		return stored("trigger.CronTriggerTimetable", map[string]any{
			"expression": expression, "timezone": "UTC", "interval": 0.0, "run_immediately": false,
		})
	}
	tests := []struct {
		name string
		spec airflow.DagSpec
		want map[string]any
	}{
		{"no schedule", airflow.DagSpec{}, stored("simple.NullTimetable", map[string]any{})},
		{
			"@once",
			airflow.DagSpec{Schedule: "@once"},
			stored("simple.OnceTimetable", map[string]any{}),
		},
		{
			"@continuous",
			airflow.DagSpec{Schedule: "@continuous"},
			stored("simple.ContinuousTimetable", map[string]any{}),
		},
		{"@daily", airflow.DagSpec{Schedule: "@daily"}, cron("@daily")},
		{"a cron expression", airflow.DagSpec{Schedule: "*/5 * * * *"}, cron("*/5 * * * *")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dag := airflow.Dag("etl", tc.spec)
			dag.Task(cbTask)
			info, ok := describer(t, dag).DescribeTask("etl", "cbTask")
			require.True(t, ok)
			assert.Equal(t, tc.want, info.Timetable)
		})
	}

	t.Run("a timetable the author built goes as the Dag writes it", func(t *testing.T) {
		dag := airflow.Dag(
			"etl",
			airflow.DagSpec{Timetable: schedule.Cron("0 3 * * *", "Europe/Paris")},
		)
		dag.Task(cbTask)
		info, ok := describer(t, dag).DescribeTask("etl", "cbTask")
		require.True(t, ok)
		written := serialized(t, dag)["timetable"]
		raw, err := json.Marshal(info.Timetable)
		require.NoError(t, err)
		var asWritten any
		require.NoError(t, json.Unmarshal(raw, &asWritten))
		assert.Equal(t, written, asWritten)
	})
}

// reentrantHandler adds a task to the Dag from inside a log call, which deadlocks if the Dag logs
// while it holds its lock.
type reentrantHandler struct {
	dag  *airflow.DagRef
	once sync.Once
	seen atomic.Int32
}

func (h *reentrantHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *reentrantHandler) Handle(context.Context, slog.Record) error {
	h.seen.Add(1)
	h.once.Do(func() { h.dag.Task(cbTask, airflow.TaskSpec{TaskID: "from_handler"}) })
	return nil
}
func (h *reentrantHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *reentrantHandler) WithGroup(string) slog.Handler      { return h }

func TestADeprecationWarningIsLoggedAfterTheDagReleasesItsLock(t *testing.T) {
	yes := true
	for name, spec := range map[string]airflow.TaskSpec{
		"an email field":       {TaskID: "a", EmailOnFailure: &yes},
		"a map index template": {TaskID: "a", MapIndexTemplate: "{{ x }}"},
	} {
		t.Run(name, func(t *testing.T) {
			dag := airflow.Dag("warn_" + string(rune('a'+len(name))))
			handler := &reentrantHandler{dag: dag}
			previous := slog.Default()
			slog.SetDefault(slog.New(handler))
			defer slog.SetDefault(previous)

			done := make(chan struct{})
			go func() { defer close(done); dag.Task(cbTask, spec) }()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal(
					"the Dag logged while it held its lock, so a log handler that uses the Dag deadlocks",
				)
			}
			assert.EqualValues(t, 1, handler.seen.Load())
			airflow.Bundle().Register(dag)
			data := serialized(t, dag)
			assert.Len(t, data["tasks"], 2, "the task, and the one the handler added")
		})
	}
}
