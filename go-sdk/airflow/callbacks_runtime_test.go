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
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/python"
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
