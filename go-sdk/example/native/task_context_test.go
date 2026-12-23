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
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/sdk"
)

// The example Dags panic when they are built wrong, so registering them is the test.
func TestTheTaskContextExampleDagsRegister(t *testing.T) {
	for _, build := range []func() *airflow.DagRef{
		newTaskContextDag, newTaskContextRetryDag, newPreviousRunDag, newDagRunNoteDag,
	} {
		assert.NotPanics(t, func() { airflow.Bundle().Register(build()) })
	}
}

// fakeClient serves the two calls of sdk.DagRunClient and nothing else.
type fakeClient struct {
	sdk.Client

	prev  *sdk.PreviousSuccessfulDagRun
	notes []string
}

func (c *fakeClient) GetPreviousSuccessfulDagRun(
	context.Context,
) (*sdk.PreviousSuccessfulDagRun, error) {
	return c.prev, nil
}

func (c *fakeClient) UpdateDagRunNote(_ context.Context, note string) error {
	c.notes = append(c.notes, note)
	return nil
}

func contextOf(client sdk.Client, dagRun airflow.DagRun) airflow.Context {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ti := airflow.TaskInstance{TaskID: "t", TryNumber: 2, MaxTries: 3}
	ti.StartDate = time.Date(2026, 12, 1, 8, 30, 0, 0, time.UTC)
	return airflow.NewContext(context.Background(), logger, client, ti, dagRun)
}

func TestReportContextReportsTheTaskInstanceAndTheDagRun(t *testing.T) {
	note := "a note"
	logical := time.Date(2026, 12, 1, 0, 0, 0, 0, time.FixedZone("UTC+2", 2*3600))
	dagRun := airflow.DagRun{
		DagID: "d", RunID: "r", RunType: airflow.DagRunTypeManual, LogicalDate: &logical,
		Note: &note, ClearNumber: 1, Conf: map[string]any{"k": "v"},
	}

	got, err := reportContext(contextOf(&fakeClient{}, dagRun))

	require.NoError(t, err)
	assert.Equal(t, map[string]any{
		"task_id": "t", "map_index": (*int)(nil), "try_number": 2, "max_tries": 3,
		"start_date": "2026-12-01T08:30:00Z", "dag_run_is_actx_dag_run": true,
	}, got["ti"])
	dagRunReport := got["dag_run"].(map[string]any)
	assert.Equal(t, "2026-11-30T22:00:00Z", dagRunReport["logical_date"], "in UTC")
	assert.Nil(t, dagRunReport["data_interval_start"])
	assert.Equal(t, &note, dagRunReport["note"])
	assert.Equal(t, 1, dagRunReport["clear_number"])
	assert.Equal(t, map[string]any{"k": "v"}, dagRunReport["conf"])
}

func TestPreviousReportsThePreviousSuccessfulRun(t *testing.T) {
	start := time.Date(2026, 12, 1, 8, 30, 0, 0, time.UTC)

	none, err := previous(contextOf(&fakeClient{}, airflow.DagRun{}))
	require.NoError(t, err)
	assert.Equal(t, map[string]any{"found": false}, none)

	some, err := previous(contextOf(
		&fakeClient{prev: &sdk.PreviousSuccessfulDagRun{StartDate: &start}}, airflow.DagRun{},
	))
	require.NoError(t, err)
	assert.Equal(t, map[string]any{
		"found": true, "data_interval_start": nil, "data_interval_end": nil,
		"start_date": "2026-12-01T08:30:00Z", "end_date": nil,
	}, some)

	_, err = previous(contextOf(&fakeClient{}, airflow.DagRun{Conf: map[string]any{"fail": true}}))
	assert.EqualError(t, err, "this run is told to fail")
}

func TestUpdateNoteSetsReplacesOrRemovesTheNote(t *testing.T) {
	for name, tc := range map[string]struct {
		conf map[string]any
		want []string
		err  string
	}{
		"a note":       {conf: map[string]any{"note": "loaded 3 rows"}, want: []string{"loaded 3 rows"}},
		"an empty one": {conf: map[string]any{"note": ""}, want: []string{""}},
		"a long one": {
			conf: map[string]any{"long": 1001}, want: []string{strings.Repeat("x", 1001)},
		},
		"neither": {conf: map[string]any{}, err: `the conf needs "note" or "long"`},
	} {
		t.Run(name, func(t *testing.T) {
			client := &fakeClient{}

			err := updateNote(contextOf(client, airflow.DagRun{Conf: tc.conf}))

			if tc.err != "" {
				assert.EqualError(t, err, tc.err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, client.notes)
		})
	}
}

func TestRetriedReadsTheNoteAsTheTryStarted(t *testing.T) {
	note := `try 1 started with "initial note"`
	client := &fakeClient{}
	actx := contextOf(client, airflow.DagRun{Note: &note})

	got, err := retried(actx)

	require.NoError(t, err)
	assert.Equal(t, map[string]any{
		"try_number": 2, "max_tries": 3, "note_at_start": note, "note_after_update": note,
	}, got)
	assert.Equal(
		t,
		[]string{`try 2 started with "try 1 started with \"initial note\""`},
		client.notes,
	)
}

func TestRetriedFailsItsFirstTryAfterSettingTheNote(t *testing.T) {
	client := &fakeClient{}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	actx := airflow.NewContext(
		context.Background(),
		logger,
		client,
		airflow.TaskInstance{TaskID: "t", TryNumber: 1},
		airflow.DagRun{},
	)

	got, err := retried(actx)

	assert.Nil(t, got)
	assert.EqualError(t, err, "the first try fails, to be retried")
	assert.Equal(t, []string{`try 1 started with ""`}, client.notes)
}
