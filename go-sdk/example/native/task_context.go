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
	"reflect"
	"strings"
	"time"

	"github.com/apache/airflow/go-sdk/airflow"
)

// newTaskContextDag has one task that reports everything its context holds, for a test to compare
// with what the REST API says about the run.
func newTaskContextDag() *airflow.DagRef {
	dag := airflow.Dag("go_native_task_context", airflow.DagSpec{Queue: "golang"})
	dag.Task(reportContext)
	return dag
}

// reportContext returns the task instance and the Dag run as plain values. The times are RFC 3339 strings.
func reportContext(actx airflow.Context) (map[string]any, error) {
	ti, dagRun := actx.TaskInstance(), actx.DagRun()
	return map[string]any{
		"ti": map[string]any{
			"task_id":    ti.TaskID,
			"map_index":  ti.MapIndex,
			"try_number": ti.TryNumber,
			"max_tries":  ti.MaxTries,
			"start_date": formatTime(&ti.StartDate),
			// actx.DagRun() and actx.TaskInstance().DagRun are one Dag run.
			"dag_run_is_actx_dag_run": reflect.DeepEqual(*ti.DagRun, dagRun),
		},
		"dag_run": map[string]any{
			"dag_id":               dagRun.DagID,
			"run_id":               dagRun.RunID,
			"run_type":             dagRun.RunType,
			"run_after":            formatTime(&dagRun.RunAfter),
			"logical_date":         formatTime(dagRun.LogicalDate),
			"data_interval_start":  formatTime(dagRun.DataIntervalStart),
			"data_interval_end":    formatTime(dagRun.DataIntervalEnd),
			"conf":                 dagRun.Conf,
			"start_date":           formatTime(dagRun.StartDate),
			"clear_number":         dagRun.ClearNumber,
			"partition_key":        dagRun.PartitionKey,
			"partition_date":       formatTime(dagRun.PartitionDate),
			"triggering_user_name": dagRun.TriggeringUserName,
			"note":                 dagRun.Note,
		},
	}, nil
}

// formatTime is nil for a nil time, so that the JSON value is null.
func formatTime(t *time.Time) any {
	if t == nil {
		return nil
	}
	return t.UTC().Format(time.RFC3339Nano)
}

// newTaskContextRetryDag has a task that fails its first try after setting the Dag run note, and
// reports on its second what it saw.
func newTaskContextRetryDag() *airflow.DagRef {
	dag := airflow.Dag("go_native_task_context_retry", airflow.DagSpec{Queue: "golang"})
	// A short delay keeps the run fast.
	retryDelay := 5 * time.Second
	dag.Task(
		retried,
		airflow.TaskSpec{Retries: 1, RetryDelay: &retryDelay},
	)
	return dag
}

// retried sets the note on each try to say what the try started with, which is how the second try
// learns what the first did. DagRun.Note is the note as the try started, so the read after the
// update still shows the note from before it.
func retried(actx airflow.Context) (map[string]any, error) {
	ti := actx.TaskInstance()
	atStart := ""
	if note := actx.DagRun().Note; note != nil {
		atStart = *note
	}
	update := fmt.Sprintf("try %d started with %q", ti.TryNumber, atStart)
	if err := airflow.UpdateDagRunNote(actx, update); err != nil {
		return nil, err
	}
	if ti.TryNumber == 1 {
		return nil, errors.New("the first try fails, to be retried")
	}
	afterUpdate := ""
	if note := actx.DagRun().Note; note != nil {
		afterUpdate = *note
	}
	return map[string]any{
		"try_number":        ti.TryNumber,
		"max_tries":         ti.MaxTries,
		"note_at_start":     atStart,
		"note_after_update": afterUpdate,
	}, nil
}

// newPreviousRunDag has a task that fails when the run's conf says so, and otherwise reports the
// previous successful Dag run.
func newPreviousRunDag() *airflow.DagRef {
	dag := airflow.Dag("go_native_previous_run", airflow.DagSpec{Queue: "golang"})
	dag.Task(previous)
	return dag
}

type previousConf struct {
	Fail bool `json:"fail"`
}

func previous(actx airflow.Context) (map[string]any, error) {
	var conf previousConf
	if err := actx.DagRun().UnmarshalConf(&conf); err != nil {
		return nil, err
	}
	if conf.Fail {
		return nil, errors.New("this run is told to fail")
	}
	prev, err := airflow.GetPreviousSuccessfulDagRun(actx)
	if err != nil {
		return nil, err
	}
	if prev == nil {
		return map[string]any{"found": false}, nil
	}
	return map[string]any{
		"found":               true,
		"data_interval_start": formatTime(prev.DataIntervalStart),
		"data_interval_end":   formatTime(prev.DataIntervalEnd),
		"start_date":          formatTime(prev.StartDate),
		"end_date":            formatTime(prev.EndDate),
	}, nil
}

// newDagRunNoteDag has a task that sets, replaces or removes the Dag run note as the run's conf
// says.
func newDagRunNoteDag() *airflow.DagRef {
	dag := airflow.Dag("go_native_dag_run_note", airflow.DagSpec{Queue: "golang"})
	dag.Task(updateNote)
	return dag
}

// noteConf is the conf of a run of go_native_dag_run_note: a note to set, or a length for a note of
// that many characters, which is refused above 1000.
type noteConf struct {
	Note *string `json:"note"`
	Long int     `json:"long"`
}

func updateNote(actx airflow.Context) error {
	var conf noteConf
	if err := actx.DagRun().UnmarshalConf(&conf); err != nil {
		return err
	}
	switch {
	case conf.Long > 0:
		return airflow.UpdateDagRunNote(actx, strings.Repeat("x", conf.Long))
	case conf.Note != nil:
		return airflow.UpdateDagRunNote(actx, *conf.Note)
	}
	return errors.New(`the conf needs "note" or "long"`)
}
