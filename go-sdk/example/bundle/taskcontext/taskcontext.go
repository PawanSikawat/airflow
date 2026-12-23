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

// Package taskcontext holds the task handler that a Python Dag's stub task runs to report what the
// task's context holds.
package taskcontext

import (
	"reflect"
	"time"

	"github.com/apache/airflow/go-sdk/airflow"
)

// Report returns the task instance and the Dag run as plain values. The times are RFC 3339 strings.
func Report(actx airflow.Context) (map[string]any, error) {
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
