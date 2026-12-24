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

package bundle

import (
	"context"
	"log/slog"
	"time"

	"github.com/apache/airflow/go-sdk/sdk"
)

// CallbackSource says what a callback is called for. The values are those of
// airflow.CallbackSource.
type CallbackSource string

// The sources of a callback.
const (
	CallbackSourceTask     CallbackSource = "task"
	CallbackSourceDag      CallbackSource = "dag"
	CallbackSourceDeadline CallbackSource = "deadline"
)

// DeadlineInfo is the deadline that a deadline callback is called for.
type DeadlineInfo struct {
	ID           string
	DeadlineTime time.Time
}

// CallbackEnv is what the runtime knows about one call of a callback. It is plain data: pkg/execution
// fills it and package airflow turns it into the CallbackContext of the author's function, because
// pkg/execution cannot import airflow.
type CallbackEnv struct {
	Source CallbackSource
	// TaskInstance is the task instance of a task callback, with its DagRun set unless Airflow
	// sent no run context (a task that ended in the triggerer).
	TaskInstance *sdk.TaskInstance
	// DagRun is the Dag run of a Dag callback or a deadline callback.
	DagRun *sdk.DagRun
	// Error is the error text of a failed or retried task.
	Error string
	// Reason is why a Dag run ended.
	Reason string
	// Deadline is the missed deadline of a deadline callback.
	Deadline *DeadlineInfo
	Client   sdk.Client
	Logger   *slog.Logger
}

// Callback is one function that the runtime calls. Name identifies it in the log.
type Callback struct {
	Name string
	Run  func(ctx context.Context, env CallbackEnv) error
}

// DagCallbacks are the functions of one Dag from airflow.Dag, in the order the author listed them.
type DagCallbacks struct {
	OnSuccess, OnFailure []Callback
	Deadline             []DeadlineCallback
}

// DeadlineCallback is the callback of one deadline alert, found by the name of its function.
type DeadlineCallback struct {
	Path string
	Callback
}

// TaskCallbacks are the functions of one task of a Dag from airflow.Dag, in the order the author
// listed them.
type TaskCallbacks struct {
	OnExecute, OnSuccess, OnFailure, OnRetry, OnSkipped []Callback
}

// TaskInfo is what a listener reads of a task of a Dag from airflow.Dag, which the runtime reports
// in TaskStarted. The assets of the task come from its run context.
type TaskInfo struct {
	// TaskType is the task_type that the serialized Dag carries for the task.
	TaskType string
	// Owner is the owner of the task.
	Owner string
	// DagOwner is the owners of the tasks of the Dag, de-duplicated, sorted and joined by ", ".
	DagOwner string
	// Tags are the tags of the Dag, sorted, without repeats.
	Tags []string
	// Timetable is the stored form of the Dag's timetable.
	Timetable map[string]any
}

// CallbackLookup is an optional interface of a [Bundle]. A bundle that holds Dags from airflow.Dag
// implements it, and the runtime asks it for the callbacks to run. A bundle without it answers every
// callback request with an error and sends no TaskStarted.
type CallbackLookup interface {
	// LookupDagCallbacks returns the callbacks of the Dag, and false for a Dag the bundle does not
	// hold from airflow.Dag.
	LookupDagCallbacks(dagID string) (DagCallbacks, bool)
	// LookupTaskCallbacks returns the callbacks of the task, and false for an unknown task and for
	// a task handler.
	LookupTaskCallbacks(dagID, taskID string) (TaskCallbacks, bool)
	// DescribeTask describes the task for TaskStarted, and false for a task handler, which sends
	// none, and for an unknown task.
	DescribeTask(dagID, taskID string) (TaskInfo, bool)
}
