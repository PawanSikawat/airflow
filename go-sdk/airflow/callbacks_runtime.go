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
	"maps"
	"slices"
	"strings"

	"github.com/apache/airflow/go-sdk/internal/bundle"
)

var _ bundle.CallbackLookup = coordinatorSource{}

// callbackFuncs returns the functions of this SDK among callbacks, as the runtime calls them, in the
// order the author listed them. A python.CallbackRef among them runs in Airflow, in Python, and is
// left out.
func callbackFuncs(callbacks []Callback) []bundle.Callback {
	var funcs []bundle.Callback
	for _, callback := range callbacks {
		if fn, ok := callback.(CallbackFunc); ok && fn != nil {
			funcs = append(funcs, wrapCallback(fn))
		}
	}
	return funcs
}

// wrapCallback turns fn into the function the runtime calls: it builds the CallbackContext of fn
// from what the runtime knows about the call. pkg/execution cannot import this package, so the
// context is built here.
func wrapCallback(fn CallbackFunc) bundle.Callback {
	return bundle.Callback{
		Name: funcName(fn),
		Run: func(ctx context.Context, env bundle.CallbackEnv) error {
			return fn(newCallbackContext(ctx, valuesOf(env)))
		},
	}
}

func valuesOf(env bundle.CallbackEnv) callbackValues {
	values := callbackValues{
		logger:       env.Logger,
		client:       env.Client,
		source:       CallbackSource(env.Source),
		errorMessage: env.Error,
		reason:       env.Reason,
	}
	if env.TaskInstance != nil {
		values.ti, values.hasTI = *env.TaskInstance, true
	}
	if env.DagRun != nil {
		values.dagRun, values.hasDagRun = *env.DagRun, true
	}
	if env.Deadline != nil {
		values.deadline = DeadlineInfo{ID: env.Deadline.ID, DeadlineTime: env.Deadline.DeadlineTime}
		values.hasDeadline = true
	}
	return values
}

// deadlineFuncs returns the callback of each alert that calls a function of this SDK, found by the
// name of the function. An alert whose callback is a python.CallbackRef runs in Python.
func deadlineFuncs(alerts []DeadlineAlert) []bundle.DeadlineCallback {
	var funcs []bundle.DeadlineCallback
	for _, alert := range alerts {
		fn, ok := alert.Callback.(CallbackFunc)
		if !ok || fn == nil {
			continue
		}
		path, err := callbackFunctionName(fn)
		if err != nil {
			continue
		}
		funcs = append(funcs, bundle.DeadlineCallback{Path: path, Callback: wrapCallback(fn)})
	}
	return funcs
}

// LookupDagCallbacks returns the functions of the Dag that this SDK runs, and false for a Dag that
// the bundle does not hold from airflow.Dag.
func (s coordinatorSource) LookupDagCallbacks(dagID string) (bundle.DagCallbacks, bool) {
	s.dags.mu.Lock()
	dag, ok := s.dags.dags[dagID]
	s.dags.mu.Unlock()
	if !ok {
		return bundle.DagCallbacks{}, false
	}
	// dag.spec holds the Dag's own copies of the lists, and wrapping a function runs no author code.
	dag.mu.Lock()
	spec := dag.spec
	dag.mu.Unlock()
	return bundle.DagCallbacks{
		OnSuccess: callbackFuncs(spec.OnSuccessCallback),
		OnFailure: callbackFuncs(spec.OnFailureCallback),
		Deadline:  deadlineFuncs(spec.Deadline),
	}, true
}

// LookupTaskCallbacks returns the functions of the task that this SDK runs, and false for an unknown
// task and for a task handler, which belongs to a Python Dag.
func (s coordinatorSource) LookupTaskCallbacks(
	dagID, taskID string,
) (bundle.TaskCallbacks, bool) {
	s.dags.mu.Lock()
	dag, ok := s.dags.dags[dagID]
	s.dags.mu.Unlock()
	if !ok {
		return bundle.TaskCallbacks{}, false
	}
	dag.mu.Lock()
	ref, ok := dag.tasksByID[taskID]
	var spec TaskSpec
	if ok {
		spec = ref.spec
	}
	dag.mu.Unlock()
	if !ok {
		return bundle.TaskCallbacks{}, false
	}
	return bundle.TaskCallbacks{
		OnExecute: callbackFuncs(spec.OnExecuteCallback),
		OnSuccess: callbackFuncs(spec.OnSuccessCallback),
		OnFailure: callbackFuncs(spec.OnFailureCallback),
		OnRetry:   callbackFuncs(spec.OnRetryCallback),
		OnSkipped: callbackFuncs(spec.OnSkippedCallback),
	}, true
}

// defaultOwner is the owner of a task that sets none, as Python's DEFAULT_OWNER.
const defaultOwner = "airflow"

// DescribeTask returns what the runtime tells the supervisor about the task of a Dag from airflow.Dag
// in TaskStarted, so that listeners read it as they read a Python task. It returns false for a task
// handler, whose Dag Python owns, and for an unknown task.
func (s coordinatorSource) DescribeTask(dagID, taskID string) (bundle.TaskInfo, bool) {
	s.dags.mu.Lock()
	dag, ok := s.dags.dags[dagID]
	s.dags.mu.Unlock()
	if !ok {
		return bundle.TaskInfo{}, false
	}
	dag.mu.Lock()
	defer dag.mu.Unlock()
	task, ok := dag.tasksByID[taskID]
	if !ok {
		return bundle.TaskInfo{}, false
	}
	owners := map[string]bool{}
	for _, each := range dag.tasks {
		owners[ownerOf(each.spec)] = true
	}
	return bundle.TaskInfo{
		TaskType:  taskTypeOf(task),
		Owner:     ownerOf(task.spec),
		DagOwner:  strings.Join(slices.Sorted(maps.Keys(owners)), ", "),
		Tags:      sortedUnique(dag.spec.Tags),
		Timetable: placeholderTimetable(dag.timetable),
	}, true
}

func ownerOf(spec TaskSpec) string {
	if spec.Owner == "" {
		return defaultOwner
	}
	return spec.Owner
}

// sortedUnique returns the values sorted and without repeats, as Python's serializer writes the
// tags that a Dag keeps in a set.
func sortedUnique(values []string) []string {
	return slices.Compact(slices.Sorted(slices.Values(values)))
}

// placeholderTimetable is the stored form {__type, __var} of the Dag's timetable that a listener
// reads of a placeholder Dag, as it reads that of a Python Dag. Airflow builds the timetable of a
// schedule string itself, so a string becomes the class Airflow builds for it, a cron string
// the trigger timetable, which Airflow builds unless [scheduler] create_cron_data_intervals is set.
// The interval is a float because Python writes the total_seconds() of the timedelta. A timetable
// that the author built goes as it is written to the Dag.
func placeholderTimetable(timetable resolvedTimetable) map[string]any {
	stored := func(class string, data map[string]any) map[string]any {
		return map[string]any{"__type": "airflow.timetables." + class, "__var": data}
	}
	switch wire := timetable.wire.(type) {
	case nil:
		return copyJSON(noTimetable).(map[string]any)
	case string:
		switch wire {
		case "@once":
			return stored("simple.OnceTimetable", map[string]any{})
		case "@continuous":
			return stored("simple.ContinuousTimetable", map[string]any{})
		}
		return stored("trigger.CronTriggerTimetable", map[string]any{
			"expression": wire, "timezone": "UTC", "interval": 0.0, "run_immediately": false,
		})
	case map[string]any:
		return copyJSON(wire).(map[string]any)
	}
	return copyJSON(noTimetable).(map[string]any)
}
