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
