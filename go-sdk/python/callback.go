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

package python

import (
	"fmt"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/internal/pyref"
)

// CallbackOptions are the optional arguments of [CallbackRef].
type CallbackOptions struct {
	// Executor is the executor that runs the callback. An empty Executor leaves it to Airflow. Only
	// the callback of a deadline alert takes one.
	Executor string
}

// AsyncCallbackOptions are the optional arguments of [AsyncCallbackRef].
type AsyncCallbackOptions struct {
	// Queue is the triggerer queue that runs the callback. An empty Queue leaves it to Airflow.
	Queue string
}

const callbackExample = "my_plugin.alerts.notify"

// CallbackRef refers to a Python function or class, such as "my_plugin.alerts.notify", by its import
// path, with the keyword arguments Airflow calls it with, as Python's SyncCallback does. Airflow
// imports and calls it in Python, on a worker, with the Airflow context as the argument "context",
// so kwargs cannot name one. A path is stripped, and a single name is a path too.
//
// kwargs holds the values that [Kwargs] lists. They are encoded when CallbackRef is called, so a
// later change to kwargs changes nothing. A value that fails a check makes [airflow.Dag] panic.
//
// Give it to an [airflow.DeadlineAlert] as its Callback. Only a deadline alert takes an Executor.
func CallbackRef(
	path string,
	kwargs Kwargs,
	opts ...CallbackOptions,
) airflow.Callback {
	const method = "python.CallbackRef"
	ref := &pyref.Callback{Method: method}
	ref.Path, ref.Kwargs, ref.Err = pathAndKwargs(method, path, kwargs, true)
	switch {
	case len(opts) > 1:
		ref.Err = firstError(ref.Err, tooMany(method, "CallbackOptions", len(opts)))
	case len(opts) == 1:
		ref.Executor = opts[0].Executor
		ref.Err = firstError(ref.Err, pyref.CheckName(method, "Executor", ref.Executor))
	}
	return ref
}

// AsyncCallbackRef refers to a Python function or class that runs as the callback of a deadline alert
// in the triggerer, as Python's AsyncCallback does: an async function, or a class with an async
// __call__. Airflow awaits it with the Airflow context as the argument "context". It takes the same
// path and kwargs as [CallbackRef]. Only a deadline alert takes one.
func AsyncCallbackRef(
	path string,
	kwargs Kwargs,
	opts ...AsyncCallbackOptions,
) airflow.Callback {
	const method = "python.AsyncCallbackRef"
	ref := &pyref.Callback{Method: method, Async: true}
	ref.Path, ref.Kwargs, ref.Err = pathAndKwargs(method, path, kwargs, true)
	switch {
	case len(opts) > 1:
		ref.Err = firstError(ref.Err, tooMany(method, "AsyncCallbackOptions", len(opts)))
	case len(opts) == 1:
		ref.Queue = opts[0].Queue
		ref.Err = firstError(ref.Err, pyref.CheckName(method, "Queue", ref.Queue))
	}
	return ref
}

// DeadlineReferenceRef refers to a deadline reference that a Python plugin registers, by its import
// path, such as "my_plugin.deadlines.Landed", with the arguments of its constructor. The class has to
// be a BaseDeadlineReference that the plugin registers with Airflow, which Airflow checks when it
// parses the Dag. Give it to an [airflow.DeadlineAlert] as its Reference.
func DeadlineReferenceRef(path string, kwargs Kwargs) airflow.DeadlineReference {
	const method = "python.DeadlineReferenceRef"
	stripped, encoded, err := pathAndKwargsOf(
		method, path, "a Python deadline reference", "my_plugin.deadlines.Landed", kwargs, false)
	if err != nil {
		return &pyref.DeadlineReference{Err: err}
	}
	return &pyref.DeadlineReference{
		Form: map[string]any{"kind": "python", "path": stripped, "kwargs": encoded},
	}
}

func pathAndKwargs(
	method, path string,
	kwargs Kwargs,
	reserveContext bool,
) (string, map[string]any, error) {
	return pathAndKwargsOf(
		method, path, "a Python callback", callbackExample, kwargs, reserveContext)
}

func pathAndKwargsOf(
	method, path, what, example string,
	kwargs Kwargs,
	reserveContext bool,
) (string, map[string]any, error) {
	stripped, err := pyref.CheckPath(method, path, what, example)
	if err != nil {
		return "", nil, err
	}
	encoded, err := pyref.CheckKwargs(method, kwargs, reserveContext)
	if err != nil {
		return "", nil, err
	}
	return stripped, encoded, nil
}

func firstError(first, second error) error {
	if first != nil {
		return first
	}
	return second
}

func tooMany(method, options string, n int) error {
	return fmt.Errorf("%s takes at most one %s, not %d", method, options, n)
}
