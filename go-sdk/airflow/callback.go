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
	"fmt"
	"log/slog"
	"reflect"
	"time"

	"github.com/apache/airflow/go-sdk/internal/ctxvalues"
	"github.com/apache/airflow/go-sdk/internal/pyref"
	"github.com/apache/airflow/go-sdk/sdk"
)

// Callback is what Airflow calls when a Dag run or a task instance ends, or when a Dag run misses a
// deadline. It is a [CallbackFunc], which the runtime of this SDK calls, or one that [python.CallbackRef]
// or python.AsyncCallbackRef builds, which Airflow calls in Python.
//
// The interface is sealed by what [Dag] accepts: a value of any other type, even one with this
// method, is refused when the Dag is declared.
type Callback interface {
	// CallbackJSON returns the form of a Python callback. A CallbackFunc returns nil.
	CallbackJSON() map[string]any
}

// CallbackFunc is a function of this SDK that runs as a callback. It gets a [CallbackContext] and
// returns an error when it failed. A failure is logged, and never changes the state of a task or a
// Dag run, and the callbacks after it still run.
//
// As a callback of a deadline alert the function must be a top-level one, because the runtime finds
// it by its name: declare it as func escalate(ctx airflow.CallbackContext) error {...}, and not as
// a closure, a method value or an instance of a generic function.
type CallbackFunc func(ctx CallbackContext) error

// CallbackJSON returns nil, because the runtime of this SDK runs a CallbackFunc and Airflow never
// sees it.
func (CallbackFunc) CallbackJSON() map[string]any { return nil }

// CallbackSource says what a callback is called for.
type CallbackSource string

const (
	// SourceTask is a callback of a task instance: it runs when the task starts, succeeds, fails,
	// is retried or is skipped.
	SourceTask CallbackSource = "task"
	// SourceDag is a callback of a Dag: it runs when a Dag run succeeds or fails.
	SourceDag CallbackSource = "dag"
	// SourceDeadline is the callback of a deadline alert: it runs when a Dag run misses its deadline.
	SourceDeadline CallbackSource = "deadline"
)

// DeadlineInfo is a deadline that a Dag run missed.
type DeadlineInfo struct {
	// ID identifies the deadline.
	ID string
	// DeadlineTime is when the deadline fell.
	DeadlineTime time.Time
}

// CallbackContext is the first parameter of every [CallbackFunc]. It is a context.Context bound to
// the process that runs the callback, so ctx.Done() fires when Airflow asks that process to stop,
// and it exposes what Airflow gives the callback. What applies depends on [CallbackContext.Source]:
// the accessors that do not apply return false or an empty string.
//
// The zero CallbackContext is not usable.
type CallbackContext struct {
	context.Context

	values callbackValues
}

// callbackValues is what a callback is called with.
type callbackValues struct {
	logger *slog.Logger
	client sdk.Client
	source CallbackSource

	// ti is the task instance, when the callback has one; its DagRun is the Dag run of the task.
	ti    TaskInstance
	hasTI bool
	// dagRun is the Dag run, when the callback has one on its own.
	dagRun    DagRun
	hasDagRun bool

	errorMessage string
	reason       string
	deadline     DeadlineInfo
	hasDeadline  bool
}

// newCallbackContext returns the CallbackContext of a callback that runs in ctx with values. The
// runtime builds the values and holds them to what the source of the callback has.
func newCallbackContext(ctx context.Context, values callbackValues) CallbackContext {
	switch {
	case ctx == nil:
		panic("airflow: nil context.Context for a callback")
	case values.logger == nil:
		panic("airflow: nil logger for a callback")
	case values.client == nil:
		panic("airflow: nil client for a callback")
	}
	values.ti = ctxvalues.OwnDagRun(values.ti)
	return CallbackContext{Context: ctx, values: values}
}

// Client reads Airflow Variables, Connections and XCom. Its calls take a context, so pass the same
// CallbackContext: ctx.Client().GetVariable(ctx, "name"). A callback that runs outside the run of a
// task can read, and a call that would change something returns an error.
func (c CallbackContext) Client() sdk.Client { return c.values.client }

// AsContext returns the callback as a [Context], which [Hook.Connection] and the methods of an
// [ObjectStoragePathRef] that read or write take. It is on the callback's own context, so it stops
// when the callback does, and it has the callback's client and logger: a client that reads only, for
// a callback that runs outside the run of a task, and the same rules for whatever the callback does
// with it. [Context.TaskInstance] is the task instance of a task callback, and the zero value for a
// Dag or a deadline callback; [Context.DagRun] is the Dag run of either, or the zero value when
// Airflow sent none. It gives no asset accessor: those need the assets of a run, which a callback
// does not have.
func (c CallbackContext) AsContext() Context {
	ti, _ := c.TaskInstance()
	return NewContext(c, c.values.logger, c.values.client, ti, c.values.dagRun)
}

// Logger writes to the log of whatever the callback runs for.
func (c CallbackContext) Logger() *slog.Logger { return c.values.logger }

// Source says what the callback is called for.
func (c CallbackContext) Source() CallbackSource { return c.values.source }

// TaskInstance returns the task instance a task callback runs for, and false for any other
// callback. Its DagRun is a shallow copy: its Conf map and its pointer fields are shared, so do not
// write through them. The DagRun is nil for a task that Airflow ended in the triggerer, which has no
// run context.
func (c CallbackContext) TaskInstance() (TaskInstance, bool) {
	if !c.values.hasTI {
		return TaskInstance{}, false
	}
	return ctxvalues.OwnDagRun(c.values.ti), true
}

// DagRun returns the Dag run a Dag callback or a deadline callback runs for, and false for any other
// callback, or when Airflow sent none. A task callback reads its Dag run from
// [CallbackContext.TaskInstance]. It is a shallow copy: its Conf map and its pointer fields are
// shared, so do not write through them.
func (c CallbackContext) DagRun() (DagRun, bool) {
	if !c.values.hasDagRun {
		return DagRun{}, false
	}
	return c.values.dagRun, true
}

// ErrorMessage is the text of the error of a task that failed or is retried, which a failure or retry
// callback reads. It is empty for any other callback, and when the task ended with no error.
func (c CallbackContext) ErrorMessage() string { return c.values.errorMessage }

// Reason is why a Dag run ended, for a Dag callback, such as "success", "task_failure" or
// "all_tasks_deadlocked". It is empty for any other callback.
func (c CallbackContext) Reason() string { return c.values.reason }

// MissedDeadline returns the deadline that a deadline callback is called for, and false for any
// other callback.
func (c CallbackContext) MissedDeadline() (DeadlineInfo, bool) {
	return c.values.deadline, c.values.hasDeadline
}

// callbackKind is what a value in a place that takes a [Callback] turned out to be.
type callbackKind int

const (
	// callbackNil is a nil interface or a nil pointer.
	callbackNil callbackKind = iota
	// callbackNilFunc is a CallbackFunc that is nil.
	callbackNilFunc
	// callbackFunction is a CallbackFunc.
	callbackFunction
	// callbackPython is a callback that python.CallbackRef or python.AsyncCallbackRef built.
	callbackPython
	// callbackForeign is a value of another type that has the method.
	callbackForeign
)

// classifyCallback says what cb is. It never calls a method of cb, because a type from another
// package is author code. The *pyref.Callback it returns for callbackPython is the one to read.
func classifyCallback(cb Callback) (callbackKind, *pyref.Callback) {
	switch cb := cb.(type) {
	case nil:
		return callbackNil, nil
	case CallbackFunc:
		if cb == nil {
			return callbackNilFunc, nil
		}
		return callbackFunction, nil
	case *pyref.Callback:
		if cb == nil {
			return callbackNil, nil
		}
		return callbackPython, cb
	}
	if value := reflect.ValueOf(cb); isNilable(value.Kind()) && value.IsNil() {
		return callbackNil, nil
	}
	return callbackForeign, nil
}

func isNilable(kind reflect.Kind) bool {
	switch kind {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan, reflect.Interface:
		return true
	}
	return false
}

// typeOf spells the type of value as an error message does, such as *foo.T.
func typeOf(value any) string { return fmt.Sprintf("%T", value) }
