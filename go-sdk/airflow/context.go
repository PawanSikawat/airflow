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

	"github.com/apache/airflow/go-sdk/internal/ctxvalues"
	"github.com/apache/airflow/go-sdk/pkg/binding"
	"github.com/apache/airflow/go-sdk/sdk"
)

type (
	// TaskInstance identifies the task instance a handler is running for.
	TaskInstance = sdk.TaskInstance

	// DagRun identifies the Dag run the task instance belongs to,
	// and carries its scheduling timestamps, run type, and configuration.
	DagRun = sdk.DagRun

	// XComSequence is every value a mapped task or a loop body task stored, fetched as it is
	// read. See [sdk.XComSequence].
	XComSequence = sdk.XComSequence
)

// SkipTask ends the task instance as skipped when a handler returns it, or an error that wraps it,
// as Python's AirflowSkipException does: errors.Is(err, airflow.SkipTask). Nothing the handler
// returned is pushed. It is the same value as [sdk.SkipTask].
var SkipTask = sdk.SkipTask

// SetRenderedMapIndex labels the task instance that actx runs, as Python's map_index_template does,
// and Airflow shows the label in place of the map index. Call it for an instance of a mapped task
// to say what the instance works on. The server refuses an empty label, and its refusal is the
// error returned.
//
// A client that cannot label an instance, such as a test double, gets a warning in the task log
// and no error.
func SetRenderedMapIndex(actx Context, label string) error {
	labeller, ok := actx.Client().(sdk.RenderedMapIndexClient)
	if !ok {
		actx.Logger().
			Warn("Not labelling the task instance: this client cannot label a task instance",
				"label", label)
		return nil
	}
	if err := labeller.SetRenderedMapIndex(actx, label); err != nil {
		return fmt.Errorf("airflow.SetRenderedMapIndex: %w", err)
	}
	return nil
}

// Context is the first parameter of every task handler.
// It is a context.Context bound to the running task, so actx.Done() fires when the supervisor
// asks the task to stop, and it exposes what Airflow gives the task: [Context.Logger],
// [Context.Client], [Context.TaskInstance], [Context.DagRun] and, for a task in a loop,
// [Context.Loop]. For the assets of a task it has [Context.OutletEvents] and
// [Context.TriggeringAssetEvents].
//
// [NewContext] builds one. The zero Context is not usable.
type Context struct {
	context.Context

	values taskValues
}

// taskValues is what NewContext stores on the context chain so FromContext can recover it.
type taskValues struct {
	logger *slog.Logger
	client sdk.Client
	// ti is the one stored copy. Its DagRun is the Dag run, so the two cannot disagree.
	ti TaskInstance
}

type contextKey struct{}

// NewContext returns a [Context] backed by ctx.
// It panics if ctx, logger or client is nil, so every accessor on the returned Context is safe.
//
// The Context stores one TaskInstance, with the Dag run nested in its DagRun field. Pass the same
// Dag run in both ti.DagRun and dagRun, or leave ti.DagRun nil, as code written against go-sdk
// v1.0.0 does. With a nil ti.DagRun, NewContext stores dagRun as it is and ti as it is, so
// DagRun returns exactly what was passed, the flat DagID and RunID of ti are not filled from
// dagRun, and nothing panics. With ti.DagRun set, NewContext panics, naming the field, when it
// differs from a dagRun that is not the zero value, or when ti.DagID or ti.RunID differs from
// the one in ti.DagRun. A zero dagRun leaves ti.DagRun as it is.
//
// The TaskInstance of the returned Context is not equal to ti, because its DagRun is a pointer to
// the stored Dag run. A test that compares it with the ti it passed sees the difference in DagRun
// only: set ti.DagRun to the Dag run it passed, or compare the fields.
//
// The runtime calls it when it binds a handler's first parameter.
// Call it directly to unit-test a handler:
//
//	actx := airflow.NewContext(
//		t.Context(), slog.Default(), fakeClient,
//		airflow.TaskInstance{TaskID: "transform", TryNumber: 1},
//		airflow.DagRun{DagID: "py_etl", RunID: "run1"},
//	)
//	require.NoError(t, transform(actx, "US"))
func NewContext(
	ctx context.Context,
	logger *slog.Logger,
	client sdk.Client,
	ti TaskInstance,
	dagRun DagRun,
) Context {
	switch {
	case ctx == nil:
		panic("airflow.NewContext: nil context.Context")
	case logger == nil:
		panic("airflow.NewContext: nil logger")
	case client == nil:
		panic("airflow.NewContext: nil client")
	}
	values := taskValues{
		logger: logger,
		client: client,
		ti:     ctxvalues.Stored("airflow.NewContext", ti, dagRun),
	}
	return Context{Context: context.WithValue(ctx, contextKey{}, values), values: values}
}

// Package binding builds the Context for every handler call. It gets NewContext here
// because it cannot import this package. See binding.RegisterTaskContext.
func init() { binding.RegisterTaskContext(NewContext) }

// FromContext recovers the Airflow surface inside a helper typed as a plain context.Context,
// reporting whether ctx carries one.
//
// It succeeds for the [Context] a handler was given and for any context derived from it.
// The returned Context keeps ctx, so a deadline or cancellation added on the way down applies.
func FromContext(ctx context.Context) (Context, bool) {
	if ctx == nil {
		return Context{}, false
	}
	values, ok := ctx.Value(contextKey{}).(taskValues)
	if !ok {
		return Context{}, false
	}
	return Context{Context: ctx, values: values}, true
}

// Logger writes to the task's Airflow log.
// The logger takes a context, so pass the same Context: actx.Logger().InfoContext(actx, "msg").
func (c Context) Logger() *slog.Logger { return c.values.logger }

// Client reads Airflow Variables, Connections and XCom.
// Its calls take a context, so pass the same Context: actx.Client().GetVariable(actx, "name").
func (c Context) Client() sdk.Client { return c.values.client }

// TaskInstance identifies the task instance that is executing. Its DagRun is a copy: writing to
// it changes nothing that DagRun or a later call returns. It is not equal to the TaskInstance
// that NewContext was given unless that one had the same Dag run in DagRun, because DagRun is a
// pointer to the stored Dag run.
func (c Context) TaskInstance() TaskInstance {
	return ctxvalues.OwnDagRun(c.values.ti)
}

// DagRun identifies the Dag run the task instance belongs to. It is the Dag run of
// [Context.TaskInstance], as a shallow copy: its Conf map and its pointer fields are shared, so do
// not write through them.
func (c Context) DagRun() DagRun {
	if c.values.ti.DagRun == nil {
		return DagRun{}
	}
	return *c.values.ti.DagRun
}
