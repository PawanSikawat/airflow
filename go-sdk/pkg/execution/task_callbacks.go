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

package execution

import (
	"context"
	"log/slog"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

// ownRun is what Serve gives RunTask for the run of a task of a Dag from airflow.Dag: whether to
// describe the task to the supervisor with TaskStarted, and the callbacks of the task. RunTask with
// no ownRun in its context sends no TaskStarted and runs no callback, so that it stays the entry for
// tests of the task alone.
type ownRun struct {
	// info is nil for a task that sends no TaskStarted, such as a task handler.
	info      *bundle.TaskInfo
	callbacks bundle.TaskCallbacks
}

type ownRunKey struct{}

func ownRunOf(ctx context.Context) *ownRun {
	run, _ := ctx.Value(ownRunKey{}).(*ownRun)
	return run
}

// runTaskWithCallbacks is RunTask with what Serve adds: TaskStarted before anything else, the
// on-execute callbacks between preExecute and execute, and, in the function it returns, the callbacks
// of the state the run ended in. The caller sends the terminal body first and then calls the function,
// because Python runs these callbacks after the state is sent.
func runTaskWithCallbacks(
	ctx context.Context,
	b bundle.Bundle,
	details *genmodels.StartupDetails,
	comm *CoordinatorComm,
	logger *slog.Logger,
) (result any, afterFinal func()) {
	var run ownRun
	if lookup, ok := b.(bundle.CallbackLookup); ok {
		if info, ok := lookup.DescribeTask(details.TI.DagID, details.TI.TaskID); ok {
			run.info = &info
		}
		run.callbacks, _ = lookup.LookupTaskCallbacks(details.TI.DagID, details.TI.TaskID)
	}
	result = RunTask(context.WithValue(ctx, ownRunKey{}, &run), b, details, comm, logger)
	return result, func() { runStateCallbacks(ctx, run.callbacks, result, details, comm, logger) }
}

// callbacksOf returns the functions to run for the terminal body of a task, their kind as Python logs
// it, and the error text that the callback reads. A deferral, a reschedule and a removed task have none, as in Python.
func callbacksOf(
	callbacks bundle.TaskCallbacks,
	result any,
) (list []bundle.Callback, kind, text string) {
	switch body := result.(type) {
	case genmodels.SucceedTask:
		return callbacks.OnSuccess, "on_success_callback", ""
	case genmodels.RetryTask:
		return callbacks.OnRetry, "on_retry_callback", ifaceString(body.Error)
	case genmodels.TaskState:
		switch body.State {
		case genmodels.TaskStateStateFailed:
			return callbacks.OnFailure, "on_failure_callback", ifaceString(body.Error)
		case genmodels.TaskStateStateSkipped:
			return callbacks.OnSkipped, "on_skipped_callback", ""
		}
	}
	return nil, "", ""
}

// runStateCallbacks runs the callbacks of the state that the task ended in, after the state was sent.
// The comm is the second handle on the socket, because the task's own handle closed with the final
// frame so that a task that outlived its timeout cannot send after it. A callback gets a new client
// over that handle, which has none of the task's assets, and not the restricted client of
// execute_callback: the supervisor serves the runtime until it exits, and Python gives such a
// callback the whole context. The asset accessors are therefore not available to it. It never
// changes the state that was sent, and a SIGTERM that ends ctx stops the rest.
func runStateCallbacks(
	ctx context.Context,
	callbacks bundle.TaskCallbacks,
	result any,
	details *genmodels.StartupDetails,
	comm *CoordinatorComm,
	logger *slog.Logger,
) {
	list, kind, text := callbacksOf(callbacks, result)
	if len(list) == 0 {
		return
	}
	ti := taskInstanceOf(details)
	dagRun := dagRunOf(details, logger)
	ti.DagRun = &dagRun
	env := bundle.CallbackEnv{
		Source:       bundle.CallbackSourceTask,
		TaskInstance: &ti,
		Error:        text,
		Client:       sdk.Client(NewCoordinatorClient(comm.AfterFinal(), details.TI.ID)),
		Logger:       logger,
	}
	outcome := runCallbackList(ctx, logger, kind, list, env)
	logger.Info("Task callbacks finished", "ran", outcome.ran, "failed", outcome.failed,
		"skipped", outcome.skipped)
}

// onExecute runs the on-execute callbacks of the task. It is the step between preExecute and execute,
// so it is not under the execution_timeout, and a function that fails or panics is logged and the
// next one runs: Python catches it and does not fail the task. The step is logged only when a function
// runs, so the steps of a task with no callback stay as they were: RunTask puts nothing in the context
// for a task with none, so this is not called.
func onExecute(
	ctx context.Context,
	logger *slog.Logger,
	list []bundle.Callback,
	ti sdk.TaskInstance,
	client sdk.Client,
) {
	logger.InfoContext(ctx, "Operator step", "task_id", ti.TaskID, "step", bundle.StepOnExecute)
	env := bundle.CallbackEnv{
		Source: bundle.CallbackSourceTask, TaskInstance: &ti, Client: client, Logger: logger,
	}
	runCallbackList(ctx, logger, "on_execute_callback", list, env)
}

// onExecuteKey carries the function that runs the on-execute callbacks, from RunTask to the step.
type onExecuteKey struct{}

func withOnExecute(ctx context.Context, run func(context.Context)) context.Context {
	return context.WithValue(ctx, onExecuteKey{}, run)
}

// runOnExecute runs the on-execute callbacks that RunTask put in ctx, if it did.
func runOnExecute(ctx context.Context) {
	if run, ok := ctx.Value(onExecuteKey{}).(func(context.Context)); ok {
		run(ctx)
	}
}
