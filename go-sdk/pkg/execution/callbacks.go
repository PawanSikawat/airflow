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
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

// errNoCallbackLookup is what a callback request gets from a bundle that cannot look callbacks up.
var errNoCallbackLookup = errors.New("callback requests need a bundle that can look up callbacks")

// runCallbackRequest runs what the supervisor asked for in a callback request: the functions of a
// Dag that ended, of a task that Airflow ended, or of a deadline that a Dag run missed. It sends no
// final frame, because the supervisor that hosts the run reads only the exit code, so the error it
// returns is what makes the process exit non-zero: any function that failed or was never started,
// and a Dag, task or function that the bundle does not have. The Python references of the same request
// run apart, in the Dag processor.
//
// The functions run one after another on this goroutine. One that returns an error or panics is
// logged and counted, and the next still runs, as in Python's Dag processor. A cancelled ctx, which
// is the supervisor's SIGTERM, stops the run before the next function.
func runCallbackRequest(
	ctx context.Context,
	b bundle.Bundle,
	body any,
	comm *CoordinatorComm,
	logger *slog.Logger,
) error {
	list, env, err := callbackRequest(b, body, newCallbackClient(comm), logger)
	if err != nil {
		logger.Error("Cannot run the callbacks", "error", err)
		return err
	}
	if len(list) == 0 {
		logger.Info("No callback function to run")
		return nil
	}
	outcome := runCallbackList(ctx, logger, "", list, env)
	if err := outcome.err(); err != nil {
		return err
	}
	logger.Info("Callbacks finished", "ran", outcome.ran, "failed", outcome.failed)
	return nil
}

// callbackRequest finds the functions that body asks for and the environment they run in.
func callbackRequest(
	b bundle.Bundle,
	body any,
	client sdk.Client,
	logger *slog.Logger,
) ([]bundle.Callback, bundle.CallbackEnv, error) {
	lookup, ok := b.(bundle.CallbackLookup)
	if !ok {
		return nil, bundle.CallbackEnv{}, errNoCallbackLookup
	}
	env := bundle.CallbackEnv{Client: client, Logger: logger}
	switch msg := body.(type) {
	case *genmodels.TaskCallbackStartupDetails:
		callbacks, ok := lookup.LookupTaskCallbacks(msg.TI.DagID, msg.TI.TaskID)
		if !ok {
			return nil, env, fmt.Errorf(
				"Task %q is not a task of Dag %q in this bundle", msg.TI.TaskID, msg.TI.DagID)
		}
		ti := interruptedTaskInstance(msg, logger)
		env.Source, env.TaskInstance, env.Error = bundle.CallbackSourceTask, &ti, ifaceString(msg.Error)
		switch msg.State {
		case genmodels.TaskCallbackStartupDetailsStateUpForRetry:
			return callbacks.OnRetry, env, nil
		case genmodels.TaskCallbackStartupDetailsStateFailed:
			return callbacks.OnFailure, env, nil
		}
		return nil, env, fmt.Errorf(
			"A task callback runs for a failed or retried task, not %q", string(msg.State))
	case *genmodels.DagCallbackStartupDetails:
		callbacks, ok := lookup.LookupDagCallbacks(msg.DagID)
		if !ok {
			return nil, env, fmt.Errorf("Dag %q is not registered in this bundle", msg.DagID)
		}
		env.Source, env.Reason = bundle.CallbackSourceDag, ifaceString(msg.Reason)
		if msg.DagRun != nil {
			dagRun := sdkDagRun(*msg.DagRun, msg.DagID, msg.RunID, logger)
			env.DagRun = &dagRun
		}
		if msg.State == genmodels.DagCallbackStartupDetailsStateSuccess {
			return callbacks.OnSuccess, env, nil
		}
		return callbacks.OnFailure, env, nil
	case *genmodels.DeadlineCallbackStartupDetails:
		callbacks, ok := lookup.LookupDagCallbacks(msg.DagID)
		if !ok {
			return nil, env, fmt.Errorf("Dag %q is not registered in this bundle", msg.DagID)
		}
		dagRun := sdkDagRun(msg.DagRun, msg.DagID, msg.RunID, logger)
		env.Source, env.DagRun = bundle.CallbackSourceDeadline, &dagRun
		env.Deadline = &bundle.DeadlineInfo{
			ID: msg.Deadline.ID, DeadlineTime: time.Time(msg.Deadline.DeadlineTime).UTC(),
		}
		for _, alert := range callbacks.Deadline {
			if alert.Path == msg.Path {
				return []bundle.Callback{alert.Callback}, env, nil
			}
		}
		return nil, env, fmt.Errorf(
			"Dag %q has no deadline alert that calls a function named %q", msg.DagID, msg.Path)
	}
	return nil, bundle.CallbackEnv{}, fmt.Errorf("unexpected callback request %T", body)
}

// interruptedTaskInstance builds the task instance of a task that Airflow ended. Its run context is
// optional, because a task that ended in the triggerer has none: the Dag run is then nil, and the
// start date and the maximum tries are unset, which fails no callback.
func interruptedTaskInstance(
	msg *genmodels.TaskCallbackStartupDetails,
	logger *slog.Logger,
) sdk.TaskInstance {
	ti := sdk.TaskInstance{
		DagID:     msg.TI.DagID,
		RunID:     msg.TI.RunID,
		TaskID:    msg.TI.TaskID,
		MapIndex:  mapIndexPtr(msg.TI.MapIndex),
		TryNumber: msg.TI.TryNumber,
	}
	if run := msg.TIContext; run != nil {
		ti.MaxTries = run.MaxTries
		if start := utcPtr(run.StartDate); start != nil {
			ti.StartDate = *start
		}
		ti.ExpandedTICount = run.ExpandedTICount
		dagRun := sdkDagRun(run.DagRun, msg.TI.DagID, msg.TI.RunID, logger)
		ti.DagRun = &dagRun
	}
	return ti
}

// callbackOutcome is how a run of a list of callback functions went.
type callbackOutcome struct {
	ran, failed int
	// stoppedBefore names the function that was not started because ctx was cancelled, and is empty
	// when every function was started.
	stoppedBefore string
	skipped       int
}

func (o callbackOutcome) err() error {
	switch {
	case o.stoppedBefore != "":
		return fmt.Errorf("Callbacks stopped by SIGTERM before %q", o.stoppedBefore)
	case o.failed > 0:
		return fmt.Errorf("%d of %d callbacks failed", o.failed, o.ran)
	}
	return nil
}

// runCallbackList calls each function of list with env, one after another. A function that returns
// an error or panics is logged with its name and the stack of the panic, and the next one is still
// called. A cancelled ctx stops the run before the next function.
func runCallbackList(
	ctx context.Context,
	logger *slog.Logger,
	kind string,
	list []bundle.Callback,
	env bundle.CallbackEnv,
) callbackOutcome {
	var outcome callbackOutcome
	for i, callback := range list {
		if ctx.Err() != nil {
			outcome.stoppedBefore = callback.Name
			outcome.skipped = len(list) - i
			logger.Error("Callbacks stopped by SIGTERM", "before", callback.Name,
				"skipped", outcome.skipped)
			return outcome
		}
		outcome.ran++
		if err, stack := callOne(ctx, callback, env); err != nil {
			outcome.failed++
			message, attrs := "Callback failed", []any{"callback", callback.Name}
			if env.Source == bundle.CallbackSourceTask {
				// The text and the fields of Python's _run_task_state_change_callbacks.
				message = "Failed to run task callback"
				attrs = []any{"callback", kind, "name", callback.Name}
			}
			attrs = append(attrs, "error", validText(err.Error()))
			if stack != "" {
				attrs = append(attrs, "stack", stack)
			}
			logger.Error(message, attrs...)
		}
	}
	return outcome
}

// callOne calls one callback function, and returns its error, or the panic as an error with the
// stack of the panic.
func callOne(
	ctx context.Context,
	callback bundle.Callback,
	env bundle.CallbackEnv,
) (err error, stack string) {
	defer func() {
		if r := recover(); r != nil {
			err, stack = fmt.Errorf("panic: %v", r), string(debug.Stack())
		}
	}()
	return callback.Run(ctx, env), ""
}
