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
	"maps"
	"slices"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/pkg/binding"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

// The steps of one task run, in the order the runner takes them. Each logs "Operator step" with
// its name, so that a log shows how far a run got.
const (
	stepResolve     = "resolve"
	stepConstruct   = "construct"
	stepRender      = "render"
	stepPreExecute  = "preExecute"
	stepExecute     = "execute"
	stepDecide      = "decide"
	stepPostExecute = "postExecute"
	stepPush        = "push"
)

// runLifecycle runs task through the steps that every task of a bundle takes: resolve the
// operator, construct it from the arguments, execute it, decide which tasks to skip when it is a
// condition, push its result, and report. Only execute runs under execution_timeout, as in Python.
//
// pushesReturnValue is false for a task whose do_xcom_push is false: it pushes no return_value XCom,
// and a condition still skips its tasks.
//
// An operator with an OnKill method has it called when the task's context is cancelled, by the
// execution_timeout or a stop of the runtime, from the moment the operator exists until the body is
// built; the runner waits for it before it reports. An operator with template fields takes the render step after construct, which asks the supervisor
// to render them. An operator with hooks also takes the preExecute step before execute and the postExecute step
// after decide. A failed hook, or a hook that panics, ends the run as a failed execute does, and
// nothing is pushed.
//
// Every failure leaves through endFailed, and a panic in any step through failPanickedTask.
func runLifecycle(
	ctx context.Context,
	task bundle.OperatorTask,
	args []binding.Arg,
	details *genmodels.StartupDetails,
	client *CoordinatorClient,
	timeout bundle.ExecutionTimeout,
	logger *slog.Logger,
	pushesReturnValue bool,
) (result any) {
	shouldRetry := details.TIContext.ShouldRetry
	defer func() {
		if r := recover(); r != nil {
			result = failPanickedTask(r, shouldRetry, logger)
		}
	}()
	step := func(name string) {
		logger.InfoContext(ctx, "Operator step", "task_id", details.TI.TaskID, "step", name)
	}

	step(stepResolve)
	operator, err := task.NewOperator()
	if err != nil {
		return endFailed(ctx, logger, shouldRetry, err)
	}

	if killer, ok := operator.(bundle.Killer); ok && killer.HasOnKill() {
		watch := armOnKill(ctx, logger, details.TI.TaskID, killer, onKillGrace(logger))
		defer watch.disarm()
	}

	step(stepConstruct)
	if err := operator.Bind(ctx, logger, args); err != nil {
		return endFailed(ctx, logger, shouldRetry, err)
	}

	if renderer, ok := operator.(bundle.Renderer); ok {
		if err := renderTemplateFields(ctx, logger, details, client, renderer); err != nil {
			return endFailed(ctx, logger, shouldRetry, err)
		}
	}

	if hooks, ok := operator.(bundle.PreExecuter); ok && hooks.HasPreExecute() {
		step(stepPreExecute)
		if err := hooks.PreExecute(ctx, logger); err != nil {
			return endFailed(ctx, logger, shouldRetry, err)
		}
	}

	step(stepExecute)
	var out struct {
		result any
		err    error
	}
	if err := timeout.Run(func() {
		out.result, out.err = operator.Execute(ctx, logger)
	}); err != nil {
		return endFailed(ctx, logger, shouldRetry, err)
	}
	if out.err != nil {
		return endFailed(ctx, logger, shouldRetry, out.err)
	}

	value := out.result
	decider, decides := operator.(bundle.Decider)
	var skipped []string
	if decides {
		step(stepDecide)
		if value, skipped, err = decider.Decide(ctx, logger, value); err != nil {
			return endFailed(ctx, logger, shouldRetry, err)
		}
	}

	if hooks, ok := operator.(bundle.PostExecuter); ok && hooks.HasPostExecute() {
		step(stepPostExecute)
		if err := hooks.PostExecute(ctx, logger, value); err != nil {
			return endFailed(ctx, logger, shouldRetry, err)
		}
	}

	switch {
	case !pushesReturnValue:
		logger.InfoContext(ctx, "Not pushing the return value: do_xcom_push is false")
	case !bundle.IsNoResult(value):
		step(stepPush)
		if err := bundle.PushReturnValue(ctx, value, sdk.XComClient(client)); err != nil {
			return endFailed(ctx, logger, shouldRetry, err)
		}
	}
	if decides {
		if err := decider.SkipDownstream(ctx, logger, skipped); err != nil {
			return endFailed(ctx, logger, shouldRetry, err)
		}
	}
	return succeedTask()
}

// endFailed is the one place where a failed step leaves: it ends the run as skipped for an error
// that wraps sdk.SkipTask, which is not a failure and so is decided before should_retry is read,
// and otherwise as a failure that retries when should_retry is set.
func endFailed(ctx context.Context, logger *slog.Logger, shouldRetry bool, err error) any {
	if errors.Is(err, sdk.SkipTask) {
		return skipTask(ctx, logger, err)
	}
	return failTaskWithError(ctx, logger, shouldRetry, err)
}

// renderTemplateFields asks the supervisor to render the template fields that the call passed as a
// literal, in one request, and sets each rendered value. It makes no request when there is none.
// Rendering is not under execution_timeout, as in Python, where only execute is timed.
func renderTemplateFields(
	ctx context.Context,
	logger *slog.Logger,
	details *genmodels.StartupDetails,
	client *CoordinatorClient,
	renderer bundle.Renderer,
) error {
	values := renderer.TemplateValues()
	if len(values) == 0 {
		return nil
	}
	names := slices.Sorted(maps.Keys(values))
	logger.InfoContext(ctx, "Operator step",
		"task_id", details.TI.TaskID, "step", stepRender, "fields", names)
	rendered, err := client.RenderTemplateFields(ctx, values)
	if err != nil {
		return err
	}
	for _, name := range names {
		value, ok := rendered[name]
		if !ok {
			return fmt.Errorf("the supervisor did not render the template field %q", name)
		}
		if err := renderer.SetRendered(name, value); err != nil {
			return err
		}
	}
	return nil
}
