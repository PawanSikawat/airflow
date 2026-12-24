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
	"time"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/pkg/binding"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

// stepResolve is the step that the runner takes itself, before bundle.RunSteps. stepRender names the
// step that RunSteps takes through the Render function the runner gives it.
const (
	stepResolve = bundle.StepResolve
	stepRender  = bundle.StepRender
	stepAssets  = bundle.StepAssets
)

// runLifecycle runs task through the steps that every task of a bundle takes: resolve the
// operator, then bundle.RunSteps for the rest (construct, render, assets, preExecute, execute, decide,
// postExecute, push and skip), and report. Only execute runs under execution_timeout, as in
// Python.
//
// pushesReturnValue is false for a task whose do_xcom_push is false: it pushes no return_value XCom,
// and a condition still skips its tasks.
//
// An operator with an OnKill method has it called when the task's context is cancelled, by the
// execution_timeout or a stop of the runtime, from the moment the operator exists until the body
// is built; the runner waits for it before it reports.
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

	steps := bundle.Steps{
		Step: step,
		Render: func(ctx context.Context, renderer bundle.Renderer) error {
			return renderTemplateFields(ctx, logger, details, client, renderer)
		},
		Assets: func(ctx context.Context) error {
			return prepareAssets(ctx, logger, details, client.assets)
		},
		OnExecute: runOnExecute,
		NotPushed: func() {
			logger.InfoContext(ctx, "Not pushing the return value: do_xcom_push is false")
		},
	}
	if pushesReturnValue {
		steps.Push = func(ctx context.Context, value any) error {
			return bundle.PushReturnValue(ctx, value, sdk.XComClient(client))
		}
	}
	if err := bundle.RunSteps(ctx, logger, operator, args, timeout, steps); err != nil {
		return endFailed(ctx, logger, shouldRetry, err)
	}
	succeeded := succeedTask()
	client.assets.apply(&succeeded)
	return succeeded
}

// endFailed is the one place where a failed step leaves. An error that wraps a
// *bundle.RescheduleRequest ends the run as up_for_reschedule, and one that wraps sdk.SkipTask ends
// it as skipped. Neither is a failure, so both are decided before should_retry is read, as Python
// handles AirflowRescheduleException and AirflowSkipException before it decides on a retry. Any
// other error fails the run, with a retry when should_retry is set, except a
// *bundle.SensorFailure and an *inactiveAssetsError, which Python's task runner also fails without
// asking for a retry, and a *bundle.PermanentFailure, which every try would meet again.
func endFailed(ctx context.Context, logger *slog.Logger, shouldRetry bool, err error) any {
	var reschedule *bundle.RescheduleRequest
	var failure *bundle.SensorFailure
	var inactive *inactiveAssetsError
	var permanent *bundle.PermanentFailure
	switch {
	case errors.As(err, &reschedule):
		return rescheduleTask(ctx, logger, reschedule.At)
	case errors.Is(err, sdk.SkipTask):
		return skipTask(ctx, logger, err)
	case errors.As(err, &failure), errors.As(err, &inactive), errors.As(err, &permanent):
		shouldRetry = false
	}
	return failTaskWithError(ctx, logger, shouldRetry, err)
}

// rescheduleTask logs that the task goes up for reschedule at date, and returns the terminal body
// that says so. The body carries its state, which the schema's default would also give it on decode,
// so that the frame is complete on the wire.
func rescheduleTask(
	ctx context.Context,
	logger *slog.Logger,
	date time.Time,
) genmodels.RescheduleTask {
	logger.InfoContext(ctx, "Rescheduling task, marking task as UP_FOR_RESCHEDULE",
		"reschedule_date", date.UTC())
	return genmodels.RescheduleTask{
		EndDate:        genmodels.Time(time.Now().UTC()),
		RescheduleDate: genmodels.Time(date.UTC()),
		State:          string(genmodels.TaskInstanceStateUpForReschedule),
	}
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

// prepareAssets is the assets step: it looks up the inlet references of the task and has Airflow check
// that none of its assets is inactive, as Python's _prepare does after it renders the templates. A
// task with no inlet and no outlet has nothing to check, and the step is not logged for it.
func prepareAssets(
	ctx context.Context,
	logger *slog.Logger,
	details *genmodels.StartupDetails,
	assets *runAssets,
) error {
	if !assets.declares() {
		return nil
	}
	logger.InfoContext(ctx, "Operator step", "task_id", details.TI.TaskID, "step", stepAssets)
	return assets.prepare(ctx)
}
