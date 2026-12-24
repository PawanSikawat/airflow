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
	"fmt"
	"log/slog"
	"reflect"

	"github.com/apache/airflow/go-sdk/pkg/binding"
	"github.com/apache/airflow/go-sdk/sdk"
)

// Operator is the operator of one task run, with its types erased. The runtime drives it through
// the steps of the lifecycle: Bind, then Execute, then the optional steps that its other
// interfaces add. A task function runs as a [TaskOperator].
type Operator interface {
	// Bind takes the arguments of the call and prepares the run. For a task function it reads the
	// upstream XComs the arguments name, so it runs outside the execution_timeout, as in Python.
	Bind(ctx context.Context, logger *slog.Logger, args []binding.Arg) error
	// Execute runs the operator and returns its result. It returns [NoResult] when it has no result
	// value to push. This is the only step that execution_timeout covers.
	Execute(ctx context.Context, logger *slog.Logger) (result any, err error)
}

// Decider is an optional interface of an [Operator]. An If, Switch or branch task implements it:
// the runtime calls Decide after Execute, outside the execution_timeout, pushes the value that it
// returns, and then calls SkipDownstream.
type Decider interface {
	// Decide returns the value to push as the return_value XCom and the task_ids to skip.
	Decide(
		ctx context.Context,
		logger *slog.Logger,
		result any,
	) (value any, skipped []string, err error)
	// SkipDownstream records the task_ids in the skipmixin_key XCom and skips those tasks.
	SkipDownstream(ctx context.Context, logger *slog.Logger, skipped []string) error
}

// Killer is an optional interface of an [Operator]: the runtime calls OnKill, when HasOnKill is
// true, once the task's context is cancelled by the execution_timeout or a stop. ctx is not
// cancelled with the task, and ends after the grace period.
type Killer interface {
	HasOnKill() bool
	OnKill(ctx context.Context)
}

// Renderer is an optional interface of an [Operator] that has template fields: the runtime asks
// the supervisor to render TemplateValues after construct and before PreExecute, and hands each
// rendered value to SetRendered.
type Renderer interface {
	// TemplateValues returns the template fields that the call passed as a literal, by Python
	// name, with the value to render. A field bound to another task's result is not in it.
	TemplateValues() map[string]any
	// SetRendered replaces the value of a template field with the rendered one.
	SetRendered(name string, rendered any) error
}

// PreExecuter is an optional interface of an [Operator]: the runtime calls PreExecute after
// construct, before execute, when HasPreExecute is true.
type PreExecuter interface {
	HasPreExecute() bool
	PreExecute(ctx context.Context, logger *slog.Logger) error
}

// PostExecuter is an optional interface of an [Operator]: the runtime calls PostExecute with the
// result after execute and before it pushes the result, when HasPostExecute is true.
type PostExecuter interface {
	HasPostExecute() bool
	PostExecute(ctx context.Context, logger *slog.Logger, result any) error
}

// KwargsTask marks an [OperatorTask] whose arguments are the bindings of ti_context.provider_operator
// instead of ti_context.arg_bindings.
type KwargsTask interface {
	ReadsOperatorKwargs()
}

// PermanentFailure is a failure that the same task meets on every try, so the runtime ends the task
// as failed without a retry, whatever retries it has.
type PermanentFailure struct {
	Message string
}

func (f *PermanentFailure) Error() string { return f.Message }

// OperatorTask is a [Task] that the runtime runs through the lifecycle steps. Its Execute method
// runs them through [ExecuteOperatorTask], for a caller with no runtime; the runtime does not call
// it.
type OperatorTask interface {
	Task
	// NewOperator creates the operator of one task run. It is the resolve step.
	NewOperator() (Operator, error)
}

// OperatorTaskOf returns the OperatorTask that runs task: task itself, or the task that a
// [MappedTask] wraps. It reports false for a task the runtime runs another way.
func OperatorTaskOf(task Task) (OperatorTask, bool) {
	if mapped, ok := task.(*MappedTask); ok {
		task = mapped.Task
	}
	operator, ok := task.(OperatorTask)
	return operator, ok
}

type noResult struct{}

// NoResult is what [Operator.Execute] returns for a run that has no result value, such as a task
// function that returns only an error. The runtime pushes no XCom for it. A nil result is a value:
// a typed nil pointer or nil interface is pushed as null.
var NoResult any = noResult{}

// IsNoResult reports whether result is [NoResult].
func IsNoResult(result any) bool {
	_, ok := result.(noResult)
	return ok
}

// TaskOperator runs one call of a task function, from airflow.DagRef.Task or airflow.TaskHandler,
// as an [Operator]. It has no hooks, no template fields and no OnKill.
type TaskOperator struct {
	task        *taskFunction
	client      sdk.Client
	reflectArgs []reflect.Value
}

var _ Operator = (*TaskOperator)(nil)

// branchOperator is the operator of a task from NewPositionalBranchFunction. It decides which
// downstream tasks to skip.
type branchOperator struct {
	TaskOperator
	branch *branchRun
}

var (
	_ Operator = (*branchOperator)(nil)
	_ Decider  = (*branchOperator)(nil)
)

// NewOperator creates the operator of one run of the task function.
func (f *taskFunction) NewOperator() (Operator, error) {
	if f.decide != nil {
		return &branchOperator{TaskOperator: TaskOperator{task: f}}, nil
	}
	return &TaskOperator{task: f}, nil
}

var _ OperatorTask = (*taskFunction)(nil)

// Bind reads the supplied TaskFlow arguments. A task that skips tasks checks first that the
// runtime can, so that a runtime that cannot fails the task before the function has any effect.
func (o *TaskOperator) Bind(ctx context.Context, logger *slog.Logger, args []binding.Arg) error {
	client, err := clientFrom(ctx)
	if err != nil {
		return err
	}
	o.client = client
	o.reflectArgs, err = o.task.plan.Resolve(ctx, logger, client, args)
	return err
}

// Bind is Bind of TaskOperator, after the check that the runtime can skip tasks.
func (o *branchOperator) Bind(
	ctx context.Context,
	logger *slog.Logger,
	args []binding.Arg,
) error {
	if _, err := clientFrom(ctx); err != nil {
		return err
	}
	branch, err := startBranch(ctx)
	if err != nil {
		return err
	}
	o.branch = branch
	return o.TaskOperator.Bind(ctx, logger, args)
}

// Execute calls the function.
func (o *TaskOperator) Execute(_ context.Context, _ *slog.Logger) (any, error) {
	slog.Debug("Attempting to call fn", "fn", o.task.fn, "args", o.reflectArgs)
	return o.task.results(o.task.fn.Call(o.reflectArgs))
}

// results turns what the function returned into the result of the run, or its error.
func (f *taskFunction) results(retValues []reflect.Value) (any, error) {
	if errResult := retValues[len(retValues)-1].Interface(); errResult != nil {
		err, ok := errResult.(error)
		if !ok {
			return nil, fmt.Errorf(
				"failed to extract task error result as it is not of error interface: %v",
				errResult,
			)
		}
		return nil, err
	}
	// A function that returns only an error has no result to push.
	if len(retValues) > 1 {
		return retValues[0].Interface(), nil
	}
	return NoResult, nil
}

// Decide passes the result to the decide function of the task.
func (o *branchOperator) Decide(
	_ context.Context,
	_ *slog.Logger,
	result any,
) (any, []string, error) {
	return o.task.decide(result)
}

// SkipDownstream records the skipped tasks and skips them.
func (o *branchOperator) SkipDownstream(
	ctx context.Context,
	logger *slog.Logger,
	skipped []string,
) error {
	return o.branch.skipDownstream(ctx, o.client, skipped, logger)
}
