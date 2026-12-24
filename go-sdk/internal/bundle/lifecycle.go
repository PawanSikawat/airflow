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
	"log/slog"

	"github.com/apache/airflow/go-sdk/pkg/binding"
)

// The steps of one task run, in the order RunSteps takes them. A step is logged as "Operator step"
// with its name, so that a log shows how far a run got. The runtime takes the resolve step, which
// makes the operator, and the onKill step, which stops it, around RunSteps.
const (
	StepResolve    = "resolve"
	StepConstruct  = "construct"
	StepRender     = "render"
	StepAssets     = "assets"
	StepPreExecute = "preExecute"
	// StepOnExecute is logged only when at least one on-execute callback runs.
	StepOnExecute   = "onExecute"
	StepExecute     = "execute"
	StepDecide      = "decide"
	StepPostExecute = "postExecute"
	StepPush        = "push"
)

// Steps is what the caller of RunSteps adds to the sequence.
type Steps struct {
	// Step is called as each step starts. It may be nil.
	Step func(name string)
	// Render renders the template fields of an operator that has them, after construct. It may be
	// nil, and then no field is rendered.
	Render func(ctx context.Context, renderer Renderer) error
	// Assets looks up the inlets of the task and has Airflow check its assets, after render and
	// before preExecute, as Python's _prepare does. It may be nil, and then nothing is checked.
	Assets func(ctx context.Context) error
	// OnExecute runs the on-execute callbacks of the task, after preExecute and before execute, as
	// Python's _run_pre_execute does. It is not under the execution_timeout and it fails nothing: it
	// has no error to return. It may be nil.
	OnExecute func(ctx context.Context)
	// Push pushes the return value. A nil Push pushes nothing, and NotPushed is called instead.
	Push func(ctx context.Context, value any) error
	// NotPushed is called when Push is nil and the run has a value that it does not push. It may
	// be nil.
	NotPushed func()
}

// RunSteps takes the steps of one task run on operator, in order: construct it from args, render
// its template fields, check its assets, preExecute, the on-execute callbacks, execute under
// timeout, decide for a condition, postExecute, push the return value, and skip the tasks that a
// condition chose to skip. Only execute runs under timeout. It returns the error of the first step that fails, and nothing is pushed after a
// failure. A panic in a step is not recovered. The runtime and the Execute method of a [Task] both
// run a task through it, so there is one sequence.
func RunSteps(
	ctx context.Context,
	logger *slog.Logger,
	operator Operator,
	args []binding.Arg,
	timeout ExecutionTimeout,
	steps Steps,
) error {
	step := func(name string) {
		if steps.Step != nil {
			steps.Step(name)
		}
	}

	step(StepConstruct)
	if err := operator.Bind(ctx, logger, args); err != nil {
		return err
	}

	if renderer, ok := operator.(Renderer); ok && steps.Render != nil {
		if err := steps.Render(ctx, renderer); err != nil {
			return err
		}
	}

	if steps.Assets != nil {
		if err := steps.Assets(ctx); err != nil {
			return err
		}
	}

	if hooks, ok := operator.(PreExecuter); ok && hooks.HasPreExecute() {
		step(StepPreExecute)
		if err := hooks.PreExecute(ctx, logger); err != nil {
			return err
		}
	}

	if steps.OnExecute != nil {
		steps.OnExecute(ctx)
	}

	step(StepExecute)
	var out struct {
		result any
		err    error
	}
	if err := timeout.Run(func() {
		out.result, out.err = operator.Execute(ctx, logger)
	}); err != nil {
		return err
	}
	if out.err != nil {
		return out.err
	}

	value := out.result
	decider, decides := operator.(Decider)
	var skipped []string
	if decides {
		step(StepDecide)
		var err error
		if value, skipped, err = decider.Decide(ctx, logger, value); err != nil {
			return err
		}
	}

	if hooks, ok := operator.(PostExecuter); ok && hooks.HasPostExecute() {
		step(StepPostExecute)
		if err := hooks.PostExecute(ctx, logger, value); err != nil {
			return err
		}
	}

	switch {
	case IsNoResult(value):
	case steps.Push == nil:
		if steps.NotPushed != nil {
			steps.NotPushed()
		}
	default:
		step(StepPush)
		if err := steps.Push(ctx, value); err != nil {
			return err
		}
	}
	if decides {
		return decider.SkipDownstream(ctx, logger, skipped)
	}
	return nil
}

// ExecuteOperatorTask runs task once through [RunSteps], with no runtime around it, and pushes the
// result with the client that ctx carries. It is the Execute method of an [OperatorTask], for a
// caller that holds a plain [Task]; the runtime runs the task through its lifecycle runner instead,
// which adds the supervisor calls, OnKill and the failure funnel to the same steps.
func ExecuteOperatorTask(
	ctx context.Context,
	logger *slog.Logger,
	task OperatorTask,
	args []binding.Arg,
	timeout ExecutionTimeout,
) error {
	client, err := clientFrom(ctx)
	if err != nil {
		return err
	}
	operator, err := task.NewOperator()
	if err != nil {
		return err
	}
	return RunSteps(ctx, logger, operator, args, timeout, Steps{
		Push: func(ctx context.Context, value any) error {
			return PushReturnValue(ctx, value, client)
		},
	})
}
