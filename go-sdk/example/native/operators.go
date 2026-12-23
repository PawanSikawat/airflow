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

package main

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/provider"
)

// echoArgs are the arguments of the Echo operator. A Templated field is rendered by Airflow with
// the context of a Python task before PreExecute, so "{{ ds }}" is the logical date.
type echoArgs struct {
	Message  airflow.Templated[string]   `airflow:"message,required"`
	Items    airflow.Templated[[]string] `airflow:"items,required"`
	Count    airflow.Templated[int]      `airflow:"count,required"`
	Upstream airflow.Templated[string]   `airflow:"upstream,required"`
	Wait     time.Duration               `airflow:"wait,required"`
	Note     *string                     `airflow:"note"`
}

// echo records the steps it takes, and returns what Execute saw, so a test can compare it with the
// Rendered Template tab and with the log of the run.
type echo struct{ steps []string }

var (
	_ airflow.Operator[echoArgs, map[string]any]     = (*echo)(nil)
	_ airflow.PreExecuter[echoArgs]                  = (*echo)(nil)
	_ airflow.PostExecuter[echoArgs, map[string]any] = (*echo)(nil)
)

func (e *echo) PreExecute(actx airflow.Context, args echoArgs) error {
	e.steps = append(e.steps, "PreExecute")
	actx.Logger().InfoContext(actx, "PreExecute saw", "message", args.Message.Value())
	return nil
}

func (e *echo) Execute(actx airflow.Context, args echoArgs) (map[string]any, error) {
	e.steps = append(e.steps, "Execute")
	actx.Logger().InfoContext(actx, "Execute saw", "message", args.Message.Value())
	note := ""
	if args.Note != nil {
		note = *args.Note
	}
	return map[string]any{
		"message":      args.Message.Value(),
		"items":        args.Items.Value(),
		"count":        args.Count.Value(),
		"upstream":     args.Upstream.Value(),
		"wait_seconds": args.Wait.Seconds(),
		"note":         note,
		"steps":        append([]string(nil), e.steps...),
	}, nil
}

func (e *echo) PostExecute(actx airflow.Context, _ echoArgs, result map[string]any) error {
	actx.Logger().InfoContext(actx, "PostExecute saw", "steps", result["steps"])
	return nil
}

var newEcho = provider.Define(
	provider.Meta{Module: "go_native.operators", ClassName: "Echo"},
	func() airflow.Operator[echoArgs, map[string]any] { return &echo{} },
)

// silentArgs and silent show an operator that returns no result: R is struct{}, so it pushes no
// XCom.
type silentArgs struct {
	Text airflow.Templated[string] `airflow:"text,required"`
}

type silent struct{}

func (silent) Execute(actx airflow.Context, args silentArgs) (struct{}, error) {
	actx.Logger().InfoContext(actx, "Silent saw", "text", args.Text.Value())
	return struct{}{}, nil
}

var newSilent = provider.Define(
	provider.Meta{Module: "go_native.operators", ClassName: "Silent"},
	func() airflow.Operator[silentArgs, struct{}] { return silent{} },
)

func produceText(airflow.Context) (string, error) { return "from produceText: {{ ds }}", nil }

func describeEcho(_ airflow.Context, echoed map[string]any) (string, error) {
	return fmt.Sprintf("echoed %q", echoed["message"]), nil
}

// newOperatorsDag shows an operator task with each kind of argument, the lifecycle steps, and the
// tasks around it: a function task that feeds it, one that reads its result, an operator that
// returns no result, and one whose do_xcom_push is false.
func newOperatorsDag() *airflow.DagRef {
	dag := airflow.Dag("go_native_operators", airflow.DagSpec{
		Queue: "golang",
		Tags:  []string{"go", "native"},
	})
	produced := dag.Task(produceText)
	note := "a note"
	echoed := dag.Task(newEcho(echoArgs{
		Message:  airflow.Of("run on {{ ds }}"),
		Items:    airflow.Of([]string{"{{ ds }}", "plain"}),
		Count:    airflow.Of(3),
		Upstream: airflow.ResultOf[string](produced),
		Wait:     1500 * time.Millisecond,
		Note:     &note,
	}), airflow.TaskSpec{TaskID: "echo"})
	dag.Task(describeEcho, airflow.Inputs(echoed))
	dag.Task(newSilent(silentArgs{Text: airflow.Of("nothing is pushed")}),
		airflow.TaskSpec{TaskID: "silent"}).After(echoed)
	noPush := false
	dag.Task(newEcho(echoArgs{
		Message: airflow.Of("{{ ds }}"), Items: airflow.Of([]string{}), Count: airflow.Of(0),
		Upstream: airflow.Of(""), Wait: time.Second,
	}), airflow.TaskSpec{TaskID: "echo_no_push", DoXComPush: &noPush}).After(echoed)
	return dag
}

// failingArgs are the arguments of the operators that fail on purpose.
type failingArgs struct {
	Where   string                    `airflow:"where,required"`
	Message airflow.Templated[string] `airflow:"message,required"`
}

// failing fails in the step that its argument names. In PreExecute it fails the first try only.
type failing struct{}

var (
	_ airflow.PreExecuter[failingArgs]                  = failing{}
	_ airflow.PostExecuter[failingArgs, map[string]any] = failing{}
)

func (failing) PreExecute(actx airflow.Context, args failingArgs) error {
	if args.Where == "PreExecute" && actx.TaskInstance().TryNumber == 1 {
		return errors.New("PreExecute fails the first try, to be retried")
	}
	return nil
}

func (failing) Execute(actx airflow.Context, args failingArgs) (map[string]any, error) {
	return map[string]any{
		"message": args.Message.Value(), "try_number": actx.TaskInstance().TryNumber,
	}, nil
}

func (failing) PostExecute(_ airflow.Context, args failingArgs, _ map[string]any) error {
	if args.Where == "PostExecute" {
		return errors.New("PostExecute fails, so the result is not pushed")
	}
	return nil
}

var newFailing = provider.Define(
	provider.Meta{Module: "go_native.operators", ClassName: "Failing"},
	func() airflow.Operator[failingArgs, map[string]any] { return failing{} },
)

// newOperatorsErrorsDag has a template that does not render, a PreExecute that fails its first try
// and is retried, and a PostExecute that fails.
func newOperatorsErrorsDag() *airflow.DagRef {
	dag := airflow.Dag("go_native_operators_errors", airflow.DagSpec{
		Queue: "golang",
		Tags:  []string{"go", "native"},
	})
	// A short delay keeps the run fast.
	retryDelay := 5 * time.Second
	dag.Task(newFailing(failingArgs{Where: "Render", Message: airflow.Of("{{ nope.attribute }}")}),
		airflow.TaskSpec{TaskID: "bad_template"})
	dag.Task(newFailing(failingArgs{Where: "PreExecute", Message: airflow.Of("{{ ds }}")}),
		airflow.TaskSpec{TaskID: "flaky_pre", Retries: 1, RetryDelay: &retryDelay})
	dag.Task(newFailing(failingArgs{Where: "PostExecute", Message: airflow.Of("{{ ds }}")}),
		airflow.TaskSpec{TaskID: "bad_post"})
	return dag
}

// waiterArgs and waiter show OnKill. Execute waits until it is stopped, and OnKill logs what it
// sees, so a test can read it from the task log.
type waiterArgs struct {
	Name airflow.Templated[string] `airflow:"name,required"`
}

type waiter struct {
	// execCtx is written by Execute and read by OnKill, which runs on another goroutine.
	execCtx atomic.Pointer[context.Context]
}

var _ airflow.Killer = (*waiter)(nil)

func (w *waiter) Execute(actx airflow.Context, args waiterArgs) (string, error) {
	var execCtx context.Context = actx
	w.execCtx.Store(&execCtx)
	actx.Logger().InfoContext(actx, "Waiting to be stopped", "name", args.Name.Value())
	<-actx.Done()
	return "", actx.Err()
}

// OnKill runs after the context of Execute is cancelled. It guards what Execute stored, because it
// can run before Execute started.
func (w *waiter) OnKill(ctx context.Context) {
	cause, cancelled := "no Execute", false
	if execCtx := w.execCtx.Load(); execCtx != nil {
		cause, cancelled = fmt.Sprint(context.Cause(*execCtx)), (*execCtx).Err() != nil
	}
	actx, ok := airflow.FromContext(ctx)
	if !ok {
		return
	}
	_, hasDeadline := ctx.Deadline()
	actx.Logger().InfoContext(ctx, "OnKill ran",
		"cause", cause, "execute_context_cancelled", cancelled,
		"has_deadline", hasDeadline)
}

var newWaiter = provider.Define(
	provider.Meta{Module: "go_native.operators", ClassName: "Waiter"},
	func() airflow.Operator[waiterArgs, string] { return &waiter{} },
)

// newOperatorsTimeoutDag has an operator that runs past its execution_timeout, so OnKill runs
// when the timeout cancels it.
func newOperatorsTimeoutDag() *airflow.DagRef {
	dag := airflow.Dag("go_native_operators_timeout", airflow.DagSpec{
		Queue: "golang",
		Tags:  []string{"go", "native"},
	})
	dag.Task(newWaiter(waiterArgs{Name: airflow.Of("timeout")}),
		airflow.TaskSpec{TaskID: "waiter", ExecutionTimeout: 5 * time.Second})
	return dag
}

// newOperatorsStopDag has an operator that waits until someone marks its task instance failed,
// which makes the supervisor stop the task, so OnKill runs when the task is stopped.
func newOperatorsStopDag() *airflow.DagRef {
	dag := airflow.Dag("go_native_operators_stop", airflow.DagSpec{
		Queue: "golang",
		Tags:  []string{"go", "native"},
	})
	dag.Task(newWaiter(waiterArgs{Name: airflow.Of("stop")}), airflow.TaskSpec{TaskID: "waiter"})
	return dag
}
