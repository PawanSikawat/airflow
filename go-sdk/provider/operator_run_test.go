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

package provider_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/internal/fakesupervisor"
	"github.com/apache/airflow/go-sdk/pkg/execution"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/provider"
	"github.com/apache/airflow/go-sdk/sdk"
)

// operatorBundle is a bundle of operator tasks, and says which of them push.
type operatorBundle struct {
	tasks   map[string]bundle.Task
	noPush  map[string]bool
	lookups bool
}

func (b operatorBundle) LookupTask(_, taskID string) (bundle.Task, bool) {
	task, ok := b.tasks[taskID]
	return task, ok
}

func (b operatorBundle) PushesReturnValue(_, taskID string) bool { return !b.noPush[taskID] }

// recorder keeps what the runtime logs.
type recorder struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (r *recorder) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.buf.Write(p)
}

func (r *recorder) records(t *testing.T) []map[string]any {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	var records []map[string]any
	for _, line := range bytes.Split(bytes.TrimSpace(r.buf.Bytes()), []byte("\n")) {
		var record map[string]any
		require.NoError(t, json.Unmarshal(line, &record))
		records = append(records, record)
	}
	return records
}

func (r *recorder) steps(t *testing.T) []string {
	t.Helper()
	steps := []string{}
	for _, record := range r.records(t) {
		if record["msg"] == "Operator step" {
			steps = append(steps, record["step"].(string))
		}
	}
	return steps
}

func (r *recorder) warnings(t *testing.T) []string {
	t.Helper()
	var warnings []string
	for _, record := range r.records(t) {
		if record["level"] == "WARN" {
			warnings = append(warnings, record["msg"].(string))
		}
	}
	return warnings
}

type runOptions struct {
	// ctx is the root context of the task, which a SIGTERM cancels. It defaults to Background.
	ctx context.Context
	// executionTimeout is the ti_context.execution_timeout in seconds, when it is not zero.
	executionTimeout float64
	kwargs           []genmodels.TaskArgBinding
	noProvider       bool
	shouldRetry      bool
	noPush           bool
	reply            func(map[string]any) (map[string]any, map[string]any)
}

type runOutcome struct {
	terminal any
	steps    []string
	requests []map[string]any
	log      *recorder
}

// echoRender renders every template field to itself.
func echoRender(request map[string]any) (map[string]any, map[string]any) {
	if request["type"] == "RenderTemplateFields" {
		return map[string]any{
			"type":   "RenderedTemplateFieldsResult",
			"values": request["values"],
		}, nil
	}
	return nil, nil
}

// requestTypes returns the types of the requests, without the render request.
func (o runOutcome) requestTypes() []string {
	types := []string{}
	for _, request := range o.requests {
		if request["type"] == "RenderTemplateFields" {
			continue
		}
		kind := request["type"].(string)
		if kind == "SetXCom" {
			kind += ":" + request["key"].(string)
		}
		types = append(types, kind)
	}
	return types
}

func literalBinding(name string, value any) genmodels.TaskArgBinding {
	return map[string]any{"name": name, "kind": "literal", "value": value}
}

// run runs the operator task as the task "op" through the real runner.
func run(t *testing.T, task airflow.OperatorTask, opts runOptions) runOutcome {
	t.Helper()
	reply := opts.reply
	if reply == nil {
		reply = echoRender
	}
	supervisor := &fakesupervisor.Supervisor{Reply: reply}
	comm := supervisor.Comm(t)
	b := operatorBundle{
		tasks:  map[string]bundle.Task{"op": task},
		noPush: map[string]bool{"op": opts.noPush},
	}
	unmapped := -1
	details := &genmodels.StartupDetails{
		StartDate: genmodels.Time(time.Date(2026, 12, 1, 8, 30, 0, 0, time.UTC)),
		TI: genmodels.TaskInstance{
			ID: "550e8400-e29b-41d4-a716-446655440000", DagID: "dag", TaskID: "op", RunID: "run1",
			MapIndex: &unmapped,
		},
		BundleInfo: genmodels.BundleInfo{Name: "test", Version: "1.0"},
	}
	details.TIContext.ShouldRetry = opts.shouldRetry
	if !opts.noProvider {
		details.TIContext.ProviderOperator = &genmodels.TIProviderOperator{
			Classpath:         "m.Op",
			Kwargs:            opts.kwargs,
			DownstreamTaskIds: genmodels.DownstreamTaskIds{},
		}
	}
	if opts.executionTimeout != 0 {
		details.TIContext.ExecutionTimeout = opts.executionTimeout
	}
	ctx := opts.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	log := &recorder{}
	logger := slog.New(slog.NewJSONHandler(log, nil))
	terminal := execution.RunTask(ctx, b, details, comm, logger)
	return runOutcome{
		terminal: terminal,
		steps:    log.steps(t),
		requests: supervisor.Requests(),
		log:      log,
	}
}

func assertSucceeded(t *testing.T, terminal any) {
	t.Helper()
	assert.IsType(t, genmodels.SucceedTask{}, terminal)
}

func assertFailed(t *testing.T, terminal any, shouldRetry bool) {
	t.Helper()
	if shouldRetry {
		assert.IsType(t, genmodels.RetryTask{}, terminal)
		return
	}
	state, ok := terminal.(genmodels.TaskState)
	require.True(t, ok, "%T", terminal)
	assert.Equal(t, genmodels.TaskStateStateFailed, state.State)
}

// hooked is an operator that records the calls it gets, and fails where it is told to.
type hookedArgs struct {
	Text airflow.Templated[string] `airflow:"text,required"`
	N    int                       `airflow:"n,required"`
}

type calls struct {
	mu    sync.Mutex
	order []string
	args  []hookedArgs
	post  []string
	made  int
}

func (c *calls) record(name string, args hookedArgs) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.order = append(c.order, name)
	c.args = append(c.args, args)
}

type failures struct{ pre, exec, post string } // "" none, "error", "panic"

type hookedOperator struct {
	calls *calls
	fail  failures
	hooks string // "none", "pre", "post", "both"
}

func (o *hookedOperator) Execute(_ airflow.Context, args hookedArgs) (string, error) {
	o.calls.record("execute", args)
	return o.act(o.fail.exec, "execute", "result of "+args.Text.Value())
}

func (o *hookedOperator) act(how, step, ok string) (string, error) {
	switch how {
	case "error":
		return "", fmt.Errorf("%s failed", step)
	case "panic":
		panic(step + " panicked")
	}
	return ok, nil
}

type preOperator struct{ hookedOperator }

func (o *preOperator) PreExecute(_ airflow.Context, args hookedArgs) error {
	o.calls.record("pre", args)
	_, err := o.act(o.fail.pre, "preExecute", "")
	return err
}

type postOperator struct{ hookedOperator }

func (o *postOperator) PostExecute(_ airflow.Context, args hookedArgs, result string) error {
	o.calls.record("post", args)
	o.calls.mu.Lock()
	o.calls.post = append(o.calls.post, result)
	o.calls.mu.Unlock()
	_, err := o.act(o.fail.post, "postExecute", "")
	return err
}

type bothOperator struct {
	preOperator
	postOperator
}

func (o *bothOperator) Execute(a airflow.Context, args hookedArgs) (string, error) {
	return o.preOperator.Execute(a, args)
}

func defineHooked(c *calls, hooks string, fail failures) func(hookedArgs) airflow.OperatorTask {
	return provider.Define(
		provider.Meta{Module: "m", ClassName: "Op"},
		func() airflow.Operator[hookedArgs, string] {
			c.mu.Lock()
			c.made++
			c.mu.Unlock()
			base := hookedOperator{calls: c, fail: fail, hooks: hooks}
			switch hooks {
			case "pre":
				return &preOperator{base}
			case "post":
				return &postOperator{base}
			case "both":
				return &bothOperator{preOperator{base}, postOperator{base}}
			}
			return &base
		},
	)
}

var hookedKwargs = []genmodels.TaskArgBinding{
	literalBinding("text", "hello"),
	literalBinding("n", 2),
}

// TestOperatorStepsAndOutcomes runs the cross product of the hooks an operator has and where it
// fails, with and without should_retry, and asserts the steps that ran, the terminal body and
// that nothing is pushed after a failure.
func TestOperatorStepsAndOutcomes(t *testing.T) {
	type row struct {
		name      string
		hooks     string
		fail      failures
		wantSteps []string
		wantFails bool
		wantTypes []string
	}
	ok := []string{"SetXCom:return_value"}
	rows := []row{
		{
			"no hooks",
			"none",
			failures{},
			[]string{"resolve", "construct", "render", "execute", "push"},
			false,
			ok,
		},
		{
			"pre",
			"pre",
			failures{},
			[]string{"resolve", "construct", "render", "preExecute", "execute", "push"},
			false,
			ok,
		},
		{
			"post",
			"post",
			failures{},
			[]string{"resolve", "construct", "render", "execute", "postExecute", "push"},
			false,
			ok,
		},
		{
			"both",
			"both",
			failures{},
			[]string{
				"resolve",
				"construct",
				"render",
				"preExecute",
				"execute",
				"postExecute",
				"push",
			},
			false,
			ok,
		},
		{
			"pre error",
			"both",
			failures{pre: "error"},
			[]string{"resolve", "construct", "render", "preExecute"},
			true,
			nil,
		},
		{
			"pre panic",
			"both",
			failures{pre: "panic"},
			[]string{"resolve", "construct", "render", "preExecute"},
			true,
			nil,
		},
		{
			"execute error",
			"both",
			failures{exec: "error"},
			[]string{"resolve", "construct", "render", "preExecute", "execute"},
			true,
			nil,
		},
		{
			"execute panic",
			"both",
			failures{exec: "panic"},
			[]string{"resolve", "construct", "render", "preExecute", "execute"},
			true,
			nil,
		},
		{
			"post error",
			"both",
			failures{post: "error"},
			[]string{"resolve", "construct", "render", "preExecute", "execute", "postExecute"},
			true,
			nil,
		},
		{
			"post panic",
			"both",
			failures{post: "panic"},
			[]string{"resolve", "construct", "render", "preExecute", "execute", "postExecute"},
			true,
			nil,
		},
	}
	for _, r := range rows {
		for _, shouldRetry := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/retry=%t", r.name, shouldRetry), func(t *testing.T) {
				c := &calls{}
				task := defineHooked(
					c,
					r.hooks,
					r.fail,
				)(
					hookedArgs{Text: airflow.Of("hello"), N: 2},
				)

				got := run(t, task, runOptions{kwargs: hookedKwargs, shouldRetry: shouldRetry})

				assert.Equal(t, r.wantSteps, got.steps)
				assert.Equal(t, r.wantTypes, nilIfEmpty(got.requestTypes()))
				if r.wantFails {
					assertFailed(t, got.terminal, shouldRetry)
				} else {
					assertSucceeded(t, got.terminal)
				}
				assert.Equal(t, 1, c.made, "one operator for each run")
				for _, args := range c.args {
					assert.Equal(t, "hello", args.Text.Value())
					assert.Equal(t, 2, args.N)
				}
			})
		}
	}
}

func nilIfEmpty(s []string) []string {
	if len(s) == 0 {
		return nil
	}
	return s
}

func TestPostExecuteGetsTheTypedResultAndTheResultIsPushed(t *testing.T) {
	c := &calls{}
	task := defineHooked(c, "post", failures{})(hookedArgs{Text: airflow.Of("hello"), N: 2})

	got := run(t, task, runOptions{kwargs: hookedKwargs})

	assertSucceeded(t, got.terminal)
	assert.Equal(t, []string{"result of hello"}, c.post)
	require.Len(t, got.requests, 2)
	assert.Equal(t, "RenderTemplateFields", got.requests[0]["type"])
	assert.Equal(t, "result of hello", got.requests[1]["value"])
	assert.Equal(t, []string{"execute", "post"}, c.order)
}

// resultOperator returns a value of R and is used for the push policy.
type resultArgs struct{}

func TestOperatorResultPushPolicy(t *testing.T) {
	var nilPointer *int
	tests := []struct {
		name  string
		task  airflow.OperatorTask
		want  []string
		value any
	}{
		{
			"a typed nil pointer is pushed as null", define(func() (*int, error) { return nilPointer, nil }),
			[]string{"SetXCom:return_value"},
			nil,
		},
		{
			"a nil slice is pushed empty", define(func() ([]string, error) { return nil, nil }),
			[]string{"SetXCom:return_value"},
			[]any{},
		},
		{
			"struct{} pushes nothing",
			define(func() (struct{}, error) { return struct{}{}, nil }),
			nil,
			nil,
		},
		{
			"a value", define(func() (int, error) { return 7, nil }),
			[]string{"SetXCom:return_value"},
			int8(7),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := run(t, tt.task, runOptions{})

			assertSucceeded(t, got.terminal)
			assert.Equal(t, tt.want, nilIfEmpty(got.requestTypes()))
			if tt.want != nil {
				assert.Equal(t, tt.value, got.requests[0]["value"])
			}
		})
	}
	t.Run("do_xcom_push false pushes nothing", func(t *testing.T) {
		got := run(t, define(func() (int, error) { return 7, nil }), runOptions{noPush: true})

		assertSucceeded(t, got.terminal)
		assert.Empty(t, got.requests)
	})
}

type funcOperator[R any] struct{ fn func() (R, error) }

func (o funcOperator[R]) Execute(airflow.Context, resultArgs) (R, error) { return o.fn() }

func define[R any](fn func() (R, error)) airflow.OperatorTask {
	return provider.Define(
		provider.Meta{Module: "m", ClassName: "Op"},
		func() airflow.Operator[resultArgs, R] { return funcOperator[R]{fn} },
	)(resultArgs{})
}

func TestOperatorBindFailures(t *testing.T) {
	task := func() airflow.OperatorTask {
		return defineHooked(&calls{}, "none", failures{})(hookedArgs{Text: airflow.Of("x")})
	}
	tests := []struct {
		name string
		opts runOptions
	}{
		{"no provider_operator", runOptions{noProvider: true}},
		{"a required argument is missing", runOptions{kwargs: hookedKwargs[1:]}},
		{
			"an unknown argument",
			runOptions{
				kwargs: append(
					[]genmodels.TaskArgBinding{literalBinding("nope", 1)},
					hookedKwargs...),
			},
		},
		{
			"an argument that does not decode",
			runOptions{
				kwargs: []genmodels.TaskArgBinding{
					literalBinding("text", "t"),
					literalBinding("n", "x"),
				},
			},
		},
	}
	for _, tt := range tests {
		for _, shouldRetry := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/retry=%t", tt.name, shouldRetry), func(t *testing.T) {
				opts := tt.opts
				opts.shouldRetry = shouldRetry

				got := run(t, task(), opts)

				wantRetry := shouldRetry && !opts.noProvider
				assertFailed(t, got.terminal, wantRetry)
				assert.Empty(t, got.requests)
				assert.NotContains(
					t,
					got.steps,
					"execute",
					"no step runs when the arguments cannot be bound",
				)
			})
		}
	}
}

func TestOperatorPullsAnUpstreamResult(t *testing.T) {
	var seen []string
	task := provider.Define(
		provider.Meta{Module: "m", ClassName: "Op"},
		func() airflow.Operator[pullArgs, struct{}] { return pullOperator{&seen} },
	)(pullArgs{Text: airflow.Of([]string(nil))})
	reply := func(request map[string]any) (map[string]any, map[string]any) {
		if request["type"] == "GetXCom" {
			return map[string]any{
				"type":  "XComResult",
				"key":   "return_value",
				"value": []any{"a", "b"},
			}, nil
		}
		return nil, nil
	}

	got := run(t, task, runOptions{
		kwargs: []genmodels.TaskArgBinding{
			map[string]any{"name": "text", "kind": "xcom", "task_id": "up"},
		},
		reply: reply,
	})

	assertSucceeded(t, got.terminal)
	assert.Equal(t, []string{"a", "b"}, seen)
	assert.Equal(t, "up", got.requests[0]["task_id"])
	assert.Equal(t, "return_value", got.requests[0]["key"])
}

type pullArgs struct {
	Text airflow.Templated[[]string] `airflow:"text,required"`
}

type pullOperator struct{ seen *[]string }

func (o pullOperator) Execute(_ airflow.Context, args pullArgs) (struct{}, error) {
	*o.seen = args.Text.Value()
	return struct{}{}, nil
}

func TestANilOperatorFailsTheTaskWithAClearMessage(t *testing.T) {
	task := provider.Define(provider.Meta{Module: "m", ClassName: "Op"},
		func() airflow.Operator[resultArgs, string] { return nil },
	)(resultArgs{})

	got := run(t, task, runOptions{shouldRetry: true})

	assertFailed(t, got.terminal, true)
	assert.Equal(t, []string{"resolve"}, got.steps)
	var reasons []any
	for _, record := range got.log.records(t) {
		if record["msg"] == "Task failed" {
			reasons = append(reasons, record["error"])
		}
	}
	assert.Equal(t, []any{"newOperator of m.Op returned nil"}, reasons)
}

// wrongSignature has a PreExecute that is not the optional method, so it is ignored.
type wrongSignature struct{ ran *bool }

func (o wrongSignature) Execute(airflow.Context, resultArgs) (string, error) { return "v", nil }
func (o wrongSignature) PreExecute(reason string) error {
	*o.ran = true
	return errors.New(reason)
}

func TestAMistypedOptionalMethodIsIgnoredWithOneWarning(t *testing.T) {
	ran := false
	task := provider.Define(
		provider.Meta{Module: "m", ClassName: "Op"},
		func() airflow.Operator[resultArgs, string] { return wrongSignature{&ran} },
	)(resultArgs{})

	got := run(t, task, runOptions{})

	assertSucceeded(t, got.terminal)
	assert.False(t, ran)
	assert.Equal(t, []string{"resolve", "construct", "execute", "push"}, got.steps)
	assert.Equal(t, []string{
		"operator provider_test.wrongSignature has a method PreExecute with the signature " +
			"func(string) error; the optional interface airflow.PreExecuter needs " +
			"func(airflow.Context, provider_test.resultArgs) error",
	}, got.log.warnings(t))
}

func TestAnOperatorNeedsTheProviderOperatorOfTheRunContext(t *testing.T) {
	task := defineHooked(&calls{}, "none", failures{})(hookedArgs{Text: airflow.Of("x")})

	got := run(t, task, runOptions{noProvider: true, shouldRetry: true})

	assertFailed(t, got.terminal, false)
	var reasons []any
	for _, record := range got.log.records(t) {
		if record["msg"] == "Invalid arg_bindings spec from supervisor" {
			reasons = append(reasons, record["error"])
		}
	}
	assert.Equal(t, []any{"the run context has no provider_operator; this operator needs an " +
		"Airflow with Execution API 2027-02-28 or later"}, reasons)
}

// renderArgs has a template field of each shape that matters.
type renderArgs struct {
	Text  airflow.Templated[string]            `airflow:"text,required"`
	List  airflow.Templated[[]string]          `airflow:"list,required"`
	Count airflow.Templated[int]               `airflow:"count,required"`
	Up    airflow.Templated[string]            `airflow:"up,required"`
	Env   airflow.Templated[map[string]string] `airflow:"env,required"`
	Plain string                               `airflow:"plain,required"`
}

type renderOperator struct{ seen *[]renderArgs }

func (o renderOperator) PreExecute(_ airflow.Context, args renderArgs) error {
	*o.seen = append(*o.seen, args)
	return nil
}

func (o renderOperator) Execute(_ airflow.Context, args renderArgs) (string, error) {
	*o.seen = append(*o.seen, args)
	return "", nil
}

func (o renderOperator) PostExecute(_ airflow.Context, args renderArgs, _ string) error {
	*o.seen = append(*o.seen, args)
	return nil
}

func renderKwargs() []genmodels.TaskArgBinding {
	return []genmodels.TaskArgBinding{
		literalBinding("text", "echo {{ ds }}"),
		literalBinding("list", []any{"{{ ds }}", "plain"}),
		literalBinding("count", 3),
		map[string]any{"name": "up", "kind": "xcom", "task_id": "producer"},
		literalBinding("env", map[string]any{"K": "{{ var.value.x }}"}),
		literalBinding("plain", "{{ not rendered }}"),
	}
}

func renderTask(seen *[]renderArgs) airflow.OperatorTask {
	return provider.Define(provider.Meta{Module: "m", ClassName: "Op"},
		func() airflow.Operator[renderArgs, string] { return renderOperator{seen} },
	)(renderArgs{
		Text: airflow.Of(""), List: airflow.Of([]string(nil)), Count: airflow.Of(0),
		Up: airflow.Of(""), Env: airflow.Of(map[string]string(nil)),
	})
}

// renderReply renders {{ ds }} in a string, answers the pull of the upstream result, and leaves
// everything else to the test.
func renderReply(request map[string]any) (map[string]any, map[string]any) {
	switch request["type"] {
	case "GetXCom":
		return map[string]any{
			"type":  "XComResult",
			"key":   "return_value",
			"value": "{{ ds }} from up",
		}, nil
	case "RenderTemplateFields":
		values := request["values"].(map[string]any)
		out := map[string]any{}
		for name, value := range values {
			out[name] = renderValue(value)
		}
		return map[string]any{"type": "RenderedTemplateFieldsResult", "values": out}, nil
	}
	return nil, nil
}

func renderValue(value any) any {
	switch v := value.(type) {
	case string:
		return strings.ReplaceAll(v, "{{ ds }}", "2026-12-23")
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = renderValue(item)
		}
		return out
	case map[string]any:
		out := map[string]any{}
		for key, item := range v {
			out[key] = strings.ReplaceAll(renderValue(item).(string), "{{ var.value.x }}", "X")
		}
		return out
	}
	return value
}

func TestTemplateFieldsAreRenderedOnceBeforeEveryHook(t *testing.T) {
	var seen []renderArgs

	got := run(t, renderTask(&seen), runOptions{kwargs: renderKwargs(), reply: renderReply})

	assertSucceeded(t, got.terminal)
	assert.Equal(
		t,
		[]string{"resolve", "construct", "render", "preExecute", "execute", "postExecute", "push"},
		got.steps,
	)
	require.Len(t, seen, 3, "PreExecute, Execute and PostExecute")
	for _, args := range seen {
		assert.Equal(t, "echo 2026-12-23", args.Text.Value())
		assert.Equal(t, []string{"2026-12-23", "plain"}, args.List.Value())
		assert.Equal(t, 3, args.Count.Value())
		assert.Equal(t, map[string]string{"K": "X"}, args.Env.Value())
		assert.Equal(t, "{{ not rendered }}", args.Plain, "only a Templated field is rendered")
		assert.Equal(t, "{{ ds }} from up", args.Up.Value(), "an upstream result is not rendered")
	}
	var renders []map[string]any
	for _, request := range got.requests {
		if request["type"] == "RenderTemplateFields" {
			renders = append(renders, request["values"].(map[string]any))
		}
	}
	require.Len(t, renders, 1, "one request for all fields")
	assert.Equal(t, map[string]any{
		"text": "echo {{ ds }}", "list": []any{"{{ ds }}", "plain"}, "count": int8(3),
		"env": map[string]any{"K": "{{ var.value.x }}"},
	}, renders[0], "the literal template fields by Python name; the upstream result and the plain field are not sent")
	var logged []any
	for _, record := range got.log.records(t) {
		if record["step"] == "render" {
			logged = record["fields"].([]any)
		}
	}
	assert.Equal(t, []any{"count", "env", "list", "text"}, logged)
}

type upArgs struct {
	Up    airflow.Templated[string] `airflow:"up,required"`
	Plain string                    `airflow:"plain,required"`
}

type upOperator struct{}

func (upOperator) Execute(airflow.Context, upArgs) (string, error) { return "", nil }

func TestNoRenderRequestWithoutALiteralTemplateField(t *testing.T) {
	task := provider.Define(provider.Meta{Module: "m", ClassName: "Op"},
		func() airflow.Operator[upArgs, string] { return upOperator{} },
	)(upArgs{Up: airflow.Of("")})
	kwargs := []genmodels.TaskArgBinding{
		map[string]any{"name": "up", "kind": "xcom", "task_id": "producer"},
		literalBinding("plain", "{{ ds }}"),
	}
	reply := func(request map[string]any) (map[string]any, map[string]any) {
		if request["type"] == "GetXCom" {
			return map[string]any{"type": "XComResult", "value": "v"}, nil
		}
		return nil, nil
	}

	got := run(t, task, runOptions{kwargs: kwargs, reply: reply})

	assertSucceeded(t, got.terminal)
	assert.Equal(t, []string{"resolve", "construct", "execute", "push"}, got.steps)
	for _, request := range got.requests {
		assert.NotEqual(t, "RenderTemplateFields", request["type"])
	}
}

func TestRenderFailures(t *testing.T) {
	tests := []struct {
		name   string
		reply  func(map[string]any) (map[string]any, map[string]any)
		reason string
	}{
		{"the supervisor refuses", func(request map[string]any) (map[string]any, map[string]any) {
			if request["type"] == "RenderTemplateFields" {
				return nil, map[string]any{
					"type": "ErrorResponse", "error": "GENERIC_ERROR",
					"detail": map[string]any{
						"message": "Template field 'text' failed to render: UndefinedError: 'nope' is undefined",
					},
				}
			}
			return renderReply(request)
		}, "Template field 'text' failed to render: UndefinedError: 'nope' is undefined"},
		{
			"a field is missing from the reply",
			func(request map[string]any) (map[string]any, map[string]any) {
				if request["type"] == "RenderTemplateFields" {
					return map[string]any{
						"type": "RenderedTemplateFieldsResult",
						"values": map[string]any{
							"text": "t",
							"list": []any{},
							"env":  map[string]any{},
						},
					}, nil
				}
				return renderReply(request)
			},
			`the supervisor did not render the template field "count"`,
		},
		{
			"a rendered value does not decode",
			func(request map[string]any) (map[string]any, map[string]any) {
				if request["type"] == "RenderTemplateFields" {
					return map[string]any{
						"type": "RenderedTemplateFieldsResult",
						"values": map[string]any{
							"text":  "t",
							"list":  []any{},
							"env":   map[string]any{},
							"count": "three",
						},
					}, nil
				}
				return renderReply(request)
			},
			`template field "count" (Count): cannot decode the rendered value into int: ` +
				`json: cannot unmarshal string into Go value of type int`,
		},
	}
	for _, tt := range tests {
		for _, shouldRetry := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/retry=%t", tt.name, shouldRetry), func(t *testing.T) {
				var seen []renderArgs

				got := run(t, renderTask(&seen), runOptions{
					kwargs: renderKwargs(), reply: tt.reply, shouldRetry: shouldRetry,
				})

				assertFailed(t, got.terminal, shouldRetry)
				assert.Empty(t, seen, "no hook runs when rendering fails")
				assert.Equal(t, []string{"resolve", "construct", "render"}, got.steps)
				var reasons []any
				for _, record := range got.log.records(t) {
					if record["msg"] == "Task failed" {
						reasons = append(reasons, record["error"])
					}
				}
				assert.Equal(t, []any{tt.reason}, reasons)
			})
		}
	}
}

func TestTwoRunsOfOneTaskRenderIndependently(t *testing.T) {
	var seen []renderArgs
	task := renderTask(&seen)

	run(t, task, runOptions{kwargs: renderKwargs(), reply: renderReply})
	first := len(seen)
	run(t, task, runOptions{kwargs: renderKwargs(), reply: renderReply})

	assert.Equal(t, first*2, len(seen))
	assert.Equal(t, "echo 2026-12-23", seen[len(seen)-1].Text.Value())
	assert.Equal(t, seen[0], seen[len(seen)-1])
}

// killOperator blocks in Execute until it is stopped, and records what OnKill sees. The tests that
// expect a success set do_xcom_push to false: a push after a SIGTERM fails, because the task's
// context is cancelled, as it does for a task function.
type killOperator struct {
	state *killState
	// how Execute ends once it is stopped: "error" returns the context's error, "nil" returns nil.
	ending   string
	preStops bool
	onKillOK bool
	panics   bool
}

type killState struct {
	mu          sync.Mutex
	executing   chan struct{}
	execCtx     context.Context
	onKillCalls int
	// what OnKill saw
	execCtxErr  error
	cause       error
	deadline    time.Duration
	hasAirflow  bool
	cancelRoot  context.CancelFunc
	release     chan struct{}
	killedEarly bool
}

func (o killOperator) PreExecute(actx airflow.Context, _ resultArgs) error {
	o.state.mu.Lock()
	o.state.execCtx = actx
	o.state.mu.Unlock()
	if o.preStops {
		o.state.cancelRoot()
		<-actx.Done()
	}
	return nil
}

func (o killOperator) Execute(actx airflow.Context, _ resultArgs) (string, error) {
	o.state.mu.Lock()
	o.state.execCtx = actx
	o.state.mu.Unlock()
	close(o.state.executing)
	select {
	case <-actx.Done():
	case <-o.state.release:
	}
	if o.ending == "error" && actx.Err() != nil {
		return "", actx.Err()
	}
	return "done", nil
}

func (o killOperator) OnKill(ctx context.Context) {
	o.state.mu.Lock()
	defer o.state.mu.Unlock()
	o.state.onKillCalls++
	if o.state.execCtx != nil {
		o.state.execCtxErr = o.state.execCtx.Err()
		o.state.cause = context.Cause(o.state.execCtx)
	}
	if deadline, ok := ctx.Deadline(); ok {
		o.state.deadline = time.Until(deadline)
	}
	_, o.state.hasAirflow = airflow.FromContext(ctx)
	if o.panics {
		panic("OnKill failed")
	}
}

func newKillState() *killState {
	return &killState{executing: make(chan struct{}), release: make(chan struct{})}
}

func killTask(o killOperator) airflow.OperatorTask {
	return provider.Define(provider.Meta{Module: "m", ClassName: "Op"},
		func() airflow.Operator[resultArgs, string] { return o },
	)(resultArgs{})
}

func TestOnKillRunsWhenTheRuntimeIsStopped(t *testing.T) {
	tests := []struct {
		name       string
		ending     string
		panics     bool
		wantFailed bool
	}{
		{"Execute returns the context's error", "error", false, true},
		{"Execute returns nil: the task's own outcome stands", "nil", false, false},
		{"a panic in OnKill does not change the outcome", "nil", true, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			state := newKillState()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			state.cancelRoot = cancel
			go func() {
				<-state.executing
				cancel()
			}()

			got := run(
				t,
				killTask(killOperator{state: state, ending: tt.ending, panics: tt.panics}),
				runOptions{ctx: ctx, noPush: true},
			)

			if tt.wantFailed {
				assertFailed(t, got.terminal, false)
			} else {
				assertSucceeded(t, got.terminal)
			}
			assert.Equal(t, 1, state.onKillCalls)
			assert.Error(t, state.execCtxErr, "the task's context is cancelled before OnKill runs")
			assert.True(t, state.hasAirflow, "airflow.FromContext works in OnKill")
			assert.Positive(t, state.deadline)
			assert.LessOrEqual(t, state.deadline, 30*time.Second)
			assert.Contains(t, got.steps, "onKill")
		})
	}
}

func TestOnKillRunsAtTheExecutionTimeoutAndTheTaskFails(t *testing.T) {
	state := newKillState()

	got := run(t, killTask(killOperator{state: state, ending: "nil"}),
		runOptions{executionTimeout: 0.05})

	assertFailed(t, got.terminal, false)
	assert.Equal(t, 1, state.onKillCalls)
	require.ErrorIs(t, state.cause, sdk.TaskTimeout)
	for _, request := range got.requests {
		assert.NotEqual(
			t,
			"SetXCom",
			request["type"],
			"a value returned after the timeout is not pushed",
		)
	}
}

func TestOnKillRunsForAStopDuringAHookBeforeExecute(t *testing.T) {
	state := newKillState()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state.cancelRoot = cancel
	close(state.release)

	got := run(t, killTask(killOperator{state: state, ending: "nil", preStops: true}),
		runOptions{ctx: ctx, noPush: true})

	assert.Equal(t, 1, state.onKillCalls)
	assertSucceeded(t, got.terminal)
}

func TestOnKillDoesNotRunWhenTheTaskEndsOnItsOwn(t *testing.T) {
	for _, ending := range []string{"nil", "error"} {
		t.Run(ending, func(t *testing.T) {
			state := newKillState()
			close(state.release)

			got := run(t, killTask(killOperator{state: state, ending: ending}), runOptions{})

			assertSucceeded(t, got.terminal)
			assert.Equal(t, 0, state.onKillCalls)
			assert.NotContains(t, got.steps, "onKill")
		})
	}
}

// stopArgs, stopOperator and stoppedAt run an operator that is stopped, as a SIGTERM does, in the
// step that the test names.
type stopArgs struct {
	Text airflow.Templated[string] `airflow:"text,required"`
}

type stopOperator struct {
	kills    *atomic.Int32
	cancel   context.CancelFunc
	stopPost bool
}

func (o stopOperator) Execute(airflow.Context, stopArgs) (string, error) { return "v", nil }

func (o stopOperator) PostExecute(airflow.Context, stopArgs, string) error {
	if o.stopPost {
		o.cancel()
	}
	return nil
}

func (o stopOperator) OnKill(context.Context) { o.kills.Add(1) }

func TestOnKillRunsForAStopInEveryStep(t *testing.T) {
	tests := []struct {
		name   string
		kwargs []genmodels.TaskArgBinding
		// stopOn is the request whose reply stops the runtime, or "PostExecute".
		stopOn string
	}{
		{"construct", []genmodels.TaskArgBinding{
			map[string]any{"name": "text", "kind": "xcom", "task_id": "up"},
		}, "GetXCom"},
		{
			"render",
			[]genmodels.TaskArgBinding{literalBinding("text", "{{ ds }}")},
			"RenderTemplateFields",
		},
		{"postExecute", []genmodels.TaskArgBinding{literalBinding("text", "t")}, "PostExecute"},
		{"push", []genmodels.TaskArgBinding{literalBinding("text", "t")}, "SetXCom"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var kills atomic.Int32
			task := provider.Define(provider.Meta{Module: "m", ClassName: "Op"},
				func() airflow.Operator[stopArgs, string] {
					return stopOperator{&kills, cancel, tt.stopOn == "PostExecute"}
				},
			)(stopArgs{Text: airflow.Of("")})
			reply := func(request map[string]any) (map[string]any, map[string]any) {
				body, errBody := echoRender(request)
				if request["type"] == "GetXCom" {
					body = map[string]any{"type": "XComResult", "value": "v"}
				}
				if request["type"] == tt.stopOn {
					cancel()
				}
				return body, errBody
			}

			got := run(t, task, runOptions{ctx: ctx, kwargs: tt.kwargs, reply: reply})

			assert.EqualValues(t, 1, kills.Load())
			assert.Contains(t, got.steps, "onKill")
		})
	}
}

type wrongOnKill struct{}

func (wrongOnKill) Execute(airflow.Context, resultArgs) (string, error) { return "v", nil }
func (wrongOnKill) OnKill(reason string)                                {}

func TestAMistypedOnKillIsIgnoredWithOneWarning(t *testing.T) {
	task := provider.Define(provider.Meta{Module: "m", ClassName: "Op"},
		func() airflow.Operator[resultArgs, string] { return wrongOnKill{} },
	)(resultArgs{})

	got := run(t, task, runOptions{})

	assertSucceeded(t, got.terminal)
	assert.NotContains(t, got.steps, "onKill")
	assert.Equal(t, []string{
		"operator provider_test.wrongOnKill has a method OnKill with the signature func(string); " +
			"the optional interface airflow.Killer needs func(context.Context)",
	}, got.log.warnings(t))
}
