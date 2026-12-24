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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/internal/contexttest"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

// lifecycleSupervisor is a fake supervisor that keeps the requests of a task in order and answers
// each through reply, or with an empty response when reply is nil.
type lifecycleSupervisor struct {
	mu       sync.Mutex
	requests []map[string]any
	reply    func(request map[string]any) (body, errBody map[string]any)
}

func (s *lifecycleSupervisor) comm(t *testing.T) *CoordinatorComm {
	t.Helper()
	reqR, reqW := io.Pipe()
	respR, respW := io.Pipe()
	t.Cleanup(func() {
		reqR.Close()
		reqW.Close()
		respR.Close()
		respW.Close()
	})
	go func() {
		for {
			frame, err := readFrame(reqR)
			if err != nil {
				return
			}
			request := rawToMap(t, frame.Body)
			s.mu.Lock()
			s.requests = append(s.requests, request)
			s.mu.Unlock()
			var body, errBody map[string]any
			if s.reply != nil {
				body, errBody = s.reply(request)
			}
			if err := writeFrame(respW, encodeResponseFrame(t, frame.ID, body, errBody)); err != nil {
				return
			}
		}
	}()
	return NewCoordinatorComm(respR, reqW, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func (s *lifecycleSupervisor) sent() []map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]map[string]any(nil), s.requests...)
}

// types returns the type of each request, with the key of an XCom.
func (s *lifecycleSupervisor) types() []string {
	var types []string
	for _, request := range s.sent() {
		kind := request["type"].(string)
		if kind == "SetXCom" {
			kind += ":" + request["key"].(string)
		}
		types = append(types, kind)
	}
	return types
}

// logRecorder is a logger whose records the test reads back.
type logRecorder struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (r *logRecorder) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.buf.Write(p)
}

func (r *logRecorder) logger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(r, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

func (r *logRecorder) records(t *testing.T) []map[string]any {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	var records []map[string]any
	if r.buf.Len() == 0 {
		return nil
	}
	for _, line := range bytes.Split(bytes.TrimSpace(r.buf.Bytes()), []byte("\n")) {
		var record map[string]any
		require.NoError(t, json.Unmarshal(line, &record))
		records = append(records, record)
	}
	return records
}

// steps returns the name of each "Operator step" the run logged, in order.
func (r *logRecorder) steps(t *testing.T) []string {
	t.Helper()
	var steps []string
	for _, record := range r.records(t) {
		if record["msg"] == "Operator step" {
			steps = append(steps, record["step"].(string))
		}
	}
	return steps
}

// runLifecycleTask runs task as the task instance of an unmapped task through RunTask, with a
// fake supervisor. It returns the terminal body, the log and the supervisor.
func runLifecycleTask(
	t *testing.T,
	task bundle.Task,
	shouldRetry bool,
	supervisor *lifecycleSupervisor,
) (any, *logRecorder) {
	t.Helper()
	b := testBundle{"test_dag": testDag{"task": task}}
	details := newStartupDetails("task")
	details.TIContext.ShouldRetry = shouldRetry
	recorder := &logRecorder{}
	return RunTask(
		context.Background(),
		b,
		details,
		supervisor.comm(t),
		recorder.logger(),
	), recorder
}

func newTask(t *testing.T, fn any) bundle.Task {
	t.Helper()
	task, err := bundle.NewTaskFunction(fn)
	require.NoError(t, err)
	return task
}

// TestRunnerLogsTheStepsOfARun pins the steps a task function takes and that an error-only
// function takes no push step, because it has no result.
func TestRunnerLogsTheStepsOfARun(t *testing.T) {
	tests := []struct {
		name      string
		fn        any
		wantSteps []string
		wantTypes []string
	}{
		{
			name:      "a function with a result pushes it",
			fn:        func(contexttest.Context) (string, error) { return "v", nil },
			wantSteps: []string{"resolve", "construct", "execute", "push"},
			wantTypes: []string{"SetXCom:return_value"},
		},
		{
			name:      "a function with only an error pushes nothing",
			fn:        func(contexttest.Context) error { return nil },
			wantSteps: []string{"resolve", "construct", "execute"},
		},
		{
			name:      "a failing function logs no push step",
			fn:        func(contexttest.Context) (string, error) { return "v", errors.New("no") },
			wantSteps: []string{"resolve", "construct", "execute"},
		},
		{
			name:      "a panicking function logs no push step",
			fn:        func(contexttest.Context) (string, error) { panic("boom") },
			wantSteps: []string{"resolve", "construct", "execute"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			supervisor := &lifecycleSupervisor{}

			_, recorder := runLifecycleTask(t, newTask(t, tt.fn), false, supervisor)

			assert.Equal(t, tt.wantSteps, recorder.steps(t))
			assert.Equal(t, tt.wantTypes, supervisor.types())
		})
	}
}

// TestRunnerPushPolicyKeepsWhatReleasedVersionsPush pins the values the runner pushes for each
// kind of result. A typed nil is a value and is pushed as null, which keeps a mapped consumer's
// indexes. A nil slice or map is pushed empty.
func TestRunnerPushPolicyKeepsWhatReleasedVersionsPush(t *testing.T) {
	var nilPointer *int
	var nilError error
	tests := []struct {
		name string
		fn   any
		want any
	}{
		{"nil pointer", func(contexttest.Context) (*int, error) { return nilPointer, nil }, nil},
		{"nil interface", func(contexttest.Context) (any, error) { return nil, nil }, nil},
		{"nil error value", func(contexttest.Context) (error, error) { return nilError, nil }, nil},
		{"nil slice", func(contexttest.Context) ([]string, error) { return nil, nil }, []any{}},
		{
			"nil map",
			func(contexttest.Context) (map[string]int, error) { return nil, nil },
			map[string]any{},
		},
		{"zero string", func(contexttest.Context) (string, error) { return "", nil }, ""},
		{"zero int", func(contexttest.Context) (int, error) { return 0, nil }, int8(0)},
		{"false", func(contexttest.Context) (bool, error) { return false, nil }, false},
		{
			"struct", func(contexttest.Context) (struct{ A int }, error) { return struct{ A int }{1}, nil },
			map[string]any{"A": int8(1)},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			supervisor := &lifecycleSupervisor{}

			result, _ := runLifecycleTask(t, newTask(t, tt.fn), false, supervisor)

			assertSucceedTask(t, result)
			sent := supervisor.sent()
			require.Len(t, sent, 1)
			assert.Equal(t, "return_value", sent[0]["key"])
			assert.Equal(t, tt.want, sent[0]["value"])
		})
	}
}

// TestRunnerEndsEveryFailureThroughOneFunnel pins the terminal body of each way a step can end,
// with and without should_retry, and that nothing is pushed after a failure.
func TestRunnerEndsEveryFailureThroughOneFunnel(t *testing.T) {
	tests := []struct {
		name string
		fn   any
	}{
		{"error", func(contexttest.Context) (string, error) { return "v", errors.New("no") }},
		{"panic", func(contexttest.Context) (string, error) { panic("boom") }},
	}
	for _, tt := range tests {
		for _, shouldRetry := range []bool{true, false} {
			name := tt.name + "/retry"
			if !shouldRetry {
				name = tt.name + "/no retry"
			}
			t.Run(name, func(t *testing.T) {
				supervisor := &lifecycleSupervisor{}

				result, _ := runLifecycleTask(t, newTask(t, tt.fn), shouldRetry, supervisor)

				if shouldRetry {
					assertRetryTask(t, result, "")
				} else {
					assertTaskState(t, result, genmodels.TaskStateStateFailed)
				}
				assert.Empty(t, supervisor.sent(), "nothing is pushed after a failure")
			})
		}
	}
	t.Run("a skip is not a failure", func(t *testing.T) {
		supervisor := &lifecycleSupervisor{}
		fn := func(contexttest.Context) (string, error) { return "v", sdk.SkipTask }

		result, _ := runLifecycleTask(t, newTask(t, fn), true, supervisor)

		assertTaskState(t, result, genmodels.TaskStateStateSkipped)
		assert.Empty(t, supervisor.sent())
	})
}

// TestRunnerEndsAPermanentFailureAsFailedEvenWhenARetryIsAllowed pins the branch of endFailed for an
// error that every try would meet again, such as a binding or UseOperator task that no Go code can
// run: a retry would repeat it, so the task fails, whether or not the supervisor allows a retry.
func TestRunnerEndsAPermanentFailureAsFailedEvenWhenARetryIsAllowed(t *testing.T) {
	permanent := func(contexttest.Context) error {
		return fmt.Errorf("wrapped: %w", &bundle.PermanentFailure{Message: "cannot run in Go"})
	}
	for _, shouldRetry := range []bool{true, false} {
		t.Run(fmt.Sprintf("shouldRetry=%t", shouldRetry), func(t *testing.T) {
			supervisor := &lifecycleSupervisor{}

			result, _ := runLifecycleTask(t, newTask(t, permanent), shouldRetry, supervisor)

			assertTaskState(t, result, genmodels.TaskStateStateFailed)
		})
	}
	t.Run("an ordinary error still retries", func(t *testing.T) {
		ordinary := func(contexttest.Context) error { return errors.New("no") }

		result, _ := runLifecycleTask(t, newTask(t, ordinary), true, &lifecycleSupervisor{})

		assertRetryTask(t, result, "")
	})
}

// TestRunnerPushesThenSkipsAndDecideStaysOutsideTheTimeout pins main's order for a condition: the
// return value, then the skipmixin_key XCom, then the skip. The task has an execution_timeout that
// its function meets and that decide outlasts, so decide counts against it only if it runs inside
// the timer.
func TestRunnerPushesThenSkipsAndDecideStaysOutsideTheTimeout(t *testing.T) {
	supervisor := &lifecycleSupervisor{}
	task, err := bundle.NewPositionalBranchFunction(
		func(contexttest.Context) (string, error) { return "pick", nil },
		func(result any) (any, []string, error) {
			time.Sleep(300 * time.Millisecond)
			return result, []string{"other"}, nil
		},
	)
	require.NoError(t, err)
	b := testBundle{"test_dag": testDag{"task": task}}
	recorder := &logRecorder{}
	details := newStartupDetails("task")
	details.TIContext.ExecutionTimeout = 0.1

	result := RunTask(context.Background(), b, details, supervisor.comm(t), recorder.logger())

	assertSucceedTask(t, result)
	assert.Equal(t,
		[]string{
			"SetExecutionTimeout", "SetXCom:return_value", "SetXCom:skipmixin_key",
			"SkipDownstreamTasks",
		},
		supervisor.types(),
	)
	assert.Equal(t,
		[]string{"resolve", "construct", "execute", "decide", "push"},
		recorder.steps(t),
	)
}

// TestRunnerFailsAFunctionThatRunsPastItsExecutionTimeout fails when the runner does not run
// execute under the timeout: the function returns late and without an error.
func TestRunnerFailsAFunctionThatRunsPastItsExecutionTimeout(t *testing.T) {
	supervisor := &lifecycleSupervisor{}
	task := newTask(t, func(contexttest.Context) (string, error) {
		time.Sleep(300 * time.Millisecond)
		return "late", nil
	})
	b := testBundle{"test_dag": testDag{"task": task}}
	details := newStartupDetails("task")
	details.TIContext.ExecutionTimeout = 0.05

	result := RunTask(
		context.Background(), b, details, supervisor.comm(t), (&logRecorder{}).logger(),
	)

	assertTaskState(t, result, genmodels.TaskStateStateFailed)
	assert.Equal(t, []string{"SetExecutionTimeout"}, supervisor.types(),
		"a value returned after the timeout is not pushed")
}

// TestRunnerFailsAPushThatTheSupervisorRefuses pins that a refused return value fails the run with
// the push's error text, and that a condition then skips nothing.
func TestRunnerFailsAPushThatTheSupervisorRefuses(t *testing.T) {
	supervisor := &lifecycleSupervisor{
		reply: func(map[string]any) (map[string]any, map[string]any) {
			return nil, map[string]any{
				"type": "ErrorResponse", "error": "GENERIC_ERROR", "detail": map[string]any{},
			}
		},
	}
	task, err := bundle.NewPositionalBranchFunction(
		func(contexttest.Context) (string, error) { return "pick", nil },
		func(result any) (any, []string, error) { return result, []string{"other"}, nil },
	)
	require.NoError(t, err)

	result, _ := runLifecycleTask(t, task, true, supervisor)

	assertRetryTask(t, result, "setting the return value XCom")
	assert.Equal(t, []string{"SetXCom:return_value"}, supervisor.types())
}

// noPushBundle is a bundle that says which tasks push their return value.
type noPushBundle struct {
	testBundle
	pushes map[string]bool
}

func (b noPushBundle) PushesReturnValue(_, taskID string) bool {
	pushes, ok := b.pushes[taskID]
	return !ok || pushes
}

// TestRunnerHonoursDoXComPush pins that a task whose do_xcom_push is false pushes no return_value,
// that a condition of such a task still records and skips, and that a bundle that cannot say pushes.
func TestRunnerHonoursDoXComPush(t *testing.T) {
	result := func(contexttest.Context) (string, error) { return "v", nil }
	branch, err := bundle.NewPositionalBranchFunction(
		result,
		func(result any) (any, []string, error) { return result, []string{"other"}, nil },
	)
	require.NoError(t, err)
	tests := []struct {
		name      string
		task      bundle.Task
		pushes    map[string]bool
		plain     bool
		wantTypes []string
	}{
		{
			"pushes", newTask(t, result),
			map[string]bool{"task": true},
			false,
			[]string{"SetXCom:return_value"},
		},
		{"does not push", newTask(t, result), map[string]bool{"task": false}, false, nil},
		{
			"a bundle that cannot say pushes", newTask(t, result), nil, true,
			[]string{"SetXCom:return_value"},
		},
		{
			"a condition still skips", branch,
			map[string]bool{"task": false},
			false,
			[]string{"SetXCom:skipmixin_key", "SkipDownstreamTasks"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			supervisor := &lifecycleSupervisor{}
			var b bundle.Bundle = noPushBundle{testBundle{"test_dag": testDag{"task": tt.task}}, tt.pushes}
			if tt.plain {
				b = testBundle{"test_dag": testDag{"task": tt.task}}
			}
			recorder := &logRecorder{}

			got := RunTask(
				context.Background(), b, newStartupDetails("task"), supervisor.comm(t),
				recorder.logger(),
			)

			assertSucceedTask(t, got)
			assert.Equal(t, tt.wantTypes, supervisor.types())
		})
	}
}
