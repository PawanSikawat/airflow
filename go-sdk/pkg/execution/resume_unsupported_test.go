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
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/internal/contexttest"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
)

// resumableKind builds a task of one kind, whose own code counts in ran.
type resumableKind struct {
	name string
	// build returns the task, and the number of times that its code ran. A task with no code of its
	// own, such as a loop gate, returns nil.
	build func(t *testing.T) (task bundle.Task, ran func() int)
}

func resumableKinds() []resumableKind {
	return []resumableKind{
		{"task function", func(t *testing.T) (bundle.Task, func() int) {
			runs := 0
			task := newTask(t, func(contexttest.Context) (string, error) {
				runs++
				return "pushed", nil
			})
			return task, func() int { return runs }
		}},
		{"branch function", func(t *testing.T) (bundle.Task, func() int) {
			runs := 0
			task, err := bundle.NewPositionalBranchFunction(
				func(contexttest.Context) (string, error) {
					runs++
					return "pick", nil
				},
				func(result any) (any, []string, error) { return result, nil, nil },
			)
			require.NoError(t, err)
			return task, func() int { return runs }
		}},
		{"operator", func(t *testing.T) (bundle.Task, func() int) {
			runs := 0
			var hooks []string
			task := sensorOperatorTask{
				execute: func(context.Context) (any, error) {
					runs++
					return "pushed", nil
				},
				hooks: &hooks,
			}
			return task, func() int { return runs + len(hooks) }
		}},
		{"loop gate", func(t *testing.T) (bundle.Task, func() int) {
			return bundle.NewFixedCountLoopGate(), nil
		}},
	}
}

// runResumed runs task as a try that Airflow resumed with nextMethod and nextKwargs.
func runResumed(
	t *testing.T,
	task bundle.Task,
	nextMethod any,
	nextKwargs map[string]any,
	shouldRetry bool,
) (result any, recorder *logRecorder, supervisor *lifecycleSupervisor) {
	t.Helper()
	supervisor = &lifecycleSupervisor{}
	recorder = &logRecorder{}
	details := newStartupDetails("task")
	details.TIContext.ShouldRetry = shouldRetry
	details.TIContext.NextMethod = nextMethod
	if nextKwargs != nil {
		kwargs := genmodels.NextKwargs(nextKwargs)
		details.TIContext.NextKwargs = &kwargs
	}
	result = RunTask(
		context.Background(),
		testBundle{"test_dag": testDag{"task": task}},
		details,
		supervisor.comm(t),
		recorder.logger(),
	)
	return result, recorder, supervisor
}

func TestATaskThatAirflowResumesWithANextMethodFailsBeforeItRuns(t *testing.T) {
	tests := []struct {
		name       string
		nextMethod string
		kwargs     map[string]any
		want       string // the message of the failure
		traceback  string // the "Trigger failed" record, if any
	}{
		{
			name: "execute_complete", nextMethod: "execute_complete",
			want: `Task cannot resume with next_method "execute_complete"`,
		},
		{name: "__fail__ without kwargs", nextMethod: "__fail__", want: "Unknown"},
		{
			name: "__fail__ with an error", nextMethod: "__fail__",
			kwargs: map[string]any{"error": "trigger crashed"}, want: "trigger crashed",
		},
		{
			name: "__fail__ with a traceback", nextMethod: "__fail__",
			kwargs:    map[string]any{"traceback": []any{"line 1", "line 2"}},
			want:      "Unknown",
			traceback: "Trigger failed:\nline 1\nline 2",
		},
		{
			name: "__fail__ with both", nextMethod: "__fail__",
			kwargs: map[string]any{"error": "timed out", "traceback": []any{"only line"}},
			want:   "timed out", traceback: "Trigger failed:\nonly line",
		},
		{
			name: "__fail__ with a null error", nextMethod: "__fail__",
			kwargs: map[string]any{"error": nil}, want: "Unknown",
		},
		{
			name:       "any other name",
			nextMethod: "foo",
			want:       `Task cannot resume with next_method "foo"`,
		},
		{
			name: "a name with quotes and unicode", nextMethod: `say "hi" é 日本`,
			want: fmt.Sprintf("Task cannot resume with next_method %q", `say "hi" é 日本`),
		},
		{
			name: "a name of 1000 characters", nextMethod: strings.Repeat("x", 1000),
			want: fmt.Sprintf("Task cannot resume with next_method %q", strings.Repeat("x", 1000)),
		},
	}
	for _, kind := range resumableKinds() {
		for _, tt := range tests {
			for _, shouldRetry := range []bool{true, false} {
				name := fmt.Sprintf("%s/%s/should_retry=%t", kind.name, tt.name, shouldRetry)
				t.Run(name, func(t *testing.T) {
					task, ran := kind.build(t)

					result, recorder, supervisor := runResumed(
						t, task, tt.nextMethod, tt.kwargs, shouldRetry,
					)

					if shouldRetry {
						retry, ok := result.(genmodels.RetryTask)
						require.True(t, ok, "RetryTask, got %T", result)
						assert.Equal(t, tt.want, retry.RetryReason)
					} else {
						assertTaskState(t, result, genmodels.TaskStateStateFailed)
					}
					if ran != nil {
						assert.Zero(t, ran(), "no code of the task ran")
					}
					assert.Empty(t, supervisor.sent(), "nothing was rendered, pushed or decided")
					assert.Empty(t, recorder.steps(t), "no step ran")
					failures := recordsWithMessage(t, recorder, "Task cannot resume a deferral")
					require.Len(t, failures, 1)
					assert.Equal(t, "ERROR", failures[0]["level"])
					assert.Equal(t, tt.nextMethod, failures[0]["next_method"])
					assert.Equal(t, tt.want, failures[0]["error"])
					assert.Equal(t, "test_dag", failures[0]["dag_id"])
					assert.Equal(t, "task", failures[0]["task_id"])
					if tt.traceback != "" {
						assert.Len(t, recordsWithMessage(t, recorder, tt.traceback), 1)
					}
					for _, record := range recorder.records(t) {
						if strings.HasPrefix(record["msg"].(string), "Trigger failed:") {
							assert.Equal(
								t,
								tt.traceback,
								record["msg"],
								"only the trigger's own traceback",
							)
						}
					}
				})
			}
		}
	}
}

func recordsWithMessage(t *testing.T, recorder *logRecorder, msg string) []map[string]any {
	t.Helper()
	var found []map[string]any
	for _, record := range recorder.records(t) {
		if record["msg"] == msg {
			found = append(found, record)
		}
	}
	return found
}

func TestATaskWithNoNextMethodRunsAsItAlwaysDid(t *testing.T) {
	// A next_method that is not there, or empty, is not a resume: Python's `if next_method :=` is
	// false for both.
	for _, kind := range resumableKinds() {
		if kind.name == "loop gate" {
			continue // a gate needs the loop context of a real run
		}
		for _, nextMethod := range []any{nil, "", 5, true} {
			t.Run(fmt.Sprintf("%s/%v", kind.name, nextMethod), func(t *testing.T) {
				task, ran := kind.build(t)

				result, recorder, _ := runResumed(t, task, nextMethod, nil, true)

				assertSucceedTask(t, result)
				assert.Positive(t, ran(), "the task ran")
				assert.Empty(t, recordsWithMessage(t, recorder, "Task cannot resume a deferral"))
			})
		}
	}
}

func TestATaskThatWasATriggerDagRunAndIsNowAFunctionCannotResumeFromItsDeferral(t *testing.T) {
	// The realistic producer: the bundle was replaced while the task was deferred, so the task
	// instance resumes into code in which the task is no longer a TriggerDagRun.
	task, ran := resumableKinds()[0].build(t)

	result, _, _ := runResumed(t, task, "execute_complete", map[string]any{
		"event": []any{
			dagStateTriggerClasspath,
			map[string]any{"run_ids": []any{"r1"}, "r1": "success"},
		},
	}, true)

	assertRetryTask(t, result, `Task cannot resume with next_method "execute_complete"`)
	assert.Zero(t, ran())
}

func TestATriggerTaskKeepsItsOwnResume(t *testing.T) {
	// For a TriggerDagRun task, the next_method is a resume and not an error: execute_complete
	// checks the states of the runs, and __fail__ and any other name fail as for every task.
	for _, tt := range []struct {
		nextMethod string
		kwargs     map[string]any
		want       string // a retry reason, or "" for success
	}{
		{"execute_complete", map[string]any{"event": []any{
			dagStateTriggerClasspath, map[string]any{"run_ids": []any{"r1"}, "r1": "success"},
		}}, ""},
		{"__fail__", map[string]any{"error": "trigger crashed"}, "trigger crashed"},
		{"__fail__", nil, "Unknown"},
		{"foo", nil, `Task cannot resume with next_method "foo"`},
	} {
		t.Run(tt.nextMethod+"/"+tt.want, func(t *testing.T) {
			triggerTestEnv(t, nil)
			supervisor := &triggerSupervisor{}

			result := runTriggerTask(t, bundle.TriggerSpec{DagID: "downstream"}, supervisor,
				func(details *genmodels.StartupDetails) {
					details.TIContext.ShouldRetry = true
					details.TIContext.NextMethod = tt.nextMethod
					if tt.kwargs != nil {
						kwargs := genmodels.NextKwargs(tt.kwargs)
						details.TIContext.NextKwargs = &kwargs
					}
				})

			if tt.want == "" {
				assertSucceedTask(t, result)
			} else {
				retry, ok := result.(genmodels.RetryTask)
				require.True(t, ok, "RetryTask, got %T", result)
				assert.Equal(t, tt.want, retry.RetryReason)
			}
		})
	}
}

func TestAMappedInstanceThatAirflowResumesWithANextMethodIsRefusedBeforeItsArgumentsAreResolved(
	t *testing.T,
) {
	// Resolving the arguments sends a request to the supervisor and runs the Map callables of the
	// Dag, which is author code, so the refusal comes before both.
	ran, mapped := 0, 0
	task := mappedTask(t, func(_ contexttest.Context, word string) error {
		ran++
		return nil
	}, nil, nil)
	task.MapFns = map[string][]bundle.MapFn{"arg0": {mapFn(func(s string) (string, error) {
		mapped++
		return s, nil
	})}}

	result, sent := mappedRun{
		task: task, mapIndex: 1, shouldRetry: true, nextMethod: "execute_complete",
		bindings: paramBindings("arg0"),
		replies:  []sequenceReply{literalReply(lit("arg0", "eu"))},
	}.run(t)

	assertRetryTask(t, result, `Task cannot resume with next_method "execute_complete"`)
	assert.Empty(t, sent, "no ResolveArgBindings request was sent")
	assert.Zero(t, mapped, "no Map callable ran")
	assert.Zero(t, ran, "no code of the task ran")
}
