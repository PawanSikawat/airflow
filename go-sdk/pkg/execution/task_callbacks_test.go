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
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/internal/contexttest"
	"github.com/apache/airflow/go-sdk/pkg/binding"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

// runFrame is one frame that the runtime sent.
type runFrame struct {
	id   int64
	body map[string]any
}

func (f runFrame) kind() string { return f.body["type"].(string) }

// runResult is what a run of Serve left: every frame of the runtime in order, its log, and what
// Serve returned.
type runResult struct {
	frames []runFrame
	logs   string
	served error
}

// kinds returns the type of each frame, with the key of an XCom.
func (r runResult) kinds() []string {
	var kinds []string
	for _, frame := range r.frames {
		kind := frame.kind()
		if kind == "SetXCom" {
			kind += ":" + frame.body["key"].(string)
		}
		kinds = append(kinds, kind)
	}
	return kinds
}

func (r runResult) index(kind string) int {
	for i, frame := range r.frames {
		if frame.kind() == kind {
			return i
		}
	}
	return -1
}

func isTerminal(kind string) bool {
	switch kind {
	case "SucceedTask", "TaskState", "RetryTask", "RescheduleTask", "DeferTask":
		return true
	}
	return false
}

// serveRun runs Serve for the task taskID of dag1 against a supervisor that answers each request
// through reply (an empty response when reply is nil) and acknowledges the terminal frame as the
// real supervisor does, until Serve closes the comm.
func serveRun(
	t *testing.T,
	b bundle.Bundle,
	taskID string,
	tiContext map[string]any,
	reply func(request map[string]any) (body, errBody map[string]any),
) runResult {
	t.Helper()
	commAddr, logsAddr, commCh, logsCh, cleanup := startSupervisor(t)
	defer cleanup()
	done := make(chan error, 1)
	go func() { done <- Serve(b, commAddr, logsAddr) }()
	commConn := <-commCh
	defer commConn.Close()
	logsConn := <-logsCh
	defer logsConn.Close()
	var logs bytes.Buffer
	var logsMu sync.Mutex
	logsDone := make(chan struct{})
	go func() {
		defer close(logsDone)
		chunk := make([]byte, 4096)
		for {
			n, err := logsConn.Read(chunk)
			logsMu.Lock()
			logs.Write(chunk[:n])
			logsMu.Unlock()
			if err != nil {
				return
			}
		}
	}()
	require.NoError(t, commConn.SetDeadline(time.Now().Add(20*time.Second)))

	startup, err := encodeRequest(0, map[string]any{
		"type":       "StartupDetails",
		"start_date": time.Time(testStartDate),
		"ti": map[string]any{
			"id": "550e8400-e29b-41d4-a716-446655440000", "dag_id": "dag1",
			"task_id": taskID, "run_id": "run1", "try_number": 2,
		},
		"ti_context":  tiContext,
		"bundle_info": map[string]any{"name": "fake", "version": "1.0"},
	})
	require.NoError(t, err)
	require.NoError(t, writeFrame(commConn, startup))

	var result runResult
	for {
		frame, err := readFrame(commConn)
		if err != nil {
			break
		}
		body := rawToMap(t, frame.Body)
		result.frames = append(result.frames, runFrame{frame.ID, body})
		var response []byte
		if isTerminal(body["type"].(string)) {
			response = encodeResponseFrame(t, frame.ID, nil, nil)
		} else {
			var okBody, errBody map[string]any
			if reply != nil {
				okBody, errBody = reply(body)
			}
			response = encodeResponseFrame(t, frame.ID, okBody, errBody)
		}
		require.NoError(t, writeFrame(commConn, response))
	}
	select {
	case result.served = <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Serve did not return")
	}
	commConn.Close()
	<-logsDone
	logsMu.Lock()
	result.logs = logs.String()
	logsMu.Unlock()
	return result
}

// variableReply answers a GetVariable request with the value "v" and any other with an empty response.
func variableReply(request map[string]any) (map[string]any, map[string]any) {
	if request["type"] == "GetVariable" {
		return map[string]any{"type": "VariableResult", "key": request["key"], "value": "v"}, nil
	}
	return nil, nil
}

// probe is a callback that records its call and then makes one request after the final frame, so
// that the frame order shows whether it ran after the terminal frame.
func (r *callRecorder) probe(name string, fail error) bundle.Callback {
	return r.callback(name, func(ctx context.Context, env bundle.CallbackEnv) error {
		if _, err := env.Client.GetVariable(ctx, "probe_"+name); err != nil {
			return err
		}
		return fail
	})
}

func taskBundle(task bundle.Task, callbacks bundle.TaskCallbacks) callbackBundle {
	return callbackBundle{
		testBundle: testBundle{"dag1": testDag{"task": task}},
		tasks:      map[[2]string]bundle.TaskCallbacks{{"dag1", "task"}: callbacks},
	}
}

func TestTheCallbacksOfAStateRunAfterTheFinalFrame(t *testing.T) {
	tests := []struct {
		name        string
		fn          any
		shouldRetry bool
		wantFinal   string
		wantRan     string
		wantError   string
	}{
		{
			"success",
			func(contexttest.Context) error { return nil },
			false,
			"SucceedTask",
			"success",
			"",
		},
		{
			"failure",
			func(contexttest.Context) error { return errors.New("it broke") },
			false,
			"TaskState",
			"failure",
			"it broke",
		},
		{
			"a wrapped error",
			func(contexttest.Context) error { return fmt.Errorf("load: %w", errors.New("it broke")) },
			false,
			"TaskState",
			"failure",
			"load: it broke",
		},
		{
			"retry",
			func(contexttest.Context) error { return errors.New("it broke") },
			true,
			"RetryTask",
			"retry",
			"it broke",
		},
		{
			"a panic",
			func(contexttest.Context) error { panic("kaboom") },
			false,
			"TaskState",
			"failure",
			"panic: kaboom",
		},
		{
			"an invalid UTF-8 byte arrives as U+FFFD",
			func(contexttest.Context) error { return errors.New("bad \xff byte") },
			false,
			"TaskState",
			"failure",
			"bad � byte",
		},
		{
			"skipped",
			func(contexttest.Context) error { return fmt.Errorf("nothing to do: %w", sdk.SkipTask) },
			false,
			"TaskState",
			"skipped",
			"",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := &callRecorder{}
			all := bundle.TaskCallbacks{
				OnSuccess: []bundle.Callback{rec.probe("success", nil)},
				OnFailure: []bundle.Callback{rec.probe("failure", nil)},
				OnRetry:   []bundle.Callback{rec.probe("retry", nil)},
				OnSkipped: []bundle.Callback{rec.probe("skipped", nil)},
			}
			b := taskBundle(newTask(t, tc.fn), all)
			result := serveRun(
				t,
				b,
				"task",
				map[string]any{"should_retry": tc.shouldRetry},
				variableReply,
			)
			require.NoError(t, result.served)

			final := result.index(tc.wantFinal)
			require.GreaterOrEqual(t, final, 0, "%v", result.kinds())
			assert.Equal(
				t,
				[]string{tc.wantRan},
				rec.names(),
				"only the callbacks of the state run",
			)
			after := result.index("GetVariable")
			assert.Greater(
				t,
				after,
				final,
				"the callback runs after the final frame: %v",
				result.kinds(),
			)
			assert.Len(t, result.frames, after+1)
			assert.NotEqual(t, result.frames[final].id, result.frames[after].id)
			require.Len(t, rec.calls, 1)
			env := rec.calls[0].env
			assert.Equal(t, bundle.CallbackSourceTask, env.Source)
			assert.Equal(t, tc.wantError, env.Error)
			require.NotNil(t, env.TaskInstance)
			assert.Equal(t, "task", env.TaskInstance.TaskID)
			assert.Equal(t, 2, env.TaskInstance.TryNumber)
			require.NotNil(t, env.TaskInstance.DagRun)
			assert.Nil(t, env.DagRun)
		})
	}
}

func TestACallbackFailureNeverChangesTheStateOrTheExit(t *testing.T) {
	rec := &callRecorder{}
	b := taskBundle(
		newTask(t, func(contexttest.Context) error { return nil }),
		bundle.TaskCallbacks{
			OnSuccess: []bundle.Callback{
				rec.callback(
					"returns",
					func(context.Context, bundle.CallbackEnv) error { return errors.New("no") },
				),
				rec.callback(
					"panics",
					func(context.Context, bundle.CallbackEnv) error { panic("kaboom") },
				),
				rec.callback("last", nil),
			},
		},
	)
	result := serveRun(t, b, "task", nil, nil)
	require.NoError(t, result.served, "the exit stays 0")
	assert.Equal(t, []string{"returns", "panics", "last"}, rec.names())
	assert.Equal(t, "SucceedTask", result.frames[len(result.frames)-1].kind())
	assert.Contains(t, result.logs, "Failed to run task callback")
	assert.Contains(t, result.logs, "on_success_callback")
	assert.Contains(t, result.logs, "returns")
	assert.Contains(t, result.logs, "kaboom")
}

func TestNoCallbackRunsForARemovedTaskOrADeferralOrAReschedule(t *testing.T) {
	rec := &callRecorder{}
	all := bundle.TaskCallbacks{
		OnSuccess: []bundle.Callback{
			rec.callback("s", nil),
		}, OnFailure: []bundle.Callback{rec.callback("f", nil)},
		OnRetry: []bundle.Callback{
			rec.callback("r", nil),
		}, OnSkipped: []bundle.Callback{rec.callback("k", nil)},
	}
	for name, body := range map[string]any{
		"removed":    genmodels.TaskState{State: genmodels.TaskStateStateRemoved},
		"deferred":   genmodels.DeferTask{},
		"reschedule": genmodels.RescheduleTask{},
		"running":    genmodels.TaskState{State: "running"},
		"unknown":    struct{}{},
	} {
		list, kind, text := callbacksOf(all, body)
		assert.Empty(t, list, name)
		assert.Empty(t, kind, name)
		assert.Empty(t, text, name)
	}
	assert.Empty(t, rec.names())

	t.Run("a task the bundle lacks ends as removed and runs nothing", func(t *testing.T) {
		b := callbackBundle{testBundle: testBundle{"dag1": testDag{}}}
		result := serveRun(t, b, "gone", nil, nil)
		require.NoError(t, result.served)
		assert.Equal(t, []string{"TaskState"}, result.kinds())
		assert.Equal(t, "removed", result.frames[0].body["state"])
	})
}

func TestACallbackAfterTheStateCanPushAnXComWithTheTaskItsOwnClient(t *testing.T) {
	var pushed error
	rec := &callRecorder{}
	b := taskBundle(
		newTask(t, func(contexttest.Context) error { return nil }),
		bundle.TaskCallbacks{
			OnSuccess: []bundle.Callback{
				rec.callback("push", func(ctx context.Context, env bundle.CallbackEnv) error {
					pushed = env.Client.PushXCom(ctx, *env.TaskInstance, "after", "value")
					return pushed
				}),
			},
		},
	)
	result := serveRun(t, b, "task", nil, nil)
	require.NoError(t, result.served)
	require.NoError(t, pushed)
	assert.Equal(t, []string{"SucceedTask", "SetXCom:after"}, result.kinds())
	assert.Equal(t, "task", result.frames[1].body["task_id"], "the client is the task's own")
	assert.Equal(t, "run1", result.frames[1].body["run_id"])
}

func TestTheFinalFrameTakesAFreshID(t *testing.T) {
	// A task that makes no request: the supervisor's acknowledgement of the final frame would
	// otherwise be taken for the reply to the first request of the callback.
	var got string
	var gotErr error
	rec := &callRecorder{}
	b := taskBundle(
		newTask(t, func(contexttest.Context) error { return nil }),
		bundle.TaskCallbacks{
			OnSuccess: []bundle.Callback{
				rec.callback("read", func(ctx context.Context, env bundle.CallbackEnv) error {
					got, gotErr = env.Client.GetVariable(ctx, "fresh_id_test_key")
					return gotErr
				}),
			},
		},
	)
	result := serveRun(t, b, "task", nil, variableReply)
	require.NoError(t, result.served)
	require.NoError(t, gotErr)
	assert.Equal(t, "v", got, "the callback got its own reply, not the acknowledgement")
	require.Equal(t, []string{"SucceedTask", "GetVariable"}, result.kinds())
	assert.NotEqual(t, result.frames[0].id, result.frames[1].id)
}

func TestACallbackRequestLongAfterTheFinalFrameStillSucceeds(t *testing.T) {
	old := terminalSendTimeout
	terminalSendTimeout = 150 * time.Millisecond
	t.Cleanup(func() { terminalSendTimeout = old })

	var gotErr error
	rec := &callRecorder{}
	b := taskBundle(
		newTask(t, func(contexttest.Context) error { return nil }),
		bundle.TaskCallbacks{
			OnSuccess: []bundle.Callback{
				rec.callback("late", func(ctx context.Context, env bundle.CallbackEnv) error {
					time.Sleep(
						400 * time.Millisecond,
					) // past the deadline that bounded the final write
					_, gotErr = env.Client.GetVariable(ctx, "write_deadline_test_key")
					return gotErr
				}),
			},
		},
	)
	result := serveRun(t, b, "task", nil, variableReply)
	require.NoError(t, result.served)
	assert.NoError(t, gotErr)
	assert.Equal(t, []string{"SucceedTask", "GetVariable"}, result.kinds())
}

func TestTheTasksOwnHandleStaysClosedAfterTheFinalFrame(t *testing.T) {
	var sent bytes.Buffer
	comm := NewCoordinatorComm(bytes.NewReader(nil), &sent, slog.New(slog.DiscardHandler))
	require.NoError(t, comm.SendFinal(comm.NextID(), map[string]any{"type": "SucceedTask"}))
	assert.ErrorIs(t, comm.SendRequest(5, map[string]any{"type": "GetVariable"}), ErrCommClosed)
	after := comm.AfterFinal()
	require.NoError(t, after.SendRequest(6, map[string]any{"type": "GetVariable"}))
	assert.ErrorIs(t, comm.SendRequest(7, map[string]any{"type": "GetVariable"}), ErrCommClosed,
		"a stale task goroutine still cannot send")
	_, err := comm.Communicate(t.Context(), map[string]any{"type": "GetVariable"})
	assert.ErrorIs(t, err, ErrCommClosed)
}

func TestTheSecondHandleSharesTheFrameIDsAndTheDispatcher(t *testing.T) {
	comm, sent := newScriptedComm(t,
		okReply(map[string]any{"type": "VariableResult", "key": "a", "value": "1"}),
		okReply(nil), // the acknowledgement of the final frame
		okReply(map[string]any{"type": "VariableResult", "key": "b", "value": "2"}),
	)
	first := NewCoordinatorClient(comm, "")
	_, err := first.GetVariable(t.Context(), "shared_handle_test_a")
	require.NoError(t, err)
	require.NoError(t, comm.SendFinal(comm.NextID(), map[string]any{"type": "SucceedTask"}))

	second := NewCoordinatorClient(comm.AfterFinal(), "")
	value, err := second.GetVariable(t.Context(), "shared_handle_test_b")
	require.NoError(t, err)
	assert.Equal(t, "2", value)
	// The first request, the final frame and the callback's request.
	assert.Len(t, sent(), 3)
}

func TestACancelledServerContextStopsTheRemainingStateCallbacks(t *testing.T) {
	rec := &callRecorder{}
	ctx, cancel := context.WithCancel(t.Context())
	callbacks := bundle.TaskCallbacks{OnSuccess: []bundle.Callback{
		rec.callback(
			"first",
			func(context.Context, bundle.CallbackEnv) error { cancel(); return nil },
		),
		rec.callback("second", nil),
	}}
	comm, _ := newScriptedComm(t)
	logger, logs := logBuffer()
	runStateCallbacks(
		ctx,
		callbacks,
		genmodels.SucceedTask{},
		newStartupDetails("task"),
		comm,
		logger,
	)
	assert.Equal(t, []string{"first"}, rec.names())
	assert.Contains(t, logs.String(), "Callbacks stopped by SIGTERM")
}

// hookedTask is an OperatorTask that records the order of its steps with the callbacks.
type hookedTask struct {
	order   *[]string
	execute func() error
}

func (hookedTask) Execute(
	context.Context,
	*slog.Logger,
	[]binding.Arg,
	bundle.ExecutionTimeout,
) error {
	return errors.New("the runtime does not call Execute")
}

func (h hookedTask) NewOperator() (bundle.Operator, error) { return &hookedOperator{h}, nil }

type hookedOperator struct{ task hookedTask }

func (*hookedOperator) Bind(context.Context, *slog.Logger, []binding.Arg) error { return nil }
func (*hookedOperator) HasPreExecute() bool                                     { return true }

func (o *hookedOperator) PreExecute(context.Context, *slog.Logger) error {
	*o.task.order = append(*o.task.order, "preExecute")
	return nil
}

func (o *hookedOperator) Execute(context.Context, *slog.Logger) (any, error) {
	*o.task.order = append(*o.task.order, "execute")
	if o.task.execute != nil {
		return nil, o.task.execute()
	}
	return bundle.NoResult, nil
}

// runWithOnExecute runs task through RunTask as Serve does, with the on-execute callbacks.
func runWithOnExecute(
	t *testing.T,
	task bundle.Task,
	callbacks bundle.TaskCallbacks,
) (any, *logRecorder, *lifecycleSupervisor) {
	t.Helper()
	b := testBundle{"test_dag": testDag{"task": task}}
	supervisor := &lifecycleSupervisor{}
	recorder := &logRecorder{}
	ctx := context.WithValue(context.Background(), ownRunKey{}, &ownRun{callbacks: callbacks})
	result := RunTask(ctx, b, newStartupDetails("task"), supervisor.comm(t), recorder.logger())
	return result, recorder, supervisor
}

func TestOnExecuteRunsBetweenPreExecuteAndExecute(t *testing.T) {
	var order []string
	rec := &callRecorder{}
	task := hookedTask{order: &order}
	callbacks := bundle.TaskCallbacks{OnExecute: []bundle.Callback{
		rec.callback("one", func(context.Context, bundle.CallbackEnv) error {
			order = append(order, "onExecute 1")
			return nil
		}),
		rec.callback("two", func(context.Context, bundle.CallbackEnv) error {
			order = append(order, "onExecute 2")
			return nil
		}),
	}}
	result, log, _ := runWithOnExecute(t, task, callbacks)
	assertSucceedTask(t, result)
	assert.Equal(t, []string{"preExecute", "onExecute 1", "onExecute 2", "execute"}, order)
	assert.Equal(
		t,
		[]string{"resolve", "construct", "preExecute", "onExecute", "execute"},
		log.steps(t),
		"one step for the callbacks, logged between preExecute and execute",
	)
	require.Len(t, rec.calls, 2)
	env := rec.calls[0].env
	assert.Equal(t, bundle.CallbackSourceTask, env.Source)
	assert.Empty(t, env.Error)
	require.NotNil(t, env.TaskInstance)
	assert.Equal(t, "task", env.TaskInstance.TaskID)
	require.NotNil(t, env.TaskInstance.DagRun)
	assert.NotNil(t, env.Client)
}

func TestOnExecuteFailuresAreLoggedAndTheTaskStillRuns(t *testing.T) {
	var order []string
	rec := &callRecorder{}
	callbacks := bundle.TaskCallbacks{OnExecute: []bundle.Callback{
		rec.callback(
			"returns",
			func(context.Context, bundle.CallbackEnv) error { return errors.New("no") },
		),
		rec.callback("panics", func(context.Context, bundle.CallbackEnv) error { panic("kaboom") }),
		rec.callback("last", nil),
	}}
	result, log, _ := runWithOnExecute(t, hookedTask{order: &order}, callbacks)
	assertSucceedTask(t, result)
	assert.Equal(t, []string{"returns", "panics", "last"}, rec.names())
	assert.Equal(t, []string{"preExecute", "execute"}, order)
	var failed int
	for _, record := range log.records(t) {
		if record["msg"] == "Failed to run task callback" {
			failed++
			assert.Equal(t, "on_execute_callback", record["callback"])
			assert.Contains(t, []any{"returns", "panics"}, record["name"])
			assert.NotEmpty(t, record["error"])
		}
	}
	assert.Equal(t, 2, failed)
}

func TestNoOnExecuteStepIsLoggedWithoutACallback(t *testing.T) {
	var order []string
	for _, callbacks := range []bundle.TaskCallbacks{
		{}, {OnSuccess: []bundle.Callback{{Name: "s", Run: func(context.Context, bundle.CallbackEnv) error { return nil }}}},
	} {
		result, log, _ := runWithOnExecute(t, hookedTask{order: &order}, callbacks)
		assertSucceedTask(t, result)
		assert.Equal(t, []string{"resolve", "construct", "preExecute", "execute"}, log.steps(t))
	}
}

func TestOnExecuteRunsOnEveryStartOfATriggerTaskBeforeItsWork(t *testing.T) {
	rec := &callRecorder{}
	callbacks := bundle.TaskCallbacks{OnExecute: []bundle.Callback{
		rec.callback("probe", func(ctx context.Context, env bundle.CallbackEnv) error {
			_, err := env.Client.GetVariable(ctx, "on_execute_trigger_probe")
			return err
		}),
	}}
	run := func(adjust func(*genmodels.StartupDetails)) (any, *triggerSupervisor) {
		supervisor := &triggerSupervisor{}
		b := testBundle{
			"test_dag": testDag{
				"trigger": &bundle.TriggerTask{Spec: bundle.TriggerSpec{DagID: "other"}},
			},
		}
		details := newStartupDetails("trigger")
		adjust(details)
		ctx := context.WithValue(context.Background(), ownRunKey{}, &ownRun{callbacks: callbacks})
		result := RunTask(ctx, b, details, supervisor.comm(t), slog.New(slog.DiscardHandler))
		return result, supervisor
	}

	t.Run("a fresh start", func(t *testing.T) {
		rec.calls = nil
		result, supervisor := run(func(*genmodels.StartupDetails) {})
		assertSucceedTask(t, result)
		require.Len(t, rec.calls, 1)
		types := supervisor.types()
		require.NotEmpty(t, types)
		assert.Equal(
			t,
			"GetVariable",
			types[0],
			"the callback ran before the task asked for anything",
		)
		assert.Contains(t, types, "TriggerDagRun")
	})

	t.Run("a resume with a next_method", func(t *testing.T) {
		rec.calls = nil
		result, _ := run(func(details *genmodels.StartupDetails) {
			details.TIContext.NextMethod = "execute_complete"
			details.TIContext.NextKwargs = &genmodels.NextKwargs{"event": map[string]any{}}
		})
		require.NotNil(t, result)
		assert.Len(t, rec.calls, 1, "Python runs on_execute_callback again on a resume")
	})
}

func describedBundle(task bundle.Task, info bundle.TaskInfo) callbackBundle {
	b := taskBundle(task, bundle.TaskCallbacks{})
	b.infos = map[[2]string]bundle.TaskInfo{{"dag1", "task"}: info}
	return b
}

func okTask(t *testing.T) bundle.Task {
	return newTask(t, func(contexttest.Context) error { return nil })
}

func TestTaskStartedIsTheFirstFrameOfATaskOfADag(t *testing.T) {
	timetable := map[string]any{
		"__type": "airflow.timetables.trigger.CronTriggerTimetable",
		"__var": map[string]any{
			"expression": "0 3 * * *", "timezone": "UTC", "interval": 0.0,
		},
	}
	b := describedBundle(okTask(t), bundle.TaskInfo{
		TaskType: "GoOperator", Owner: "etl", DagOwner: "etl, ops", Tags: []string{"a", "b"}, Timetable: timetable,
	})
	taskAssets := map[string]any{
		"task_assets": map[string]any{
			"inlets":  []any{map[string]any{"type": "Asset", "name": "in", "uri": "s3://in"}},
			"outlets": []any{map[string]any{"type": "AssetAlias", "name": "out"}},
		},
	}
	result := serveRun(
		t,
		b,
		"task",
		taskAssets,
		func(request map[string]any) (map[string]any, map[string]any) {
			if request["type"] == "ValidateInletsAndOutlets" {
				return map[string]any{"type": "InactiveAssetsResult"}, nil
			}
			return nil, nil
		},
	)
	require.NoError(t, result.served)
	require.Equal(
		t,
		[]string{"TaskStarted", "ValidateInletsAndOutlets", "SucceedTask"},
		result.kinds(),
	)
	started := result.frames[0].body
	assert.Equal(t, map[string]any{
		"type":      "TaskStarted",
		"task_type": "GoOperator",
		"owner":     "etl",
		"dag": map[string]any{
			"owner": "etl, ops", "tags": []any{"a", "b"}, "timetable": timetable,
		},
		"inlets":  []any{map[string]any{"type": "Asset", "name": "in", "uri": "s3://in"}},
		"outlets": []any{map[string]any{"type": "AssetAlias", "name": "out"}},
	}, started)
	assert.NotContains(t, started, "map_index_template")
}

func TestTaskStartedIsTheFirstFrameBeforeTheRequestsOfTheTask(t *testing.T) {
	b := describedBundle(newTask(t, func(actx contexttest.Context) (string, error) {
		return actx.Client().GetVariable(actx, "task_started_first_key")
	}), bundle.TaskInfo{TaskType: "GoOperator", Timetable: map[string]any{}})
	result := serveRun(t, b, "task", nil, variableReply)
	require.NoError(t, result.served)
	assert.Equal(
		t,
		[]string{"TaskStarted", "GetVariable", "SetXCom:return_value", "SucceedTask"},
		result.kinds(),
	)
}

// TestTaskStartedComesBeforeAFailureThatNeedsNoTaskCode pins that a run that fails before the task's
// code, which the supervisor ends with a failure like any other, still sends TaskStarted first: the
// supervisor fires a listener hook only for a run that sent it.
func TestTaskStartedComesBeforeAFailureThatNeedsNoTaskCode(t *testing.T) {
	tests := []struct {
		name      string
		tiContext map[string]any
	}{
		{
			name: "a resume with a next_method",
			tiContext: map[string]any{
				"next_method": "execute_complete",
				"next_kwargs": map[string]any{},
			},
		},
		{
			name: "task_assets that cannot be read",
			tiContext: map[string]any{
				"task_assets": map[string]any{"inlets": []any{map[string]any{"type": "Asset"}}},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := describedBundle(
				okTask(t),
				bundle.TaskInfo{TaskType: "GoOperator", Timetable: map[string]any{}},
			)
			result := serveRun(t, b, "task", tt.tiContext, nil)
			require.NoError(t, result.served)
			require.NotEmpty(t, result.kinds())
			assert.Equal(t, "TaskStarted", result.kinds()[0])
			assert.Equal(t, "TaskState", result.kinds()[len(result.kinds())-1])
		})
	}
}

func TestTaskStartedDefaultsTheOwnerAndIsLeftOutForATaskHandler(t *testing.T) {
	b := describedBundle(okTask(t), bundle.TaskInfo{TaskType: "GoOperator"})
	result := serveRun(t, b, "task", nil, nil)
	require.NoError(t, result.served)
	assert.Equal(t, "airflow", result.frames[0].body["owner"])

	handler := callbackBundle{testBundle: testBundle{"dag1": testDag{"task": okTask(t)}}}
	result = serveRun(t, handler, "task", nil, nil)
	require.NoError(t, result.served)
	assert.Equal(t, []string{"SucceedTask"}, result.kinds(), "a task handler sends no TaskStarted")

	result = serveRun(t, testBundle{"dag1": testDag{"task": okTask(t)}}, "task", nil, nil)
	assert.Equal(
		t,
		[]string{"SucceedTask"},
		result.kinds(),
		"nor does a bundle that cannot describe tasks",
	)
}

func TestARefusedTaskStartedIsLoggedOnceAndTheTaskRuns(t *testing.T) {
	taskStartedRefused.Store(false)
	b := describedBundle(okTask(t), bundle.TaskInfo{TaskType: "GoOperator"})
	refuse := func(request map[string]any) (map[string]any, map[string]any) {
		if request["type"] == "TaskStarted" {
			return nil, map[string]any{"type": "ErrorResponse", "error": "GENERIC_ERROR"}
		}
		return nil, nil
	}
	first := serveRun(t, b, "task", nil, refuse)
	require.NoError(t, first.served)
	assert.Equal(t, []string{"TaskStarted", "SucceedTask"}, first.kinds(), "the task still ran")
	assert.Contains(t, first.logs, "Supervisor did not take TaskStarted; the task runs without it")

	second := serveRun(t, b, "task", nil, refuse)
	require.NoError(t, second.served)
	assert.Equal(t, []string{"TaskStarted", "SucceedTask"}, second.kinds())
	assert.NotContains(
		t,
		second.logs,
		"the task runs without it",
		"the second refusal is not logged at info",
	)
}
