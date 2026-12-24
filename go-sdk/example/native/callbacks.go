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

// Callbacks and deadline alerts on a Dag definition.
//
// go_callbacks has Dag callbacks (a function and a Python callback), task callbacks of every kind, among
// them ones that fail and panic, and a deadline alert. Trigger it with {"fail": true} to make boom fail. The other Dags each show one case: a
// deadline that passes (go_callbacks_deadline), a Dag callback that fails (go_callbacks_throw), a task that
// Airflow fails after its runtime is gone (go_callbacks_interrupt), a failure callback that holds its task
// in running and a skipped task (go_callbacks_window), and a success callback that outlasts
// [core] task_success_overtime (go_callbacks_overtime).
//
// Every function appends a line to go-callbacks.jsonl in $CALLBACK_MARK_DIR (default /tmp), and the plugins
// callbacks_plugin and callbacks_listener write py-callbacks.jsonl and listener.jsonl there. A Dag callback
// and a deadline callback run outside the task, so those files are the way to see them.

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/deadline"
	"github.com/apache/airflow/go-sdk/python"
	"github.com/apache/airflow/go-sdk/sdk"
)

// mark logs the call and appends what the context holds to the marker file.
func mark(name string, ctx airflow.CallbackContext) error {
	ctx.Logger().Info("callback: " + name)
	line := map[string]any{
		"name": name, "source": string(ctx.Source()),
		"error": ctx.ErrorMessage(), "reason": ctx.Reason(),
		"task": nil, "try": nil, "run": nil, "deadline": nil,
	}
	if ti, ok := ctx.TaskInstance(); ok {
		line["task"], line["try"] = ti.TaskID, ti.TryNumber
		if ti.DagRun != nil {
			line["run"] = ti.DagRun.RunID
		}
	}
	if dagRun, ok := ctx.DagRun(); ok {
		line["run"] = dagRun.RunID
	}
	if missed, ok := ctx.MissedDeadline(); ok {
		line["deadline"] = missed.ID
	}
	dir := os.Getenv("CALLBACK_MARK_DIR")
	if dir == "" {
		dir = os.TempDir()
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	file, err := os.OpenFile(
		filepath.Join(dir, "go-callbacks.jsonl"),
		os.O_APPEND|os.O_CREATE|os.O_WRONLY,
		0o644,
	)
	if err != nil {
		return err
	}
	defer file.Close()
	encoded, err := json.Marshal(line)
	if err != nil {
		return err
	}
	_, err = file.Write(append(encoded, '\n'))
	return err
}

func notifyTeam(ctx airflow.CallbackContext) error { return mark("notifyTeam", ctx) }
func page(ctx airflow.CallbackContext) error       { return mark("page", ctx) }
func pageTask(ctx airflow.CallbackContext) error   { return mark("pageTask", ctx) }

// explode marks that it ran, so a test can tell a callback that failed from one that never started.
func explode(ctx airflow.CallbackContext) error {
	if err := mark("explode", ctx); err != nil {
		return err
	}
	return errors.New("explode failed on purpose")
}

// panicCallback marks that it ran and then panics.
func panicCallback(ctx airflow.CallbackContext) error {
	if err := mark("onSuccessPanic:"+taskName(ctx), ctx); err != nil {
		return err
	}
	panic("onSuccessPanic panicked on purpose")
}

// failCallback marks that it ran and then returns an error.
func failCallback(ctx airflow.CallbackContext) error {
	if err := mark("onSuccessError:"+taskName(ctx), ctx); err != nil {
		return err
	}
	return errors.New("onSuccessError failed on purpose")
}

func taskName(ctx airflow.CallbackContext) string {
	if ti, ok := ctx.TaskInstance(); ok {
		return ti.TaskID
	}
	return ""
}

// taskCallbacks marks every callback of a task under name.
func taskCallbacks(task, name string) airflow.TaskSpec {
	named := func(kind string) airflow.CallbackFunc {
		return func(ctx airflow.CallbackContext) error { return mark(kind+":"+name, ctx) }
	}
	return airflow.TaskSpec{
		TaskID:            task,
		OnExecuteCallback: []airflow.Callback{named("onExecute")},
		OnSuccessCallback: []airflow.Callback{named("onSuccess")},
		OnFailureCallback: []airflow.Callback{
			named("onFailure"),
			python.CallbackRef("callbacks_plugin.notify", python.Kwargs{"channel": "#" + name}),
		},
		OnRetryCallback:   []airflow.Callback{named("onRetry")},
		OnSkippedCallback: []airflow.Callback{named("onSkipped")},
	}
}

func newCallbacksDag() *airflow.DagRef {
	dag := airflow.Dag("go_callbacks", airflow.DagSpec{
		Queue:   "golang",
		Catchup: ptr(false),
		Tags:    []string{"go", "callbacks"},
		OnSuccessCallback: []airflow.Callback{
			airflow.CallbackFunc(notifyTeam),
			python.CallbackRef("callbacks_plugin.notify", python.Kwargs{"channel": "#ops"}),
		},
		OnFailureCallback: []airflow.Callback{airflow.CallbackFunc(page)},
		Deadline: []airflow.DeadlineAlert{{
			Name:      "py",
			Reference: deadline.DagRunLogicalDate(),
			Interval:  2 * time.Hour,
			Callback: python.CallbackRef(
				"callbacks_plugin.notify",
				python.Kwargs{"channel": "#late"},
			),
		}, {
			Name:      "rt",
			Reference: python.DeadlineReferenceRef("callbacks_plugin.EveryRun", nil),
			Interval:  10 * time.Minute,
			Callback: python.CallbackRef(
				"callbacks_plugin.notify",
				python.Kwargs{"channel": "#rt"},
			),
		}},
	})
	// The success callbacks of ok are a function, one that fails, one that panics and a last one, which
	// shows that the failures stop nothing and change nothing of the task.
	okSpec := taskCallbacks("ok", "ok")
	okSpec.OnSuccessCallback = []airflow.Callback{
		okSpec.OnSuccessCallback[0],
		airflow.CallbackFunc(failCallback),
		airflow.CallbackFunc(panicCallback),
		airflow.CallbackFunc(
			func(ctx airflow.CallbackContext) error { return mark("onSuccessLast:ok", ctx) },
		),
	}
	ok := dag.Task(func(airflow.Context) (string, error) { return "fine", nil }, okSpec)

	retryDelay := 2 * time.Second
	flakySpec := taskCallbacks("flaky", "flaky")
	flakySpec.Retries, flakySpec.RetryDelay = 1, &retryDelay
	flaky := dag.Task(func(actx airflow.Context) (string, error) {
		if actx.TaskInstance().TryNumber == 1 {
			return "", errors.New("flaky first try")
		}
		return "second try", nil
	}, flakySpec)

	boom := dag.Task(func(actx airflow.Context) (string, error) {
		if actx.DagRun().Conf["fail"] == true {
			return "", errors.New("boom failed")
		}
		return "boom survived", nil
	}, taskCallbacks("boom", "boom"))
	ok.Before(flaky, boom)
	return dag
}

// newCallbacksDeadlineDag has a task that outlives a 5 second alert. The alert's callback runs while the
// run goes on and does not change its result.
func newCallbacksDeadlineDag() *airflow.DagRef {
	dag := airflow.Dag("go_callbacks_deadline", airflow.DagSpec{
		Queue:   "golang",
		Catchup: ptr(false),
		Tags:    []string{"go", "callbacks"},
		Deadline: []airflow.DeadlineAlert{{
			Name:      "sla",
			Reference: deadline.DagRunQueuedAt(),
			Interval:  5 * time.Second,
			Callback: python.CallbackRef(
				"callbacks_plugin.notify",
				python.Kwargs{"channel": "#sla"},
			),
		}},
	})
	dag.Task(func(airflow.Context) (string, error) {
		time.Sleep(30 * time.Second)
		return "done", nil
	}, airflow.TaskSpec{TaskID: "slow"})
	return dag
}

// newCallbacksThrowDag is a failing Dag whose second failure callback fails. The callbacks around it
// still run.
func newCallbacksThrowDag() *airflow.DagRef {
	dag := airflow.Dag("go_callbacks_throw", airflow.DagSpec{
		Queue:   "golang",
		Catchup: ptr(false),
		Tags:    []string{"go", "callbacks"},
		OnFailureCallback: []airflow.Callback{
			airflow.CallbackFunc(
				page,
			), airflow.CallbackFunc(explode), airflow.CallbackFunc(notifyTeam),
		},
	})
	dag.Task(func(airflow.Context) error { return errors.New("boom in throw dag") },
		airflow.TaskSpec{TaskID: "boom"})
	return dag
}

// newCallbacksInterruptDag has a task that kills its supervisor, so no state is reported and Airflow
// fails the task. The failure callback of such a task runs in the Dag processor.
func newCallbacksInterruptDag() *airflow.DagRef {
	dag := airflow.Dag("go_callbacks_interrupt", airflow.DagSpec{
		Queue: "golang", Catchup: ptr(false), Tags: []string{"go", "callbacks"},
	})
	dag.Task(func(airflow.Context) error {
		if err := syscall.Kill(os.Getppid(), syscall.SIGKILL); err != nil {
			return err
		}
		time.Sleep(5 * time.Minute)
		return nil
	}, airflow.TaskSpec{
		TaskID:            "slow",
		OnFailureCallback: []airflow.Callback{airflow.CallbackFunc(pageTask)},
		OnRetryCallback:   []airflow.Callback{airflow.CallbackFunc(pageTask)},
	})
	return dag
}

// newCallbacksWindowDag shows that the state callback of a task runs after its state is sent: fail_slow
// holds the failed task instance in running while its failure callback sleeps, and skip_me skips itself.
func newCallbacksWindowDag() *airflow.DagRef {
	dag := airflow.Dag("go_callbacks_window", airflow.DagSpec{
		Queue: "golang", Catchup: ptr(false), Tags: []string{"go", "callbacks"},
	})
	dag.Task(func(airflow.Context) error { return errors.New("fail_slow failed on purpose") },
		airflow.TaskSpec{
			TaskID: "fail_slow",
			OnFailureCallback: []airflow.Callback{
				airflow.CallbackFunc(func(ctx airflow.CallbackContext) error {
					if err := mark("onFailure:fail_slow:start", ctx); err != nil {
						return err
					}
					time.Sleep(8 * time.Second)
					return mark("onFailure:fail_slow:end", ctx)
				}),
			},
		})
	dag.Task(func(airflow.Context) error { return fmt.Errorf("nothing to do: %w", sdk.SkipTask) },
		taskCallbacks("skip_me", "skip_me"))
	return dag
}

// newCallbacksOvertimeDag has a success callback that runs longer than [core] task_success_overtime
// (20 seconds by default). It is stopped with the runtime, and the task stays success.
func newCallbacksOvertimeDag() *airflow.DagRef {
	dag := airflow.Dag("go_callbacks_overtime", airflow.DagSpec{
		Queue: "golang", Catchup: ptr(false), Tags: []string{"go", "callbacks"},
	})
	dag.Task(func(airflow.Context) (string, error) { return "done", nil }, airflow.TaskSpec{
		TaskID: "late_success",
		OnSuccessCallback: []airflow.Callback{
			airflow.CallbackFunc(func(ctx airflow.CallbackContext) error {
				if err := mark("onSuccess:late_success:start", ctx); err != nil {
					return err
				}
				// It ignores ctx.Done on purpose: the supervisor stops the runtime when the overtime is up.
				time.Sleep(time.Minute)
				return mark("onSuccess:late_success:end", ctx)
			}),
			python.CallbackRef(
				"callbacks_plugin.notify",
				python.Kwargs{"channel": "#late_success"},
			),
		},
	})
	return dag
}
