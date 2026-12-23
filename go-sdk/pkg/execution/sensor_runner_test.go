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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/pkg/binding"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

// sensorOperatorTask is an OperatorTask whose operator runs execute, and records the hooks that a
// reschedule must not reach.
type sensorOperatorTask struct {
	execute func(ctx context.Context) (any, error)
	hooks   *[]string
}

func (sensorOperatorTask) Execute(
	context.Context, *slog.Logger, []binding.Arg, bundle.ExecutionTimeout,
) error {
	return errors.New("the runtime does not call Execute")
}

func (s sensorOperatorTask) NewOperator() (bundle.Operator, error) {
	return &sensorOperator{task: s}, nil
}

type sensorOperator struct{ task sensorOperatorTask }

func (*sensorOperator) Bind(context.Context, *slog.Logger, []binding.Arg) error { return nil }

func (o *sensorOperator) Execute(ctx context.Context, _ *slog.Logger) (any, error) {
	return o.task.execute(ctx)
}

func (*sensorOperator) HasPostExecute() bool { return true }

func (o *sensorOperator) PostExecute(context.Context, *slog.Logger, any) error {
	*o.task.hooks = append(*o.task.hooks, "postExecute")
	return nil
}

func serveSensor(
	t *testing.T,
	execute func(ctx context.Context) (any, error),
	tiContext map[string]any,
) (hooks []string, requests []map[string]any, terminal map[string]any) {
	t.Helper()
	task := sensorOperatorTask{execute: execute, hooks: &hooks}
	requests, terminal = serveTask(t, "task", task, nil, tiContext, answerAll)
	return hooks, requests, terminal
}

// TestARescheduleRequestEndsTheRunAsUpForReschedule pins what Python's AirflowRescheduleException
// does: the run reports RescheduleTask with the requested date and the end of the run, and takes
// no later step, so no hook runs and nothing is pushed (E1, E2).
func TestARescheduleRequestEndsTheRunAsUpForReschedule(t *testing.T) {
	at := time.Now().UTC().Add(90 * time.Second).Truncate(time.Microsecond)
	started := time.Now().UTC()

	hooks, requests, terminal := serveSensor(t, func(context.Context) (any, error) {
		return "not pushed", fmt.Errorf("poke 1: %w", &bundle.RescheduleRequest{At: at})
	}, map[string]any{"should_retry": true})

	assert.Equal(t, "RescheduleTask", terminal["type"])
	assert.Equal(t, "up_for_reschedule", terminal["state"])
	assert.Equal(t, at, terminal["reschedule_date"].(time.Time).UTC())
	endDate := terminal["end_date"].(time.Time)
	assert.False(t, endDate.Before(started.Truncate(time.Second)), "end_date is the end of the run")
	assert.False(t, endDate.After(time.Now()), "end_date is not in the future")
	assert.Empty(t, hooks, "a reschedule takes no postExecute")
	assert.Empty(t, requests, "a reschedule pushes nothing")
	assert.NotContains(t, terminal, "retry_reason", "a reschedule is not a retry")
}

func TestASensorFailureFailsTheRunWithoutARetry(t *testing.T) {
	for _, shouldRetry := range []bool{true, false} {
		t.Run(fmt.Sprintf("should_retry=%t", shouldRetry), func(t *testing.T) {
			_, requests, terminal := serveSensor(t, func(context.Context) (any, error) {
				return nil, fmt.Errorf("poke: %w", &bundle.SensorFailure{Message: "timed out"})
			}, map[string]any{"should_retry": shouldRetry})

			assert.Equal(t, "TaskState", terminal["type"], "never RetryTask")
			assert.Equal(t, "failed", terminal["state"])
			assert.Empty(t, requests)
		})
	}
}

func TestAnOrdinaryErrorStillRetriesWhenTheRunMay(t *testing.T) {
	_, _, terminal := serveSensor(t, func(context.Context) (any, error) {
		return nil, errors.New("the poke broke")
	}, map[string]any{"should_retry": true})

	assert.Equal(t, "RetryTask", terminal["type"])
	assert.Equal(t, "the poke broke", terminal["retry_reason"])
}

func TestASkipFromASensorIsNotARetry(t *testing.T) {
	_, _, terminal := serveSensor(t, func(context.Context) (any, error) {
		return nil, fmt.Errorf("Skipping due to SoftFail is set to true: %w", sdk.SkipTask)
	}, map[string]any{"should_retry": true})

	assert.Equal(t, "TaskState", terminal["type"])
	assert.Equal(t, "skipped", terminal["state"])
}

// TestTheExecutionTimeoutWinsOverARescheduleRequestedAtTheSameTime pins that the runner owns the
// timeout: it returns first, and the task fails with a retry even when the sensor had decided to
// reschedule (E5).
func TestTheExecutionTimeoutWinsOverARescheduleRequestedAtTheSameTime(t *testing.T) {
	_, _, terminal := serveSensor(t, func(ctx context.Context) (any, error) {
		<-ctx.Done()
		return nil, &bundle.RescheduleRequest{At: time.Now().Add(time.Minute)}
	}, map[string]any{"should_retry": true, "execution_timeout": 0.05})

	assert.Equal(t, "RetryTask", terminal["type"])
	assert.Equal(t, "task timed out after 0.05 seconds", terminal["retry_reason"])
}

// sensorRunOf runs a task that hands the SensorRun of its context to read, with a supervisor
// that answers GetTaskRescheduleStartDate with reply.
func sensorRunOf(
	t *testing.T,
	count int,
	first *time.Time,
	reply func(request map[string]any) (body, errBody map[string]any),
	read func(ctx context.Context, run bundle.SensorRun),
) *lifecycleSupervisor {
	t.Helper()
	supervisor := &lifecycleSupervisor{reply: reply}
	hooks := []string{}
	task := sensorOperatorTask{
		hooks: &hooks,
		execute: func(ctx context.Context) (any, error) {
			run, ok := bundle.SensorRunFrom(ctx)
			require.True(t, ok, "the runner puts the SensorRun in the task context")
			read(ctx, run)
			return bundle.NoResult, nil
		},
	}
	details := newStartupDetails("task")
	details.TIContext.TaskRescheduleCount = count
	if first != nil {
		details.TIContext.FirstTaskRescheduleStartDate = genmodels.TimePtr(*first)
	}
	recorder := &logRecorder{}
	result := RunTask(
		context.Background(),
		testBundle{"test_dag": testDag{"task": task}},
		details,
		supervisor.comm(t),
		recorder.logger(),
	)
	assertSucceedTask(t, result)
	return supervisor
}

func TestTheRunnerHandsTheSensorRunTheCountAndTheDateOfTheContext(t *testing.T) {
	first := time.Date(2026, 12, 23, 10, 0, 0, 123456000, time.UTC)

	supervisor := sensorRunOf(t, 2, &first, nil, func(_ context.Context, run bundle.SensorRun) {
		assert.Equal(t, 2, run.RescheduleCount)
		require.NotNil(t, run.FirstStart)
		assert.Equal(t, first, run.FirstStart.UTC())
	})

	assert.Empty(t, supervisor.sent(), "the context has the date, so nothing is asked")
}

func TestTheRunnerHandsTheSensorRunNoDateOnTheFirstRun(t *testing.T) {
	supervisor := sensorRunOf(t, 0, nil, nil, func(_ context.Context, run bundle.SensorRun) {
		assert.Zero(t, run.RescheduleCount)
		assert.Nil(t, run.FirstStart)
	})

	assert.Empty(t, supervisor.sent())
}

// TestFetchFirstStartAsksTheSupervisorOnceWithoutATryNumber pins the request of a context that has
// a count and no date: Airflow's route ignores try_number, so none is sent (E6).
func TestFetchFirstStartAsksTheSupervisorOnceWithoutATryNumber(t *testing.T) {
	want := time.Date(2026, 12, 23, 9, 59, 0, 5000, time.UTC)
	reply := func(request map[string]any) (map[string]any, map[string]any) {
		return map[string]any{"type": "TaskRescheduleStartDate", "start_date": want}, nil
	}

	supervisor := sensorRunOf(t, 2, nil, reply, func(ctx context.Context, run bundle.SensorRun) {
		require.Nil(t, run.FirstStart)
		got, err := run.FetchFirstStart(ctx)
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, want, got.UTC())
	})

	requests := supervisor.sent()
	require.Len(t, requests, 1)
	assert.Equal(t, "GetTaskRescheduleStartDate", requests[0]["type"])
	assert.Equal(t, "550e8400-e29b-41d4-a716-446655440000", requests[0]["ti_id"])
	assert.NotContains(t, requests[0], "try_number")
}

func TestFetchFirstStartReadsANullDateAsNone(t *testing.T) {
	reply := func(map[string]any) (map[string]any, map[string]any) {
		return map[string]any{"type": "TaskRescheduleStartDate", "start_date": nil}, nil
	}

	sensorRunOf(t, 2, nil, reply, func(ctx context.Context, run bundle.SensorRun) {
		got, err := run.FetchFirstStart(ctx)
		require.NoError(t, err)
		assert.Nil(t, got)
	})
}

func TestFetchFirstStartFailsOnAnErrorResponse(t *testing.T) {
	reply := func(map[string]any) (map[string]any, map[string]any) {
		return nil, map[string]any{
			"error":  "API_SERVER_ERROR",
			"detail": map[string]any{"status": 500},
		}
	}

	sensorRunOf(t, 2, nil, reply, func(ctx context.Context, run bundle.SensorRun) {
		got, err := run.FetchFirstStart(ctx)
		assert.Nil(t, got)
		assert.Error(t, err)
	})
}

// TestFetchFirstStartRefusesAReplyOfAnotherType pins that a body with no start_date, which is what
// any other reply decodes to, is not read as "no date".
func TestFetchFirstStartRefusesAReplyOfAnotherType(t *testing.T) {
	reply := func(map[string]any) (map[string]any, map[string]any) {
		return map[string]any{"type": "VariableResult", "key": "k"}, nil
	}

	sensorRunOf(t, 2, nil, reply, func(ctx context.Context, run bundle.SensorRun) {
		got, err := run.FetchFirstStart(ctx)
		assert.Nil(t, got)
		assert.ErrorContains(
			t,
			err,
			`decoding the task reschedule start date: unexpected reply type "VariableResult"`,
		)
	})
}
