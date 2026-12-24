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
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/internal/contexttest"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

// silentError has no message, as an error type that is only its type can be.
type silentError struct{}

func (silentError) Error() string { return "" }

// runFailing runs a task that does what body says, once, and returns the body of the run.
func runFailing(t *testing.T, shouldRetry bool, body func(contexttest.Context) error) any {
	t.Helper()
	task, err := bundle.NewTaskFunction(body)
	require.NoError(t, err)
	b := testBundle{"test_dag": testDag{"t": task}}
	details := newStartupDetails("t")
	details.TIContext.ShouldRetry = shouldRetry
	comm := NewCoordinatorComm(bytes.NewReader(nil), io.Discard, discardLogger())
	return RunTask(context.Background(), b, details, comm, discardLogger())
}

// failureError returns the error and the retry reason a terminal body carries, and whether it is a
// retry.
func failureError(t *testing.T, result any) (text any, reason any, retried bool) {
	t.Helper()
	switch body := result.(type) {
	case genmodels.TaskState:
		require.Equal(t, genmodels.TaskStateStateFailed, body.State)
		return body.Error, nil, false
	case genmodels.RetryTask:
		return body.Error, body.RetryReason, true
	}
	require.Failf(t, "not a failure", "got %T", result)
	return nil, nil, false
}

func TestAFailedTaskReportsTheTextOfItsError(t *testing.T) {
	tests := []struct {
		name string
		body func(contexttest.Context) error
		want string
	}{
		{
			name: "a plain error",
			body: func(contexttest.Context) error { return errors.New("disk full") },
			want: "disk full",
		},
		{
			name: "a wrapped error, whole",
			body: func(contexttest.Context) error {
				return fmt.Errorf("load %q: %w", "orders", errors.New("disk full"))
			},
			want: `load "orders": disk full`,
		},
		{
			name: "an error with no message is its type",
			body: func(contexttest.Context) error { return silentError{} },
			want: "execution.silentError",
		},
		{
			name: "a panic with a string",
			body: func(contexttest.Context) error { panic("boom") },
			want: "panic: boom",
		},
		{
			name: "a panic with an error",
			body: func(contexttest.Context) error { panic(errors.New("boom")) },
			want: "panic: boom",
		},
		{
			name: "an invalid UTF-8 byte is replaced",
			body: func(contexttest.Context) error { return errors.New("bad \xff byte") },
			want: "bad � byte",
		},
		{
			name: "an invalid UTF-8 byte in a panic is replaced",
			body: func(contexttest.Context) error { panic("bad \xc3 byte") },
			want: "panic: bad � byte",
		},
		{
			name: "a long text is not cut",
			body: func(contexttest.Context) error {
				return errors.New(string(bytes.Repeat([]byte("x"), 100_000)))
			},
			want: string(bytes.Repeat([]byte("x"), 100_000)),
		},
	}
	for _, tt := range tests {
		for _, shouldRetry := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/should_retry=%t", tt.name, shouldRetry), func(t *testing.T) {
				text, reason, retried := failureError(t, runFailing(t, shouldRetry, tt.body))

				assert.Equal(t, shouldRetry, retried)
				assert.Equal(t, tt.want, text)
				if retried {
					assert.Nil(
						t,
						reason,
						"only a retry policy or a reschedule bound sets retry_reason",
					)
				}
			})
		}
	}
}

func TestATaskThatDoesNotFailReportsNoError(t *testing.T) {
	succeeded := runFailing(t, false, func(contexttest.Context) error { return nil })
	assertSucceedTask(t, succeeded)

	skipped := runFailing(t, true, func(contexttest.Context) error {
		return fmt.Errorf("nothing to do: %w", sdk.SkipTask)
	})
	assertTaskState(t, skipped, genmodels.TaskStateStateSkipped)
	assert.Nil(t, skipped.(genmodels.TaskState).Error)

	b := testBundle{"test_dag": testDag{}}
	comm := NewCoordinatorComm(bytes.NewReader(nil), io.Discard, discardLogger())
	removed := RunTask(context.Background(), b, newStartupDetails("gone"), comm, discardLogger())
	assertTaskState(t, removed, genmodels.TaskStateStateRemoved)
	assert.Nil(t, removed.(genmodels.TaskState).Error)
}

func TestAFailedGateReportsItsMessage(t *testing.T) {
	gate := newUntilGate(t, func(contexttest.Context) (gateVerdict, error) {
		return gateVerdict{reason: "error 0.5"}, nil
	})

	failed := runGate(t, gate, loopAt(3, 3), true).(genmodels.TaskState)

	assert.Equal(t, "loop condition remained false at max_iterations=3: error 0.5", failed.Error)
}

func TestAGateThatReturnsAnErrorReportsItInBothBodies(t *testing.T) {
	gate := newUntilGate(t, func(contexttest.Context) (gateVerdict, error) {
		return gateVerdict{}, errors.New("model unavailable")
	})

	retried := runGate(t, gate, loopAt(1, 3), true).(genmodels.RetryTask)

	assert.Equal(t, "model unavailable", retried.Error)
}

func TestATriggerThatFindsItsRunAlreadyThereReportsWhyItFailed(t *testing.T) {
	triggerTestEnv(t, nil)
	supervisor := &triggerSupervisor{triggerErr: "DAGRUN_ALREADY_EXISTS"}

	result := runTriggerTask(t, bundle.TriggerSpec{DagID: "downstream"}, supervisor, nil)

	assert.Equal(t, "Dag Run already exists, marking task as failed.",
		result.(genmodels.TaskState).Error)
}

func TestATriggerThatCannotStartReportsTheCause(t *testing.T) {
	triggerTestEnv(t, nil)
	supervisor := &triggerSupervisor{triggerErr: "API_SERVER_ERROR"}

	retried := runTriggerTask(t, bundle.TriggerSpec{DagID: "downstream"}, supervisor, shouldRetry)
	failed := runTriggerTask(t, bundle.TriggerSpec{DagID: "downstream"}, supervisor, nil)

	assert.Contains(t, retried.(genmodels.RetryTask).Error, "API_SERVER_ERROR")
	assert.Contains(t, failed.(genmodels.TaskState).Error, "API_SERVER_ERROR")
}
