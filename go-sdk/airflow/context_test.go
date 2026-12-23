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

package airflow

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/sdk"
)

type probeKey struct{}

// fakeClient satisfies sdk.Client without implementing any of it.
// These tests only check which value the accessor hands back.
type fakeClient struct {
	sdk.Client
}

func testValues() (*slog.Logger, *fakeClient, TaskInstance, DagRun) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	client := &fakeClient{}
	ti := TaskInstance{DagID: "py_etl", RunID: "run1", TaskID: "transform", TryNumber: 2}
	dagRun := DagRun{DagID: "py_etl", RunID: "run1"}
	return logger, client, ti, dagRun
}

// withDagRun is what a Context hands back for ti: the same task instance with its Dag run nested.
func withDagRun(ti TaskInstance, dagRun DagRun) TaskInstance {
	ti.DagRun = &dagRun
	return ti
}

func TestNewContextAccessors(t *testing.T) {
	logger, client, ti, dagRun := testValues()

	base := context.WithValue(context.Background(), probeKey{}, "probe-value")
	actx := NewContext(base, logger, client, ti, dagRun)

	assert.Same(t, logger, actx.Logger())
	assert.Same(t, client, actx.Client())
	assert.Equal(t, withDagRun(ti, dagRun), actx.TaskInstance())
	assert.Equal(t, dagRun, actx.DagRun())
	assert.Equal(
		t,
		"probe-value",
		actx.Value(probeKey{}),
		"context behaviour must delegate to the base context",
	)
}

// Fail at construction rather than hand out a Context whose accessors return nil.
func TestNewContextRejectsNilArgs(t *testing.T) {
	logger, client, ti, dagRun := testValues()

	// Keyed by the expected panic value: context.WithValue panics on a nil ctx
	// by itself, so asserting the value is what pins the check to ours.
	cases := map[string]func(){
		"airflow.NewContext: nil context.Context": func() {
			NewContext(nil, logger, client, ti, dagRun)
		},
		"airflow.NewContext: nil logger": func() {
			NewContext(context.Background(), nil, client, ti, dagRun)
		},
		"airflow.NewContext: nil client": func() {
			NewContext(context.Background(), logger, nil, ti, dagRun)
		},
	}
	for want, build := range cases {
		t.Run(want, func(t *testing.T) {
			assert.PanicsWithValue(t, want, build)
		})
	}
}

// execution.Serve traps the supervisor's SIGINT/SIGTERM into the context
// the runtime binds, so a cooperative handler sees it on actx.Done().
func TestContextDoneFollowsBaseCancellation(t *testing.T) {
	logger, client, ti, dagRun := testValues()

	base, cancel := context.WithCancel(context.Background())
	actx := NewContext(base, logger, client, ti, dagRun)

	select {
	case <-actx.Done():
		t.Fatal("actx must not be done before the base context is cancelled")
	default:
	}

	cancel()

	select {
	case <-actx.Done():
	case <-time.After(time.Second):
		t.Fatal("actx.Done() must fire when the base context is cancelled")
	}
	assert.ErrorIs(t, actx.Err(), context.Canceled)
}

func TestFromContextOnTaskContext(t *testing.T) {
	logger, client, ti, dagRun := testValues()
	actx := NewContext(context.Background(), logger, client, ti, dagRun)

	got, ok := FromContext(actx)
	require.True(t, ok, "the Context a handler is given must carry itself")
	assert.Same(t, logger, got.Logger())
	assert.Same(t, client, got.Client())
	assert.Equal(t, withDagRun(ti, dagRun), got.TaskInstance())
	assert.Equal(t, dagRun, got.DagRun())
}

// A helper recovers the surface whatever the handler wrapped the context in.
func TestFromContextOnDerivedContext(t *testing.T) {
	logger, client, ti, dagRun := testValues()
	actx := NewContext(context.Background(), logger, client, ti, dagRun)

	cases := map[string]context.Context{
		"plain context.Context": context.Context(actx),
		"context.WithValue":     context.WithValue(actx, probeKey{}, "probe-value"),
		"context.WithoutCancel": context.WithoutCancel(actx),
	}
	for name, ctx := range cases {
		t.Run(name, func(t *testing.T) {
			got, ok := FromContext(ctx)
			require.True(t, ok)
			assert.Same(t, logger, got.Logger())
			assert.Same(t, client, got.Client())
			assert.Equal(t, withDagRun(ti, dagRun), got.TaskInstance())
			assert.Equal(t, dagRun, got.DagRun())
		})
	}
}

// The recovered Context keeps the caller's context, so a cancellation added
// on the way down applies to it.
func TestFromContextKeepsCallerCancellation(t *testing.T) {
	logger, client, ti, dagRun := testValues()
	actx := NewContext(context.Background(), logger, client, ti, dagRun)

	inner, cancel := context.WithCancel(actx)
	got, ok := FromContext(inner)
	require.True(t, ok)

	cancel()

	select {
	case <-got.Done():
	case <-time.After(time.Second):
		t.Fatal("the recovered Context must honour the caller's cancellation")
	}
	assert.NoError(t, actx.Err(), "cancelling a derived context must not cancel the task")
}

// A context that never passed through NewContext must report false
// rather than hand back a Context that looks usable.
func TestFromContextOnPlainContext(t *testing.T) {
	got, ok := FromContext(context.Background())
	assert.False(t, ok)
	assert.Equal(t, Context{}, got)

	got, ok = FromContext(nil)
	assert.False(t, ok)
	assert.Equal(t, Context{}, got)
}

func TestSkipTaskIsTheSdkValue(t *testing.T) {
	assert.Same(t, sdk.SkipTask, SkipTask)
	assert.True(t, errors.Is(fmt.Errorf("wrapped: %w", SkipTask), sdk.SkipTask))
}

// labelClient is an sdk.Client that can label a task instance.
type labelClient struct {
	fakeClient
	labels []string
	err    error
}

func (c *labelClient) SetRenderedMapIndex(_ context.Context, label string) error {
	c.labels = append(c.labels, label)
	return c.err
}

func TestSetRenderedMapIndex(t *testing.T) {
	logger, _, ti, dagRun := testValues()

	t.Run("sends the label through the client", func(t *testing.T) {
		client := &labelClient{}
		actx := NewContext(context.Background(), logger, client, ti, dagRun)

		require.NoError(t, SetRenderedMapIndex(actx, "eu-west-1/a.csv"))

		assert.Equal(t, []string{"eu-west-1/a.csv"}, client.labels)
	})
	t.Run("passes an empty label on, for the server to refuse", func(t *testing.T) {
		client := &labelClient{}
		actx := NewContext(context.Background(), logger, client, ti, dagRun)

		require.NoError(t, SetRenderedMapIndex(actx, ""))

		assert.Equal(t, []string{""}, client.labels)
	})
	t.Run("returns the client's error, wrapped", func(t *testing.T) {
		sendErr := errors.New("supervisor said no")
		actx := NewContext(
			context.Background(), logger, &labelClient{err: sendErr}, ti, dagRun,
		)

		err := SetRenderedMapIndex(actx, "x")

		assert.ErrorIs(t, err, sendErr)
		assert.EqualError(t, err, "airflow.SetRenderedMapIndex: supervisor said no")
	})
	t.Run("warns and returns nil for a client that cannot label", func(t *testing.T) {
		var logs bytes.Buffer
		warnLogger := slog.New(slog.NewTextHandler(&logs, nil))
		actx := NewContext(context.Background(), warnLogger, &fakeClient{}, ti, dagRun)

		require.NoError(t, SetRenderedMapIndex(actx, "x"))

		assert.Contains(t, logs.String(), "level=WARN")
		assert.Contains(t, logs.String(), "this client cannot label a task instance")
	})
}

func TestNewContextStoresTheDagRunOnce(t *testing.T) {
	logger, client, ti, dagRun := testValues()

	t.Run("DagRun is the Dag run nested in the task instance", func(t *testing.T) {
		actx := NewContext(context.Background(), logger, client, ti, dagRun)

		require.NotNil(t, actx.TaskInstance().DagRun)
		assert.Equal(t, actx.DagRun(), *actx.TaskInstance().DagRun)
	})
	t.Run(
		"a v1.0.0 caller's flat ids are kept as passed and are not filled across",
		func(t *testing.T) {
			actx := NewContext(
				context.Background(), logger, client, TaskInstance{TaskID: "transform"}, dagRun,
			)

			assert.Equal(t, "", actx.TaskInstance().DagID)
			assert.Equal(t, "", actx.TaskInstance().RunID)
			assert.Equal(t, dagRun, actx.DagRun())
		},
	)
	t.Run(
		"a v1.0.0 caller whose ids disagree does not panic and sees what it passed",
		func(t *testing.T) {
			v1 := TaskInstance{DagID: "a", RunID: "r1", TaskID: "t"}
			v1Run := DagRun{DagID: "b", RunID: "r2"}

			var actx Context
			require.NotPanics(t, func() {
				actx = NewContext(context.Background(), logger, client, v1, v1Run)
			})

			assert.Equal(t, v1Run, actx.DagRun())
			assert.Equal(t, withDagRun(v1, v1Run), actx.TaskInstance())
		},
	)
	t.Run("a v1.0.0 caller's zero DagRun stays zero", func(t *testing.T) {
		actx := NewContext(context.Background(), logger, client, ti, DagRun{})

		assert.Equal(t, DagRun{}, actx.DagRun())
		assert.Equal(t, DagRun{}, *actx.TaskInstance().DagRun)
		assert.Equal(t, "py_etl", actx.TaskInstance().DagID)
	})
	t.Run("a nested Dag run with a zero dagRun is used as it is", func(t *testing.T) {
		nested := ti
		nested.DagRun = &DagRun{DagID: "py_etl", RunID: "run1", Conf: map[string]any{"k": 2}}

		actx := NewContext(context.Background(), logger, client, nested, DagRun{})

		assert.Equal(
			t,
			DagRun{DagID: "py_etl", RunID: "run1", Conf: map[string]any{"k": 2}},
			actx.DagRun(),
		)
	})
	t.Run(
		"a Dag run nested in the task instance that equals dagRun is accepted",
		func(t *testing.T) {
			nested := ti
			nested.DagRun = &DagRun{DagID: "py_etl", RunID: "run1"}

			actx := NewContext(context.Background(), logger, client, nested, dagRun)

			assert.Equal(t, dagRun, actx.DagRun())
			assert.NotSame(t, nested.DagRun, actx.TaskInstance().DagRun)
		},
	)
	t.Run("writing to the value actx.TaskInstance returns changes nothing", func(t *testing.T) {
		actx := NewContext(context.Background(), logger, client, ti, dagRun)

		got := actx.TaskInstance()
		got.DagRun.RunID = "x"
		got.DagRun.Conf = map[string]any{"k": "v"}
		got.RunID = "y"

		assert.Equal(t, dagRun, actx.DagRun())
		assert.Equal(t, withDagRun(ti, dagRun), actx.TaskInstance())
		fromCtx, ok := FromContext(actx)
		require.True(t, ok)
		assert.Equal(t, dagRun, fromCtx.DagRun())
		assert.Equal(t, withDagRun(ti, dagRun), fromCtx.TaskInstance())
	})
	t.Run(
		"writing to the caller's own values after NewContext changes nothing",
		func(t *testing.T) {
			own := ti
			own.DagRun = &DagRun{DagID: "py_etl", RunID: "run1"}
			actx := NewContext(context.Background(), logger, client, own, dagRun)

			own.DagRun.RunID = "x"

			assert.Equal(t, dagRun, actx.DagRun())
		},
	)
	t.Run("the zero Context reports zero values", func(t *testing.T) {
		assert.Equal(t, TaskInstance{}, Context{}.TaskInstance())
		assert.Equal(t, DagRun{}, Context{}.DagRun())
	})
}

// Only a TaskInstance that sets DagRun is new-style input. It must agree with itself and with dagRun.
func TestNewContextPanicsWhenANestedDagRunDisagrees(t *testing.T) {
	logger, client, _, _ := testValues()

	cases := map[string]struct {
		ti     TaskInstance
		dagRun DagRun
		want   string
	}{
		"nested run id differs from dagRun": {
			ti:     TaskInstance{DagRun: &DagRun{DagID: "a", RunID: "r1"}},
			dagRun: DagRun{DagID: "a", RunID: "r2"},
			want:   `airflow.NewContext: ti.DagRun.RunID "r1" and dagRun.RunID "r2" differ`,
		},
		"nested run type differs from dagRun": {
			ti: TaskInstance{
				DagRun: &DagRun{DagID: "a", RunID: "r", RunType: DagRunTypeManual},
			},
			dagRun: DagRun{DagID: "a", RunID: "r", RunType: DagRunTypeScheduled},
			want:   `airflow.NewContext: ti.DagRun.RunType "manual" and dagRun.RunType "scheduled" differ`,
		},
		"nested map field differs from dagRun": {
			ti:     TaskInstance{DagRun: &DagRun{DagID: "a", Conf: map[string]any{"k": 1}}},
			dagRun: DagRun{DagID: "a", Conf: map[string]any{"k": 2}},
			want:   `airflow.NewContext: ti.DagRun.Conf map[k:1] and dagRun.Conf map[k:2] differ`,
		},
		"flat dag id differs from the nested one": {
			ti:     TaskInstance{DagID: "x", DagRun: &DagRun{DagID: "y"}},
			dagRun: DagRun{},
			want:   `airflow.NewContext: ti.DagID "x" and ti.DagRun.DagID "y" disagree`,
		},
		"flat run id differs from the nested one": {
			ti:     TaskInstance{RunID: "x", DagRun: &DagRun{RunID: "y"}},
			dagRun: DagRun{},
			want:   `airflow.NewContext: ti.RunID "x" and ti.DagRun.RunID "y" disagree`,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			assert.PanicsWithValue(t, tc.want, func() {
				NewContext(context.Background(), logger, client, tc.ti, tc.dagRun)
			})
		})
	}
}
