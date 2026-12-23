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
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeKiller struct {
	calls    atomic.Int32
	deadline time.Duration
	started  chan struct{}
	run      func(ctx context.Context)
}

func newFakeKiller(run func(ctx context.Context)) *fakeKiller {
	return &fakeKiller{started: make(chan struct{}, 4), run: run}
}

func (k *fakeKiller) HasOnKill() bool { return true }

func (k *fakeKiller) OnKill(ctx context.Context) {
	k.calls.Add(1)
	if deadline, ok := ctx.Deadline(); ok {
		k.deadline = time.Until(deadline)
	}
	k.started <- struct{}{}
	if k.run != nil {
		k.run(ctx)
	}
}

func TestOnKillGraceIsTheShorterOfThirtySecondsAndTheCleanupTime(t *testing.T) {
	tests := []struct {
		name string
		env  string
		want time.Duration
	}{
		{"unset: the default cleanup time of 60 s", "", 30 * time.Second},
		{"a longer cleanup time", "300", 30 * time.Second},
		{"a shorter cleanup time", "10", 10 * time.Second},
		{"a fractional cleanup time", "0.5", 500 * time.Millisecond},
		{"not a number", "soon", 30 * time.Second},
		{"zero", "0", 30 * time.Second},
		{"negative", "-5", 30 * time.Second},
		{"NaN", "NaN", 30 * time.Second},
		{"too small for a time.Duration", "1e-12", 30 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			saved := getenv
			getenv = func(string) string { return tt.env }
			t.Cleanup(func() { getenv = saved })
			recorder := &logRecorder{}

			assert.Equal(t, tt.want, onKillGrace(recorder.logger()))

			warned := len(recorder.records(t)) > 0 && recorder.records(t)[0]["level"] == "WARN"
			assert.Equal(t, strings.Contains("soon 0 -5 NaN 1e-12", tt.env) && tt.env != "", warned,
				"a setting that is not a positive number is warned about, not silently ignored")
		})
	}
}

func discard() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func TestOnKillRunsOnceWhenTheTaskContextIsCancelledAndTheRunnerWaitsForIt(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	finished := make(chan struct{})
	killer := newFakeKiller(func(killCtx context.Context) {
		assert.NoError(t, killCtx.Err(), "OnKill's context is not cancelled with the task's")
		assert.Error(t, ctx.Err(), "the task's context is cancelled before OnKill starts")
		time.Sleep(50 * time.Millisecond)
		close(finished)
	})
	watch := armOnKill(ctx, discard(), "t", killer, 10*time.Second)

	cancel(context.Canceled)
	cancel(context.Canceled)
	<-killer.started
	watch.disarm()

	select {
	case <-finished:
	default:
		t.Fatal("disarm returned before OnKill did")
	}
	assert.EqualValues(t, 1, killer.calls.Load())
	assert.InDelta(t, 10*time.Second, killer.deadline, float64(time.Second))
}

func TestOnKillDoesNotRunWhenTheTaskEndsOnItsOwn(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	killer := newFakeKiller(nil)
	watch := armOnKill(ctx, discard(), "t", killer, time.Second)

	watch.disarm()
	cancel() // the runtime cancels the context after the body is built

	time.Sleep(20 * time.Millisecond)
	assert.EqualValues(t, 0, killer.calls.Load())
}

// TestOnKillRunsForAStopThatArrivedBeforeDisarm has no watcher goroutine, so only disarm can
// notice the stop: removing its fallback fails the test.
func TestOnKillRunsForAStopThatArrivedBeforeDisarm(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	killer := newFakeKiller(nil)
	watch := newOnKillWatch(ctx, discard(), "t", killer, time.Second)
	cancel()

	watch.disarm()

	assert.EqualValues(t, 1, killer.calls.Load(), "disarm calls OnKill for a stop that it sees")
}

// TestTheGraceReadsTheSettingFromTheEnvironmentUnderItsRealName runs with the real getenv, so a
// renamed key fails it, which the stubbed getenv of the other test cannot catch.
func TestTheGraceReadsTheSettingFromTheEnvironmentUnderItsRealName(t *testing.T) {
	t.Setenv("AIRFLOW__CORE__KILLED_TASK_CLEANUP_TIME", "7")

	assert.Equal(t, 7*time.Second, onKillGrace(discard()))
}

func TestOnKillThatIgnoresItsDeadlineIsAbandonedAfterTheMargin(t *testing.T) {
	saved := onKillReportMargin
	onKillReportMargin = 50 * time.Millisecond
	t.Cleanup(func() { onKillReportMargin = saved })
	ctx, cancel := context.WithCancel(context.Background())
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	killer := newFakeKiller(func(context.Context) { <-release })
	recorder := &logRecorder{}
	watch := armOnKill(ctx, recorder.logger(), "t", killer, 50*time.Millisecond)
	cancel()
	<-killer.started

	began := time.Now()
	watch.disarm()

	assert.Less(t, time.Since(began), 2*time.Second)
	var warned []string
	for _, record := range recorder.records(t) {
		if record["level"] == "WARN" {
			warned = append(warned, record["msg"].(string))
		}
	}
	assert.Equal(t, []string{"OnKill did not return within the grace period"}, warned)
}

func TestAPanicInOnKillIsLoggedAndDoesNotEscape(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	killer := newFakeKiller(func(context.Context) { panic("boom") })
	recorder := &logRecorder{}
	watch := armOnKill(ctx, recorder.logger(), "t", killer, time.Second)
	cancel()

	require.NotPanics(t, watch.disarm)

	var messages []string
	for _, record := range recorder.records(t) {
		messages = append(messages, record["msg"].(string))
	}
	assert.Contains(t, messages, "OnKill panicked")
}
