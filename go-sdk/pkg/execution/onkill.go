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
	"log/slog"
	"os"
	"runtime/debug"
	"strconv"
	"sync"
	"time"

	"github.com/apache/airflow/go-sdk/internal/bundle"
)

// onKillReportMargin is how much longer than its deadline the runner waits for OnKill to return,
// so that a method that honours its deadline is waited for.
var onKillReportMargin = 5 * time.Second

const (
	// onKillGracePeriod is the longest an OnKill method gets, when the supervisor allows more.
	onKillGracePeriod = 30 * time.Second

	killedTaskCleanupTimeEnv     = "AIRFLOW__CORE__KILLED_TASK_CLEANUP_TIME"
	defaultKilledTaskCleanupTime = 60 * time.Second
)

// getenv is os.Getenv, replaced by the tests.
var getenv = os.Getenv

// onKillGrace returns how long OnKill gets: the shorter of onKillGracePeriod and the supervisor's
// killed_task_cleanup_time, which is when it sends SIGKILL after the SIGTERM. Airflow does not pass
// the setting to the runtime, so only the worker's environment can set it, and otherwise the
// default of 60 seconds leaves the grace at 30 seconds.
func onKillGrace(logger *slog.Logger) time.Duration {
	cleanup := defaultKilledTaskCleanupTime
	if raw := getenv(killedTaskCleanupTimeEnv); raw != "" {
		seconds, err := strconv.ParseFloat(raw, 64)
		// NaN, zero, a negative number and one too small for a time.Duration are not a setting:
		// each would leave OnKill no time at all.
		if err != nil || !(seconds > 0) || secondsToDuration(seconds) <= 0 {
			logger.Warn("Ignoring a killed_task_cleanup_time that is not a positive number",
				"env", killedTaskCleanupTimeEnv, "value", raw)
		} else {
			cleanup = secondsToDuration(seconds)
		}
	}
	return min(onKillGracePeriod, cleanup)
}

// onKillWatch calls the OnKill of an operator once, when the task's context is cancelled: by the
// execution_timeout or by a stop of the runtime (SIGTERM or SIGINT). It is armed when the operator
// exists and disarmed when the terminal body is built, so a stop during any step calls OnKill and
// a stop after the body is built does not.
type onKillWatch struct {
	ctx    context.Context
	logger *slog.Logger
	taskID string
	killer bundle.Killer
	grace  time.Duration

	once     sync.Once
	started  chan struct{}
	finished chan struct{}
	stop     chan struct{}
	watcher  sync.WaitGroup
}

// armOnKill starts watching ctx. It runs killer.OnKill once ctx is cancelled, beside whatever step
// is running, with a context that keeps the values of ctx, is not cancelled with it, and ends
// after grace.
func armOnKill(
	ctx context.Context,
	logger *slog.Logger,
	taskID string,
	killer bundle.Killer,
	grace time.Duration,
) *onKillWatch {
	w := newOnKillWatch(ctx, logger, taskID, killer, grace)
	w.watcher.Go(w.watch)
	return w
}

func newOnKillWatch(
	ctx context.Context,
	logger *slog.Logger,
	taskID string,
	killer bundle.Killer,
	grace time.Duration,
) *onKillWatch {
	return &onKillWatch{
		ctx: ctx, logger: logger, taskID: taskID, killer: killer, grace: grace,
		started: make(chan struct{}), finished: make(chan struct{}), stop: make(chan struct{}),
	}
}

// watch waits for the task's context to be cancelled, and calls OnKill then, unless the watch is
// disarmed first.
func (w *onKillWatch) watch() {
	select {
	case <-w.ctx.Done():
		w.start()
	case <-w.stop:
	}
}

// start calls OnKill, once, on a goroutine of its own. ctx is already cancelled when it starts,
// so the operator's own context is cancelled before OnKill runs.
func (w *onKillWatch) start() {
	w.once.Do(func() {
		close(w.started)
		w.logger.InfoContext(w.ctx, "Operator step", "task_id", w.taskID, "step", "onKill")
		killCtx, cancel := context.WithTimeout(context.WithoutCancel(w.ctx), w.grace)
		go func() {
			defer close(w.finished)
			defer cancel()
			defer func() {
				if r := recover(); r != nil {
					w.logger.Error("OnKill panicked", "error", r, "stack", string(debug.Stack()))
				}
			}()
			w.killer.OnKill(killCtx)
		}()
	})
}

// disarm ends the watch. When the task's context was cancelled it calls OnKill if that has not
// happened, and waits for it to return, at most grace plus a margin. An OnKill never changes the
// outcome of the run.
func (w *onKillWatch) disarm() {
	close(w.stop)
	w.watcher.Wait()
	if w.ctx.Err() != nil {
		w.start()
	}
	select {
	case <-w.started:
	default:
		return
	}
	timer := time.NewTimer(w.grace + onKillReportMargin)
	defer timer.Stop()
	select {
	case <-w.finished:
	case <-timer.C:
		w.logger.Warn("OnKill did not return within the grace period", "grace", w.grace)
	}
}
