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

package bundle

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/apache/airflow/go-sdk/sdk"
)

// PokeFunc is one poke of a sensor. It reports whether the sensor is done, and the value it is
// done with, when it has one. An error is a failure of the poke, which the loop classifies.
type PokeFunc func(ctx context.Context) (value any, hasValue, done bool, err error)

// PokeLoop is Python's BaseSensorOperator.execute over injected time, so that a test needs no
// waiting. NewPokeLoop makes one that uses the real clocks.
type PokeLoop struct {
	DagID, TaskID string
	Settings      ResolvedSensorSettings
	Poke          PokeFunc
	// Run holds the reschedule count and the first reschedule date of the try.
	Run SensorRun
	// Now is the wall clock, which a sensor in reschedule mode measures its age with, since the
	// first reschedule is a date that Airflow recorded.
	Now func() time.Time
	// Monotonic is a clock that only goes forward, which a sensor in poke mode measures its age
	// with. Its zero is arbitrary.
	Monotonic func() time.Duration
	// Sleep waits for d, and returns context.Cause(ctx) when ctx ends first. It returns at once
	// for a d that is not positive.
	Sleep  func(ctx context.Context, d time.Duration) error
	Logger *slog.Logger
}

// NewPokeLoop returns a loop that reads the real clocks and sleeps for real.
func NewPokeLoop(
	dagID, taskID string,
	settings ResolvedSensorSettings,
	run SensorRun,
	logger *slog.Logger,
	poke PokeFunc,
) PokeLoop {
	started := time.Now()
	return PokeLoop{
		DagID: dagID, TaskID: taskID, Settings: settings, Poke: poke, Run: run, Logger: logger,
		Now: time.Now,
		// time.Since reads the monotonic clock that started carries.
		Monotonic: func() time.Duration { return time.Since(started) },
		Sleep:     sleepContext,
	}
}

// sleepContext waits for d. A stop of ctx ends the wait with its cause, even for a d of zero, so
// that a loop whose pokes ignore ctx still ends.
func sleepContext(ctx context.Context, d time.Duration) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

// Do pokes until the sensor is done, and returns the value it is done with when it has one. The
// other ways out are errors: a *RescheduleRequest in reschedule mode when a poke is not done, a
// *SensorFailure when the sensor times out, an error that wraps sdk.SkipTask for a skip, the
// cause of ctx when it ends, a failure to read the first reschedule date, and what a poke returns
// that the flags do not handle. A panic in a poke is not recovered.
func (l PokeLoop) Do(ctx context.Context) (value any, hasValue bool, err error) {
	var elapsed func() float64
	var seed string
	if l.Settings.Reschedule {
		start, err := l.firstRescheduleStart(ctx)
		if err != nil {
			return nil, false, err
		}
		seed = pythonDatetime(start)
		elapsed = func() float64 { return l.Now().Sub(start).Seconds() }
	} else {
		started := l.Monotonic()
		seed = pythonDatetime(l.Now())
		elapsed = func() float64 { return (l.Monotonic() - started).Seconds() }
	}
	mode := SensorModePoke
	if l.Settings.Reschedule {
		mode = SensorModeReschedule
	}

	for pokeCount := 1; ; pokeCount++ {
		value, hasValue, done, err := l.pokeOnce(ctx)
		if err != nil {
			return nil, false, err
		}
		if done {
			l.Logger.InfoContext(ctx, "Success criteria met. Exiting.")
			return value, hasValue, nil
		}

		// The comparison is strict, as in Python.
		if age := elapsed(); age > l.Settings.Timeout {
			message := fmt.Sprintf(
				"Sensor has timed out; run duration of %s seconds exceeds the specified timeout of %s.",
				pyFloat(age),
				pyFloat(l.Settings.Timeout),
			)
			if l.Settings.SoftFail {
				return nil, false, skip(message)
			}
			return nil, false, &SensorFailure{Message: message}
		}

		interval := nextPokeInterval(l.DagID, l.TaskID, seed, l.Settings, elapsed, pokeCount)
		if l.Settings.ExponentialBackoff {
			l.Logger.InfoContext(ctx, fmt.Sprintf("new %s interval is %s", mode, pyFloat(interval)))
		}
		if l.Settings.Reschedule {
			return nil, false, &RescheduleRequest{At: l.Now().Add(secondsToDuration(interval))}
		}
		l.Logger.InfoContext(
			ctx, fmt.Sprintf("Sensor not done, poking again in %s seconds", pyFloat(interval)),
		)
		if err := l.Sleep(ctx, secondsToDuration(interval)); err != nil {
			return nil, false, err
		}
	}
}

// firstRescheduleStart is the date a sensor in reschedule mode counts its timeout from: the
// first reschedule of this try, which is now on the try's first run. The context carries it, or
// the supervisor says, and a supervisor that has none leaves the sensor to start counting now,
// which Python does silently.
func (l PokeLoop) firstRescheduleStart(ctx context.Context) (time.Time, error) {
	switch {
	case l.Run.RescheduleCount == 0:
		return l.Now(), nil
	case l.Run.FirstStart != nil:
		return *l.Run.FirstStart, nil
	case l.Run.FetchFirstStart == nil:
		return time.Time{}, errors.New(
			"getting the first reschedule date: the runtime gave the sensor no way to ask for it",
		)
	}
	start, err := l.Run.FetchFirstStart(ctx)
	if err != nil {
		return time.Time{}, fmt.Errorf("getting the first reschedule date: %w", err)
	}
	if start == nil {
		l.Logger.WarnContext(ctx, fmt.Sprintf(
			"Airflow has no first reschedule date for Dag %q task %q; counting its timeout from now",
			l.DagID,
			l.TaskID,
		))
		return l.Now(), nil
	}
	return *start, nil
}

// skip is the error of a sensor that skips itself with message.
func skip(message string) error { return fmt.Errorf("%w: %s", sdk.SkipTask, message) }

// pokeOnce runs one poke and classifies what it returns as Python's BaseSensorOperator.execute
// does, in the same order. A stop of ctx is never a poke failure: SilentFail does not swallow it
// and NeverFail does not skip on it, so the loop ends. A panic is not caught here.
func (l PokeLoop) pokeOnce(ctx context.Context) (value any, hasValue, done bool, err error) {
	value, hasValue, done, err = l.Poke(ctx)
	if err == nil {
		return value, hasValue, done, nil
	}
	if ctx.Err() != nil {
		return nil, false, false, context.Cause(ctx)
	}
	switch {
	// Python's first except clause: AirflowSensorTimeout, AirflowTaskTimeout and
	// AirflowFailException. SilentFail never swallows them.
	case errors.Is(err, sdk.TaskTimeout):
		switch {
		case l.Settings.SoftFail:
			return nil, false, false, skip("Skipping due to SoftFail is set to true.")
		case l.Settings.NeverFail:
			return nil, false, false, skip("Skipping due to NeverFail is set to true.")
		}
		return nil, false, false, err
	case errors.Is(err, sdk.SkipTask):
		return nil, false, false, err
	case l.Settings.SilentFail:
		l.Logger.ErrorContext(ctx, "Sensor poke failed", "error", err)
		return nil, false, false, nil
	case l.Settings.NeverFail:
		return nil, false, false, skip("Skipping due to NeverFail is set to true.")
	}
	return nil, false, false, err
}
