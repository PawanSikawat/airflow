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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/sdk"
)

// fakeClock is the clock of a PokeLoop under test. A poke takes cost, and a sleep moves both
// clocks by the time it was asked for.
type fakeClock struct {
	now    time.Time
	mono   time.Duration
	cost   time.Duration
	sleeps []time.Duration
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 12, 23, 10, 0, 0, 123456000, time.UTC)}
}

func (c *fakeClock) Now() time.Time { return c.now }

func (c *fakeClock) Monotonic() time.Duration { return c.mono }

func (c *fakeClock) advance(d time.Duration) {
	c.now = c.now.Add(d)
	c.mono += d
}

func (c *fakeClock) Sleep(ctx context.Context, d time.Duration) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	c.sleeps = append(c.sleeps, d)
	if d > 0 {
		c.advance(d)
	}
	return nil
}

// recordedLog is a logger whose records the test reads back.
type recordedLog struct{ buf bytes.Buffer }

func (r *recordedLog) logger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(&r.buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

func (r *recordedLog) records(t *testing.T) []map[string]any {
	t.Helper()
	var records []map[string]any
	for _, line := range bytes.Split(bytes.TrimSpace(r.buf.Bytes()), []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		var record map[string]any
		require.NoError(t, json.Unmarshal(line, &record))
		records = append(records, record)
	}
	return records
}

func (r *recordedLog) messages(t *testing.T) []string {
	var messages []string
	for _, record := range r.records(t) {
		messages = append(messages, record["msg"].(string))
	}
	return messages
}

// pokes is a poke function whose answers a test scripts. It moves the clock by the clock's cost
// each time it runs, and counts its calls.
type pokes struct {
	calls  int
	clock  *fakeClock
	answer func(call int, ctx context.Context) (value any, hasValue, done bool, err error)
}

func (p *pokes) poke(ctx context.Context) (any, bool, bool, error) {
	p.calls++
	p.clock.advance(p.clock.cost)
	return p.answer(p.calls, ctx)
}

func notDone(int, context.Context) (any, bool, bool, error) { return nil, false, false, nil }

func newLoop(
	s ResolvedSensorSettings,
	answer func(call int, ctx context.Context) (any, bool, bool, error),
) (PokeLoop, *pokes, *fakeClock, *recordedLog) {
	clock := newFakeClock()
	p := &pokes{clock: clock, answer: answer}
	log := &recordedLog{}
	return PokeLoop{
		DagID: "d", TaskID: "t", Settings: s, Poke: p.poke,
		Now: clock.Now, Monotonic: clock.Monotonic, Sleep: clock.Sleep, Logger: log.logger(),
	}, p, clock, log
}

func TestTheLoopEndsAtOnceWithTheValueOfADonePoke(t *testing.T) {
	loop, p, clock, log := newLoop(
		ResolvedSensorSettings{PokeInterval: 5, Timeout: 100},
		func(int, context.Context) (any, bool, bool, error) { return "found", true, true, nil },
	)

	value, hasValue, err := loop.Do(t.Context())

	require.NoError(t, err)
	assert.Equal(t, "found", value)
	assert.True(t, hasValue)
	assert.Equal(t, 1, p.calls)
	assert.Empty(t, clock.sleeps)
	assert.Equal(t, []string{"Success criteria met. Exiting."}, log.messages(t))
}

func TestADonePokeWithNoValueReturnsNoValue(t *testing.T) {
	loop, _, _, _ := newLoop(
		ResolvedSensorSettings{PokeInterval: 5, Timeout: 100},
		func(int, context.Context) (any, bool, bool, error) { return nil, false, true, nil },
	)

	value, hasValue, err := loop.Do(t.Context())

	require.NoError(t, err)
	assert.Nil(t, value)
	assert.False(t, hasValue)
}

func TestAValueThatIsNotDoneIsDropped(t *testing.T) {
	loop, p, _, _ := newLoop(
		ResolvedSensorSettings{PokeInterval: 5, Timeout: 100},
		func(call int, _ context.Context) (any, bool, bool, error) {
			return "ignored", true, call == 2, nil
		},
	)

	_, hasValue, err := loop.Do(t.Context())

	require.NoError(t, err)
	assert.True(t, hasValue)
	assert.Equal(t, 2, p.calls)
}

func TestAPokingLoopSleepsTheFlatIntervalBetweenPokes(t *testing.T) {
	loop, p, clock, log := newLoop(
		ResolvedSensorSettings{PokeInterval: 5, Timeout: 100},
		func(call int, _ context.Context) (any, bool, bool, error) { return call, true, call == 3, nil },
	)

	value, _, err := loop.Do(t.Context())

	require.NoError(t, err)
	assert.Equal(t, 3, value)
	assert.Equal(t, 3, p.calls)
	assert.Equal(t, []time.Duration{5 * time.Second, 5 * time.Second}, clock.sleeps)
	assert.Equal(t, []string{
		"Sensor not done, poking again in 5.0 seconds",
		"Sensor not done, poking again in 5.0 seconds",
		"Success criteria met. Exiting.",
	}, log.messages(t))
}

// TestTheTimeoutIsStrict pins that a poke at exactly the timeout does not time out and one past it
// does (C3), and that the message is Python's, with the run duration and the timeout as floats.
func TestTheTimeoutIsStrict(t *testing.T) {
	loop, p, clock, _ := newLoop(ResolvedSensorSettings{PokeInterval: 10, Timeout: 30}, notDone)

	_, _, err := loop.Do(t.Context())

	var failure *SensorFailure
	require.ErrorAs(t, err, &failure)
	assert.EqualError(t, err,
		"Sensor has timed out; run duration of 40.0 seconds exceeds the specified timeout of 30.0.")
	assert.Equal(t, 5, p.calls, "the poke at 30 seconds does not time out, the one at 40 does")
	assert.Len(t, clock.sleeps, 4)
}

func TestAZeroTimeoutTimesOutAtTheFirstPokeThatIsNotDone(t *testing.T) {
	loop, p, clock, _ := newLoop(ResolvedSensorSettings{PokeInterval: 10, Timeout: 0}, notDone)
	clock.cost = time.Millisecond

	_, _, err := loop.Do(t.Context())

	assert.EqualError(t, err,
		"Sensor has timed out; run duration of 0.001 seconds exceeds the specified timeout of 0.0.")
	assert.Equal(t, 1, p.calls)
	assert.Empty(t, clock.sleeps)
}

func TestAPokeAlwaysRunsOnceEvenWhenTheTimeoutHasPassed(t *testing.T) {
	loop, p, _, _ := newLoop(
		ResolvedSensorSettings{PokeInterval: 10, Timeout: 5, Reschedule: true},
		func(int, context.Context) (any, bool, bool, error) { return "late", true, true, nil },
	)
	loop.Run = SensorRun{RescheduleCount: 3, FirstStart: ptr(loop.Now().Add(-time.Hour))}

	value, _, err := loop.Do(t.Context())

	require.NoError(t, err)
	assert.Equal(t, "late", value)
	assert.Equal(t, 1, p.calls)
}

// TestAPokeIntervalLongerThanTheTimeoutSleepsItWholeAndPokesOnceMore pins A15.
func TestAPokeIntervalLongerThanTheTimeoutSleepsItWholeAndPokesOnceMore(t *testing.T) {
	loop, p, clock, _ := newLoop(ResolvedSensorSettings{PokeInterval: 100, Timeout: 30}, notDone)

	_, _, err := loop.Do(t.Context())

	assert.ErrorContains(
		t,
		err,
		"run duration of 100.0 seconds exceeds the specified timeout of 30.0.",
	)
	assert.Equal(t, 2, p.calls)
	assert.Equal(t, []time.Duration{100 * time.Second}, clock.sleeps)
}

// TestThePokeBackoffSleepsWhatThePureFunctionsGive pins C5: the loop seeds the jitter with the time
// it started and passes the poke count, so each sleep is the pure function's value.
func TestThePokeBackoffSleepsWhatThePureFunctionsGive(t *testing.T) {
	settings := ResolvedSensorSettings{
		PokeInterval: 2, Timeout: 300, MaxWait: 8, ExponentialBackoff: true,
	}
	loop, _, clock, log := newLoop(
		settings,
		func(call int, _ context.Context) (any, bool, bool, error) {
			return nil, false, call == 6, nil
		},
	)
	seed := pythonDatetime(clock.Now())

	_, _, err := loop.Do(t.Context())

	require.NoError(t, err)
	var want []time.Duration
	var elapsed float64
	for count := 1; count <= 5; count++ {
		interval := nextPokeInterval(
			"d",
			"t",
			seed,
			settings,
			func() float64 { return elapsed },
			count,
		)
		assert.LessOrEqual(t, interval, 8.0, "max_wait caps it")
		want = append(want, secondsToDuration(interval))
		elapsed += interval
	}
	assert.Equal(t, want, clock.sleeps)
	messages := log.messages(t)
	assert.Equal(t, "new poke interval is "+pyFloat(want[0].Seconds()), messages[0])
	assert.Equal(
		t,
		"Sensor not done, poking again in "+pyFloat(want[0].Seconds())+" seconds",
		messages[1],
	)
}

func TestAnIntervalThatCannotBeAWaitIsClampedForTheSleep(t *testing.T) {
	loop, _, clock, _ := newLoop(
		ResolvedSensorSettings{PokeInterval: 1e300, Timeout: 1e300},
		func(call int, _ context.Context) (any, bool, bool, error) { return nil, false, call == 2, nil },
	)

	_, _, err := loop.Do(t.Context())

	require.NoError(t, err)
	assert.Equal(t, []time.Duration{time.Duration(1<<63 - 1)}, clock.sleeps)
}

func TestAReschedulingLoopAsksToRunAgainInsteadOfSleeping(t *testing.T) {
	loop, p, clock, log := newLoop(
		ResolvedSensorSettings{PokeInterval: 5, Timeout: 100, Reschedule: true}, notDone,
	)
	started := clock.Now()

	_, _, err := loop.Do(t.Context())

	var request *RescheduleRequest
	require.ErrorAs(t, err, &request)
	assert.Equal(t, started.Add(5*time.Second), request.At)
	assert.Equal(t, 1, p.calls, "a second poke would be the next run's")
	assert.Empty(t, clock.sleeps)
	assert.NotContains(t, log.messages(t), "Success criteria met. Exiting.")
}

func ptr[T any](v T) *T { return &v }

// timeoutOfARescheduledRun builds a loop in reschedule mode with a timeout of 40 seconds, and
// the run it is given.
func timeoutOfARescheduledRun(
	run func(clock *fakeClock) SensorRun,
) (PokeLoop, *pokes, *recordedLog, *fakeClock) {
	loop, p, clock, log := newLoop(
		ResolvedSensorSettings{PokeInterval: 5, Timeout: 40, Reschedule: true}, notDone,
	)
	loop.Run = run(clock)
	return loop, p, log, clock
}

// TestAReschedulingLoopCountsItsAgeFromTheFirstReschedule pins C7: with the date of the first
// reschedule 50 seconds back, the sensor is past a 40 second timeout at its first poke.
func TestAReschedulingLoopCountsItsAgeFromTheFirstReschedule(t *testing.T) {
	loop, _, _, _ := timeoutOfARescheduledRun(func(clock *fakeClock) SensorRun {
		return SensorRun{RescheduleCount: 1, FirstStart: ptr(clock.Now().Add(-50 * time.Second))}
	})

	_, _, err := loop.Do(t.Context())

	assert.EqualError(t, err,
		"Sensor has timed out; run duration of 50.0 seconds exceeds the specified timeout of 40.0.")
}

// TestTheFirstRunIgnoresADateTheContextCarries pins C8: a count of 0 is the try's first run.
func TestTheFirstRunIgnoresADateTheContextCarries(t *testing.T) {
	loop, _, _, _ := timeoutOfARescheduledRun(func(clock *fakeClock) SensorRun {
		return SensorRun{RescheduleCount: 0, FirstStart: ptr(clock.Now().Add(-50 * time.Second))}
	})

	_, _, err := loop.Do(t.Context())

	var request *RescheduleRequest
	assert.ErrorAs(t, err, &request)
}

func TestARunWithACountAndNoDateAsksForIt(t *testing.T) {
	fetched := 0
	loop, _, _, _ := timeoutOfARescheduledRun(func(clock *fakeClock) SensorRun {
		return SensorRun{
			RescheduleCount: 2,
			FetchFirstStart: func(context.Context) (*time.Time, error) {
				fetched++
				return ptr(clock.Now().Add(-50 * time.Second)), nil
			},
		}
	})

	_, _, err := loop.Do(t.Context())

	var failure *SensorFailure
	assert.ErrorAs(t, err, &failure, "the date it fetched is the one the age counts from")
	assert.Equal(t, 1, fetched)
}

func TestARunWhoseFetchFindsNoDateWarnsAndStartsNow(t *testing.T) {
	loop, _, log, _ := timeoutOfARescheduledRun(func(*fakeClock) SensorRun {
		return SensorRun{
			RescheduleCount: 2,
			FetchFirstStart: func(context.Context) (*time.Time, error) {
				return nil, nil
			},
		}
	})

	_, _, err := loop.Do(t.Context())

	var request *RescheduleRequest
	assert.ErrorAs(t, err, &request)
	var warnings []string
	for _, record := range log.records(t) {
		if record["level"] == "WARN" {
			warnings = append(warnings, record["msg"].(string))
		}
	}
	assert.Equal(t, []string{
		`Airflow has no first reschedule date for Dag "d" task "t"; counting its timeout from now`,
	}, warnings)
}

func TestARunWhoseFetchFailsFailsBeforeItPokes(t *testing.T) {
	loop, p, _, _ := timeoutOfARescheduledRun(func(*fakeClock) SensorRun {
		return SensorRun{
			RescheduleCount: 2,
			FetchFirstStart: func(context.Context) (*time.Time, error) {
				return nil, errors.New("boom")
			},
		}
	})

	_, _, err := loop.Do(t.Context())

	assert.EqualError(t, err, "getting the first reschedule date: boom")
	assert.Zero(t, p.calls)
	assert.NotErrorAs(
		t,
		err,
		new(*SensorFailure),
		"a failed call is not a verdict on the sensor: it retries",
	)
}

func TestARunWithACountAndNoWayToAskFailsLoudly(t *testing.T) {
	loop, p, _, _ := timeoutOfARescheduledRun(func(*fakeClock) SensorRun {
		return SensorRun{RescheduleCount: 2}
	})

	_, _, err := loop.Do(t.Context())

	assert.EqualError(t, err,
		"getting the first reschedule date: the runtime gave the sensor no way to ask for it")
	assert.Zero(t, p.calls)
}

func TestAPokingLoopNeverAsksForTheFirstRescheduleDate(t *testing.T) {
	loop, _, _, _ := newLoop(ResolvedSensorSettings{PokeInterval: 5, Timeout: 12}, notDone)
	loop.Run = SensorRun{
		RescheduleCount: 4,
		FetchFirstStart: func(context.Context) (*time.Time, error) {
			t.Error("a sensor in poke mode asked for the first reschedule date")
			return nil, nil
		},
	}

	_, _, err := loop.Do(t.Context())

	assert.ErrorAs(t, err, new(*SensorFailure))
}

func TestARescheduleSeedsItsJitterWithTheFirstStartAsPythonPrintsIt(t *testing.T) {
	first := time.Date(2026, 12, 23, 9, 59, 0, 0, time.UTC)
	settings := ResolvedSensorSettings{
		PokeInterval: 60, Timeout: 604800, Reschedule: true, ExponentialBackoff: true,
	}
	loop, _, clock, _ := newLoop(settings, notDone)
	loop.Run = SensorRun{RescheduleCount: 1, FirstStart: &first}

	_, _, err := loop.Do(t.Context())

	var request *RescheduleRequest
	require.ErrorAs(t, err, &request)
	elapsed := clock.Now().Sub(first).Seconds()
	want := nextPokeInterval(
		"d",
		"t",
		"2026-12-23 09:59:00+00:00",
		settings,
		func() float64 { return elapsed },
		1,
	)
	assert.Equal(t, clock.Now().Add(secondsToDuration(want)), request.At)
}

// TestARescheduleDateCanBeInThePast pins A14 for the loop: Python reads run_duration again after
// the timeout check, so a clock that moves between the two can make the interval negative, and the
// date it asks for has passed.
func TestARescheduleDateCanBeInThePast(t *testing.T) {
	settings := ResolvedSensorSettings{
		PokeInterval: 60, Timeout: 10, Reschedule: true, ExponentialBackoff: true,
	}
	loop, _, clock, _ := newLoop(settings, notDone)
	first := clock.Now().Add(-9500 * time.Millisecond)
	loop.Run = SensorRun{RescheduleCount: 1, FirstStart: &first}
	var calls int
	loop.Now = func() time.Time {
		calls++
		// The first reads are the loop's own, which see 9.5 seconds; later ones see 20.
		if calls <= 2 {
			return clock.Now()
		}
		return first.Add(20 * time.Second)
	}

	_, _, err := loop.Do(t.Context())

	var request *RescheduleRequest
	require.ErrorAs(t, err, &request)
	assert.True(
		t,
		request.At.Before(first.Add(20*time.Second)),
		"the date has passed: %v",
		request.At,
	)
}

func TestAnErrorFromAPokeIsClassifiedAsPythonDoes(t *testing.T) {
	const (
		returned = iota
		softSkipped
		neverSkipped
		continues
	)
	boom := errors.New("boom")
	skipped := fmt.Errorf("%w: skipped by the sensor", sdk.SkipTask)
	timedOut := fmt.Errorf("lookup: %w", sdk.TaskTimeout)
	flags := []struct {
		name  string
		apply func(*ResolvedSensorSettings)
	}{
		{"no flag", func(*ResolvedSensorSettings) {}},
		{"SoftFail", func(s *ResolvedSensorSettings) { s.SoftFail = true }},
		{"NeverFail", func(s *ResolvedSensorSettings) { s.NeverFail = true }},
		{"SilentFail", func(s *ResolvedSensorSettings) { s.SilentFail = true }},
		{
			"SilentFail and NeverFail",
			func(s *ResolvedSensorSettings) { s.SilentFail, s.NeverFail = true, true },
		},
	}
	// Python's order: a timeout-class error first, then a skip, then SilentFail, then NeverFail.
	events := []struct {
		name string
		err  error
		want [5]int
	}{
		{"an ordinary error", boom, [5]int{returned, returned, neverSkipped, continues, continues}},
		{
			"an error that wraps SkipTask",
			skipped,
			[5]int{returned, returned, returned, returned, returned},
		},
		{
			"a timeout from the poke",
			timedOut,
			[5]int{returned, softSkipped, neverSkipped, returned, neverSkipped},
		},
	}
	for _, mode := range []string{"poke", "reschedule"} {
		for _, event := range events {
			for i, flag := range flags {
				t.Run(mode+"/"+event.name+"/"+flag.name, func(t *testing.T) {
					settings := ResolvedSensorSettings{
						PokeInterval: 5,
						Timeout:      100,
						Reschedule:   mode == "reschedule",
					}
					flag.apply(&settings)
					loop, p, _, log := newLoop(
						settings,
						func(call int, _ context.Context) (any, bool, bool, error) {
							if call == 1 {
								return nil, false, false, event.err
							}
							return "later", true, true, nil
						},
					)

					value, hasValue, err := loop.Do(t.Context())

					switch event.want[i] {
					case returned:
						assert.Equal(t, event.err, err)
						assert.NotErrorAs(t, err, new(*SensorFailure))
						assert.Equal(t, 1, p.calls)
					case softSkipped, neverSkipped:
						flagName := map[int]string{softSkipped: "SoftFail", neverSkipped: "NeverFail"}[event.want[i]]
						require.ErrorIs(t, err, sdk.SkipTask)
						assert.EqualError(t, err,
							sdk.SkipTask.Error()+": Skipping due to "+flagName+" is set to true.")
						assert.Equal(t, 1, p.calls)
					case continues:
						assert.Contains(t, log.messages(t), "Sensor poke failed")
						if mode == "poke" {
							require.NoError(t, err)
							assert.Equal(t, "later", value)
							assert.True(t, hasValue)
							assert.Equal(t, 2, p.calls)
							return
						}
						var request *RescheduleRequest
						require.ErrorAs(
							t,
							err,
							&request,
							"a failed poke is not done, so it reschedules",
						)
						assert.Equal(t, 1, p.calls)
					}
				})
			}
		}
	}
}

// TestAStopIsNeverAPokeFailure pins that a cancelled context ends the loop with its cause
// whatever the flags are: SilentFail does not swallow it, and NeverFail does not skip.
func TestAStopIsNeverAPokeFailure(t *testing.T) {
	for _, flags := range []ResolvedSensorSettings{
		{}, {SoftFail: true}, {NeverFail: true}, {SilentFail: true}, {SilentFail: true, NeverFail: true},
	} {
		for _, reschedule := range []bool{false, true} {
			t.Run(fmt.Sprintf("%+v/reschedule=%t", flags, reschedule), func(t *testing.T) {
				settings := flags
				settings.PokeInterval, settings.Timeout, settings.Reschedule = 5, 100, reschedule
				ctx, cancel := context.WithCancelCause(t.Context())
				defer cancel(nil)
				loop, p, _, _ := newLoop(
					settings,
					func(call int, _ context.Context) (any, bool, bool, error) {
						if call > 5 {
							t.Fatal("the loop went on after the stop")
						}
						cancel(sdk.TaskTimeout)
						return nil, false, false, errors.New("the poke noticed the stop")
					},
				)

				_, _, err := loop.Do(ctx)

				assert.ErrorIs(t, err, sdk.TaskTimeout)
				assert.Equal(t, 1, p.calls)
				assert.NotErrorAs(t, err, new(*SensorFailure))
				assert.NotErrorIs(t, err, sdk.SkipTask)
			})
		}
	}
}

func TestAStopDuringTheSleepEndsTheLoopWithItsCause(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	loop, p, _, _ := newLoop(ResolvedSensorSettings{PokeInterval: 5, Timeout: 100}, notDone)
	loop.Sleep = func(ctx context.Context, d time.Duration) error {
		cancel(errors.New("stopped"))
		return context.Cause(ctx)
	}

	_, _, err := loop.Do(ctx)

	assert.EqualError(t, err, "stopped")
	assert.Equal(t, 1, p.calls)
}

func TestAPanicInAPokeReachesTheCallerEvenWithSilentFail(t *testing.T) {
	loop, _, _, _ := newLoop(
		ResolvedSensorSettings{PokeInterval: 5, Timeout: 100, SilentFail: true, NeverFail: true},
		func(int, context.Context) (any, bool, bool, error) { panic("a bug in the poke") },
	)

	assert.PanicsWithValue(t, "a bug in the poke", func() { _, _, _ = loop.Do(t.Context()) })
}

func TestSoftFailSkipsATimeoutAndNeverFailFailsIt(t *testing.T) {
	timeout := "Sensor has timed out; run duration of 40.0 seconds exceeds the specified timeout of 30.0."
	tests := []struct {
		name     string
		settings ResolvedSensorSettings
		skipped  bool
	}{
		{"SoftFail", ResolvedSensorSettings{SoftFail: true}, true},
		{"NeverFail", ResolvedSensorSettings{NeverFail: true}, false},
		{"SilentFail", ResolvedSensorSettings{SilentFail: true}, false},
		{"no flag", ResolvedSensorSettings{}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			settings := tt.settings
			settings.PokeInterval, settings.Timeout = 10, 30
			loop, _, _, _ := newLoop(settings, notDone)

			_, _, err := loop.Do(t.Context())

			if tt.skipped {
				require.ErrorIs(t, err, sdk.SkipTask)
				assert.EqualError(t, err, sdk.SkipTask.Error()+": "+timeout)
				return
			}
			assert.NotErrorIs(t, err, sdk.SkipTask)
			assert.EqualError(t, err, timeout)
			assert.ErrorAs(t, err, new(*SensorFailure))
		})
	}
}

// TestASilentPokeErrorDoesNotHideATimeout pins A16: an error on the last poke is not done, and
// the timeout that follows still fails the sensor.
func TestASilentPokeErrorDoesNotHideATimeout(t *testing.T) {
	loop, p, _, log := newLoop(
		ResolvedSensorSettings{PokeInterval: 10, Timeout: 5, SilentFail: true},
		func(int, context.Context) (any, bool, bool, error) { return nil, false, false, errors.New("flaky") },
	)

	_, _, err := loop.Do(t.Context())

	assert.ErrorAs(t, err, new(*SensorFailure))
	assert.Equal(t, 2, p.calls)
	var failures int
	for _, record := range log.records(t) {
		if record["msg"] == "Sensor poke failed" {
			failures++
			assert.Equal(t, "ERROR", record["level"])
			assert.Equal(t, "flaky", record["error"])
		}
	}
	assert.Equal(t, 2, failures)
}

func TestTheSleepReturnsTheCauseOfAStopAndNothingForANegativeWait(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(sdk.TaskTimeout)

	assert.ErrorIs(t, sleepContext(ctx, time.Hour), sdk.TaskTimeout)
	assert.ErrorIs(
		t,
		sleepContext(ctx, -time.Hour),
		sdk.TaskTimeout,
		"a stop is not ignored for a wait of zero",
	)
	assert.NoError(t, sleepContext(t.Context(), -40*time.Second))
	assert.NoError(t, sleepContext(t.Context(), 0))
	assert.NoError(t, sleepContext(t.Context(), time.Millisecond))

	waiting, stop := context.WithCancelCause(t.Context())
	done := make(chan error, 1)
	go func() { done <- sleepContext(waiting, time.Hour) }()
	stop(errors.New("stopped while it slept"))
	assert.EqualError(t, <-done, "stopped while it slept")
}

func TestTheConstructorUsesTheRealClocks(t *testing.T) {
	loop := NewPokeLoop(
		"d",
		"t",
		ResolvedSensorSettings{},
		SensorRun{},
		slog.Default(),
		notDonePoke,
	)

	before := time.Now()
	assert.WithinDuration(t, before, loop.Now(), time.Second)
	first := loop.Monotonic()
	assert.NoError(t, loop.Sleep(t.Context(), 5*time.Millisecond))
	assert.GreaterOrEqual(
		t,
		loop.Monotonic()-first,
		5*time.Millisecond,
		"the clock moves while it sleeps",
	)
	assert.Equal(t, "d", loop.DagID)
	assert.Equal(t, "t", loop.TaskID)
}

func notDonePoke(context.Context) (any, bool, bool, error) { return nil, false, false, nil }
