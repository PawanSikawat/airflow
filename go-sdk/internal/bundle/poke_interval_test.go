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
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	vectorSeed = "2026-12-23 10:00:00.123456+00:00"
	vectorDag  = "d"
	vectorTask = "t"
)

func rescheduleInterval(s ResolvedSensorSettings, elapsed float64, pokeCount int) float64 {
	s.Reschedule = true
	return nextPokeInterval(
		vectorDag, vectorTask, vectorSeed, s, func() float64 { return elapsed }, pokeCount,
	)
}

func pokeInterval(s ResolvedSensorSettings, seed string, elapsed float64, pokeCount int) float64 {
	s.Reschedule = false
	return nextPokeInterval(
		vectorDag, vectorTask, seed, s, func() float64 { return elapsed }, pokeCount,
	)
}

// TestTheJitterIsPythonsForEachCount pins min_backoff and the delay with its jitter, which are the
// outputs of BaseSensorOperator._get_next_poke_interval for poke_interval 60 (A1). The SDK matches
// Python's hash so that a sensor of the two kinds spreads its pokes the same way.
func TestTheJitterIsPythonsForEachCount(t *testing.T) {
	want := []struct {
		count      int
		minBackoff int64
		delay      float64
	}{
		{1, 30, 40},
		{2, 60, 80},
		{3, 120, 161},
		{4, 240, 313},
		{5, 480, 913},
		{6, 960, 1405},
		{7, 1920, 2254},
	}
	for _, w := range want {
		assert.Equal(t, w.minBackoff, minBackoff(60, w.count), "min_backoff of count %d", w.count)
		assert.Equal(
			t,
			w.delay,
			backoffWithJitter(
				vectorDag,
				vectorTask,
				vectorSeed,
				60,
				w.count,
			),
			"delay of count %d",
			w.count,
		)
	}
}

// TestMinBackoffTruncatesAFractionOfASecond pins Python's int(): 7.5 * 2**-1 is 3.75, which is 3 and
// not 4, and the delays are the outputs of Python's formula for the same seed.
func TestMinBackoffTruncatesAFractionOfASecond(t *testing.T) {
	assert.Equal(t, int64(3), minBackoff(7.5, 1))
	assert.Equal(t, int64(7), minBackoff(7.5, 2))
	assert.Equal(t, int64(5), minBackoff(2.5, 3))
	assert.Equal(t, 4.0, backoffWithJitter(vectorDag, vectorTask, vectorSeed, 7.5, 1))
	assert.Equal(t, 8.0, backoffWithJitter(vectorDag, vectorTask, vectorSeed, 7.5, 2))
	assert.Equal(t, 6.0, backoffWithJitter(vectorDag, vectorTask, vectorSeed, 2.5, 3))
}

func TestTheJitterDependsOnEveryPartOfTheHashedString(t *testing.T) {
	base := backoffWithJitter(vectorDag, vectorTask, vectorSeed, 60, 4)
	assert.Equal(t, 313.0, base)

	assert.NotEqual(t, base, backoffWithJitter("e", vectorTask, vectorSeed, 60, 4), "dag id")
	assert.NotEqual(t, base, backoffWithJitter(vectorDag, "u", vectorSeed, 60, 4), "task id")
	assert.NotEqual(t, base,
		backoffWithJitter(vectorDag, vectorTask, "2026-12-23 10:00:00.123457+00:00", 60, 4), "seed")
}

// TestAReschedulingSensorEstimatesItsPokeCountFromItsAge pins A2, A3 and A4: the run does not know
// how many pokes ran, so it counts them from the time that has passed.
func TestAReschedulingSensorEstimatesItsPokeCountFromItsAge(t *testing.T) {
	t.Run("the default timeout and no max_wait", func(t *testing.T) {
		settings := ResolvedSensorSettings{
			PokeInterval:       60,
			Timeout:            604800,
			ExponentialBackoff: true,
		}
		// An age of 40 is exactly the first delay, which Python's <= counts as passed.
		want := map[float64]float64{
			0: 40, 0.5: 40, 40: 80, 45: 80, 100: 80, 400: 313, 5000: 2254, 100000: 116154,
		}
		for elapsed, interval := range want {
			assert.Equal(
				t,
				interval,
				rescheduleInterval(settings, elapsed, 1),
				"elapsed %v",
				elapsed,
			)
		}
	})
	t.Run("a timeout and a max_wait cap it", func(t *testing.T) {
		settings := ResolvedSensorSettings{
			PokeInterval: 60, Timeout: 3600, MaxWait: 300, ExponentialBackoff: true,
		}
		want := map[float64]float64{0.5: 40, 400: 300, 3500: 100, 3599.9: 1}
		for elapsed, interval := range want {
			assert.Equal(
				t,
				interval,
				rescheduleInterval(settings, elapsed, 1),
				"elapsed %v",
				elapsed,
			)
		}
	})
	t.Run("a zero poke_interval backs off by at least a second", func(t *testing.T) {
		settings := ResolvedSensorSettings{PokeInterval: 0, Timeout: 100, ExponentialBackoff: true}
		for _, elapsed := range []float64{0.5, 10, 50} {
			assert.Equal(t, 1.0, rescheduleInterval(settings, elapsed, 1), "elapsed %v", elapsed)
		}
	})
}

func TestAPokingSensorCountsItsOwnPokesFromAMonotonicSeed(t *testing.T) {
	settings := ResolvedSensorSettings{PokeInterval: 60, Timeout: 604800, ExponentialBackoff: true}
	want := []float64{40, 65, 199, 309, 915}
	for i, interval := range want {
		assert.Equal(t, interval, pokeInterval(settings, "1234.5", 0, i+1), "count %d", i+1)
	}
}

func TestMaxWaitAndTheTimeLeftCapTheInterval(t *testing.T) {
	settings := ResolvedSensorSettings{
		PokeInterval: 2, Timeout: 300, MaxWait: 8, ExponentialBackoff: true,
	}
	want := []float64{1, 3, 7, 8, 8}
	for i, interval := range want {
		assert.Equal(t, interval, pokeInterval(settings, "1234.5", 290.4, i+1), "count %d", i+1)
	}
	assert.Equal(
		t,
		1.0,
		pokeInterval(settings, "1234.5", 299.5, 9),
		"the second left, not the backoff",
	)
}

func TestWithoutBackoffTheIntervalIsPokeIntervalWhateverElseIsSet(t *testing.T) {
	settings := ResolvedSensorSettings{PokeInterval: 7.5, Timeout: 10, MaxWait: 3}

	assert.Equal(
		t,
		7.5,
		pokeInterval(settings, "1", 9, 1),
		"poke mode ignores max_wait and timeout",
	)
	assert.Equal(t, 7.5, rescheduleInterval(settings, 9, 1), "so does reschedule mode")
}

func TestAZeroMaxWaitIsNoCap(t *testing.T) {
	capped := ResolvedSensorSettings{
		PokeInterval:       60,
		Timeout:            604800,
		ExponentialBackoff: true,
		MaxWait:            5,
	}
	uncapped := capped
	uncapped.MaxWait = 0

	assert.Equal(t, 5.0, pokeInterval(capped, "1", 0, 1))
	assert.Equal(t, 40.0, rescheduleInterval(uncapped, 0, 1))
}

// TestAStartDateInTheFutureFallsBackToTheCountItWasGiven pins A11: with a negative age the estimate
// loop never runs and estimated_poke_count stays 0, so Python keeps the count it had.
func TestAStartDateInTheFutureFallsBackToTheCountItWasGiven(t *testing.T) {
	settings := ResolvedSensorSettings{PokeInterval: 60, Timeout: 604800, ExponentialBackoff: true}

	assert.Equal(t, 161.0, rescheduleInterval(settings, -5, 3))
}

// TestTheBackoffClampsWhereAnOverflowRaisesInPython pins A9 and A10: Python's float conversion
// fails for a count above about 1025, and the SDK keeps the interval at the cap instead (D8).
func TestTheBackoffClampsWhereAnOverflowRaisesInPython(t *testing.T) {
	const cap = 86399999999999.0
	assert.Equal(t, cap, MaxSensorSeconds)

	for _, count := range []int{1024, 1025, 1030, 5000, math.MaxInt32} {
		assert.Equal(t, int64(cap), minBackoff(60, count), "min_backoff of count %d", count)
		assert.Equal(
			t,
			cap,
			backoffWithJitter(vectorDag, vectorTask, vectorSeed, 60, count),
			"count %d",
			count,
		)
	}
	assert.Equal(
		t,
		cap,
		backoffWithJitter(vectorDag, vectorTask, vectorSeed, 1e300, 2),
		"a huge interval",
	)
	settings := ResolvedSensorSettings{PokeInterval: 60, Timeout: cap, ExponentialBackoff: true}
	assert.Equal(t, cap, pokeInterval(settings, "1", 0, 1030))
}

func TestTheBackoffIsExactBelowTheCap(t *testing.T) {
	// 2**40 seconds is about 35 thousand years, still below timedelta.max.
	raw := backoffWithJitter(vectorDag, vectorTask, vectorSeed, 1, 42)

	assert.GreaterOrEqual(t, raw, math.Ldexp(1, 40))
	assert.Less(t, raw, math.Ldexp(2, 40))
	assert.Equal(t, math.Trunc(raw), raw, "an integral number of seconds")
}

// TestAnIntervalPastTheTimeoutIsNegativeAsInPython pins A14: Python calls run_duration a second
// time, and with a timeout of 10 and an age of 50 the interval is -40.0.
func TestAnIntervalPastTheTimeoutIsNegativeAsInPython(t *testing.T) {
	settings := ResolvedSensorSettings{PokeInterval: 60, Timeout: 10, ExponentialBackoff: true}

	assert.Equal(t, -40.0, pokeInterval(settings, "1", 50, 1))
	assert.Equal(t, -40.0, rescheduleInterval(settings, 50, 1))
}

func TestPythonDatetimeIsStrOfAnAwareUTCDatetime(t *testing.T) {
	tests := []struct {
		name string
		in   time.Time
		want string
	}{
		{
			"microseconds",
			time.Date(2026, 12, 23, 10, 0, 0, 123456000, time.UTC),
			"2026-12-23 10:00:00.123456+00:00",
		},
		{
			"none are left out",
			time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC),
			"2026-12-23 10:00:00+00:00",
		},
		{
			"leading zeros",
			time.Date(2026, 1, 2, 3, 4, 5, 6000, time.UTC),
			"2026-01-02 03:04:05.000006+00:00",
		},
		{
			"nanoseconds are truncated", time.Date(2026, 12, 23, 10, 0, 0, 123456999, time.UTC),
			"2026-12-23 10:00:00.123456+00:00",
		},
		{
			"a sub-microsecond time has none", time.Date(2026, 12, 23, 10, 0, 0, 999, time.UTC),
			"2026-12-23 10:00:00+00:00",
		},
		{
			"another zone is converted", time.Date(2026, 12, 23, 12, 0, 0, 0, time.FixedZone("x", 2*3600)),
			"2026-12-23 10:00:00+00:00",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, pythonDatetime(tt.in))
		})
	}
}

// TestPyFloatIsPythonsRepr pins the message of the sensor's timeout, which prints floats as
// Python does (A13): a trailing .0, and an exponent below 1e-4 and from 1e16.
func TestPyFloatIsPythonsRepr(t *testing.T) {
	tests := map[float64]string{
		300:                    "300.0",
		300.5:                  "300.5",
		301.2:                  "301.2",
		0:                      "0.0",
		-40:                    "-40.0",
		-0.5:                   "-0.5",
		0.0001:                 "0.0001",
		0.00001:                "1e-05",
		1e-7:                   "1e-07",
		2.4170149117708206e-06: "2.4170149117708206e-06",
		86399999999999:         "86399999999999.0",
		9999999999999998:       "9999999999999998.0",
		1e16:                   "1e+16",
		1.5e16:                 "1.5e+16",
		1e100:                  "1e+100",
		604800:                 "604800.0",
		math.Inf(1):            "inf",
		math.Inf(-1):           "-inf",
	}
	for in, want := range tests {
		assert.Equal(t, want, pyFloat(in), "%v", in)
	}
	assert.Equal(t, "nan", pyFloat(math.NaN()))
}

func TestSecondsToDurationClampsAndKeepsTheSign(t *testing.T) {
	assert.Equal(t, 1500*time.Millisecond, secondsToDuration(1.5))
	assert.Equal(t, -40*time.Second, secondsToDuration(-40))
	assert.Equal(t, time.Duration(math.MaxInt64), secondsToDuration(86399999999999))
	assert.Equal(t, time.Duration(math.MaxInt64), secondsToDuration(math.Inf(1)))
	assert.Equal(t, time.Duration(math.MinInt64), secondsToDuration(math.Inf(-1)))
	assert.Equal(t, time.Duration(math.MinInt64), secondsToDuration(-86399999999999))
	assert.Zero(t, secondsToDuration(math.NaN()))
	require.Equal(t, time.Duration(0), secondsToDuration(0))
}
