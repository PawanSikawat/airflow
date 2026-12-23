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
	"crypto/sha1"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"
)

// minBackoff is the shortest delay of the poke with number pokeCount: pokeInterval times
// 2**(pokeCount-2), truncated, and at least a second. Python's int() truncates toward zero, and
// its 2**-1 is 0.5 for the first poke.
func minBackoff(pokeInterval float64, pokeCount int) int64 {
	raw := pokeInterval * math.Ldexp(1, pokeCount-2)
	if math.IsInf(raw, 0) || raw >= MaxSensorSeconds {
		return int64(MaxSensorSeconds)
	}
	return max(int64(raw), 1)
}

// backoffWithJitter is the delay before the poke with number pokeCount of a sensor with an
// exponential backoff, as BaseSensorOperator._get_next_poke_interval computes it: min_backoff plus
// a jitter that is a pure function of the Dag, the task, the date the sensor started and the poke
// number. seed is that date as Python prints it, or a monotonic reading in poke mode. Python
// raises an OverflowError for a count above about 1025, where this returns the cap (D8).
func backoffWithJitter(dagID, taskID, seed string, pokeInterval float64, pokeCount int) float64 {
	backoff := minBackoff(pokeInterval, pokeCount)
	// Python hashes with SHA-1 to spread the pokes of many sensors, not to secure anything.
	sum := sha1.Sum([]byte(dagID + "#" + taskID + "#" + seed + "#" + strconv.Itoa(pokeCount)))
	jitter := new(big.Int).Mod(new(big.Int).SetBytes(sum[:]), big.NewInt(backoff)).Int64()
	return math.Min(float64(backoff+jitter), MaxSensorSeconds)
}

// nextPokeInterval is how long a sensor waits after a poke that was not done, in seconds, as
// Python computes it. Without a backoff it is the poke interval, and max_wait and timeout do not
// apply. With one, a sensor in reschedule mode does not know how many pokes ran, so it takes the
// count whose cumulative delays pass its age. The result is capped by the time left to the timeout
// and by a max_wait that is not zero. It is not clamped at zero: past the timeout it is negative,
// as in Python, and a negative wait returns at once.
func nextPokeInterval(
	dagID, taskID, seed string,
	s ResolvedSensorSettings,
	elapsed func() float64,
	pokeCount int,
) float64 {
	if !s.ExponentialBackoff {
		return s.PokeInterval
	}
	if s.Reschedule {
		age, cumulative, estimated := elapsed(), 0.0, 0
		for cumulative <= age {
			estimated++
			cumulative += backoffWithJitter(dagID, taskID, seed, s.PokeInterval, estimated)
		}
		if estimated > 0 {
			pokeCount = estimated
		}
	}
	interval := math.Min(
		s.Timeout-math.Trunc(elapsed()),
		backoffWithJitter(dagID, taskID, seed, s.PokeInterval, pokeCount),
	)
	if s.MaxWait != 0 {
		interval = math.Min(s.MaxWait, interval)
	}
	return interval
}

// pythonDatetime formats t as Python's str() of an aware datetime in UTC: the date and time with a
// space between them, the microseconds only when they are not zero, and +00:00.
func pythonDatetime(t time.Time) string {
	t = t.UTC()
	text := t.Format("2006-01-02 15:04:05")
	if micro := t.Nanosecond() / 1000; micro != 0 {
		text += fmt.Sprintf(".%06d", micro)
	}
	return text + "+00:00"
}

// pyFloat formats x as Python's repr of a float: the shortest text that reads back as x, with
// ".0" after a whole number and an exponent for a magnitude below 1e-4 or from 1e16.
func pyFloat(x float64) string {
	switch {
	case math.IsNaN(x):
		return "nan"
	case math.IsInf(x, 1):
		return "inf"
	case math.IsInf(x, -1):
		return "-inf"
	}
	exponential := strconv.FormatFloat(x, 'e', -1, 64)
	_, exponentText, _ := strings.Cut(exponential, "e")
	exponent, _ := strconv.Atoi(exponentText)
	if x != 0 && (exponent < -4 || exponent >= 16) {
		return exponential
	}
	fixed := strconv.FormatFloat(x, 'f', -1, 64)
	if !strings.Contains(fixed, ".") {
		fixed += ".0"
	}
	return fixed
}

// maxDurationSeconds is the longest span a time.Duration holds, about 292 years.
const maxDurationSeconds = float64(math.MaxInt64) / float64(time.Second)

// secondsToDuration converts seconds to a time.Duration, clamped at both ends. A negative number
// of seconds stays negative, and a wait of it returns at once.
func secondsToDuration(seconds float64) time.Duration {
	switch {
	case math.IsNaN(seconds):
		return 0
	case seconds >= maxDurationSeconds:
		return time.Duration(math.MaxInt64)
	case seconds <= -maxDurationSeconds:
		return time.Duration(math.MinInt64)
	}
	return time.Duration(seconds * float64(time.Second))
}
