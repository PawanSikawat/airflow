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
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

// The defaults of Python's BaseSensorOperator, which the SDK keeps.
const (
	// DefaultSensorPokeInterval is poke_interval, in seconds.
	DefaultSensorPokeInterval = 60.0
	// DefaultSensorTimeout is [sensors] default_timeout, in seconds, for a runtime that gets none
	// from Airflow. It is the value of Airflow's own default.
	DefaultSensorTimeout = 604800.0
	// SensorDefaultTimeoutEnv is the variable through which the coordinator passes
	// [sensors] default_timeout to the runtime.
	SensorDefaultTimeoutEnv = "AIRFLOW__SENSORS__DEFAULT_TIMEOUT"
	// MaxSensorSeconds is the longest span Python's timedelta holds, less one second, which is the
	// cap that Python puts on a poke interval. It is also the largest default timeout the SDK takes.
	MaxSensorSeconds = 86399999999999.0
)

// The modes of a sensor.
const (
	SensorModePoke       = "poke"
	SensorModeReschedule = "reschedule"
)

// SensorSettings is one layer of a sensor's settings, in seconds as Python keeps them. Python's
// timeout can be longer than a time.Duration holds, and the default for it is a float. A nil field
// is unset and takes the layer below it.
type SensorSettings struct {
	PokeInterval, Timeout, MaxWait                      *float64
	Mode                                                *string
	ExponentialBackoff, SoftFail, NeverFail, SilentFail *bool
}

// ResolvedSensorSettings is what a run uses, with every default applied.
type ResolvedSensorSettings struct {
	PokeInterval, Timeout float64
	// MaxWait is zero for no cap, as in Python, where `if self.max_wait:` skips a zero.
	MaxWait                                             float64
	Reschedule                                          bool
	ExponentialBackoff, SoftFail, NeverFail, SilentFail bool
}

// Overlay returns the settings of s with every field that on sets replaced by it. A field that on
// sets to false or zero wins.
func (s SensorSettings) Overlay(on SensorSettings) SensorSettings {
	return SensorSettings{
		PokeInterval:       pick(s.PokeInterval, on.PokeInterval),
		Timeout:            pick(s.Timeout, on.Timeout),
		MaxWait:            pick(s.MaxWait, on.MaxWait),
		Mode:               pick(s.Mode, on.Mode),
		ExponentialBackoff: pick(s.ExponentialBackoff, on.ExponentialBackoff),
		SoftFail:           pick(s.SoftFail, on.SoftFail),
		NeverFail:          pick(s.NeverFail, on.NeverFail),
		SilentFail:         pick(s.SilentFail, on.SilentFail),
	}
}

// pick returns a copy of on when it is set, and otherwise a copy of below, so the layers share no
// pointer.
func pick[T any](below, on *T) *T {
	source := on
	if source == nil {
		source = below
	}
	if source == nil {
		return nil
	}
	v := *source
	return &v
}

// Check applies the checks of Python's BaseSensorOperator constructor to the fields that are set,
// in Python's order. A negative max_wait is also refused, which Python accepts and then fails on
// in time.sleep.
func (s SensorSettings) Check() error {
	for _, field := range []struct {
		name  string
		value *float64
	}{
		{"PokeInterval", s.PokeInterval},
		{"Timeout", s.Timeout},
		{"MaxWait", s.MaxWait},
	} {
		// The comparison is written so that NaN fails it too.
		if field.value != nil && !(*field.value >= 0) {
			return fmt.Errorf(
				"airflow.SensorSpec.%s is %v, which is negative; set a duration of zero or more",
				field.name, time.Duration(*field.value*float64(time.Second)),
			)
		}
	}
	if s.Mode != nil && *s.Mode != SensorModePoke && *s.Mode != SensorModeReschedule {
		return fmt.Errorf(
			"airflow.SensorSpec.Mode is %q, which is neither airflow.SensorModePoke "+
				"nor airflow.SensorModeReschedule", *s.Mode,
		)
	}
	return checkFlags(s.SoftFail, s.NeverFail)
}

func checkFlags(softFail, neverFail *bool) error {
	if softFail != nil && *softFail && neverFail != nil && *neverFail {
		return errors.New("airflow.SensorSpec sets SoftFail and NeverFail to true, " +
			"which are mutually exclusive; set only one")
	}
	return nil
}

// Resolve applies the defaults. The timeout of a sensor that sets none is the value of
// AIRFLOW__SENSORS__DEFAULT_TIMEOUT, which getenv reads; it is not part of the serialized Dag, so
// the settings are resolved when the task runs. An error is a *SensorFailure, because the same
// settings and the same environment fail the same way on every try.
func (s SensorSettings) Resolve(getenv func(string) string) (ResolvedSensorSettings, error) {
	// The layers may together set both flags, which neither layer's Check sees.
	if err := checkFlags(s.SoftFail, s.NeverFail); err != nil {
		return ResolvedSensorSettings{}, &SensorFailure{Message: err.Error()}
	}
	resolved := ResolvedSensorSettings{
		PokeInterval:       DefaultSensorPokeInterval,
		Reschedule:         s.Mode != nil && *s.Mode == SensorModeReschedule,
		ExponentialBackoff: s.ExponentialBackoff != nil && *s.ExponentialBackoff,
		SoftFail:           s.SoftFail != nil && *s.SoftFail,
		NeverFail:          s.NeverFail != nil && *s.NeverFail,
		SilentFail:         s.SilentFail != nil && *s.SilentFail,
	}
	if s.PokeInterval != nil {
		resolved.PokeInterval = *s.PokeInterval
	}
	if s.MaxWait != nil {
		resolved.MaxWait = *s.MaxWait
	}
	if s.Timeout != nil {
		resolved.Timeout = *s.Timeout
		return resolved, nil
	}
	timeout, err := defaultSensorTimeout(getenv)
	if err != nil {
		return ResolvedSensorSettings{}, &SensorFailure{Message: err.Error()}
	}
	resolved.Timeout = timeout
	return resolved, nil
}

// defaultSensorTimeout reads [sensors] default_timeout from the environment. Python rejects a
// negative timeout when it builds the sensor, and its timedelta cannot hold more than
// MaxSensorSeconds.
func defaultSensorTimeout(getenv func(string) string) (float64, error) {
	raw := strings.TrimSpace(getenv(SensorDefaultTimeoutEnv))
	if raw == "" {
		return DefaultSensorTimeout, nil
	}
	timeout, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(timeout) || timeout < 0 || timeout > MaxSensorSeconds {
		return 0, fmt.Errorf(
			"%s is %q, which is not a non-negative number of seconds", SensorDefaultTimeoutEnv, raw,
		)
	}
	return timeout, nil
}
