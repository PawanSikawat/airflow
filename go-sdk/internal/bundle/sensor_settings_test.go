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
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func seconds(v float64) *float64 { return &v }
func flag(v bool) *bool          { return &v }
func word(v string) *string      { return &v }

func noEnv(string) string { return "" }

func envOf(value string) func(string) string {
	return func(name string) string {
		if name == "AIRFLOW__SENSORS__DEFAULT_TIMEOUT" {
			return value
		}
		return ""
	}
}

// TestTheDefaultsArePythons pins every default of BaseSensorOperator: a 60 second interval, the
// seven days of [sensors] default_timeout, poke mode, no backoff and no flag (A17).
func TestTheDefaultsArePythons(t *testing.T) {
	resolved, err := SensorSettings{}.Resolve(noEnv)

	require.NoError(t, err)
	assert.Equal(t, ResolvedSensorSettings{PokeInterval: 60, Timeout: 604800}, resolved)
}

func TestTheConstantsAreThePythonDefaults(t *testing.T) {
	assert.Equal(t, 60.0, DefaultSensorPokeInterval)
	assert.Equal(t, 604800.0, DefaultSensorTimeout)
	assert.Equal(t, "AIRFLOW__SENSORS__DEFAULT_TIMEOUT", SensorDefaultTimeoutEnv)
	assert.Equal(t, 86399999999999.0, MaxSensorSeconds)
}

func TestResolveAppliesEverySetting(t *testing.T) {
	resolved, err := SensorSettings{
		PokeInterval:       seconds(5),
		Timeout:            seconds(300),
		MaxWait:            seconds(8),
		Mode:               word("reschedule"),
		ExponentialBackoff: flag(true),
		SoftFail:           flag(true),
		SilentFail:         flag(true),
	}.Resolve(envOf("1"))

	require.NoError(t, err)
	assert.Equal(t, ResolvedSensorSettings{
		PokeInterval: 5, Timeout: 300, MaxWait: 8, Reschedule: true,
		ExponentialBackoff: true, SoftFail: true, SilentFail: true,
	}, resolved, "a Timeout that is set wins over the env default")
}

// TestCheckRejectsWhatPythonRejectsInPythonsOrder runs the cross product of the three numbers
// and the four values each can take (G5), and pins the text of each refusal.
func TestCheckRejectsWhatPythonRejectsInPythonsOrder(t *testing.T) {
	fields := []struct {
		name string
		set  func(*SensorSettings, *float64)
	}{
		{"PokeInterval", func(s *SensorSettings, v *float64) { s.PokeInterval = v }},
		{"Timeout", func(s *SensorSettings, v *float64) { s.Timeout = v }},
		{"MaxWait", func(s *SensorSettings, v *float64) { s.MaxWait = v }},
	}
	values := []struct {
		name  string
		value *float64
		want  string
	}{
		{"unset", nil, ""},
		{"zero", seconds(0), ""},
		{"positive", seconds(2.5), ""},
		{"negative", seconds(-1), "is -1s, which is negative; set a duration of zero or more"},
		{
			"negative fraction",
			seconds(-0.5),
			"is -500ms, which is negative; set a duration of zero or more",
		},
	}
	for _, field := range fields {
		for _, value := range values {
			t.Run(field.name+"/"+value.name, func(t *testing.T) {
				var settings SensorSettings
				field.set(&settings, value.value)

				err := settings.Check()

				if value.want == "" {
					require.NoError(t, err)
					return
				}
				assert.EqualError(t, err, "airflow.SensorSpec."+field.name+" "+value.want)
			})
		}
	}
}

// TestCheckRefusesANumberThatIsNotANumber pins that the comparison fails for NaN as well: a plain
// `< 0` is false for it, and a NaN wait would pass the check and then fail in the loop.
func TestCheckRefusesANumberThatIsNotANumber(t *testing.T) {
	nan := math.NaN()
	for name, settings := range map[string]SensorSettings{
		"PokeInterval": {PokeInterval: &nan}, "Timeout": {Timeout: &nan}, "MaxWait": {MaxWait: &nan},
	} {
		t.Run(name, func(t *testing.T) {
			assert.ErrorContains(t, settings.Check(), "airflow.SensorSpec."+name+" is ")
		})
	}
}

func TestCheckReportsTheFirstOfSeveralNegativesInPythonsOrder(t *testing.T) {
	err := SensorSettings{
		PokeInterval: seconds(-1), Timeout: seconds(-2), MaxWait: seconds(-3),
		Mode: word("x"), SoftFail: flag(true), NeverFail: flag(true),
	}.Check()
	assert.ErrorContains(t, err, "PokeInterval is -1s")

	err = SensorSettings{
		Timeout: seconds(-2), MaxWait: seconds(-3), Mode: word("x"),
	}.Check()
	assert.ErrorContains(t, err, "Timeout is -2s")

	err = SensorSettings{MaxWait: seconds(-3), Mode: word("x")}.Check()
	assert.ErrorContains(t, err, "MaxWait is -3s")

	err = SensorSettings{Mode: word("x"), SoftFail: flag(true), NeverFail: flag(true)}.Check()
	assert.ErrorContains(t, err, `Mode is "x"`)
}

func TestCheckRejectsAnUnknownMode(t *testing.T) {
	for _, mode := range []string{"x", "", "Poke", "RESCHEDULE", " poke"} {
		t.Run(fmt.Sprintf("%q", mode), func(t *testing.T) {
			err := SensorSettings{Mode: word(mode)}.Check()

			assert.EqualError(t, err, fmt.Sprintf(
				"airflow.SensorSpec.Mode is %q, which is neither airflow.SensorModePoke nor airflow.SensorModeReschedule",
				mode,
			))
		})
	}
	for _, mode := range []*string{nil, word("poke"), word("reschedule")} {
		require.NoError(t, SensorSettings{Mode: mode}.Check())
	}
}

func TestCheckRejectsBothFlagsAndOnlyBoth(t *testing.T) {
	flags := []struct {
		name string
		v    *bool
	}{{"unset", nil}, {"false", flag(false)}, {"true", flag(true)}}
	for _, soft := range flags {
		for _, never := range flags {
			t.Run("SoftFail "+soft.name+"/NeverFail "+never.name, func(t *testing.T) {
				err := SensorSettings{SoftFail: soft.v, NeverFail: never.v}.Check()

				if soft.v != nil && *soft.v && never.v != nil && *never.v {
					assert.EqualError(
						t,
						err,
						"airflow.SensorSpec sets SoftFail and NeverFail to true, "+
							"which are mutually exclusive; set only one",
					)
					return
				}
				require.NoError(t, err)
			})
		}
	}
}

// TestResolveRejectsTheFlagsOfTwoLayersThatAreBothTrue pins the check of the merged result, which
// the per-layer Check cannot make: a default NeverFail and a task's SoftFail are fine alone.
func TestResolveRejectsTheFlagsOfTwoLayersThatAreBothTrue(t *testing.T) {
	provider := SensorSettings{NeverFail: flag(true)}
	task := SensorSettings{SoftFail: flag(true)}
	require.NoError(t, provider.Check())
	require.NoError(t, task.Check())

	_, err := provider.Overlay(task).Resolve(noEnv)

	var failure *SensorFailure
	require.ErrorAs(
		t,
		err,
		&failure,
		"a settings error is the same on every try, so it is not retried",
	)
	assert.EqualError(t, err, "airflow.SensorSpec sets SoftFail and NeverFail to true, "+
		"which are mutually exclusive; set only one")
}

func TestOverlayLetsASetFieldWinAndAnUnsetFieldKeepTheLayerBelow(t *testing.T) {
	below := SensorSettings{
		PokeInterval: seconds(
			10,
		), Timeout: seconds(100), MaxWait: seconds(5), Mode: word("reschedule"),
		ExponentialBackoff: flag(
			true,
		), SoftFail: flag(true), NeverFail: flag(false), SilentFail: flag(true),
	}

	assert.Equal(t, below, below.Overlay(SensorSettings{}), "an unset field keeps the layer below")
	assert.Equal(t, SensorSettings{
		PokeInterval: seconds(1), Timeout: seconds(100), MaxWait: seconds(5), Mode: word("poke"),
		ExponentialBackoff: flag(
			false,
		), SoftFail: flag(true), NeverFail: flag(false), SilentFail: flag(false),
	}, below.Overlay(SensorSettings{
		PokeInterval: seconds(
			1,
		), Mode: word("poke"), ExponentialBackoff: flag(false), SilentFail: flag(false),
	}), "a field that is set to false or zero wins over a default that is true or more")
	assert.Equal(
		t,
		SensorSettings{MaxWait: seconds(0)},
		SensorSettings{MaxWait: seconds(5)}.Overlay(
			SensorSettings{MaxWait: seconds(0)}),
		"zero is a value",
	)
}

func TestOverlayDoesNotShareTheLayersPointers(t *testing.T) {
	below := SensorSettings{PokeInterval: seconds(10)}

	merged := below.Overlay(SensorSettings{})
	*merged.PokeInterval = 99

	assert.Equal(t, 10.0, *below.PokeInterval)
}

func TestTheEnvDefaultSetsTheTimeoutOfASensorThatSetsNone(t *testing.T) {
	tests := []struct {
		name    string
		env     string
		want    float64
		wantErr string
	}{
		{name: "absent", env: "", want: 604800},
		{name: "blank", env: "  ", want: 604800},
		{name: "an integer", env: "300", want: 300},
		{name: "padded", env: " 300.5 ", want: 300.5},
		{name: "an exponent", env: "1e3", want: 1000},
		{name: "zero is valid", env: "0", want: 0},
		{name: "the longest timedelta", env: "86399999999999", want: 86399999999999},
		{name: "not a number", env: "abc", wantErr: `"abc"`},
		{name: "negative", env: "-1", wantErr: `"-1"`},
		{name: "nan", env: "nan", wantErr: `"nan"`},
		{name: "inf", env: "inf", wantErr: `"inf"`},
		{name: "minus inf", env: "-Inf", wantErr: `"-Inf"`},
		{name: "over timedelta.max", env: "86400000000000", wantErr: `"86400000000000"`},
		{name: "a trailing unit", env: "5s", wantErr: `"5s"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resolved, err := SensorSettings{}.Resolve(envOf(tt.env))

			if tt.wantErr != "" {
				var failure *SensorFailure
				require.ErrorAs(t, err, &failure, "the env is the same on every try, so no retry")
				assert.EqualError(t, err, "AIRFLOW__SENSORS__DEFAULT_TIMEOUT is "+tt.wantErr+
					", which is not a non-negative number of seconds")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, resolved.Timeout)
		})
	}
}

func TestATimeoutThatIsSetIsNotCheckedAgainstTheEnv(t *testing.T) {
	resolved, err := SensorSettings{Timeout: seconds(7)}.Resolve(envOf("abc"))

	require.NoError(t, err)
	assert.Equal(t, 7.0, resolved.Timeout)
}

func TestAZeroMaxWaitMeansNoCap(t *testing.T) {
	resolved, err := SensorSettings{MaxWait: seconds(0)}.Resolve(noEnv)

	require.NoError(t, err)
	assert.Zero(t, resolved.MaxWait)
}
