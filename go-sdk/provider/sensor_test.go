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

package provider_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/provider"
	"github.com/apache/airflow/go-sdk/sdk"
)

type sensorArgs struct {
	Key airflow.Templated[string] `airflow:"key,required"`
}

// funcPoker is a Poker that calls fn.
type funcPoker[V any] struct {
	fn func(airflow.Context, sensorArgs) (V, bool, error)
}

func (p funcPoker[V]) Poke(actx airflow.Context, args sensorArgs) (V, bool, error) {
	return p.fn(actx, args)
}

func defineSensor[V any](
	poker airflow.Poker[sensorArgs, V],
) airflow.OperatorTask {
	return provider.Define(
		provider.Meta{Module: "m", ClassName: "Op"},
		func() airflow.Operator[sensorArgs, V] {
			return &airflow.BaseSensor[sensorArgs, V]{Poker: poker}
		},
	)(sensorArgs{Key: airflow.Of("report.csv")})
}

func doneWith[V any](v V) airflow.Poker[sensorArgs, V] {
	return funcPoker[V]{func(airflow.Context, sensorArgs) (V, bool, error) { return v, true, nil }}
}

func sensorRun(t *testing.T, task airflow.OperatorTask, shouldRetry bool) runOutcome {
	t.Helper()
	return run(t, task, runOptions{
		shouldRetry: shouldRetry,
		kwargs:      []genmodels.TaskArgBinding{literalBinding("key", "report.csv")},
	})
}

func TestABaseSensorPushesTheValueOfItsDonePoke(t *testing.T) {
	got := sensorRun(t, defineSensor(doneWith("report.csv")), false)

	assertSucceeded(t, got.terminal)
	assert.Equal(t, []string{"SetXCom:return_value"}, got.requestTypes())
	assert.Equal(t, "report.csv", got.requests[len(got.requests)-1]["value"])
	assert.Equal(t, []string{"resolve", "construct", "render", "execute", "push"}, got.steps,
		"a sensor has no preExecute, postExecute or onKill step")
}

// TestABaseSensorFollowsPythonsNilRule pins the asymmetry with an ordinary operator: a sensor that
// is done with a nil pointer or a nil interface pushes nothing, and any other value pushes.
func TestABaseSensorFollowsPythonsNilRule(t *testing.T) {
	var nilPointer *string
	tests := []struct {
		name string
		task airflow.OperatorTask
		want []string
	}{
		{"a nil pointer", defineSensor(doneWith(nilPointer)), nil},
		{"a nil interface", defineSensor(doneWith[any](nil)), nil},
		{"no value", defineSensor(doneWith(struct{}{})), nil},
		{"a zero int", defineSensor(doneWith(0)), []string{"SetXCom:return_value"}},
		{"an empty string", defineSensor(doneWith("")), []string{"SetXCom:return_value"}},
		{"false", defineSensor(doneWith(false)), []string{"SetXCom:return_value"}},
		{"an empty slice", defineSensor(doneWith([]string{})), []string{"SetXCom:return_value"}},
		{"a nil slice", defineSensor(doneWith([]string(nil))), []string{"SetXCom:return_value"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := sensorRun(t, tt.task, false)

			assertSucceeded(t, got.terminal)
			assert.Equal(t, nilIfEmpty(tt.want), nilIfEmpty(got.requestTypes()))
		})
	}
}

func TestAnOperatorThatIsNotASensorStillPushesATypedNil(t *testing.T) {
	var nilPointer *string
	got := run(t, define(func() (*string, error) { return nilPointer, nil }), runOptions{})

	assertSucceeded(t, got.terminal)
	assert.Equal(t, []string{"SetXCom:return_value"}, got.requestTypes())
}

func TestThePokerGetsTheContextAndTheTypedArguments(t *testing.T) {
	var key string
	var ti string
	poker := funcPoker[string]{func(actx airflow.Context, args sensorArgs) (string, bool, error) {
		key = args.Key.Value()
		ti = actx.TaskInstance().TaskID
		return "", true, nil
	}}

	got := sensorRun(t, defineSensor[string](poker), false)

	assertSucceeded(t, got.terminal)
	assert.Equal(t, "report.csv", key)
	assert.Equal(t, "op", ti)
}

func TestAPokeErrorFollowsShouldRetry(t *testing.T) {
	poker := funcPoker[string]{func(airflow.Context, sensorArgs) (string, bool, error) {
		return "", false, errors.New("the lookup failed")
	}}
	for _, shouldRetry := range []bool{true, false} {
		got := sensorRun(t, defineSensor[string](poker), shouldRetry)

		assertFailed(t, got.terminal, shouldRetry)
		assert.Empty(t, got.requestTypes())
	}
}

func TestAPokerThatSkipsSkipsTheTask(t *testing.T) {
	poker := funcPoker[string]{func(airflow.Context, sensorArgs) (string, bool, error) {
		return "", false, sdk.SkipTask
	}}

	got := sensorRun(t, defineSensor[string](poker), true)

	state, ok := got.terminal.(genmodels.TaskState)
	require.True(t, ok, "%T", got.terminal)
	assert.Equal(t, genmodels.TaskStateStateSkipped, state.State)
}

func TestABaseSensorWithNoPokerFailsWithoutARetry(t *testing.T) {
	task := provider.Define(
		provider.Meta{Module: "m", ClassName: "Op"},
		func() airflow.Operator[sensorArgs, string] { return &airflow.BaseSensor[sensorArgs, string]{} },
	)(
		sensorArgs{Key: airflow.Of("k")},
	)

	got := sensorRun(t, task, true)

	assertFailed(t, got.terminal, false)
}

func TestABaseSensorTimesOutWithTheDefaultTimeoutOfTheEnvironment(t *testing.T) {
	t.Setenv("AIRFLOW__SENSORS__DEFAULT_TIMEOUT", "0")
	poker := funcPoker[string]{
		func(airflow.Context, sensorArgs) (string, bool, error) { return "", false, nil },
	}

	got := sensorRun(t, defineSensor[string](poker), true)

	assertFailed(t, got.terminal, false)
}

func TestABaseSensorFailsWithoutARetryOnABadDefaultTimeout(t *testing.T) {
	t.Setenv("AIRFLOW__SENSORS__DEFAULT_TIMEOUT", "abc")

	got := sensorRun(t, defineSensor(doneWith("x")), true)

	assertFailed(t, got.terminal, false)
	assert.Empty(t, got.requestTypes())
}
