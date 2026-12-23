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
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/contexttest"
	"github.com/apache/airflow/go-sdk/pkg/binding"
	"github.com/apache/airflow/go-sdk/pkg/sdkcontext"
	"github.com/apache/airflow/go-sdk/sdk"
)

type pokeCodedError interface {
	error
	Code() int
}

type pokeNamedBool bool

type pokeStructError struct{}

func (*pokeStructError) Error() string { return "e" }

func TestASensorFunctionMustBeAPoke(t *testing.T) {
	tests := []struct {
		name string
		fn   any
		want string
	}{
		{"not a function", 3, "expected a func as input but was int"},
		{"nil", nil, "expected a func as input but was invalid"},
		{
			"no results", func(contexttest.Context) {},
			`poke function .*func\d+ has 0 return values, must be \(bool, error\) or \(<value>, bool, error\)`,
		},
		{
			"only an error", func(contexttest.Context) error { return nil },
			`poke function .*func\d+ has 1 return values, must be`,
		},
		{
			"four results", func(contexttest.Context) (int, bool, int, error) { return 0, false, 0, nil },
			`has 4 return values, must be`,
		},
		{
			"a value and an error", func(contexttest.Context) (string, error) { return "", nil },
			`returns \(string, error\), which is not a poke; return the done flag first as \(bool, error\), ` +
				`or after the value as \(<value>, bool, error\)$`,
		},
		{
			"a named bool first", func(contexttest.Context) (pokeNamedBool, error) { return false, nil },
			`returns \(bundle\.pokeNamedBool, error\), which is not a poke`,
		},
		{
			"a done flag that is not a bool", func(contexttest.Context) (string, int, error) { return "", 0, nil },
			`returns int where the done flag goes, which is not a bool$`,
		},
		{
			"a named bool done flag", func(contexttest.Context) (string, pokeNamedBool, error) { return "", false, nil },
			`returns bundle\.pokeNamedBool where the done flag goes, which is not a bool$`,
		},
		{
			"a func value", func(contexttest.Context) (func(), bool, error) { return nil, false, nil },
			`expected poke function .*func\d+ value to return valid type but found: func$`,
		},
		{
			"a chan value", func(contexttest.Context) (chan int, bool, error) { return nil, false, nil },
			`value to return valid type but found: chan$`,
		},
		{
			"a concrete error", func(contexttest.Context) (bool, *pokeStructError) { return false, nil },
			`must declare its last result as error, not \*bundle\.pokeStructError$`,
		},
		{
			"an interface that embeds error", func(contexttest.Context) (bool, pokeCodedError) { return false, nil },
			`must declare its last result as error, not bundle\.pokeCodedError$`,
		},
		{
			"a last result that is not an error", func(contexttest.Context) (string, bool, int) { return "", false, 0 },
			`must declare its last result as error, not int$`,
		},
		{
			"variadic", func(contexttest.Context, ...string) (bool, error) { return false, nil },
			`is variadic; declare the last parameter as \[\]T instead of \.\.\.T$`,
		},
		{
			"no Context", func() (bool, error) { return false, nil },
			`takes no parameters, but the first parameter must be airflow.Context`,
		},
	}
	for _, tt := range tests {
		for name, build := range map[string]func(any) (*SensorFunction, error){
			"positional": NewPositionalSensorFunction, "by name": NewSensorFunction,
		} {
			t.Run(tt.name+"/"+name, func(t *testing.T) {
				_, err := build(tt.fn)

				require.Error(t, err)
				assert.Regexp(t, tt.want, err.Error())
			})
		}
	}
}

func TestAValidPokeIsAccepted(t *testing.T) {
	for name, fn := range map[string]any{
		"done flag":    func(contexttest.Context) (bool, error) { return true, nil },
		"string":       func(contexttest.Context) (string, bool, error) { return "", true, nil },
		"pointer":      func(contexttest.Context) (*int, bool, error) { return nil, true, nil },
		"slice":        func(contexttest.Context) ([]string, bool, error) { return nil, true, nil },
		"with inputs":  func(_ contexttest.Context, _ string, _ int) (bool, error) { return true, nil },
		"any":          func(contexttest.Context) (any, bool, error) { return nil, true, nil },
		"struct value": func(contexttest.Context) (struct{ A int }, bool, error) { return struct{ A int }{}, true, nil },
	} {
		t.Run(name, func(t *testing.T) {
			task, err := NewPositionalSensorFunction(fn)

			require.NoError(t, err)
			assert.Equal(t, SensorSettings{}, task.Settings())
		})
	}
}

func TestWithSettingsCopiesAndKeepsThePlan(t *testing.T) {
	task, err := NewPositionalSensorFunction(
		func(contexttest.Context) (bool, error) { return true, nil },
	)
	require.NoError(t, err)

	with := task.WithSettings(SensorSettings{PokeInterval: seconds(3)})

	assert.Equal(t, SensorSettings{}, task.Settings(), "the original is unchanged")
	assert.Equal(t, 3.0, *with.Settings().PokeInterval)
	assert.Same(t, task.plan, with.plan)
}

func runSensor(
	t *testing.T, fn any, settings SensorSettings, args []binding.Arg,
) (*recordingClient, error) {
	t.Helper()
	task, err := NewPositionalSensorFunction(fn)
	require.NoError(t, err)
	client := &recordingClient{}
	err = task.WithSettings(settings).Execute(
		withRecording(t, client), discardLogger(), args, NoExecutionTimeout,
	)
	return client, err
}

var fastPokes = SensorSettings{PokeInterval: seconds(0.001), Timeout: seconds(30)}

// TestTheSensorPushesWhatPythonPushes is the truth table of Python's PokeReturnValue, run through
// the sensor's own nil rule: a done poke with no value, a nil pointer or a nil interface pushes
// nothing, and any other value pushes, a zero or an empty one included.
func TestTheSensorPushesWhatPythonPushes(t *testing.T) {
	tests := []struct {
		name string
		fn   any
		want []string
	}{
		{"a done flag", func(contexttest.Context) (bool, error) { return true, nil }, nil},
		{
			"a nil pointer",
			func(contexttest.Context) (*int, bool, error) { return nil, true, nil },
			nil,
		},
		{
			"a nil interface",
			func(contexttest.Context) (any, bool, error) { return nil, true, nil },
			nil,
		},
		{
			"an interface holding a nil pointer",
			func(contexttest.Context) (any, bool, error) { return (*int)(nil), true, nil }, nil,
		},
		{
			"a value that is not done is dropped",
			func(contexttest.Context) (string, bool, error) { return "x", false, errors.New("never") }, nil,
		},
		{
			"zero",
			func(contexttest.Context) (int, bool, error) { return 0, true, nil },
			[]string{"PushXCom decide return_value 0"},
		},
		{
			"empty string",
			func(contexttest.Context) (string, bool, error) { return "", true, nil },
			[]string{"PushXCom decide return_value "},
		},
		{
			"false",
			func(contexttest.Context) (bool, bool, error) { return false, true, nil },
			[]string{"PushXCom decide return_value false"},
		},
		{
			"an empty slice",
			func(contexttest.Context) ([]int, bool, error) { return []int{}, true, nil },
			[]string{"PushXCom decide return_value []"},
		},
		{
			"a nil slice",
			func(contexttest.Context) ([]int, bool, error) { return nil, true, nil },
			[]string{"PushXCom decide return_value []"},
		},
		{
			"a nil map",
			func(contexttest.Context) (map[string]int, bool, error) { return nil, true, nil },
			[]string{"PushXCom decide return_value map[]"},
		},
		{
			"a string",
			func(contexttest.Context) (string, bool, error) { return "found", true, nil },
			[]string{"PushXCom decide return_value found"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.name == "a value that is not done is dropped" {
				calls := 0
				tt.fn = func(contexttest.Context) (string, bool, error) {
					calls++
					return "x", calls == 2, nil
				}
				tt.want = []string{"PushXCom decide return_value x"}
			}

			client, err := runSensor(t, tt.fn, fastPokes, nil)

			require.NoError(t, err)
			assert.Equal(t, tt.want, client.calls)
		})
	}
}

// TestAnOrdinaryTaskStillPushesATypedNil pins the asymmetry: only the sensor treats nil as no value.
func TestAnOrdinaryTaskStillPushesATypedNil(t *testing.T) {
	task, err := NewPositionalTaskFunction(
		func(contexttest.Context) (*int, error) { return nil, nil },
	)
	require.NoError(t, err)
	client := &recordingClient{}

	require.NoError(t, runTask(task, client, true, false))

	assert.Equal(t, []string{"PushXCom decide return_value <nil>"}, client.calls)
}

func TestTheArgumentsAreResolvedOnceForAllThePokes(t *testing.T) {
	calls := 0
	var seen []string
	fn := func(_ contexttest.Context, upstream string) (bool, error) {
		calls++
		seen = append(seen, upstream)
		return calls == 4, nil
	}

	client, err := runSensor(t, fn, fastPokes,
		[]binding.Arg{binding.XComArg{Kind: "xcom", Name: "arg0", TaskID: "up"}})

	require.NoError(t, err)
	assert.Equal(t, []string{"GetXCom up return_value"}, client.calls, "one read for four pokes")
	assert.Equal(t, []string{"upstream", "upstream", "upstream", "upstream"}, seen)
}

func TestAPokeErrorFailsTheTaskAndPushesNothing(t *testing.T) {
	client, err := runSensor(t, func(contexttest.Context) (string, bool, error) {
		return "v", true, errors.New("the poke broke")
	}, fastPokes, nil)

	assert.EqualError(t, err, "the poke broke")
	assert.Empty(t, client.calls)
}

func TestTheSettingsReachTheLoop(t *testing.T) {
	calls := 0
	_, err := runSensor(t, func(contexttest.Context) (bool, error) {
		calls++
		return false, nil
	}, SensorSettings{PokeInterval: seconds(0.001), Timeout: seconds(0.01)}, nil)

	var failure *SensorFailure
	require.ErrorAs(t, err, &failure)
	assert.Contains(t, err.Error(), "seconds exceeds the specified timeout of 0.01.")
	assert.Greater(t, calls, 1)
}

func TestASoftFailSensorSkipsOnItsTimeout(t *testing.T) {
	_, err := runSensor(
		t,
		func(contexttest.Context) (bool, error) { return false, nil },
		SensorSettings{
			PokeInterval: seconds(0.001),
			Timeout:      seconds(0.01),
			SoftFail:     flag(true),
		},
		nil,
	)

	assert.ErrorIs(t, err, sdk.SkipTask)
}

func TestTheDefaultTimeoutComesFromTheEnvironmentOfTheRun(t *testing.T) {
	task, err := NewPositionalSensorFunction(
		func(contexttest.Context) (bool, error) { return false, nil },
	)
	require.NoError(t, err)
	task = task.WithSettings(SensorSettings{PokeInterval: seconds(0.001)})
	client := &recordingClient{}
	ctx := WithSensorRun(withRecording(t, client), SensorRun{Getenv: envOf("0.01")})

	err = task.Execute(ctx, discardLogger(), nil, NoExecutionTimeout)

	assert.ErrorContains(t, err, "exceeds the specified timeout of 0.01.")
}

func TestABadDefaultTimeoutFailsTheTaskWithoutARetryBeforeAnyPoke(t *testing.T) {
	polled := false
	task, err := NewPositionalSensorFunction(func(contexttest.Context) (bool, error) {
		polled = true
		return true, nil
	})
	require.NoError(t, err)
	ctx := WithSensorRun(withRecording(t, &recordingClient{}), SensorRun{Getenv: envOf("abc")})

	err = task.Execute(ctx, discardLogger(), nil, NoExecutionTimeout)

	var failure *SensorFailure
	require.ErrorAs(t, err, &failure)
	assert.EqualError(t, err,
		`AIRFLOW__SENSORS__DEFAULT_TIMEOUT is "abc", which is not a non-negative number of seconds`)
	assert.False(t, polled)
}

func TestTheMergedFlagsOfTheLayersFailTheTask(t *testing.T) {
	_, err := runSensor(t, func(contexttest.Context) (bool, error) { return true, nil },
		SensorSettings{SoftFail: flag(true), NeverFail: flag(true)}, nil)

	assert.ErrorAs(t, err, new(*SensorFailure))
}

func TestAReschedulingSensorEndsTheRunWithARescheduleRequest(t *testing.T) {
	calls := 0
	client, err := runSensor(t, func(contexttest.Context) (string, bool, error) {
		calls++
		return "never", false, nil
	}, SensorSettings{Mode: word("reschedule"), PokeInterval: seconds(7)}, nil)

	var request *RescheduleRequest
	require.ErrorAs(t, err, &request)
	assert.Equal(t, 1, calls)
	assert.Empty(t, client.calls)
}

func TestTheSensorNeedsAClient(t *testing.T) {
	task, err := NewPositionalSensorFunction(
		func(contexttest.Context) (bool, error) { return true, nil },
	)
	require.NoError(t, err)

	err = task.Execute(context.Background(), discardLogger(), nil, NoExecutionTimeout)

	assert.ErrorContains(t, err, "coordinator SDK client is missing")
}

func TestASensorFunctionIsAnOperatorWithNoHooks(t *testing.T) {
	task, err := NewPositionalSensorFunction(
		func(contexttest.Context) (bool, error) { return true, nil },
	)
	require.NoError(t, err)

	operator, err := task.NewOperator()

	require.NoError(t, err)
	for _, hook := range []any{operator} {
		_, isKiller := hook.(Killer)
		_, isPre := hook.(PreExecuter)
		_, isPost := hook.(PostExecuter)
		_, isRenderer := hook.(Renderer)
		_, isDecider := hook.(Decider)
		assert.False(
			t,
			isKiller || isPre || isPost || isRenderer || isDecider,
			fmt.Sprintf("%T", hook),
		)
	}
	got, ok := OperatorTaskOf(task)
	assert.True(t, ok)
	assert.Same(t, task, got)
}

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func withRecording(t *testing.T, client *recordingClient) context.Context {
	t.Helper()
	// The deadline ends a sensor that lost its settings or its timeout within seconds, with the
	// cause as the error, so a regression is a failed assertion and not a test that runs for minutes.
	base, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	ctx := context.WithValue(
		base,
		sdkcontext.SdkClientContextKey,
		sdk.Client(client),
	)
	return context.WithValue(ctx, sdkcontext.RuntimeContextKey, sdk.NewTIRunContext(
		context.Background(),
		sdk.TaskInstance{DagID: "dag1", RunID: "run1", TaskID: "decide"},
		sdk.DagRun{DagID: "dag1", RunID: "run1"},
	))
}

func TestASensorRunWithNoGetenvReadsNoEnvironment(t *testing.T) {
	t.Setenv("AIRFLOW__SENSORS__DEFAULT_TIMEOUT", "abc")
	polled := false
	task, err := NewPositionalSensorFunction(func(contexttest.Context) (bool, error) {
		polled = true
		return true, nil
	})
	require.NoError(t, err)

	err = task.Execute(
		withRecording(t, &recordingClient{}),
		discardLogger(),
		nil,
		NoExecutionTimeout,
	)

	require.NoError(t, err, "the runtime passes the environment, and a context without it has none")
	assert.True(t, polled)
}

// TestANilOrEmptyCollectionIsPushedAsAnEmptyOne pins the value, which the recorded text cannot: a
// nil slice or map is Go's empty one, as for a task function.
func TestANilOrEmptyCollectionIsPushedAsAnEmptyOne(t *testing.T) {
	client, err := runSensor(
		t,
		func(contexttest.Context) ([]int, bool, error) { return nil, true, nil },
		fastPokes,
		nil,
	)
	require.NoError(t, err)
	assert.Equal(t, []int{}, client.values["return_value"])

	client, err = runSensor(
		t,
		func(contexttest.Context) (map[string]int, bool, error) { return nil, true, nil },
		fastPokes,
		nil,
	)
	require.NoError(t, err)
	assert.Equal(t, map[string]int{}, client.values["return_value"])
}
