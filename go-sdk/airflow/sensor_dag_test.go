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

package airflow

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/fakesupervisor"
	"github.com/apache/airflow/go-sdk/pkg/execution"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
)

func waitForFile(Context) (bool, error)               { return true, nil }
func waitForRows(Context, string) (int, bool, error)  { return 3, true, nil }
func tallyRows(Context, int) error                    { return nil }
func waitForInput(Context, string, int) (bool, error) { return true, nil }
func waitForReport(Context) (string, bool, error)     { return "report", true, nil }

func sensorKeysOf(task map[string]any) map[string]any {
	keys := map[string]any{}
	for _, key := range []string{"_is_sensor", "reschedule", "ui_color"} {
		if v, ok := task[key]; ok {
			keys[key] = v
		}
	}
	return keys
}

func TestASensorIsATaskNamedAfterItsPoke(t *testing.T) {
	dag := Dag("d")
	byName := dag.Sensor(waitForFile)
	byID := dag.Sensor(waitForRows, TaskSpec{TaskID: "rows"}, Inputs(Literal("x")))
	dag.Task(tallyRows, Inputs(byID))

	out := serializedDag(t, dag)
	assert.Equal(t, "waitForFile", serializedTask(t, out, "waitForFile")["task_id"])
	assert.Equal(t, "rows", serializedTask(t, out, "rows")["task_id"])
	assert.Equal(t, "waitForFile", byName.taskID)
	assert.Equal(t, []any{"tallyRows"}, serializedTask(t, out, "rows")["downstream_task_ids"])
}

func TestASensorInAGroupTakesTheGroupPrefix(t *testing.T) {
	dag := Dag("d")
	group := dag.TaskGroup("waiting")
	group.Sensor(waitForFile, SensorSpec{Mode: ptr(SensorModeReschedule)})

	out := serializedDag(t, dag)
	task := serializedTask(t, out, "waiting.waitForFile")
	assert.Equal(
		t,
		map[string]any{"_is_sensor": true, "reschedule": true, "ui_color": "#e6f1f2"},
		sensorKeysOf(task),
	)
}

func TestASensorTakesInputsAndGivesItsValue(t *testing.T) {
	dag := Dag("d")
	upstream := dag.Task(func(Context) (string, error) { return "k", nil }, TaskSpec{TaskID: "up"})
	rows := dag.Sensor(waitForRows, Inputs(upstream))
	dag.Task(tallyRows, Inputs(rows))

	out := serializedDag(t, dag)
	assert.Equal(t, []any{map[string]any{"name": "arg0", "kind": "xcom", "task_id": "up"}},
		serializedTask(t, out, "waitForRows")["_arg_bindings"])
}

func TestTheValueOfASensorIsTypedLikeATasksResult(t *testing.T) {
	dag := Dag("d")
	rows := dag.Sensor(waitForRows, Inputs(Literal("x")))

	assert.Panics(t, func() { dag.Task(func(Context, string) error { return nil }, Inputs(rows)) },
		"an int result cannot fill a string parameter")
}

func TestASensorWithNoValueHasNoResultToUse(t *testing.T) {
	dag := Dag("d")
	done := dag.Sensor(waitForFile)

	msg := panicMessage(t, func() { dag.Task(tallyRows, Inputs(done)) })

	assert.Contains(t, msg, `from task "waitForFile", but that task returns only an error`)
}

func TestASensorIsOrderedWithBeforeAndAfter(t *testing.T) {
	dag := Dag("d")
	first := dag.Task(finish)
	sensor := dag.Sensor(waitForFile)
	last := dag.Task(inspectCluster)
	sensor.After(first)
	sensor.Before(last)

	out := serializedDag(t, dag)
	assert.Equal(t, []any{"waitForFile"}, serializedTask(t, out, "finish")["downstream_task_ids"])
	assert.Equal(
		t,
		[]any{"inspectCluster"},
		serializedTask(t, out, "waitForFile")["downstream_task_ids"],
	)
}

func TestASensorSpecIsReadWhereverItStandsAmongTheOptions(t *testing.T) {
	spec := SensorSpec{Mode: ptr(SensorModeReschedule)}
	orders := map[string][]TaskOption{
		"spec first":      {spec, TaskSpec{TaskID: "a"}, Inputs(Literal("x"), Literal(1))},
		"spec last":       {TaskSpec{TaskID: "a"}, Inputs(Literal("x"), Literal(1)), spec},
		"spec middle":     {Inputs(Literal("x"), Literal(1)), spec, TaskSpec{TaskID: "a"}},
		"by pointer":      {&spec, TaskSpec{TaskID: "a"}, Inputs(Literal("x"), Literal(1))},
		"a task spec ptr": {&TaskSpec{TaskID: "a"}, spec, Inputs(Literal("x"), Literal(1))},
	}
	for name, opts := range orders {
		t.Run(name, func(t *testing.T) {
			dag := Dag("d")
			dag.Sensor(waitForInput, opts...)

			task := serializedTask(t, serializedDag(t, dag), "a")
			assert.Equal(t, true, task["reschedule"])
		})
	}
}

func TestSensorOptionsThatAreWrong(t *testing.T) {
	var nilSpec *SensorSpec
	tests := []struct {
		name string
		opts []TaskOption
		want string
	}{
		{
			"a nil pointer",
			[]TaskOption{nilSpec},
			`airflow.DagRef.Sensor: Dag "d": opts[0] is a nil *airflow.SensorSpec`,
		},
		{
			"two specs",
			[]TaskOption{SensorSpec{}, SensorSpec{}},
			`airflow.DagRef.Sensor: task "waitForFile" of Dag "d": got more than one airflow.SensorSpec; ` +
				`set all of the sensor's settings in one SensorSpec`,
		},
		{
			"a negative poke interval",
			[]TaskOption{SensorSpec{PokeInterval: ptr(-time.Second)}},
			`airflow.DagRef.Sensor: task "waitForFile" of Dag "d": airflow.SensorSpec.PokeInterval is -1s, ` +
				`which is negative; set a duration of zero or more`,
		},
		{
			"a negative timeout",
			[]TaskOption{SensorSpec{Timeout: ptr(-time.Second)}},
			`airflow.SensorSpec.Timeout is -1s, which is negative; set a duration of zero or more`,
		},
		{
			"a negative max wait",
			[]TaskOption{SensorSpec{MaxWait: ptr(-time.Second)}},
			`airflow.SensorSpec.MaxWait is -1s, which is negative; set a duration of zero or more`,
		},
		{
			"an unknown mode",
			[]TaskOption{SensorSpec{Mode: ptr(SensorMode("x"))}},
			`airflow.SensorSpec.Mode is "x", which is neither airflow.SensorModePoke nor airflow.SensorModeReschedule`,
		},
		{
			"both flags",
			[]TaskOption{SensorSpec{SoftFail: ptr(true), NeverFail: ptr(true)}},
			`airflow.SensorSpec sets SoftFail and NeverFail to true, which are mutually exclusive; set only one`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dag := Dag("d")

			msg := panicMessage(t, func() { dag.Sensor(waitForFile, tt.opts...) })

			assert.Contains(t, msg, tt.want)
		})
	}
}

func TestASpecThatPythonAcceptsIsAcceptedAtTheEdges(t *testing.T) {
	dag := Dag("d")

	assert.NotPanics(t, func() {
		dag.Sensor(waitForFile, SensorSpec{
			PokeInterval: ptr(
				time.Duration(0),
			), Timeout: ptr(time.Duration(0)), MaxWait: ptr(time.Duration(0)),
			SoftFail: ptr(
				true,
			), NeverFail: ptr(false), SilentFail: ptr(true), ExponentialBackoff: ptr(true),
		})
	})
}

func pickASensorCase(Context) (*TaskRef, error) { return nil, nil }

func TestOnlyASensorTakesASensorSpec(t *testing.T) {
	spec := SensorSpec{}
	dag := Dag("d")
	group := dag.TaskGroup("g")
	cases := map[string]func(){
		"airflow.DagRef.Task":           func() { dag.Task(finish, spec) },
		"airflow.DagRef.MappedTask":     func() { dag.MappedTask(tallyRows, spec, Inputs(Expand(Literal([]any{1})))) },
		"airflow.DagRef.Setup":          func() { dag.Setup(finish, spec) },
		"airflow.DagRef.Teardown":       func() { dag.Teardown(finish, spec) },
		"airflow.DagRef.If":             func() { dag.If(isReady, spec) },
		"airflow.TaskGroupRef.Task":     func() { group.Task(finish, spec) },
		"airflow.TaskGroupRef.Setup":    func() { group.Setup(finish, spec) },
		"airflow.TaskGroupRef.Teardown": func() { group.Teardown(finish, spec) },
		"airflow.TaskGroupRef.If":       func() { group.If(isReady, spec) },
		"airflow.DagRef.Switch":         func() { dag.Switch(pickASensorCase, spec) },
		"airflow.TaskGroupRef.Switch":   func() { group.Switch(pickASensorCase, spec) },
		"airflow.TaskGroupRef.MappedTask": func() {
			group.MappedTask(tallyRows, spec, Inputs(Expand(Literal([]any{1}))))
		},
	}
	for method, call := range cases {
		t.Run(method, func(t *testing.T) {
			msg := panicMessage(t, call)

			hint := "airflow.DagRef.Sensor"
			if strings.HasPrefix(method, "airflow.TaskGroupRef.") {
				hint = "airflow.TaskGroupRef.Sensor"
			}
			assert.Contains(t, msg, method+": task ")
			assert.Contains(t, msg, "is not a sensor, so it takes no airflow.SensorSpec; "+
				"add the task with "+hint)
		})
	}
}

func TestASensorFuncOnlyGoesToTaskHandler(t *testing.T) {
	sensor := Sensor(waitForFile, SensorSpec{})
	dag := Dag("d")
	group := dag.TaskGroup("g")
	const only = "fn is an airflow.SensorFunc, which only airflow.TaskHandler takes; "
	for method, c := range map[string]struct {
		call func()
		want string
	}{
		"airflow.DagRef.Task": {
			func() { dag.Task(sensor) }, only + "add a sensor to a Dag with airflow.DagRef.Sensor",
		},
		"airflow.DagRef.Setup": {
			func() { dag.Setup(sensor) }, only + "add a sensor to a Dag with airflow.DagRef.Sensor",
		},
		"airflow.DagRef.Teardown": {
			func() { dag.Teardown(sensor) }, only + "add a sensor to a Dag with airflow.DagRef.Sensor",
		},
		"airflow.DagRef.MappedTask": {
			func() { dag.MappedTask(sensor) }, only + "add a sensor to a Dag with airflow.DagRef.Sensor",
		},
		"airflow.DagRef.If": {
			func() { dag.If(sensor) }, only + "add a sensor to a Dag with airflow.DagRef.Sensor",
		},
		"airflow.DagRef.Switch": {
			func() { dag.Switch(sensor) }, only + "add a sensor to a Dag with airflow.DagRef.Sensor",
		},
		"airflow.TaskGroupRef.Task": {
			func() { group.Task(sensor) }, only + "add a sensor to a Dag with airflow.TaskGroupRef.Sensor",
		},
		// The method that adds a sensor already takes the poke function, so the hint says that.
		"airflow.DagRef.Sensor": {
			func() { dag.Sensor(sensor) }, "poke is an airflow.SensorFunc, which only airflow.TaskHandler takes; " +
				"pass the poke function itself",
		},
		"airflow.TaskGroupRef.Sensor": {
			func() { group.Sensor(sensor) }, "poke is an airflow.SensorFunc, which only airflow.TaskHandler takes; " +
				"pass the poke function itself",
		},
	} {
		call, want := c.call, c.want
		t.Run(method, func(t *testing.T) {
			assert.Contains(
				t,
				panicMessage(t, call),
				method+`: Dag "d": `+want,
			)
		})
	}
}

func TestASensorCannotBeMapped(t *testing.T) {
	dag := Dag("d")
	src := dag.Task(func(Context) ([]string, error) { return nil, nil }, TaskSpec{TaskID: "src"})

	msg := panicMessage(t, func() { dag.Sensor(waitForInput, Inputs(Expand(src), Literal(1))) })

	assert.Equal(
		t,
		`airflow.DagRef.Sensor: task "waitForInput" of Dag "d" has an airflow.Expand among its `+
			"inputs, so it is a mapped task; a sensor cannot be mapped",
		msg,
	)
}

func TestAPokeThatIsNotAPokePanicsAtTheCall(t *testing.T) {
	var unassigned func(Context) (bool, error)
	dag := Dag("d")
	tests := []struct {
		name string
		poke any
		want string
	}{
		{"not a function", "x", "poke is string, not a function"},
		{"nil", nil, "poke is <nil>, not a function"},
		{"nil function", unassigned, "poke is a nil func(airflow.Context) (bool, error)"},
		{
			"a task function",
			finish,
			"has 1 return values, must be (bool, error) or (<value>, bool, error)",
		},
		{
			"a value and an error", func(Context) (string, error) { return "", nil },
			"returns (string, error), which is not a poke; return the done flag first as (bool, error), " +
				"or after the value as (<value>, bool, error)",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dagMsg := panicMessage(t, func() { dag.Sensor(tt.poke, TaskSpec{TaskID: "s"}) })
			funcMsg := panicMessage(t, func() { Sensor(tt.poke, SensorSpec{}) })

			assert.Contains(t, dagMsg, `airflow.DagRef.Sensor: Dag "d": `)
			assert.Contains(t, dagMsg, tt.want)
			assert.Contains(t, funcMsg, "airflow.Sensor: ")
			assert.Contains(t, funcMsg, tt.want)
		})
	}
}

func TestSensorChecksItsSpecAtTheCall(t *testing.T) {
	msg := panicMessage(
		t,
		func() { Sensor(waitForFile, SensorSpec{PokeInterval: ptr(-time.Second)}) },
	)

	assert.Equal(t, "airflow.Sensor: airflow.SensorSpec.PokeInterval is -1s, which is negative; "+
		"set a duration of zero or more", msg)
}

func TestASensorCanBeALoopBodyTask(t *testing.T) {
	dag := Dag("d")
	group := dag.TaskGroup("poll")
	group.Sensor(waitForFile)
	group.Loop(3)

	out := serializedDag(t, dag)
	assert.Equal(t, true, serializedTask(t, out, "poll.waitForFile")["_is_sensor"])
}

func TestASensorCannotBeAddedOnceTheDagIsRegistered(t *testing.T) {
	dag := Dag("d")
	dag.Task(finish)
	Bundle().Register(dag)

	assert.Contains(
		t,
		panicMessage(t, func() { dag.Sensor(waitForFile) }),
		"has already been registered",
	)
}

// G: serialization.

func TestASensorWritesTheThreeKeysPythonWrites(t *testing.T) {
	dag := Dag("d")
	dag.Sensor(waitForFile, TaskSpec{TaskID: "default"})
	dag.Sensor(waitForFile, TaskSpec{TaskID: "poke"}, SensorSpec{Mode: ptr(SensorModePoke)})
	dag.Sensor(
		waitForFile,
		TaskSpec{TaskID: "resched"},
		SensorSpec{Mode: ptr(SensorModeReschedule)},
	)
	dag.Task(finish)

	out := serializedDag(t, dag)

	assert.Equal(t, map[string]any{"_is_sensor": true, "reschedule": false, "ui_color": "#e6f1f2"},
		sensorKeysOf(serializedTask(t, out, "default")))
	assert.Equal(t, map[string]any{"_is_sensor": true, "reschedule": false, "ui_color": "#e6f1f2"},
		sensorKeysOf(serializedTask(t, out, "poke")))
	assert.Equal(t, map[string]any{"_is_sensor": true, "reschedule": true, "ui_color": "#e6f1f2"},
		sensorKeysOf(serializedTask(t, out, "resched")))
	assert.Empty(
		t,
		sensorKeysOf(serializedTask(t, out, "finish")),
		"a task writes none of the three",
	)
}

// TestNoSettingIsEverWrittenAsAKey pins that Python writes none of the eight settings, for every
// field of a SensorSpec on its own and for all of them together.
func TestNoSettingIsEverWrittenAsAKey(t *testing.T) {
	specs := map[string]SensorSpec{
		"PokeInterval": {
			PokeInterval: ptr(5 * time.Second),
		}, "Timeout": {Timeout: ptr(time.Minute)},
		"MaxWait": {MaxWait: ptr(8 * time.Second)}, "Mode": {Mode: ptr(SensorModeReschedule)},
		"ExponentialBackoff": {ExponentialBackoff: ptr(true)}, "SoftFail": {SoftFail: ptr(true)},
		"NeverFail": {NeverFail: ptr(true)}, "SilentFail": {SilentFail: ptr(true)},
		"all": {
			PokeInterval: ptr(
				5 * time.Second,
			), Timeout: ptr(time.Minute), MaxWait: ptr(8 * time.Second),
			Mode: ptr(SensorModeReschedule), ExponentialBackoff: ptr(true), SoftFail: ptr(true),
			SilentFail: ptr(true),
		},
	}
	plain := func() map[string]any {
		dag := Dag("d")
		dag.Sensor(waitForFile)
		return serializedTask(t, serializedDag(t, dag), "waitForFile")
	}()
	for name, spec := range specs {
		t.Run(name, func(t *testing.T) {
			dag := Dag("d")
			dag.Sensor(waitForFile, spec)

			task := serializedTask(t, serializedDag(t, dag), "waitForFile")

			for _, key := range []string{
				"mode", "poke_interval", "timeout", "exponential_backoff", "max_wait",
				"soft_fail", "never_fail", "silent_fail",
			} {
				assert.NotContains(t, task, key)
			}
			delete(task, "reschedule")
			expected := map[string]any{}
			for k, v := range plain {
				expected[k] = v
			}
			delete(expected, "reschedule")
			assert.Equal(t, expected, task, "nothing else changes with the settings")
		})
	}
}

func TestASensorWritesTheTaskOptionsOfAnyTask(t *testing.T) {
	dag := Dag("d")
	dag.Sensor(
		waitForFile,
		TaskSpec{Retries: 2, ExecutionTimeout: 2 * time.Minute, RetryDelay: ptr(30 * time.Second)},
	)

	task := serializedTask(t, serializedDag(t, dag), "waitForFile")

	assert.EqualValues(t, 2, task["retries"])
	assert.EqualValues(t, 120, task["execution_timeout"])
	assert.EqualValues(t, 30, task["retry_delay"])
	assert.Equal(t, true, task["_is_sensor"])
	assert.Equal(t, true, task["is_stub"])
}

func TestASensorSerializesTheSameBytesEachTime(t *testing.T) {
	build := func() []byte {
		dag := Dag("d")
		dag.Sensor(waitForFile, SensorSpec{Mode: ptr(SensorModeReschedule), SoftFail: ptr(true)})
		dag.Sensor(waitForInput, TaskSpec{TaskID: "b"}, Inputs(Literal("x"), Literal(1)))
		Bundle().Register(dag)
		raw, err := json.Marshal(dag.serialize("/f", "f"))
		require.NoError(t, err)
		return raw
	}
	first := build()
	for range 20 {
		assert.Equal(t, string(first), string(build()))
	}
}

func TestASensorIsNeverWrittenAsNotASensor(t *testing.T) {
	dag := Dag("d")
	dag.Sensor(waitForFile, SensorSpec{Mode: ptr(SensorModePoke)})
	dag.Task(finish)

	raw, err := json.Marshal(serializedDag(t, dag)["tasks"])
	require.NoError(t, err)

	assert.NotContains(t, string(raw), `"_is_sensor":false`)
}

// H: the body of a stub task.

func TestASensorFuncIsATaskHandler(t *testing.T) {
	b := Bundle()
	require.NotPanics(t, func() {
		b.Register(TaskHandler("stub_dag", "wait_for_report", Sensor(waitForReport, SensorSpec{})))
	})
	assert.Panics(t, func() {
		b.Register(TaskHandler("stub_dag", "wait_for_report", Sensor(waitForReport, SensorSpec{})))
	}, "a second registration of the same task keeps the existing error")
}

func TestATaskHandlerRefusesAnEmptySensorFunc(t *testing.T) {
	msg := panicMessage(t, func() { TaskHandler("d", "t", SensorFunc{}) })

	assert.Equal(
		t,
		`airflow.TaskHandler("d", "t"): fn is an empty airflow.SensorFunc; make one with airflow.Sensor`,
		msg,
	)
}

func TestAStubSensorTakesItsArgumentsByName(t *testing.T) {
	var seen string
	b := Bundle()
	b.Register(TaskHandler("stub_sensor_dag", "wait", Sensor(
		func(_ Context, name string) (bool, error) { seen = name; return false, nil },
		SensorSpec{Mode: ptr(SensorModeReschedule), PokeInterval: ptr(7 * time.Second)},
	)))
	details := startupDetails("stub_sensor_dag", "wait", literalArg("name", "string", "orders"))

	// A stub sensor that lost its settings would sleep the default 60 seconds in poke mode. The deadline
	// ends it within seconds, so the failure is a plain assertion.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	result := runTask(ctx, b, discardLogger(), details)

	assert.Equal(t, "orders", seen)
	reschedule, ok := result.(genmodels.RescheduleTask)
	require.True(t, ok, "a stub sensor reschedules, got %T", result)
	assert.WithinDuration(
		t,
		time.Now().Add(7*time.Second),
		time.Time(reschedule.RescheduleDate),
		5*time.Second,
	)
}

// TestAStubSensorHasATimerOnlyWhenTheContextHasAnExecutionTimeout pins what the stub task of a Python
// Dag gets: the runtime asks the supervisor to time the task only when ti_context.execution_timeout
// says so, which the Python task does not set by default.
func TestAStubSensorHasATimerOnlyWhenTheContextHasAnExecutionTimeout(t *testing.T) {
	b := Bundle()
	b.Register(TaskHandler("stub_sensor_dag2", "wait", Sensor(waitForFile, SensorSpec{})))
	run := func(timeout float64) []map[string]any {
		details := startupDetails("stub_sensor_dag2", "wait")
		details.TIContext.ExecutionTimeout = timeout
		supervisor := &fakesupervisor.Supervisor{}

		result := execution.RunTask(
			context.Background(), &b.taskHandlers, details, supervisor.Comm(t), discardLogger(),
		)

		_, ok := result.(genmodels.SucceedTask)
		assert.True(t, ok, "got %T", result)
		return supervisor.Requests()
	}

	assert.Empty(t, run(0), "no timeout in the context, so no request to the supervisor")
	requests := run(30)
	require.Len(t, requests, 1)
	assert.Equal(t, "SetExecutionTimeout", requests[0]["type"])
}

func notYet(Context) (bool, error) { return false, nil }

// TestTheSettingsOfASensorAddedToADagReachItsRun pins that the SensorSpec given to DagRef.Sensor is
// what the runtime runs with, not only what the serializer reads.
func TestTheSettingsOfASensorAddedToADagReachItsRun(t *testing.T) {
	dag := Dag("sensor_run_dag")
	dag.Sensor(
		notYet,
		SensorSpec{Mode: ptr(SensorModeReschedule), PokeInterval: ptr(9 * time.Second)},
	)
	b := Bundle()
	b.Register(dag)

	comm := execution.NewCoordinatorComm(bytes.NewReader(nil), io.Discard, discardLogger())
	source := coordinatorSource{&b.taskHandlers, &b.dags}
	// A run that lost its settings would sleep the default 60 seconds in poke mode. The deadline ends
	// it within seconds, with the cause as the error, so the failure is a plain assertion.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	result := execution.RunTask(
		ctx,
		source,
		startupDetails("sensor_run_dag", "notYet"),
		comm,
		discardLogger(),
	)

	reschedule, ok := result.(genmodels.RescheduleTask)
	require.True(t, ok, "got %T", result)
	assert.WithinDuration(
		t,
		time.Now().Add(9*time.Second),
		time.Time(reschedule.RescheduleDate),
		5*time.Second,
	)
}

// TestASpecThatTheAuthorChangesAfterTheCallChangesNothing pins that the settings are copied: a flag
// that the author flips through the pointer it passed must not change the run, or slip past the
// check that SoftFail and NeverFail are not both true.
func TestASpecThatTheAuthorChangesAfterTheCallChangesNothing(t *testing.T) {
	soft, never, silent, backoff := true, false, false, false
	pokeInterval := time.Second
	spec := SensorSpec{
		SoftFail: &soft, NeverFail: &never, SilentFail: &silent, ExponentialBackoff: &backoff,
		PokeInterval: &pokeInterval,
	}
	dag := Dag("d")
	task := dag.Sensor(waitForFile, spec)

	never, silent, backoff = true, true, true
	pokeInterval = time.Hour

	settings := task.sensor
	require.NotNil(t, settings)
	assert.True(t, *settings.SoftFail)
	assert.False(t, *settings.NeverFail, "both flags true would have passed the check unseen")
	assert.False(t, *settings.SilentFail)
	assert.False(t, *settings.ExponentialBackoff)
	assert.Equal(t, 1.0, *settings.PokeInterval)
}
