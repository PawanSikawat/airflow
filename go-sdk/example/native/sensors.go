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

package main

import (
	"errors"
	"strconv"
	"time"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/provider"
	"github.com/apache/airflow/go-sdk/sdk"
)

func ptr[T any](v T) *T { return &v }

// The sensors below wait for a Variable that armFlag sets for the Dag run, so each Dag run has its
// own flag and a rerun does not see the flag of an earlier one.
func flagKey(actx airflow.Context) string { return "go_sensors_flag_" + actx.DagRun().RunID }

// counterKey is the Variable that counts the pokes of one sensor in one Dag run.
func counterKey(actx airflow.Context, name string) string {
	return "go_sensors_" + name + "_" + actx.DagRun().RunID
}

// flagIsSet reads the flag. A Variable that is not there yet is a flag that is not set.
func flagIsSet(actx airflow.Context) (bool, error) {
	_, err := actx.Client().GetVariable(actx, flagKey(actx))
	if errors.Is(err, sdk.VariableNotFound) {
		return false, nil
	}
	return err == nil, err
}

// bump adds one to the counter of a sensor and returns the new count. A Variable is the only state
// that survives from one run of a sensor in reschedule mode to the next.
func bump(actx airflow.Context, name string) (int, error) {
	key := counterKey(actx, name)
	count := 0
	value, err := actx.Client().GetVariable(actx, key)
	switch {
	case errors.Is(err, sdk.VariableNotFound):
	case err != nil:
		return 0, err
	default:
		if count, err = strconv.Atoi(value); err != nil {
			return 0, err
		}
	}
	count++
	return count, actx.Client().SetVariable(actx, key, strconv.Itoa(count), "")
}

// armFlag sets the flag after a pause, which the sensors that wait for it outlast.
func armFlag(actx airflow.Context) error {
	select {
	case <-time.After(12 * time.Second):
	case <-actx.Done():
		return actx.Err()
	}
	return actx.Client().SetVariable(actx, flagKey(actx), "armed", "set by arm_flag")
}

// waitForFlag is done once the flag is set, with a value that a task after it reads.
func waitForFlag(actx airflow.Context) (string, bool, error) {
	set, err := flagIsSet(actx)
	return "flag was set", set, err
}

// failsUntilFlag fails while the flag is not set, which a sensor with SilentFail survives.
func failsUntilFlag(actx airflow.Context) (string, bool, error) {
	set, err := flagIsSet(actx)
	if err != nil {
		return "", false, err
	}
	if !set {
		return "", false, errors.New("the flag is not set, and this poke says so with an error")
	}
	return "flag was set", true, nil
}

func neverDone(airflow.Context) (bool, error) { return false, nil }

func alwaysFails(airflow.Context) (bool, error) {
	return false, errors.New("the lookup failed")
}

// failsInTheFirstTry is not done twice, fails once, and then is never done again. With a retry and
// a timeout, it shows that the retry starts the timeout again.
func failsInTheFirstTry(actx airflow.Context) (bool, error) {
	count, err := bump(actx, "restarts_clock")
	if err != nil {
		return false, err
	}
	if actx.TaskInstance().TryNumber == 1 && count >= 3 {
		return false, errors.New("the first try fails on its third poke")
	}
	return false, nil
}

func useValue(actx airflow.Context, value string) (string, error) {
	actx.Logger().InfoContext(actx, "The sensor said", "value", value)
	return value, nil
}

func finishSensors(airflow.Context) error { return nil }

// newSensorsDag has a sensor for each setting and outcome: poke and reschedule mode, an exponential
// backoff, a timeout that fails without a retry and one that skips, a poke that fails with and
// without NeverFail and SilentFail, and a retry that starts the timeout again. Every sensor ends
// before finish, which runs whatever happened.
func newSensorsDag() *airflow.DagRef {
	dag := airflow.Dag("go_sensors", airflow.DagSpec{
		Queue: "golang",
		Tags:  []string{"go", "native", "sensors"},
	})
	// A short delay keeps the run fast.
	retryDelay := 5 * time.Second
	finish := dag.Task(
		finishSensors,
		airflow.TaskSpec{TaskID: "finish", TriggerRule: airflow.TriggerRuleAllDone},
	)

	dag.Task(armFlag, airflow.TaskSpec{TaskID: "arm_flag"}).Before(finish)
	poke := dag.Sensor(waitForFlag, airflow.TaskSpec{TaskID: "wait_poke"},
		airflow.SensorSpec{PokeInterval: ptr(2 * time.Second), Timeout: ptr(2 * time.Minute)})
	poke.Before(finish)
	dag.Task(useValue, airflow.Inputs(poke), airflow.TaskSpec{TaskID: "use_value"}).Before(finish)

	dag.Sensor(waitForFlag, airflow.TaskSpec{TaskID: "wait_reschedule"}, airflow.SensorSpec{
		Mode: ptr(airflow.SensorModeReschedule), PokeInterval: ptr(5 * time.Second),
		Timeout: ptr(2 * time.Minute),
	}).Before(finish)
	dag.Sensor(waitForFlag, airflow.TaskSpec{TaskID: "wait_backoff"}, airflow.SensorSpec{
		PokeInterval: ptr(time.Second), MaxWait: ptr(3 * time.Second),
		ExponentialBackoff: ptr(true), Timeout: ptr(2 * time.Minute),
	}).Before(finish)
	dag.Sensor(failsUntilFlag, airflow.TaskSpec{TaskID: "wait_silent"}, airflow.SensorSpec{
		PokeInterval: ptr(2 * time.Second), SilentFail: ptr(true), Timeout: ptr(2 * time.Minute),
	}).Before(finish)

	// A sensor that times out fails without a retry, whatever its retries are.
	dag.Sensor(neverDone, airflow.TaskSpec{
		TaskID: "times_out", Retries: 2, RetryDelay: &retryDelay,
	}, airflow.SensorSpec{PokeInterval: ptr(2 * time.Second), Timeout: ptr(8 * time.Second)}).Before(finish)
	dag.Sensor(neverDone, airflow.TaskSpec{TaskID: "times_out_soft"}, airflow.SensorSpec{
		Mode: ptr(airflow.SensorModeReschedule), PokeInterval: ptr(2 * time.Second),
		Timeout: ptr(6 * time.Second), SoftFail: ptr(true),
	}).Before(finish)
	dag.Sensor(alwaysFails, airflow.TaskSpec{TaskID: "broken_never_fail"}, airflow.SensorSpec{
		PokeInterval: ptr(time.Second), NeverFail: ptr(true),
	}).Before(finish)
	// A poke error with no flag is an ordinary failure, so the retry applies.
	dag.Sensor(alwaysFails, airflow.TaskSpec{
		TaskID: "broken_retries", Retries: 1, RetryDelay: &retryDelay,
	}, airflow.SensorSpec{PokeInterval: ptr(time.Second)}).Before(finish)
	dag.Sensor(failsInTheFirstTry, airflow.TaskSpec{
		TaskID: "restarts_clock", Retries: 1, RetryDelay: &retryDelay,
	}, airflow.SensorSpec{
		Mode: ptr(airflow.SensorModeReschedule), PokeInterval: ptr(5 * time.Second),
		Timeout: ptr(20 * time.Second),
	}).Before(finish)
	return dag
}

// newSensorsDefaultTimeoutDag has a sensor that sets no timeout, so it ends at
// [sensors] default_timeout, which the e2e stack sets to 300 seconds.
func newSensorsDefaultTimeoutDag() *airflow.DagRef {
	dag := airflow.Dag("go_sensors_default_timeout", airflow.DagSpec{
		Queue: "golang",
		Tags:  []string{"go", "native", "sensors"},
	})
	dag.Sensor(neverDone, airflow.TaskSpec{TaskID: "no_timeout"}, airflow.SensorSpec{
		Mode: ptr(airflow.SensorModeReschedule), PokeInterval: ptr(30 * time.Second),
	})
	return dag
}

// classSensorArgs are the arguments of the class sensors. A Templated field is rendered by Airflow before
// the sensor pokes.
type classSensorArgs struct {
	Name airflow.Templated[string] `airflow:"name,required"`
}

// foundPoker is done at its first poke with a value, as a provider sensor is when what it waits for is
// already there.
type foundPoker struct{}

func (foundPoker) Poke(actx airflow.Context, args classSensorArgs) (string, bool, error) {
	actx.Logger().InfoContext(actx, "Poked", "name", args.Name.Value())
	return "found " + args.Name.Value(), true, nil
}

// nilPoker is done at its first poke with a nil value, which a sensor does not push.
type nilPoker struct{}

func (nilPoker) Poke(airflow.Context, classSensorArgs) (*string, bool, error) {
	return nil, true, nil
}

// The class sensors are operators whose Execute is the poke loop. They run with Python's defaults, so
// each is done at its first poke.
var (
	newFoundSensor = provider.Define(
		provider.Meta{Module: "go_native.sensors", ClassName: "FoundSensor"},
		func() airflow.Operator[classSensorArgs, string] {
			return &airflow.BaseSensor[classSensorArgs, string]{Poker: foundPoker{}}
		},
	)
	newNilSensor = provider.Define(
		provider.Meta{Module: "go_native.sensors", ClassName: "NilSensor"},
		func() airflow.Operator[classSensorArgs, *string] {
			return &airflow.BaseSensor[classSensorArgs, *string]{Poker: nilPoker{}}
		},
	)
)

// newSensorsClassDag has a sensor that is an airflow.BaseSensor, with a rendered argument. One is done
// with a value, which it pushes, and one with a nil value, which it does not.
func newSensorsClassDag() *airflow.DagRef {
	dag := airflow.Dag("go_sensors_class", airflow.DagSpec{
		Queue: "golang",
		Tags:  []string{"go", "native", "sensors"},
	})
	dag.Task(newFoundSensor(classSensorArgs{Name: airflow.Of("orders-{{ ds }}")}),
		airflow.TaskSpec{TaskID: "class_sensor"})
	dag.Task(newNilSensor(classSensorArgs{Name: airflow.Of("nothing")}),
		airflow.TaskSpec{TaskID: "class_sensor_nil"})
	return dag
}
