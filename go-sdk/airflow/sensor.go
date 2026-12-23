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
	"context"
	"fmt"
	"reflect"
	"time"

	"github.com/apache/airflow/go-sdk/internal/bundle"
)

// SensorMode is how a sensor waits between pokes, as Python's mode does.
type SensorMode string

const (
	// SensorModePoke keeps the task running and its worker slot taken between pokes.
	SensorModePoke SensorMode = bundle.SensorModePoke
	// SensorModeReschedule ends the run after a poke that is not done, which frees the slot, and
	// Airflow runs the task again, as a new process, when the next poke is due.
	SensorModeReschedule SensorMode = bundle.SensorModeReschedule
)

// SensorSpec holds the settings of a sensor, with the names, defaults and meaning of the arguments
// of Python's BaseSensorOperator. A nil field is unset and takes Python's default. Pass one to
// [DagRef.Sensor] or [TaskGroupRef.Sensor] with the other options, or to airflow.Sensor.
//
// The settings are not part of the serialized Dag: Python does not serialize them either, and a
// sensor reads them when it runs. Only the mode, as reschedule, is written.
type SensorSpec struct {
	// PokeInterval is the time between pokes. The default is 60 seconds.
	PokeInterval *time.Duration
	// Timeout is how long the sensor may wait before it fails. In poke mode it counts from the
	// start of the run. In reschedule mode it counts from the first reschedule of the try, which
	// is the end of the try's first run, and a retry starts the count again. Unset, it is
	// [sensors] default_timeout, 7 days unless Airflow is configured otherwise. A sensor that
	// times out fails without a retry, whatever its retries are.
	Timeout *time.Duration
	// MaxWait caps the interval of an exponential backoff. Zero is no cap. It has no effect
	// without ExponentialBackoff.
	MaxWait *time.Duration
	// Mode is SensorModePoke, the default, or SensorModeReschedule.
	Mode *SensorMode
	// ExponentialBackoff makes the interval grow with each poke, with a jitter, as in Python.
	ExponentialBackoff *bool
	// SoftFail skips the task when the sensor times out, and when a poke returns a timeout
	// error, instead of failing it. It is exclusive with NeverFail.
	SoftFail *bool
	// NeverFail skips the task when a poke returns an error, and when it returns a timeout
	// error. It does not skip on the sensor's own timeout, which still fails.
	NeverFail *bool
	// SilentFail logs the error of a poke and counts the poke as not done.
	SilentFail *bool
}

// settings converts s to seconds, as the runtime keeps them.
func (s SensorSpec) settings() bundle.SensorSettings {
	seconds := func(d *time.Duration) *float64 {
		if d == nil {
			return nil
		}
		v := d.Seconds()
		return &v
	}
	settings := bundle.SensorSettings{
		PokeInterval:       seconds(s.PokeInterval),
		Timeout:            seconds(s.Timeout),
		MaxWait:            seconds(s.MaxWait),
		ExponentialBackoff: copyOf(s.ExponentialBackoff),
		SoftFail:           copyOf(s.SoftFail),
		NeverFail:          copyOf(s.NeverFail),
		SilentFail:         copyOf(s.SilentFail),
	}
	if s.Mode != nil {
		mode := string(*s.Mode)
		settings.Mode = &mode
	}
	return settings
}

// copyOf returns a pointer to a copy of what p points to, so that an author who changes the value
// after the call changes nothing that the Dag has already checked and stored.
func copyOf[T any](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// Sensor adds a sensor to the Dag: a task that calls poke until it reports done.
//
// poke is func(actx Context, <inputs>...) (bool, error), or (<value>, bool, error). It takes the
// parameters of a task function, filled from [Inputs] in order. The done flag says whether the
// condition holds. The value is pushed as the return_value XCom when the sensor is done, as
// Python's PokeReturnValue does, and a nil pointer or nil interface is no value and pushes
// nothing. A poke that returns an error fails, and SoftFail, NeverFail and SilentFail say what
// happens to it. Arguments are resolved once, so every poke gets the same values; a poke that
// needs a fresh read reads it through actx.Client().
//
// The options are those of [DagRef.Task] and one [SensorSpec]. A sensor cannot be mapped, so no
// input may be marked [Expand], and it cannot be a setup, a teardown, a condition or a switch.
// Sensor panics for the reasons that DagRef.Task lists, and when:
//   - poke is not a function, or its results are not (bool, error) or (<value>, bool, error), with
//     the done flag exactly bool and the last result exactly error
//   - opts holds more than one SensorSpec, or a SensorSpec with a negative duration, a mode that is
//     not one of the constants, or both SoftFail and NeverFail
//   - an input is marked [Expand]
func (d *DagRef) Sensor(poke any, opts ...TaskOption) *TaskRef {
	return d.addTask("airflow.DagRef.Sensor", nil, poke, opts, nil, false, false, false, true)
}

// Sensor adds a sensor to the Dag of g, inside g, and returns it. It is [DagRef.Sensor] for a task
// of the group, and the group_id of g prefixes the task_id as [TaskGroupRef.Task] describes.
func (g *TaskGroupRef) Sensor(poke any, opts ...TaskOption) *TaskRef {
	const method = "airflow.TaskGroupRef.Sensor"
	return g.groupDag(method).addTask(method, g, poke, opts, nil, false, false, false, true)
}

// SensorFunc is the body of a sensor for [TaskHandler]. Make one with [Sensor].
type SensorFunc struct {
	task *bundle.SensorFunction
}

// Sensor makes the body of a sensor for a stub task of a Python Dag: pass it to [TaskHandler].
// poke has the form that [DagRef.Sensor] describes, and its parameters after the Context take the
// arguments of the stub by name, as the function of a TaskHandler does. spec sets the settings.
//
// Sensor panics if poke is not a valid poke function, or spec holds a negative duration, a mode
// that is not one of the constants, or both SoftFail and NeverFail.
func Sensor(poke any, spec SensorSpec) SensorFunc {
	task, err := newSensorFunction(poke, bundle.NewSensorFunction)
	if err != nil {
		panic(fmt.Sprintf("airflow.Sensor: %v", err))
	}
	if pokeType := reflect.TypeOf(poke); pokeType.NumOut() == 3 &&
		holdsPathByValue(pokeType.Out(0), false, map[pathVisit]bool{}) {
		panic(fmt.Sprintf(
			"airflow.Sensor: poke returns %s, which is or holds an airflow.ObjectStoragePathRef "+
				"by value, %s", pokeType.Out(0), pathByValueHint))
	}
	settings := spec.settings()
	if err := settings.Check(); err != nil {
		panic(fmt.Sprintf("airflow.Sensor: %v", err))
	}
	return SensorFunc{task: task.WithSettings(settings)}
}

// newSensorFunction checks poke before wrap does, so that the error names the Go type of a value
// that is not a function, and rejects a nil function.
func newSensorFunction(
	poke any, wrap func(any) (*bundle.SensorFunction, error),
) (*bundle.SensorFunction, error) {
	v := reflect.ValueOf(poke)
	if v.Kind() != reflect.Func {
		return nil, fmt.Errorf("poke is %T, not a function", poke)
	}
	if v.IsNil() {
		return nil, fmt.Errorf("poke is a nil %T", poke)
	}
	return wrap(poke)
}

// Poker is what a provider sensor writes in place of Execute: one poke. It has the form of the
// poke function that [DagRef.Sensor] takes, with the operator's arguments in place of the inputs.
type Poker[A, V any] interface {
	Poke(actx Context, args A) (value V, done bool, err error)
}

// BaseSensor is Python's BaseSensorOperator: an [Operator] whose Execute runs the poke loop over
// its Poker. A provider sensor is a BaseSensor that the constructor given to provider.Define
// returns:
//
//	func() airflow.Operator[Args, string] {
//		return &airflow.BaseSensor[Args, string]{Poker: keyPoker{}}
//	}
//
// The loop runs with Python's defaults and AIRFLOW__SENSORS__DEFAULT_TIMEOUT. The sensor has no
// PreExecute, PostExecute or OnKill. The runtime creates one value for each task run, so a Poker
// may keep state between the pokes of a run in its own fields. When the sensor is done, V is the
// value the run pushes, except that a nil pointer or nil interface pushes nothing; use
// struct{} for a sensor with no value.
type BaseSensor[A, V any] struct {
	Poker Poker[A, V]

	hasValue bool
}

var (
	_ Operator[any, any] = (*BaseSensor[any, any])(nil)
	_ bundle.SensorValue = (*BaseSensor[any, any])(nil)
)

// Execute pokes until the sensor is done, and returns the value of the done poke. A stop of the
// task, a timeout of the sensor, a skip and a failure of a poke leave as errors that the runtime
// reads, and the value is then the zero V. It fails without a retry when Poker is nil.
func (s *BaseSensor[A, V]) Execute(actx Context, args A) (V, error) {
	var zero V
	if s.Poker == nil {
		return zero, &bundle.SensorFailure{
			Message: "airflow.BaseSensor has no Poker; set the Poker field",
		}
	}
	poke := func(context.Context) (any, bool, bool, error) {
		value, done, err := s.Poker.Poke(actx, args)
		return value, done && bundle.HasSensorValue(value), done, err
	}
	value, hasValue, err := bundle.RunSensor(actx, actx.Logger(), bundle.SensorSettings{}, poke)
	if err != nil {
		return zero, err
	}
	s.hasValue = hasValue
	typed, _ := value.(V)
	return typed, nil
}

// DoneWithValue is called by the runtime, not by authors. After Execute it reports whether the
// sensor was done with a value to push, which a nil pointer or nil interface is not. It is exported
// only because the operator adapter that asks it lives in package provider, and an unexported method
// cannot be called from there. Nothing an author writes needs it.
func (s *BaseSensor[A, V]) DoneWithValue() bool { return s.hasValue }
