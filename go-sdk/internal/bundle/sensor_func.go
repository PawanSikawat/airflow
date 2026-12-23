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
	"log/slog"
	"reflect"
	"runtime"

	"github.com/apache/airflow/go-sdk/pkg/binding"
)

// SensorFunction is a poke function that runs as a sensor: an [OperatorTask] whose Execute is the
// poke loop. The poke is func(Context, <inputs>...) (bool, error) or
// (<value>, bool, error), with the done flag after the value.
type SensorFunction struct {
	fn       reflect.Value
	fullName string
	plan     *binding.Plan
	// hasValue is true for the (<value>, bool, error) form.
	hasValue bool
	settings SensorSettings
}

var (
	_ OperatorTask = (*SensorFunction)(nil)
	_ Operator     = (*sensorOperator)(nil)
)

// NewPositionalSensorFunction checks poke and binds each argument to one parameter, in order, as
// [NewPositionalTaskFunction] does.
func NewPositionalSensorFunction(poke any) (*SensorFunction, error) {
	return newSensorFunction(poke, binding.AnalyzePositional)
}

// NewSensorFunction is like [NewPositionalSensorFunction], but binds arguments by name, as
// [NewTaskFunction] does, for a stub task.
func NewSensorFunction(poke any) (*SensorFunction, error) {
	return newSensorFunction(poke, binding.Analyze)
}

func newSensorFunction(
	poke any,
	analyze func(reflect.Type, string) (*binding.Plan, error),
) (*SensorFunction, error) {
	v := reflect.ValueOf(poke)
	if v.Kind() != reflect.Func {
		return nil, fmt.Errorf("expected a func as input but was %s", v.Kind())
	}
	f := &SensorFunction{fn: v, fullName: runtime.FuncForPC(v.Pointer()).Name()}
	t := v.Type()
	if t.IsVariadic() {
		return nil, fmt.Errorf(
			"poke function %s is variadic; declare the last parameter as []T instead of ...T",
			f.fullName,
		)
	}
	const forms = "(bool, error) or (<value>, bool, error)"
	switch t.NumOut() {
	case 2:
		if t.Out(0) != reflect.TypeFor[bool]() {
			return nil, fmt.Errorf(
				"poke function %s returns (%s, error), which is not a poke; return the done flag "+
					"first as (bool, error), or after the value as (<value>, bool, error)",
				f.fullName, t.Out(0),
			)
		}
	case 3:
		if !isValidResultType(t.Out(0)) {
			return nil, fmt.Errorf(
				"expected poke function %s value to return valid type but found: %v",
				f.fullName, t.Out(0).Kind(),
			)
		}
		if t.Out(1) != reflect.TypeFor[bool]() {
			return nil, fmt.Errorf(
				"poke function %s returns %s where the done flag goes, which is not a bool",
				f.fullName, t.Out(1),
			)
		}
		f.hasValue = true
	default:
		return nil, fmt.Errorf(
			"poke function %s has %d return values, must be %s", f.fullName, t.NumOut(), forms,
		)
	}
	if last := t.Out(t.NumOut() - 1); last != errorType {
		return nil, fmt.Errorf(
			"poke function %s must declare its last result as error, not %s", f.fullName, last,
		)
	}
	plan, err := analyze(t, f.fullName)
	if err != nil {
		return nil, err
	}
	f.plan = plan
	return f, nil
}

// WithSettings returns a copy of f that runs with s on top of Python's defaults.
func (f *SensorFunction) WithSettings(s SensorSettings) *SensorFunction {
	c := *f
	c.settings = s
	return &c
}

// Settings returns the settings of f.
func (f *SensorFunction) Settings() SensorSettings { return f.settings }

// Execute runs the sensor through [ExecuteOperatorTask]; the runtime runs it through its
// lifecycle runner instead.
func (f *SensorFunction) Execute(
	ctx context.Context, logger *slog.Logger, args []binding.Arg, timeout ExecutionTimeout,
) error {
	return ExecuteOperatorTask(ctx, logger, f, args, timeout)
}

// NewOperator creates the operator of one run.
func (f *SensorFunction) NewOperator() (Operator, error) { return &sensorOperator{task: f}, nil }

// sensorOperator is the operator of one run of a function sensor. It has no hooks, no template
// fields and no OnKill.
type sensorOperator struct {
	task        *SensorFunction
	reflectArgs []reflect.Value
}

// Bind resolves the arguments once, outside execution_timeout. Every poke gets the same values.
func (o *sensorOperator) Bind(ctx context.Context, logger *slog.Logger, args []binding.Arg) error {
	client, err := clientFrom(ctx)
	if err != nil {
		return err
	}
	o.reflectArgs, err = o.task.plan.Resolve(ctx, logger, client, args)
	return err
}

// Execute pokes until the sensor is done. It returns [NoResult] when the sensor is done with no
// value: a (bool, error) poke, or a nil pointer or nil interface, which is Python's
// PokeReturnValue with a None value. Any other value is pushed, a zero one and an empty or nil
// collection included.
func (o *sensorOperator) Execute(ctx context.Context, logger *slog.Logger) (any, error) {
	value, hasValue, err := RunSensor(ctx, logger, o.task.settings, o.poke)
	if err != nil {
		return nil, err
	}
	if !hasValue {
		return NoResult, nil
	}
	return value, nil
}

// RunSensor resolves settings with the environment of the run and pokes with poke until the
// sensor is done. A sensor of any kind runs through it, so there is one loop. It returns the value
// of a done poke, and whether there is one to push.
func RunSensor(
	ctx context.Context, logger *slog.Logger, settings SensorSettings, poke PokeFunc,
) (value any, hasValue bool, err error) {
	ti, err := taskInstanceFrom(ctx)
	if err != nil {
		return nil, false, err
	}
	run, _ := SensorRunFrom(ctx)
	// The runtime always sets Getenv. A context without one has no environment to read.
	getenv := run.Getenv
	if getenv == nil {
		getenv = func(string) string { return "" }
	}
	resolved, err := settings.Resolve(getenv)
	if err != nil {
		return nil, false, err
	}
	return NewPokeLoop(ti.DagID, ti.TaskID, resolved, run, logger, poke).Do(ctx)
}

// SensorValue is implemented by a sensor class, such as airflow.BaseSensor. After Execute, it says
// whether the sensor was done with a value to push, which a nil pointer or nil interface is not.
// The runtime reads it, since the erased result of Execute cannot say.
type SensorValue interface {
	DoneWithValue() bool
}

// HasSensorValue reports whether v is a value a sensor pushes when it is done: not a nil pointer,
// not a nil interface and not an interface that holds a nil pointer.
func HasSensorValue[V any](v V) bool { return hasSensorValue(reflect.ValueOf(&v).Elem()) }

func (o *sensorOperator) poke(context.Context) (any, bool, bool, error) {
	out := o.task.fn.Call(o.reflectArgs)
	if errResult := out[len(out)-1].Interface(); errResult != nil {
		err, ok := errResult.(error)
		if !ok {
			return nil, false, false, errors.New("the poke's error result is not an error")
		}
		return nil, false, false, err
	}
	if !o.task.hasValue {
		return nil, false, out[0].Bool(), nil
	}
	done := out[1].Bool()
	return out[0].Interface(), done && hasSensorValue(out[0]), done, nil
}

// hasSensorValue reports whether a done poke's value is one to push: not a nil pointer, a nil
// interface or an interface that holds a nil pointer.
func hasSensorValue(v reflect.Value) bool {
	if v.Kind() == reflect.Interface {
		if v.IsNil() {
			return false
		}
		v = v.Elem()
	}
	return v.Kind() != reflect.Pointer || !v.IsNil()
}
