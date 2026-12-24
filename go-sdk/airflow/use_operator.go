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
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/internal/operatorargs"
	"github.com/apache/airflow/go-sdk/pkg/binding"
)

// UseOperator adds any operator by its Python class path, without a binding. A Python worker
// builds the operator from the class path and the arguments, as it does for a binding from
// [provider.Define] with a nil constructor. kwargs takes the Python names of the arguments, and
// nothing checks the class path or the names: a wrong one fails the task when it starts.
//
// A value is a JSON value, a time.Time, a time.Duration or the *[TaskRef] that [DagRef.Task]
// returned. A time.Time is written as an RFC 3339 string in UTC and a time.Duration as a number of
// seconds, each with the schema that tells the worker to convert it back, and only as a whole
// argument. A *TaskRef is the result of that task, as the whole argument: the task becomes an
// upstream of this one, and the worker takes the result only for a template field of the
// operator, which Go cannot know, so it fails the task at start for another argument. The
// operator task has no template fields of its own.
//
//	dag.Task(airflow.UseOperator("airflow.providers.standard.operators.bash.BashOperator",
//		map[string]any{"bash_command": "echo {{ ds }}"}), airflow.TaskSpec{TaskID: "shell"})
//
// UseOperator panics, naming the argument, when the class path is not a module and a class, when
// a name is empty, when a value is not one of those, when a *TaskRef is nil or inside a map, a
// slice or a struct, when a value holds an [ObjectStoragePathRef] at any depth, and when a string is
// not valid UTF-8. A Python worker passes a literal to the operator as JSON, so the operator would
// get a dict and not a path: pass the text of the path. The task it returns follows the rules
// of a binding: [DagRef.Task] and [TaskGroupRef.Task] panic for a TaskSpec field that the worker
// ignores, for Inputs, and for a *TaskRef of a mapped task. The task does not take the queue of the
// Dag. kwargs is copied, and its entries are written in the order of their names.
//
// A kwarg named like a setting of the operator, such as do_xcom_push, reaches the operator's
// constructor and takes effect on the worker, which the checks of the TaskSpec do not see.
func UseOperator(classpath string, kwargs map[string]any) OperatorTask {
	return useOperator("airflow.UseOperator", classpath, kwargs, false)
}

// UseSensor adds a Python sensor class by its class path, as [UseOperator] adds an operator. Airflow
// then holds a task of it that reschedules until its next poke, as for a Python sensor: the
// serialized task carries _is_sensor, which is what a binding of a sensor writes for
// provider.Meta.IsSensor. The settings of the sensor, such as poke_interval and mode, are
// arguments, and the Python worker applies them. It panics as UseOperator does.
//
//	dag.Task(airflow.UseSensor("airflow.providers.standard.sensors.filesystem.FileSensor",
//		map[string]any{"filepath": "/data/ready", "mode": "reschedule"}),
//		airflow.TaskSpec{TaskID: "wait"})
func UseSensor(classpath string, kwargs map[string]any) OperatorTask {
	return useOperator("airflow.UseSensor", classpath, kwargs, true)
}

func useOperator(method, classpath string, kwargs map[string]any, isSensor bool) OperatorTask {
	const example = `"airflow.providers.standard.operators.bash.BashOperator"`
	switch {
	case classpath == "":
		panic(method + ": classpath is empty")
	case !utf8.ValidString(classpath):
		panic(fmt.Sprintf("%s: classpath %q is not valid UTF-8", method, classpath))
	}
	dot := strings.LastIndex(classpath, ".")
	if dot <= 0 || dot == len(classpath)-1 {
		panic(fmt.Sprintf(
			"%s: classpath %q must be a module and a class, such as %s",
			method, classpath, example))
	}
	names := make([]string, 0, len(kwargs))
	for name := range kwargs {
		names = append(names, name)
	}
	slices.Sort(names)
	task := &useOperatorTask{
		classPath: classpath, module: classpath[:dot], name: classpath[dot+1:], isSensor: isSensor,
	}
	for _, name := range names {
		switch {
		case name == "":
			panic(method + ": kwargs has an empty argument name")
		case !utf8.ValidString(name):
			panic(fmt.Sprintf("%s: argument name %q is not valid UTF-8", method, name))
		}
		task.args = append(task.args, useOperatorArgument(method, name, kwargs[name]))
	}
	return task
}

// useOperatorArgument writes one kwarg as a binding, or panics for a value that cannot be one.
func useOperatorArgument(method, name string, value any) operatorargs.Argument {
	arg := operatorargs.Argument{Name: name, Type: reflect.TypeFor[any]()}
	if ref, ok := value.(*TaskRef); ok {
		if ref == nil {
			panic(fmt.Sprintf("%s: argument %q is a nil task", method, name))
		}
		arg.Kind, arg.TaskID, arg.Ref = "xcom", ref.taskID, ref
		return arg
	}
	if holdsTaskRef(reflect.ValueOf(value), map[uintptr]bool{}, 0) {
		panic(fmt.Sprintf(
			"%s: argument %q holds a task result inside a value; "+
				"a task result must be the whole argument", method, name))
	}
	if _, found := findPathByValue(reflect.ValueOf(value), "value", map[uintptr]bool{}); found {
		panic(fmt.Sprintf("%s: argument %q holds an airflow.ObjectStoragePathRef by value, %s",
			method, name, pathByValueHint))
	}
	var err error
	arg.Kind = "literal"
	if arg.Value, arg.ValueSchema, err = operatorargs.Encode(value); err != nil {
		panic(fmt.Sprintf("%s: argument %q: %v", method, name, err))
	}
	if operatorargs.HoldsObjectStoragePath(arg.Value) {
		panic(
			fmt.Sprintf("%s: argument %q %s", method, name, operatorargs.ObjectStoragePathMessage),
		)
	}
	return arg
}

// holdsTaskRef reports whether v holds a TaskRef or a *TaskRef anywhere in the value that
// encoding/json would walk, which would write it as {}.
func holdsTaskRef(v reflect.Value, seen map[uintptr]bool, depth int) bool {
	if !v.IsValid() || depth > 200 {
		return false
	}
	switch v.Kind() {
	case reflect.Struct:
		if v.Type() == taskRefType {
			return true
		}
		for i := range v.NumField() {
			if v.Type().Field(i).IsExported() && holdsTaskRef(v.Field(i), seen, depth+1) {
				return true
			}
		}
	case reflect.Pointer, reflect.Interface:
		if v.IsNil() {
			return false
		}
		if v.Kind() == reflect.Pointer {
			if v.Type().Elem() == taskRefType {
				return true
			}
			if seen[v.Pointer()] {
				return false
			}
			seen[v.Pointer()] = true
		}
		return holdsTaskRef(v.Elem(), seen, depth+1)
	case reflect.Slice, reflect.Array:
		for i := range v.Len() {
			if holdsTaskRef(v.Index(i), seen, depth+1) {
				return true
			}
		}
	case reflect.Map:
		iter := v.MapRange()
		for iter.Next() {
			if holdsTaskRef(iter.Value(), seen, depth+1) {
				return true
			}
		}
	}
	return false
}

// useOperatorTask is the operator task that UseOperator returns.
type useOperatorTask struct {
	classPath, module, name string
	args                    []operatorargs.Argument
	isSensor                bool
}

var _ operatorargs.SensorTask = (*useOperatorTask)(nil)

func (t *useOperatorTask) Class() (module, name string) { return t.module, t.name }

// Schema has no fields: nothing says which arguments are template fields, so the task writes none.
func (t *useOperatorTask) Schema() *operatorargs.Schema {
	return &operatorargs.Schema{Owner: t.classPath}
}
func (t *useOperatorTask) Arguments() []operatorargs.Argument { return t.args }
func (t *useOperatorTask) ResultType() reflect.Type           { return reflect.TypeFor[any]() }
func (t *useOperatorTask) PythonImplemented() bool            { return true }

// IsSensor is true for a task that UseSensor made.
func (t *useOperatorTask) IsSensor() bool { return t.isSensor }

// NewOperator fails: a Go runtime reaches the task only through a wrong queue.
func (t *useOperatorTask) NewOperator() (bundle.Operator, error) {
	return nil, &bundle.PermanentFailure{Message: operatorargs.NotRunnableMessage(t.classPath)}
}

// ReadsOperatorKwargs marks a task whose arguments come from ti_context.provider_operator.
func (t *useOperatorTask) ReadsOperatorKwargs() {}

// Execute fails for the same reason as NewOperator.
func (t *useOperatorTask) Execute(
	context.Context, *slog.Logger, []binding.Arg, bundle.ExecutionTimeout,
) error {
	_, err := t.NewOperator()
	return err
}
