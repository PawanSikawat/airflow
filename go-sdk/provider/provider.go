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

// Package provider declares operators under the Python class path that Airflow knows them by.
// An operator is a type that implements [airflow.Operator]; [Define] turns it into a function that
// makes tasks of it.
package provider

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/internal/operatorargs"
	"github.com/apache/airflow/go-sdk/pkg/binding"
	"github.com/apache/airflow/go-sdk/pkg/sdkcontext"
	"github.com/apache/airflow/go-sdk/sdk"
)

// Meta names the Python class of an operator. Airflow shows the class name as the task type, and
// never imports the class.
type Meta struct {
	// Module is the Python module of the class, such as "airflow.providers.standard.operators.bash".
	Module string
	// ClassName is the name of the class, such as "BashOperator".
	ClassName string
	// IsSensor says that the Python class is a sensor, so Airflow holds a task of it that reschedules
	// until its next poke, as for a Python sensor. It is only for a binding, which has a nil
	// constructor: a sensor of Go code is added with [airflow.DagRef.Sensor].
	IsSensor bool
}

// Define declares an operator under its Python class path. newOperator runs once for each task
// run. A nil newOperator binds an operator that Python implements, such as one of an Airflow
// provider: the task runs on a Python worker, which builds the operator from its class path and
// the arguments. Go cannot infer A and R from nil, so write them: provider.Define[Args, any](meta,
// nil), where R is the type of the result that a downstream task reads, any when it is unknown.
// A is the argument struct: every exported field takes an airflow tag that names the Python
// argument, as airflow:"bash_command,required". A field of type [airflow.Templated] has to be
// required. Any other field that is not required has to be a pointer, a slice or a map, and an
// argument left out leaves it nil. R is the result of the operator.
//
// It returns the function that makes a task, which [airflow.DagRef.Task] and
// [airflow.TaskGroupRef.Task] add to a Dag:
//
//	var Echo = provider.Define(provider.Meta{Module: "example.ops", ClassName: "Echo"}, newEcho)
//	dag.Task(Echo(EchoArgs{Text: airflow.Of("{{ ds }}")}), airflow.TaskSpec{TaskID: "echo"})
//
// A time.Duration argument is written as a number of seconds and a time.Time as an RFC 3339 string
// in UTC, which the worker converts back. Only a field of exactly that type, or a pointer to it,
// is converted. A value that holds one anywhere else that encoding/json would write, in a map, a
// slice, a struct or an any, makes the method that adds the task panic, because JSON would write it
// as nanoseconds or without the schema that tells the worker to convert it. A field that json skips
// (unexported, or tagged json:"-") and a value that writes itself with MarshalJSON or MarshalText
// are not looked into.
// A required *time.Duration or *time.Time must not be nil.
//
// An exported struct field with no airflow tag whose type is a struct, embedded by value, is
// flattened: its fields are arguments of the operator, as encoding/json promotes them. This is a
// convention of this SDK, since the tag grammar names no embedding. A pointer embedded this way is
// refused, and so is any other field without a tag.
//
// A task of a binding is added to a Dag as any operator task, and Python runs it with these
// differences. The worker builds the operator from the arguments only, plus the task's
// execution_timeout, so the method that adds the task panics when the TaskSpec sets a field that
// the worker would ignore: DoXComPush, MapIndexTemplate, EmailOnFailure, EmailOnRetry, Inlets,
// Outlets, OnExecuteCallback, OnSuccessCallback, OnFailureCallback, OnRetryCallback and
// OnSkippedCallback. The task does not take the queue of the Dag, since the Dag's queue routes to the Go
// coordinator, and it cannot be mapped. A Python worker only takes a task result for a template
// field, which is a Templated field here; any other argument takes a literal. An argument that is
// set is written, even when it equals Python's default.
//
// A binding of a sensor class sets Meta.IsSensor. Airflow then adds the check that holds a task in
// reschedule mode until its next poke, which it adds for a Python sensor from the same flag. The
// settings of the sensor are arguments of the binding, and the Python worker applies them.
//
// An ObjectStoragePath in an argument of a binding is refused: the worker passes a literal to the
// operator as JSON, so the operator would get a dict and not a path. Pass the text of the path.
//
// Define panics if Meta has an empty field, if A is not a struct or a
// pointer to one, if a field breaks the rules above or two fields take one name, or if R is a
// func, a chan or an unsafe pointer. The function it returns does not panic: a task whose
// arguments cannot be written makes the method that adds it panic, and so does one whose R is or
// holds an airflow.ObjectStoragePathRef by value, as for the result of a function task.
func Define[A, R any](
	meta Meta,
	newOperator func() airflow.Operator[A, R],
) func(args A) airflow.OperatorTask {
	switch {
	case meta.Module == "":
		panic("provider.Define: Meta.Module is empty")
	case meta.ClassName == "":
		panic("provider.Define: Meta.ClassName is empty")
	}
	if meta.IsSensor && newOperator != nil {
		panic("provider.Define: Meta.IsSensor is for a binding, which has a nil constructor; " +
			"add a sensor of Go code with DagRef.Sensor")
	}
	owner := meta.Module + "." + meta.ClassName
	schema, err := operatorargs.Analyze(owner, reflect.TypeFor[A]())
	if err != nil {
		panic("provider.Define: " + err.Error())
	}
	resultType := reflect.TypeFor[R]()
	switch resultType.Kind() {
	case reflect.Func, reflect.Chan, reflect.UnsafePointer:
		panic(fmt.Sprintf(
			"provider.Define: %s: the result type %s cannot be pushed as an XCom",
			owner,
			resultType,
		))
	}
	noResult := resultType == reflect.TypeFor[struct{}]()
	if noResult {
		resultType = nil
	}
	return func(args A) airflow.OperatorTask {
		arguments := schema.Snapshot(args)
		if newOperator == nil {
			for i, arg := range arguments {
				if arg.Err == nil && arg.Kind == "literal" &&
					operatorargs.HoldsObjectStoragePath(arg.Value) {
					arguments[i].Err = fmt.Errorf(
						"argument %q %s",
						arg.Name,
						operatorargs.ObjectStoragePathMessage,
					)
				}
			}
		}
		return &operatorTask[A, R]{
			meta:        meta,
			newOperator: newOperator,
			schema:      schema,
			arguments:   arguments,
			resultType:  resultType,
		}
	}
}

// operatorTask is an operator with the arguments of one call.
type operatorTask[A, R any] struct {
	meta        Meta
	newOperator func() airflow.Operator[A, R]
	schema      *operatorargs.Schema
	arguments   []operatorargs.Argument
	resultType  reflect.Type
}

var (
	_ operatorargs.Task       = (*operatorTask[any, any])(nil)
	_ operatorargs.SensorTask = (*operatorTask[any, any])(nil)
	_ bundle.KwargsTask       = (*operatorTask[any, any])(nil)
	_ bundle.PreExecuter      = (*operatorRun[any, any])(nil)
	_ bundle.PostExecuter     = (*operatorRun[any, any])(nil)
	_ bundle.Operator         = (*operatorRun[any, any])(nil)
)

func (t *operatorTask[A, R]) Class() (module, name string) { return t.meta.Module, t.meta.ClassName }
func (t *operatorTask[A, R]) Schema() *operatorargs.Schema { return t.schema }
func (t *operatorTask[A, R]) Arguments() []operatorargs.Argument {
	return t.arguments
}
func (t *operatorTask[A, R]) ResultType() reflect.Type { return t.resultType }

// PythonImplemented is true for a binding, which has no operator to run here.
func (t *operatorTask[A, R]) PythonImplemented() bool { return t.newOperator == nil }

// IsSensor is Meta.IsSensor, which Define allows for a binding only.
func (t *operatorTask[A, R]) IsSensor() bool { return t.meta.IsSensor }

// ReadsOperatorKwargs marks a task whose arguments come from ti_context.provider_operator.
func (t *operatorTask[A, R]) ReadsOperatorKwargs() {}

// Execute runs the operator through the same steps as the runtime, with none of its supervisor
// calls. The runtime runs an operator task through its lifecycle runner and does not call it.
func (t *operatorTask[A, R]) Execute(
	ctx context.Context, logger *slog.Logger, args []binding.Arg, timeout bundle.ExecutionTimeout,
) error {
	if t.newOperator == nil {
		_, err := t.NewOperator()
		return err
	}
	return bundle.ExecuteOperatorTask(ctx, logger, t, args, timeout)
}

// NewOperator creates the operator of one run.
func (t *operatorTask[A, R]) NewOperator() (bundle.Operator, error) {
	if t.newOperator == nil {
		// The task of a binding reaches a Go runtime only through a wrong queue, and every try
		// reaches it again.
		return nil, &bundle.PermanentFailure{
			Message: operatorargs.NotRunnableMessage(t.meta.Module + "." + t.meta.ClassName),
		}
	}
	op := t.newOperator()
	if op == nil {
		return nil, fmt.Errorf("newOperator of %s.%s returned nil", t.meta.Module, t.meta.ClassName)
	}
	run := &operatorRun[A, R]{task: t, op: op}
	run.pre, _ = op.(airflow.PreExecuter[A])
	run.post, _ = op.(airflow.PostExecuter[A, R])
	run.kill, _ = op.(airflow.Killer)
	return run, nil
}

// operatorRun is the operator of one task run.
type operatorRun[A, R any] struct {
	task *operatorTask[A, R]
	op   airflow.Operator[A, R]
	pre  airflow.PreExecuter[A]
	post airflow.PostExecuter[A, R]
	kill airflow.Killer

	holder   reflect.Value
	literals map[string]any
	logger   *slog.Logger
}

// current returns the argument value with the template fields as they are now.
func (r *operatorRun[A, R]) current() A {
	return r.task.schema.Args(r.holder).(A)
}

// Bind fills the arguments from the bindings of the run.
func (r *operatorRun[A, R]) Bind(
	ctx context.Context,
	logger *slog.Logger,
	args []binding.Arg,
) error {
	r.logger = logger
	warnAboutOptionalMethods[A, R](logger, r.op)
	client, ok := ctx.Value(sdkcontext.SdkClientContextKey).(sdk.Client)
	if !ok {
		return errors.New("coordinator SDK client is missing from task context")
	}
	runtimeContext, ok := ctx.Value(sdkcontext.RuntimeContextKey).(sdk.TIRunContext)
	if !ok {
		return errors.New("task runtime context is missing")
	}
	ti := runtimeContext.TaskInstance()
	r.holder = r.task.schema.NewArgs()
	var err error
	r.literals, err = r.task.schema.Fill(r.holder, args, func(taskID string) (any, error) {
		return client.GetXCom(ctx, ti.DagID, ti.RunID, taskID, nil, sdk.XComReturnValueKey, nil)
	})
	return err
}

// context builds the airflow.Context of a call.
func (r *operatorRun[A, R]) context(ctx context.Context, logger *slog.Logger) airflow.Context {
	client := ctx.Value(sdkcontext.SdkClientContextKey).(sdk.Client)
	ti := ctx.Value(sdkcontext.RuntimeContextKey).(sdk.TIRunContext).TaskInstance()
	var dagRun sdk.DagRun
	if ti.DagRun != nil {
		dagRun = *ti.DagRun
	}
	return airflow.NewContext(ctx, logger, client, ti, dagRun)
}

// TemplateValues returns the template fields that the call passed as a literal.
func (r *operatorRun[A, R]) TemplateValues() map[string]any { return r.literals }

// SetRendered sets a template field to its rendered value.
func (r *operatorRun[A, R]) SetRendered(name string, rendered any) error {
	return r.task.schema.SetRendered(r.holder, name, rendered)
}

func (r *operatorRun[A, R]) HasOnKill() bool { return r.kill != nil }

// OnKill calls the operator's OnKill with ctx made an airflow.Context, so airflow.FromContext
// works in it.
func (r *operatorRun[A, R]) OnKill(ctx context.Context) {
	logger := r.logger
	if logger == nil {
		// A stop before Bind: the run has not stored its logger yet.
		logger = slog.Default()
	}
	r.kill.OnKill(r.context(ctx, logger))
}

func (r *operatorRun[A, R]) HasPreExecute() bool  { return r.pre != nil }
func (r *operatorRun[A, R]) HasPostExecute() bool { return r.post != nil }

func (r *operatorRun[A, R]) PreExecute(ctx context.Context, logger *slog.Logger) error {
	return r.pre.PreExecute(r.context(ctx, logger), r.current())
}

// Execute runs the operator. R = struct{} has no result to push.
func (r *operatorRun[A, R]) Execute(ctx context.Context, logger *slog.Logger) (any, error) {
	result, err := r.op.Execute(r.context(ctx, logger), r.current())
	if err != nil {
		return nil, err
	}
	if r.task.resultType == nil {
		return bundle.NoResult, nil
	}
	// A sensor that is done with a nil value pushes nothing, as Python's PokeReturnValue with None
	// does. An operator that is not a sensor still pushes a typed nil.
	if sensor, ok := r.op.(bundle.SensorValue); ok && !sensor.DoneWithValue() {
		return bundle.NoResult, nil
	}
	return result, nil
}

func (r *operatorRun[A, R]) PostExecute(
	ctx context.Context, logger *slog.Logger, result any,
) error {
	var typed R
	if !bundle.IsNoResult(result) && result != nil {
		typed = result.(R)
	}
	return r.post.PostExecute(r.context(ctx, logger), r.current(), typed)
}

// warnAboutOptionalMethods logs a warning for a method that has the name of an optional method and
// another signature. The runtime ignores it, as Go ADR-0018 says, and never fails the task.
func warnAboutOptionalMethods[A, R any](logger *slog.Logger, op airflow.Operator[A, R]) {
	checks := []struct {
		name      string
		want      reflect.Type
		satisfied bool
		iface     string
	}{
		{
			"PreExecute", reflect.TypeFor[func(airflow.Context, A) error](),
			implements[airflow.PreExecuter[A]](op), "airflow.PreExecuter",
		},
		{
			"PostExecute", reflect.TypeFor[func(airflow.Context, A, R) error](),
			implements[airflow.PostExecuter[A, R]](op), "airflow.PostExecuter",
		},
		{
			"OnKill", reflect.TypeFor[func(context.Context)](),
			implements[airflow.Killer](op), "airflow.Killer",
		},
	}
	for _, c := range checks {
		method, ok := reflect.TypeOf(op).MethodByName(c.name)
		if !ok || c.satisfied {
			continue
		}
		logger.Warn(fmt.Sprintf(
			"operator %T has a method %s with the signature %s; the optional interface %s needs %s",
			op, c.name, withoutReceiver(method.Type), c.iface, c.want))
	}
}

func implements[I any](v any) bool {
	_, ok := v.(I)
	return ok
}

func withoutReceiver(t reflect.Type) reflect.Type {
	in := make([]reflect.Type, 0, t.NumIn())
	for i := 1; i < t.NumIn(); i++ {
		in = append(in, t.In(i))
	}
	out := make([]reflect.Type, t.NumOut())
	for i := range out {
		out[i] = t.Out(i)
	}
	return reflect.FuncOf(in, out, t.IsVariadic())
}
