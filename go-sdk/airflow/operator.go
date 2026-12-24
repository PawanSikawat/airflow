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

	"github.com/apache/airflow/go-sdk/internal/operatorargs"
)

// Operator is the Go form of Python's BaseOperator. Execute is required. The runtime creates one
// value for each task run, so Execute and the optional methods share its fields.
//
// A is the argument struct of the operator, with an airflow tag on every field, and R is the type
// of its result. The runtime pushes the result as the return_value XCom, a typed nil included, and
// pushes nothing when R is struct{}.
//
// The runtime runs the steps of a run in this order: it fills A from the arguments of the call,
// renders the template fields (see [Templated]), calls [PreExecuter.PreExecute], then Execute,
// then [PostExecuter.PostExecute], and pushes the result. Only Execute counts against
// execution_timeout. A method of the optional interfaces with another signature is ignored, and the runtime
// logs a warning for it. Assert the interface at compile time to catch that:
//
//	var _ airflow.PreExecuter[Args] = (*SubmitJob)(nil)
type Operator[A, R any] interface {
	Execute(actx Context, args A) (R, error)
}

// PreExecuter is optional. The runtime calls PreExecute before Execute. An error or a panic fails
// the task, and Execute does not run.
type PreExecuter[A any] interface {
	PreExecute(actx Context, args A) error
}

// PostExecuter is optional. The runtime calls PostExecute after a successful Execute and before it
// pushes the result. An error or a panic fails the task, and nothing is pushed. Python's
// post_execute gets no result, which Python's task runner does not pass; PostExecute does.
type PostExecuter[A, R any] interface {
	PostExecute(actx Context, args A, result R) error
}

// Killer is optional. The runtime calls OnKill when the task is stopped: when execution_timeout
// passes, or when the supervisor asks the runtime to stop with SIGTERM, for example because
// someone marked the task instance failed. The task's own context is cancelled first, so an
// Execute that honours it returns, and OnKill runs beside it to clean up what the operator started
// outside the process, such as a remote job.
//
// ctx has the values of the task, so [FromContext] works on it, and a deadline: 30 seconds, or less
// when AIRFLOW__CORE__KILLED_TASK_CLEANUP_TIME is set in the worker's environment to a shorter
// number of seconds, since Airflow does not pass that setting on. The runtime waits for OnKill, up to
// that deadline and 5 seconds more, before it reports the task. A panic in OnKill is logged, and
// OnKill never changes the outcome. OnKill runs on its own goroutine, and can run before Execute
// has stored anything: synchronize what both touch, and check it for nil. It runs at most once. A
// supervisor that stops a task after too many failed heartbeats sends SIGKILL 5 seconds after the
// SIGTERM, which cuts OnKill short.
//
// Python's on_kill takes no context and runs after execute has unwound; OnKill runs beside Execute.
type Killer interface {
	OnKill(ctx context.Context)
}

// Templated is an operator argument. Airflow renders a string in it, as a Jinja template, before
// PreExecute. Make one with [Of] or [ResultOf], and read it with Value inside the operator.
//
// A Python process renders every template field of a run in one request, with the context of a
// Python task. It differs from Python's own rendering: only the built-in macros and filters exist
// (no user_defined_macros and no template_ext files), the result of a template is a string, the
// Dag's params defaults are not in the context (only the run conf is), and the value of a
// [ResultOf] argument is passed as it is and not rendered. A value that holds no string comes back
// unchanged, so a Templated[int] is never rendered. A rendered string must decode into T.
//
// Value returns the value of the argument: the rendered value in the operator's methods. The method
// is declared on the aliased type, so it may not show in a generated listing of this one.
type Templated[T any] = operatorargs.Templated[T]

// Of sets a literal. A string may hold a Jinja template.
func Of[T any](value T) Templated[T] { return operatorargs.Of(value) }

// ResultOf sets the return_value XCom of task, and makes task an upstream of the operator's
// task. The result reaches the operator as it is, and is not rendered. It panics if task is nil.
func ResultOf[T any](task *TaskRef) Templated[T] {
	if task == nil {
		panic("airflow.ResultOf: task is nil")
	}
	return operatorargs.ResultOf[T](task, task.taskID)
}

// OperatorTask is an operator with its arguments. [DagRef.Task] and [TaskGroupRef.Task] add it as
// a task. Package provider makes one. Its methods are for the runtime and for this package, which
// write it into the Dag and run it; they are not API, and nothing outside the SDK implements it.
type OperatorTask = operatorargs.Task

// operatorUpstreamsLocked checks the arguments of the operator task taskID and returns the
// upstream tasks of its ResultOf arguments. The caller holds d.mu.
func (d *DagRef) operatorUpstreamsLocked(
	method, taskID string, operator OperatorTask,
) []*TaskRef {
	var upstreams []*TaskRef
	for _, arg := range operator.Arguments() {
		if arg.Err != nil {
			panic(fmt.Sprintf("%s: task %q of Dag %q: %v", method, taskID, d.dagID, arg.Err))
		}
		if arg.Kind != "xcom" {
			continue
		}
		up, ok := arg.Ref.(*TaskRef)
		switch {
		case !ok || up == nil:
			panic(
				fmt.Sprintf(
					"%s: task %q of Dag %q: argument %q: airflow.ResultOf takes a *airflow.TaskRef",
					method,
					taskID,
					d.dagID,
					arg.Name,
				),
			)
		case up.dag != d:
			panic(fmt.Sprintf(
				"%s: task %q of Dag %q: argument %q takes the result of task %q, which belongs to Dag %q",
				method,
				taskID,
				d.dagID,
				arg.Name,
				up.taskID,
				up.dag.dagID,
			))
		case up.mapped && operator.PythonImplemented():
			panic(fmt.Sprintf(
				"%s: task %q of Dag %q: argument %q reads every instance of %q, "+
					"which Python cannot take as an operator argument",
				method, taskID, d.dagID, arg.Name, up.taskID,
			))
		case up.mapped:
			panic(fmt.Sprintf(
				"%s: task %q of Dag %q: argument %q takes the result of task %q, which is mapped and has "+
					"one result for each instance; read them with an airflow.XComSequence parameter of a task function",
				method,
				taskID,
				d.dagID,
				arg.Name,
				up.taskID,
			))
		case up.resultType == nil:
			panic(fmt.Sprintf(
				"%s: task %q of Dag %q: argument %q takes the result of task %q, which returns no result",
				method,
				taskID,
				d.dagID,
				arg.Name,
				up.taskID,
			))
		case !up.resultType.AssignableTo(arg.Type):
			var sameName string
			if up.resultType.String() == arg.Type.String() {
				sameName = ", a different type with the same name"
			}
			panic(fmt.Sprintf(
				"%s: task %q of Dag %q takes argument %q from task %q, but that task returns %s, "+
					"which cannot be assigned to %s%s",
				method, taskID, d.dagID, arg.Name, up.taskID, up.resultType, arg.Type, sameName))
		}
		upstreams = append(upstreams, up)
	}
	return upstreams
}
