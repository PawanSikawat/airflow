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

package airflow_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/provider"
)

type echoArgs struct {
	Text   airflow.Templated[string] `airflow:"text,required"`
	Wait   time.Duration             `airflow:"wait,required"`
	Since  *time.Time                `airflow:"since"`
	Labels map[string]string         `airflow:"labels"`
}

type echo struct{}

func (echo) Execute(airflow.Context, echoArgs) (string, error) { return "", nil }

type quiet struct{}

func (quiet) Execute(airflow.Context, echoArgs) (struct{}, error) { return struct{}{}, nil }

var (
	newEcho = provider.Define(
		provider.Meta{Module: "ops.echo", ClassName: "Echo"},
		func() airflow.Operator[echoArgs, string] { return echo{} },
	)
	newQuiet = provider.Define(
		provider.Meta{Module: "ops.quiet", ClassName: "Quiet"},
		func() airflow.Operator[echoArgs, struct{}] { return quiet{} },
	)
)

type badArgs struct {
	Fn func() `airflow:"fn,required"`
}

type bad struct{}

func (bad) Execute(airflow.Context, badArgs) (string, error) { return "", nil }

var newBad = provider.Define(
	provider.Meta{Module: "ops.bad", ClassName: "Bad"},
	func() airflow.Operator[badArgs, string] { return bad{} },
)

func produceInt(airflow.Context) (int, error) { return 1, nil }

func mappedProduce(_ airflow.Context, n int) (string, error) { return "x", nil }

func produce(airflow.Context) (string, error) { return "x", nil }

func serializedTask(t *testing.T, dag *airflow.DagRef, taskID string) map[string]any {
	t.Helper()
	b := airflow.Bundle()
	b.Register(dag)
	doc := airflow.SerializeDag(dag, "f.go", "f.go")
	for _, raw := range doc["dag"].(map[string]any)["tasks"].([]any) {
		task := raw.(map[string]any)["__var"].(map[string]any)
		if task["task_id"] == taskID {
			return task
		}
	}
	require.Failf(t, "no such task", taskID)
	return nil
}

func TestAnOperatorTaskIsSerializedAsItsPythonClass(t *testing.T) {
	dag := airflow.Dag("d")
	up := dag.Task(produce)
	labels := map[string]string{"a": "b"}
	dag.Task(newEcho(echoArgs{
		Text: airflow.Of("{{ ds }}"), Wait: 1500 * time.Millisecond, Labels: labels,
	}), airflow.TaskSpec{TaskID: "echo"}).After(up)
	dag.Task(newEcho(echoArgs{Text: airflow.ResultOf[string](up), Wait: time.Second}),
		airflow.TaskSpec{TaskID: "pulls"})

	echoTask := serializedTask(t, dag, "echo")
	pulls := serializedTask(t, dag, "pulls")

	assert.Equal(t, "Echo", echoTask["task_type"])
	assert.Equal(t, "ops.echo", echoTask["_task_module"])
	assert.Equal(t, "go", echoTask["language"])
	assert.Equal(t, []string{"text"}, echoTask["template_fields"])
	assert.Equal(t, true, echoTask["is_stub"])
	assert.Equal(t, false, echoTask["_needs_expansion"])
	assert.NotContains(t, echoTask, "_arg_bindings")
	assert.NotContains(t, echoTask, "provider_operator")
	assert.Equal(t, []any{
		map[string]any{"name": "text", "kind": "literal", "value": "{{ ds }}"},
		map[string]any{
			"name": "wait", "kind": "literal", "value": 1.5,
			"value_schema": map[string]any{"type": "number", "format": "duration-seconds"},
		},
		map[string]any{"name": "labels", "kind": "literal", "value": map[string]any{"a": "b"}},
	}, echoTask["_operator_kwargs"])
	assert.Equal(t, []any{
		map[string]any{"name": "text", "kind": "xcom", "task_id": "produce"},
		map[string]any{
			"name": "wait", "kind": "literal", "value": 1.0,
			"value_schema": map[string]any{"type": "number", "format": "duration-seconds"},
		},
	}, pulls["_operator_kwargs"])
	producer := serializedTask(t, dag, "produce")
	assert.Equal(t, []string{"echo", "pulls"}, producer["downstream_task_ids"],
		"ResultOf makes an edge, and After another")

	labels["a"] = "changed"
	assert.Equal(
		t,
		"b",
		serializedTask(t, dag, "echo")["_operator_kwargs"].([]any)[2].(map[string]any)["value"].(map[string]any)["a"],
	)
}

func TestSerializingAnOperatorTaskTwiceGivesTheSameDocument(t *testing.T) {
	dag := airflow.Dag("d")
	dag.Task(
		newEcho(
			echoArgs{
				Text:   airflow.Of("t"),
				Labels: map[string]string{"b": "1", "a": "2", "c": "3"},
			},
		),
		airflow.TaskSpec{TaskID: "echo"},
	)

	assert.Equal(t, serializedTask(t, dag, "echo"), serializedTask(t, dag, "echo"))
}

func TestOperatorTaskPanics(t *testing.T) {
	other := airflow.Dag("other").Task(produce)
	tests := []struct {
		name string
		call func()
		want string
	}{
		{"no task_id", func() {
			airflow.Dag("d").Task(newEcho(echoArgs{Text: airflow.Of("t")}))
		}, `airflow.DagRef.Task: Dag "d": an operator task has no Go function to take a task_id from; set one with airflow.TaskSpec{TaskID: ...}`},
		{"inputs", func() {
			airflow.Dag("d").Task(newEcho(echoArgs{Text: airflow.Of("t")}),
				airflow.TaskSpec{TaskID: "e"}, airflow.Inputs(airflow.Literal(1)))
		}, `airflow.DagRef.Task: task "e" of Dag "d" takes no airflow.Inputs, because its operator holds its arguments`},
		{"mapped", func() {
			airflow.Dag("d").MappedTask(newEcho(echoArgs{Text: airflow.Of("t")}),
				airflow.TaskSpec{TaskID: "e"})
		}, `airflow.DagRef.MappedTask: task "e" of Dag "d" is an operator task, which cannot be mapped`},
		{"a template field that was not set", func() {
			airflow.Dag("d").Task(newEcho(echoArgs{}), airflow.TaskSpec{TaskID: "e"})
		}, `airflow.DagRef.Task: task "e" of Dag "d": argument "text": it is a required template field that was not set; use airflow.Of or airflow.ResultOf`},
		{"an argument that JSON cannot write", func() {
			airflow.Dag("d").Task(newBad(badArgs{Fn: func() {}}), airflow.TaskSpec{TaskID: "e"})
		}, `airflow.DagRef.Task: task "e" of Dag "d": argument "fn": json: unsupported type: func()`},
		{"a result of a type that does not fit", func() {
			dag := airflow.Dag("d4")
			up := dag.Task(produceInt)
			dag.Task(
				newEcho(echoArgs{Text: airflow.ResultOf[string](up)}),
				airflow.TaskSpec{TaskID: "e"},
			)
		}, `airflow.DagRef.Task: task "e" of Dag "d4" takes argument "text" from task "produceInt", but that task returns int, which cannot be assigned to string`},
		{"a result of a mapped task", func() {
			dag := airflow.Dag("d5")
			up := dag.MappedTask(
				mappedProduce,
				airflow.Inputs(airflow.Expand(airflow.Literal([]int{1, 2}))),
			)
			dag.Task(
				newEcho(echoArgs{Text: airflow.ResultOf[string](up)}),
				airflow.TaskSpec{TaskID: "e"},
			)
		}, `airflow.DagRef.Task: task "e" of Dag "d5": argument "text" takes the result of task "mappedProduce", which is mapped and has one result for each instance; read them with an airflow.XComSequence parameter of a task function`},
		{"ResultOf nil", func() { airflow.ResultOf[string](nil) }, "airflow.ResultOf: task is nil"},
		{"a result of another Dag", func() {
			airflow.Dag("d").Task(newEcho(echoArgs{Text: airflow.ResultOf[string](other)}),
				airflow.TaskSpec{TaskID: "e"})
		}, `airflow.DagRef.Task: task "e" of Dag "d": argument "text" takes the result of task "produce", which belongs to Dag "other"`},
		{"a result of a task that returns none", func() {
			dag := airflow.Dag("d3")
			none := dag.Task(
				newQuiet(echoArgs{Text: airflow.Of("t")}),
				airflow.TaskSpec{TaskID: "none"},
			)
			dag.Task(
				newEcho(echoArgs{Text: airflow.ResultOf[string](none)}),
				airflow.TaskSpec{TaskID: "e"},
			)
		}, `airflow.DagRef.Task: task "e" of Dag "d3": argument "text" takes the result of task "none", which returns no result`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer func() {
				r := recover()
				require.NotNil(t, r, "expected a panic")
				assert.Equal(t, tt.want, r)
			}()
			tt.call()
		})
	}
}

// callsTheDag is an argument whose MarshalJSON adds a task to the Dag, which would deadlock if the
// method ran while the Dag is locked.
type callsTheDag struct{ dag *airflow.DagRef }

func (c callsTheDag) MarshalJSON() ([]byte, error) {
	c.dag.Task(produce, airflow.TaskSpec{TaskID: "added_by_marshal"})
	return []byte(`"x"`), nil
}

type lockArgs struct {
	V callsTheDag `airflow:"v,required"`
}

type lockOp struct{}

func (lockOp) Execute(airflow.Context, lockArgs) (string, error) { return "", nil }

func TestAnAuthorsMarshalJSONRunsOutsideTheDagLock(t *testing.T) {
	newLock := provider.Define(provider.Meta{Module: "m", ClassName: "L"},
		func() airflow.Operator[lockArgs, string] { return lockOp{} })
	dag := airflow.Dag("d")
	done := make(chan struct{})

	go func() {
		defer close(done)
		dag.Task(newLock(lockArgs{V: callsTheDag{dag}}), airflow.TaskSpec{TaskID: "op"})
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("adding the task deadlocked: MarshalJSON ran under the Dag's lock")
	}
	assert.NotNil(t, serializedTask(t, dag, "added_by_marshal"))
}

func TestAnOperatorTaskInATaskGroupHasAPrefixedIDAndItsResultIsReadByThatID(t *testing.T) {
	dag := airflow.Dag("d")
	up := dag.Task(produce)
	group := dag.TaskGroup("grp")
	inner := group.Task(
		newEcho(echoArgs{Text: airflow.ResultOf[string](up)}),
		airflow.TaskSpec{TaskID: "echo"},
	)
	dag.Task(
		newEcho(echoArgs{Text: airflow.ResultOf[string](inner)}),
		airflow.TaskSpec{TaskID: "after"},
	)

	prefixed := serializedTask(t, dag, "grp.echo")
	after := serializedTask(t, dag, "after")

	assert.Equal(t, "grp.echo", prefixed["task_id"])
	assert.Equal(t, "produce", prefixed["_operator_kwargs"].([]any)[0].(map[string]any)["task_id"])
	assert.Equal(t, "grp.echo", after["_operator_kwargs"].([]any)[0].(map[string]any)["task_id"])
}

func TestAnOperatorTaskCannotReadALoopBodyFromOutsideTheLoop(t *testing.T) {
	dag := airflow.Dag("d")
	loop := dag.TaskGroup("poll")
	body := loop.Task(produce)
	loop.Loop(3)
	dag.Task(
		newEcho(echoArgs{Text: airflow.ResultOf[string](body)}),
		airflow.TaskSpec{TaskID: "reader"},
	)

	assert.PanicsWithValue(
		t,
		`airflow.BundleRef.Register: task "reader" of Dag "d": argument "text" takes the result of task `+
			`"poll.produce" of loop "poll", which runs more than once, from outside the loop; read every `+
			`iteration with an airflow.XComSequence parameter of a task function`,
		func() { airflow.Bundle().Register(dag) },
	)
}

type pathResult struct{ P airflow.ObjectStoragePathRef }

type pathOperator struct{}

func (pathOperator) Execute(airflow.Context, echoArgs) (pathResult, error) {
	return pathResult{}, nil
}

type pathPoker struct{}

func (pathPoker) Poke(airflow.Context, echoArgs) (airflow.ObjectStoragePathRef, bool, error) {
	return airflow.ObjectStoragePathRef{}, true, nil
}

// The result of an operator is pushed as the result of a function task is, so the Dag refuses a
// path held by value for it too, which encoding/json writes as {}.
func TestAnOperatorTaskWhoseResultHoldsAPathByValueIsRefused(t *testing.T) {
	const hint = "which encoding/json writes as {} where it cannot take its address, and no error says so; " +
		"hold it as a *airflow.ObjectStoragePathRef"
	byValue := provider.Define(
		provider.Meta{Module: "ops.path", ClassName: "Path"},
		func() airflow.Operator[echoArgs, pathResult] { return pathOperator{} },
	)
	sensor := provider.Define(
		provider.Meta{Module: "ops.path", ClassName: "PathSensor"},
		func() airflow.Operator[echoArgs, airflow.ObjectStoragePathRef] {
			return &airflow.BaseSensor[echoArgs, airflow.ObjectStoragePathRef]{Poker: pathPoker{}}
		},
	)
	byPointer := provider.Define(
		provider.Meta{Module: "ops.path", ClassName: "PathPointer"},
		func() airflow.Operator[echoArgs, *airflow.ObjectStoragePathRef] {
			return pointerOperator{}
		},
	)
	args := echoArgs{Text: airflow.Of("t")}

	assert.PanicsWithValue(
		t,
		`airflow.DagRef.Task: task "e" of Dag "d" returns airflow_test.pathResult, which is or holds an `+
			"airflow.ObjectStoragePathRef by value, "+hint,
		func() { airflow.Dag("d").Task(byValue(args), airflow.TaskSpec{TaskID: "e"}) },
	)
	assert.PanicsWithValue(
		t,
		`airflow.DagRef.Task: task "e" of Dag "d" returns airflow.ObjectStoragePathRef, which is or `+
			"holds an airflow.ObjectStoragePathRef by value, "+hint,
		func() { airflow.Dag("d").Task(sensor(args), airflow.TaskSpec{TaskID: "e"}) },
	)
	assert.NotPanics(t, func() {
		airflow.Dag("d").Task(byPointer(args), airflow.TaskSpec{TaskID: "e"})
	})
}

type pointerOperator struct{}

func (pointerOperator) Execute(airflow.Context, echoArgs) (*airflow.ObjectStoragePathRef, error) {
	return nil, nil
}
