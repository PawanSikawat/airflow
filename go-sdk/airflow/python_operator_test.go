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
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/provider"
	"github.com/apache/airflow/go-sdk/python"
)

// putArgs are the arguments of a binding of a Python operator, as a generated binding declares them.
type putArgs struct {
	Bucket  string                    `airflow:"bucket,required"`
	Key     airflow.Templated[string] `airflow:"key,required"`
	Body    airflow.Templated[any]    `airflow:"body,required"`
	Size    *int64                    `airflow:"size"`
	Ratio   *float64                  `airflow:"ratio"`
	Replace *bool                     `airflow:"replace"`
	Timeout *time.Duration            `airflow:"timeout"`
	Since   *time.Time                `airflow:"since"`
	Tags    map[string]string         `airflow:"tags"`
	Parts   []int                     `airflow:"parts"`
}

var putObject = provider.Define[putArgs, any](
	provider.Meta{Module: "example.provider.operators", ClassName: "PutObject"}, nil,
)

func pointerTo[T any](v T) *T { return &v }

func put(key string) putArgs {
	return putArgs{Bucket: "reports", Key: airflow.Of(key), Body: airflow.Of[any]("")}
}

func kwarg(name string, value any, schema map[string]any) map[string]any {
	entry := map[string]any{"name": name, "kind": "literal", "value": value}
	if schema != nil {
		entry["value_schema"] = schema
	}
	return entry
}

var (
	durationSchema = map[string]any{"type": "number", "format": "duration-seconds"}
	dateTimeSchema = map[string]any{"type": "string", "format": "date-time"}
)

func TestABindingIsSerializedAsAPythonWrapperIs(t *testing.T) {
	dag := airflow.Dag("d", airflow.DagSpec{Queue: "go"})
	up := dag.Task(produce)
	size := int64(1<<63 - 1)
	ratio, replace := 0.5, false
	timeout := 1500 * time.Millisecond
	since := time.Date(2026, 12, 1, 10, 0, 0, 0, time.FixedZone("x", 3600))
	dag.Task(putObject(putArgs{
		Bucket: "reports", Key: airflow.Of("out/{{ ds }}"), Body: airflow.ResultOf[any](up),
		Size: &size, Ratio: &ratio, Replace: &replace, Timeout: &timeout, Since: &since,
		Tags: map[string]string{"b": "2", "a": "1"}, Parts: []int{1, 2},
	}), airflow.TaskSpec{TaskID: "put", Retries: 2, RetryDelay: pointerTo(30 * time.Second)})
	dag.Task(putObject(put("plain")), airflow.TaskSpec{TaskID: "required"})

	full := serializedTask(t, dag, "put")
	required := serializedTask(t, dag, "required")

	assert.Equal(t, "PutObject", full["task_type"])
	assert.Equal(t, "example.provider.operators", full["_task_module"])
	assert.Equal(t, "go", full["language"])
	assert.Equal(t, []string{"key", "body"}, full["template_fields"])
	assert.Equal(t, true, full["is_stub"])
	assert.Equal(t, false, full["_needs_expansion"])
	assert.Equal(t, 2, full["retries"])
	assert.NotContains(t, full, "_arg_bindings")
	assert.NotContains(t, full, "provider_operator")
	assert.NotContains(t, full, "queue", "the queue of the Dag routes to the Go coordinator")
	assert.Equal(t, []any{
		kwarg("bucket", "reports", nil),
		kwarg("key", "out/{{ ds }}", nil),
		map[string]any{"name": "body", "kind": "xcom", "task_id": "produce"},
		kwarg("size", int64(1<<63-1), nil),
		kwarg("ratio", 0.5, nil),
		kwarg("replace", false, nil),
		kwarg("timeout", 1.5, durationSchema),
		kwarg("since", "2026-12-01T09:00:00Z", dateTimeSchema),
		kwarg("tags", map[string]any{"a": "1", "b": "2"}, nil),
		kwarg("parts", []any{int64(1), int64(2)}, nil),
	}, full["_operator_kwargs"])
	assert.Equal(t, []any{
		kwarg("bucket", "reports", nil),
		kwarg("key", "plain", nil),
		kwarg("body", "", nil),
	}, required["_operator_kwargs"], "an argument left unset is left out")
	assert.Equal(t, []string{"put"}, serializedTask(t, dag, "produce")["downstream_task_ids"])
}

func TestAUseOperatorTaskIsSerializedWithItsArgumentsInNameOrder(t *testing.T) {
	dag := airflow.Dag("d", airflow.DagSpec{Queue: "go"})
	up := dag.Task(produce)
	dag.Task(airflow.UseOperator("airflow.providers.standard.operators.bash.BashOperator",
		map[string]any{
			"z_last": up, "bash_command": "echo {{ ds }}", "env": map[string]any{"B": "2", "A": "1"},
			"n": int64(1<<63 - 1), "f": 1.5, "flag": false, "none": nil, "empty": []string{},
			"nil_map": map[string]string(
				nil,
			), "wait": 1500 * time.Millisecond, "zero_wait": time.Duration(0),
			"negative": -2 * time.Second, "at": time.Date(2026, 12, 1, 10, 0, 0, 0, time.FixedZone("x", -3600)),
			"zero_time": time.Time{}, "nested": map[string]any{"list": []any{"a", map[string]any{"k": "v"}}},
		}), airflow.TaskSpec{TaskID: "shell"})

	task := serializedTask(t, dag, "shell")

	assert.Equal(t, "BashOperator", task["task_type"])
	assert.Equal(t, "airflow.providers.standard.operators.bash", task["_task_module"])
	assert.Equal(t, []string{}, task["template_fields"])
	assert.Equal(t, true, task["is_stub"])
	assert.NotContains(t, task, "_arg_bindings")
	assert.NotContains(t, task, "queue")
	assert.Equal(t, []any{
		kwarg("at", "2026-12-01T11:00:00Z", dateTimeSchema),
		kwarg("bash_command", "echo {{ ds }}", nil),
		kwarg("empty", []any{}, nil),
		kwarg("env", map[string]any{"A": "1", "B": "2"}, nil),
		kwarg("f", 1.5, nil),
		kwarg("flag", false, nil),
		kwarg("n", int64(1<<63-1), nil),
		kwarg("negative", -2.0, durationSchema),
		kwarg("nested", map[string]any{"list": []any{"a", map[string]any{"k": "v"}}}, nil),
		kwarg("nil_map", nil, nil),
		kwarg("none", nil, nil),
		kwarg("wait", 1.5, durationSchema),
		map[string]any{"name": "z_last", "kind": "xcom", "task_id": "produce"},
		kwarg("zero_time", "0001-01-01T00:00:00Z", dateTimeSchema),
		kwarg("zero_wait", 0.0, durationSchema),
	}, task["_operator_kwargs"])
	assert.Equal(t, []string{"shell"}, serializedTask(t, dag, "produce")["downstream_task_ids"])
}

func TestSerializingAPythonOperatorTaskTwiceGivesTheSameDocument(t *testing.T) {
	dag := airflow.Dag("d")
	dag.Task(putObject(putArgs{
		Bucket: "b", Key: airflow.Of("k"), Body: airflow.Of[any](map[string]any{"b": 1, "a": 2, "c": 3}),
		Tags: map[string]string{"b": "1", "a": "2", "c": "3"},
	}), airflow.TaskSpec{TaskID: "put"})
	dag.Task(airflow.UseOperator("a.B", map[string]any{
		"m": map[string]any{"b": 1, "a": 2}, "a": 1, "z": 2, "c": 3,
	}), airflow.TaskSpec{TaskID: "use"})

	for _, id := range []string{"put", "use"} {
		assert.Equal(t, serializedTask(t, dag, id), serializedTask(t, dag, id), id)
	}
}

func TestAPythonOperatorTaskKeepsItsOwnQueueAndNotTheDagsQueue(t *testing.T) {
	tests := []struct {
		name      string
		dagQueue  string
		taskQueue string
		want      any
	}{
		{"nothing set", "", "", nil},
		{"the Dag sets one", "go", "", nil},
		{"the task sets one", "", "python", "python"},
		{"both set one", "go", "python", "python"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dag := airflow.Dag("d", airflow.DagSpec{Queue: tt.dagQueue})
			dag.Task(putObject(put("k")), airflow.TaskSpec{TaskID: "binding", Queue: tt.taskQueue})
			dag.Task(
				airflow.UseOperator("a.B", nil),
				airflow.TaskSpec{TaskID: "use", Queue: tt.taskQueue},
			)
			dag.Task(produce, airflow.TaskSpec{TaskID: "go_task", Queue: tt.taskQueue})

			for _, id := range []string{"binding", "use"} {
				assert.Equal(t, tt.want, serializedTask(t, dag, id)["queue"], id)
			}
			wantGo := tt.want
			if tt.taskQueue == "" && tt.dagQueue != "" {
				wantGo = tt.dagQueue
			}
			assert.Equal(t, wantGo, serializedTask(t, dag, "go_task")["queue"],
				"a task that Go runs still takes the queue of the Dag")
		})
	}
}

func TestAPythonOperatorTaskCanBeASetupATeardownAndInAGroup(t *testing.T) {
	dag := airflow.Dag("d")
	group := dag.TaskGroup("g")
	group.Setup(putObject(put("s")), airflow.TaskSpec{TaskID: "setup", Retries: 1})
	group.Teardown(airflow.UseOperator("a.B", nil), airflow.TaskSpec{TaskID: "teardown"})
	group.Task(putObject(put("t")), airflow.TaskSpec{TaskID: "task"})

	setup := serializedTask(t, dag, "g.setup")
	assert.Equal(t, true, setup["is_setup"])
	assert.Equal(t, 1, setup["retries"])
	assert.Equal(t, true, serializedTask(t, dag, "g.teardown")["is_teardown"])
	assert.Equal(t, "PutObject", serializedTask(t, dag, "g.task")["task_type"])
}

// validSpecValues is a value that each TaskSpec field accepts, so the table below can set it.
func specWith(name string) airflow.TaskSpec {
	spec := airflow.TaskSpec{TaskID: "t"}
	switch name {
	case "DoXComPush":
		spec.DoXComPush = pointerTo(false)
	case "MapIndexTemplate":
		spec.MapIndexTemplate = "{{ x }}"
	case "EmailOnFailure":
		spec.EmailOnFailure = pointerTo(true)
	case "EmailOnRetry":
		spec.EmailOnRetry = pointerTo(false)
	case "Inlets":
		spec.Inlets = []airflow.AssetLike{airflow.Asset{Name: "a", URI: "file:///a"}}
	case "Outlets":
		spec.Outlets = []airflow.AssetLike{airflow.Asset{Name: "a", URI: "file:///a"}}
	case "OnExecuteCallback",
		"OnSuccessCallback",
		"OnFailureCallback",
		"OnRetryCallback",
		"OnSkippedCallback":
		spec = taskLists(name, []airflow.Callback{python.CallbackRef("my_plugin.notify", nil)})
	}
	return spec
}

func TestAPythonOperatorTaskRefusesTheSettingsThatThePythonWorkerIgnores(t *testing.T) {
	rejected := []string{
		"DoXComPush", "MapIndexTemplate", "EmailOnFailure", "EmailOnRetry", "Inlets", "Outlets",
		"OnExecuteCallback", "OnSuccessCallback", "OnFailureCallback", "OnRetryCallback", "OnSkippedCallback",
	}
	flavours := map[string]airflow.OperatorTask{
		"a binding":    putObject(put("k")),
		"UseOperator":  airflow.UseOperator("a.B", nil),
		"a Go task":    nil,
		"an empty set": nil,
	}
	delete(flavours, "a Go task")
	delete(flavours, "an empty set")
	for flavour, task := range flavours {
		for _, field := range rejected {
			for _, where := range []string{"DagRef.Task", "TaskGroupRef.Task"} {
				t.Run(flavour+"/"+field+"/"+where, func(t *testing.T) {
					dag := airflow.Dag("d")
					add := dag.Task
					if where == "TaskGroupRef.Task" {
						add = dag.TaskGroup("g").Task
					}
					prefix := ""
					if where == "TaskGroupRef.Task" {
						prefix = "g."
					}
					assert.PanicsWithValue(t, fmt.Sprintf(
						"airflow.%s: task %q of Dag \"d\" is an operator that Python implements, which does not "+
							"apply TaskSpec.%s: the Python worker builds the operator from its arguments and "+
							"applies no other task setting",
						where,
						prefix+"t",
						field,
					),
						func() { add(task, specWith(field)) })
				})
			}
		}
	}
}

func TestAPythonOperatorTaskAcceptsTheSettingsThatAirflowApplies(t *testing.T) {
	spec := airflow.TaskSpec{
		TaskID: "t", ExecutionTimeout: time.Minute, Retries: 2, RetryDelay: pointerTo(time.Second),
		RetryExponentialBackoff: 2, MaxRetryDelay: time.Hour, Queue: "python", Pool: "p", PoolSlots: pointerTo(2),
		PriorityWeight: pointerTo(3), WeightRule: airflow.WeightRuleAbsolute, Executor: "e",
		TriggerRule: airflow.TriggerRuleAllDone, DependsOnPast: true, IgnoreFirstDependsOnPast: true,
		WaitForDownstream: true, WaitForPastDependsBeforeSkipping: true, MaxActiveTisPerDag: 1,
		MaxActiveTisPerDagrun: 2, StartDate: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		EndDate: time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC), Owner: "me", DocMD: "doc",
		TaskDisplayName: "Put",
	}
	for name, task := range map[string]airflow.OperatorTask{
		"a binding": putObject(put("k")), "UseOperator": airflow.UseOperator("a.B", nil),
	} {
		t.Run(name, func(t *testing.T) {
			dag := airflow.Dag("d")
			dag.Task(task, spec)

			got := serializedTask(t, dag, "t")

			assert.Equal(t, 2, got["retries"])
			assert.Equal(t, 60.0, got["execution_timeout"])
			assert.Equal(t, "python", got["queue"])
			assert.Equal(t, "p", got["pool"])
			assert.Equal(t, true, got["depends_on_past"])
			assert.Equal(t, "all_done", got["trigger_rule"])
			assert.Equal(t, "me", got["owner"])
		})
	}
}

func TestAPythonOperatorTaskRefusesWhatAnOperatorTaskRefuses(t *testing.T) {
	loop := airflow.Dag("loop")
	poll := loop.TaskGroup("poll")
	body := poll.Task(produce)
	poll.Loop(2)
	mappedDag := airflow.Dag("mapped")
	mappedUp := mappedDag.MappedTask(
		mappedProduce, airflow.Inputs(airflow.Expand(airflow.Literal([]int{1, 2}))),
	)
	tests := []struct {
		name string
		call func()
		want string
	}{
		{"a mapped binding", func() {
			airflow.Dag("d").MappedTask(putObject(put("k")), airflow.TaskSpec{TaskID: "e"})
		}, `airflow.DagRef.MappedTask: task "e" of Dag "d" is an operator that Python implements, which cannot be mapped`},
		{"a mapped UseOperator", func() {
			airflow.Dag("d").
				MappedTask(airflow.UseOperator("a.B", nil), airflow.TaskSpec{TaskID: "e"})
		}, `airflow.DagRef.MappedTask: task "e" of Dag "d" is an operator that Python implements, which cannot be mapped`},
		{"inputs", func() {
			airflow.Dag("d").Task(putObject(put("k")), airflow.TaskSpec{TaskID: "e"},
				airflow.Inputs(airflow.Literal(1)))
		}, `airflow.DagRef.Task: task "e" of Dag "d" takes no airflow.Inputs, because its operator holds its arguments`},
		{"no task_id", func() {
			airflow.Dag("d").Task(airflow.UseOperator("a.B", nil))
		}, `airflow.DagRef.Task: Dag "d": an operator task has no Go function to take a task_id from; set one with airflow.TaskSpec{TaskID: ...}`},
		{"a result of a mapped task, from a binding", func() {
			mappedDag.Task(
				putObject(
					putArgs{
						Bucket: "b",
						Key:    airflow.Of("k"),
						Body:   airflow.ResultOf[any](mappedUp),
					},
				),
				airflow.TaskSpec{TaskID: "e"},
			)
		}, `airflow.DagRef.Task: task "e" of Dag "mapped": argument "body" reads every instance of "mappedProduce", which Python cannot take as an operator argument`},
		{"a result of a mapped task, from UseOperator", func() {
			mappedDag.Task(
				airflow.UseOperator("a.B", map[string]any{"x": mappedUp}),
				airflow.TaskSpec{TaskID: "f"},
			)
		}, `airflow.DagRef.Task: task "f" of Dag "mapped": argument "x" reads every instance of "mappedProduce", which Python cannot take as an operator argument`},
		{"a result of a loop body, read from outside", func() {
			loop.Task(
				putObject(
					putArgs{Bucket: "b", Key: airflow.Of("k"), Body: airflow.ResultOf[any](body)},
				),
				airflow.TaskSpec{TaskID: "reader"},
			)
			airflow.Bundle().Register(loop)
		}, `airflow.BundleRef.Register: task "reader" of Dag "loop": argument "body" reads every instance of "poll.produce", which Python cannot take as an operator argument`},
		{"a result of a task that returns none", func() {
			dag := airflow.Dag("none")
			quiet := dag.Task(
				newQuiet(echoArgs{Text: airflow.Of("t")}),
				airflow.TaskSpec{TaskID: "q"},
			)
			dag.Task(
				airflow.UseOperator("a.B", map[string]any{"x": quiet}),
				airflow.TaskSpec{TaskID: "e"},
			)
		}, `airflow.DagRef.Task: task "e" of Dag "none": argument "x" takes the result of task "q", which returns no result`},
		{"a result of another Dag", func() {
			other := airflow.Dag("other").Task(produce)
			airflow.Dag("d").Task(airflow.UseOperator("a.B", map[string]any{"x": other}),
				airflow.TaskSpec{TaskID: "e"})
		}, `airflow.DagRef.Task: task "e" of Dag "d": argument "x" takes the result of task "produce", which belongs to Dag "other"`},
		{"a condition", func() {
			airflow.Dag("d").If(putObject(put("k")), airflow.TaskSpec{TaskID: "e"})
		}, `airflow.DagRef.If: task "e" of Dag "d" is an operator that Python implements, which cannot be a condition or a switch`},
		{"a switch", func() {
			airflow.Dag("d").Switch(airflow.UseOperator("a.B", nil), airflow.TaskSpec{TaskID: "e"})
		}, `airflow.DagRef.Switch: task "e" of Dag "d" is an operator that Python implements, which cannot be a condition or a switch`},
		{"a Go operator as a condition", func() {
			airflow.Dag("d").
				If(newEcho(echoArgs{Text: airflow.Of("t")}), airflow.TaskSpec{TaskID: "e"})
		}, `airflow.DagRef.If: task "e" of Dag "d" is an operator task, which cannot be a condition or a switch`},
		{"a sensor", func() {
			airflow.Dag("d").Sensor(putObject(put("k")), airflow.TaskSpec{TaskID: "e"})
		}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer func() {
				r := recover()
				require.NotNil(t, r, "expected a panic")
				if tt.want != "" {
					assert.Equal(t, tt.want, r)
				}
			}()
			tt.call()
		})
	}
}

// badString is not valid UTF-8.
const badString = "a\xffb"

type refHolder struct{ Ref *airflow.TaskRef }

func TestUseOperatorPanics(t *testing.T) {
	dag := airflow.Dag("d")
	up := dag.Task(produce)
	var nilRef *airflow.TaskRef
	tests := []struct {
		name      string
		classpath string
		kwargs    map[string]any
		want      string
	}{
		{"empty classpath", "", nil, "airflow.UseOperator: classpath is empty"},
		{"no dot", "BashOperator", nil, wantClasspath("BashOperator")},
		{"empty module", ".BashOperator", nil, wantClasspath(".BashOperator")},
		{"empty class", "airflow.providers.", nil, wantClasspath("airflow.providers.")},
		{"a dot only", ".", nil, wantClasspath(".")},
		{
			"invalid UTF-8 classpath", badString + ".C", nil,
			`airflow.UseOperator: classpath "a\xffb.C" is not valid UTF-8`,
		},
		{
			"empty name",
			"a.B",
			map[string]any{"": 1},
			"airflow.UseOperator: kwargs has an empty argument name",
		},
		{
			"invalid UTF-8 name", "a.B",
			map[string]any{badString: 1},
			`airflow.UseOperator: argument name "a\xffb" is not valid UTF-8`,
		},
		{
			"invalid UTF-8 value", "a.B",
			map[string]any{"x": badString},
			`airflow.UseOperator: argument "x": string holds a string that is not valid UTF-8, which JSON cannot carry`,
		},
		{
			"invalid UTF-8 in a map key", "a.B",
			map[string]any{"x": map[string]int{badString: 1}},
			`airflow.UseOperator: argument "x": map[string]int holds a string that is not valid UTF-8, which JSON cannot carry`,
		},
		{
			"invalid UTF-8 in a slice", "a.B",
			map[string]any{"x": []any{1, badString}},
			`airflow.UseOperator: argument "x": []interface {} holds a string that is not valid UTF-8, which JSON cannot carry`,
		},
		{
			"a func", "a.B",
			map[string]any{"x": func() {}},
			`airflow.UseOperator: argument "x": json: unsupported type: func()`,
		},
		{
			"NaN", "a.B",
			map[string]any{"x": math.NaN()},
			`airflow.UseOperator: argument "x": json: unsupported value: NaN`,
		},
		{
			"+Inf", "a.B",
			map[string]any{"x": math.Inf(1)},
			`airflow.UseOperator: argument "x": json: unsupported value: +Inf`,
		},
		{
			"a Duration in a map", "a.B",
			map[string]any{"x": map[string]any{"d": time.Second}},
			`airflow.UseOperator: argument "x": map[string]interface {} holds a time.Duration, which only a ` +
				`field of exactly that type can carry; pass seconds as a number or a time as an RFC 3339 string`,
		},
		{
			"a nil task", "a.B",
			map[string]any{"x": nilRef},
			`airflow.UseOperator: argument "x" is a nil task`,
		},
		{
			"a task in a map", "a.B",
			map[string]any{"x": map[string]any{"t": up}},
			`airflow.UseOperator: argument "x" holds a task result inside a value; a task result must be the whole argument`,
		},
		{
			"a task in a slice", "a.B",
			map[string]any{"x": []*airflow.TaskRef{up}},
			`airflow.UseOperator: argument "x" holds a task result inside a value; a task result must be the whole argument`,
		},
		{
			"a task in a struct", "a.B",
			map[string]any{"x": refHolder{Ref: up}},
			`airflow.UseOperator: argument "x" holds a task result inside a value; a task result must be the whole argument`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.PanicsWithValue(
				t,
				tt.want,
				func() { airflow.UseOperator(tt.classpath, tt.kwargs) },
			)
		})
	}
}

func TestUseOperatorRefusesAnObjectStoragePathAtAnyDepth(t *testing.T) {
	path := airflow.ObjectStoragePath("s3://bucket/key")
	type holder struct{ Where *airflow.ObjectStoragePathRef }
	const tail = `holds an airflow.ObjectStoragePath, which a Python worker passes to the operator as a dict ` +
		`and not as a path; pass a string, such as the text of the path`
	tests := []struct {
		name  string
		value any
		want  string
	}{
		{"the whole argument", path, `airflow.UseOperator: argument "x" ` + tail},
		{"in a map", map[string]any{"a": []any{path}}, `airflow.UseOperator: argument "x" ` + tail},
		{"in a struct", holder{Where: path}, `airflow.UseOperator: argument "x" ` + tail},
		{
			"by value",
			map[string]any{"a": *path},
			`airflow.UseOperator: argument "x" holds an airflow.ObjectStoragePathRef by value, ` +
				"which encoding/json writes as {} where it cannot take its address, and no error says so; hold it as a *airflow.ObjectStoragePathRef",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.PanicsWithValue(t, tt.want, func() {
				airflow.UseOperator("a.B", map[string]any{"x": tt.value})
			})
		})
	}
	assert.NotPanics(t, func() { airflow.UseOperator("a.B", map[string]any{"x": path.String()}) })
}

func TestABindingRefusesAnObjectStoragePathInAnArgument(t *testing.T) {
	path := airflow.ObjectStoragePath("s3://bucket/key")
	body := airflow.Of[any](map[string]any{"deep": []any{path}})
	assert.PanicsWithValue(
		t,
		`airflow.DagRef.Task: task "t" of Dag "d": argument "body" holds an airflow.ObjectStoragePath, `+
			`which a Python worker passes to the operator as a dict and not as a path; pass a string, `+
			`such as the text of the path`,
		func() {
			airflow.Dag("d").Task(
				putObject(
					putArgs{Bucket: "b", Key: airflow.Of("k"), Body: body},
				), airflow.TaskSpec{TaskID: "t"},
			)
		},
	)
}

func TestABindingRefusesAnObjectStoragePathHeldByValue(t *testing.T) {
	path := airflow.ObjectStoragePath("s3://bucket/key")
	for name, body := range map[string]any{
		"whole":     *path,
		"in a map":  map[string]any{"a": *path},
		"in struct": struct{ P airflow.ObjectStoragePathRef }{*path},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				message := fmt.Sprint(recover())
				assert.Contains(t, message, `task "t" of Dag "d": argument "body": `)
				assert.Contains(t, message, "holds an airflow.ObjectStoragePathRef by value, "+
					"which encoding/json writes as {} where it cannot take its address; hold it as a *airflow.ObjectStoragePathRef")
			}()
			airflow.Dag("d").Task(
				putObject(putArgs{Bucket: "b", Key: airflow.Of("k"), Body: airflow.Of(body)}),
				airflow.TaskSpec{TaskID: "t"},
			)
		})
	}
}

func TestAnIsSensorBindingAndUseSensorWriteIsSensorOnly(t *testing.T) {
	type sensorArgs struct {
		Path string `airflow:"filepath,required"`
	}
	bound := provider.Define[sensorArgs, any](
		provider.Meta{Module: "example.sensors", ClassName: "FileSensor", IsSensor: true}, nil,
	)
	dag := airflow.Dag("d", airflow.DagSpec{Queue: "go"})
	dag.Task(bound(sensorArgs{Path: "/x"}), airflow.TaskSpec{TaskID: "bound"})
	dag.Task(
		airflow.UseSensor("a.FileSensor", map[string]any{"filepath": "/x"}),
		airflow.TaskSpec{TaskID: "used"},
	)
	dag.Task(airflow.UseOperator("a.B", nil), airflow.TaskSpec{TaskID: "operator"})
	dag.Task(putObject(put("k")), airflow.TaskSpec{TaskID: "plain"})

	for _, id := range []string{"bound", "used"} {
		task := serializedTask(t, dag, id)
		assert.Equal(t, true, task["_is_sensor"], id)
		assert.NotContains(t, task, "reschedule", id)
		assert.NotContains(t, task, "ui_color", id)
	}
	assert.NotContains(t, serializedTask(t, dag, "operator"), "_is_sensor")
	assert.NotContains(t, serializedTask(t, dag, "plain"), "_is_sensor")
}

func TestDefinePanicsForIsSensorWithAConstructor(t *testing.T) {
	assert.PanicsWithValue(t,
		"provider.Define: Meta.IsSensor is for a binding, which has a nil constructor; "+
			"add a sensor of Go code with DagRef.Sensor",
		func() {
			provider.Define[putArgs, any](
				provider.Meta{Module: "m", ClassName: "C", IsSensor: true},
				func() airflow.Operator[putArgs, any] { return nil },
			)
		})
}

func wantClasspath(classpath string) string {
	return fmt.Sprintf("airflow.UseOperator: classpath %q must be a module and a class, such as "+
		`"airflow.providers.standard.operators.bash.BashOperator"`, classpath)
}

func TestUseOperatorCopiesItsKwargs(t *testing.T) {
	kwargs := map[string]any{"a": "1", "m": map[string]any{"k": "v"}}
	task := airflow.UseOperator("a.B", kwargs)
	kwargs["a"] = "changed"
	kwargs["m"].(map[string]any)["k"] = "changed"
	kwargs["added"] = true
	dag := airflow.Dag("d")
	dag.Task(task, airflow.TaskSpec{TaskID: "t"})

	assert.Equal(t, []any{
		kwarg("a", "1", nil), kwarg("m", map[string]any{"k": "v"}, nil),
	}, serializedTask(t, dag, "t")["_operator_kwargs"])
}

func TestAUseOperatorKwargMarshalJSONRunsOutsideTheDagLock(t *testing.T) {
	dag := airflow.Dag("d")

	task := airflow.UseOperator("a.B", map[string]any{"v": callsTheDag{dag: dag}})
	dag.Task(task, airflow.TaskSpec{TaskID: "t"})

	assert.Equal(t, []any{kwarg("v", "x", nil)}, serializedTask(t, dag, "t")["_operator_kwargs"])
	assert.True(
		t,
		strings.Contains(
			fmt.Sprint(serializedTask(t, dag, "added_by_marshal")["task_id"]),
			"added",
		),
	)
}

func TestABindingRefusesAStringThatIsNotValidUTF8(t *testing.T) {
	tests := map[string]putArgs{
		"a plain field":      {Bucket: badString, Key: airflow.Of("k"), Body: airflow.Of[any]("")},
		"a template literal": {Bucket: "b", Key: airflow.Of(badString), Body: airflow.Of[any]("")},
		"a map value": {
			Bucket: "b", Key: airflow.Of("k"), Body: airflow.Of[any](""), Tags: map[string]string{"a": badString},
		},
		"a nested template value": {
			Bucket: "b", Key: airflow.Of("k"), Body: airflow.Of[any](map[string]any{"x": []any{badString}}),
		},
	}
	for name, args := range tests {
		t.Run(name, func(t *testing.T) {
			defer func() {
				r := recover()
				require.NotNil(t, r)
				assert.Contains(
					t,
					r,
					"holds a string that is not valid UTF-8, which JSON cannot carry",
				)
			}()
			airflow.Dag("d").Task(putObject(args), airflow.TaskSpec{TaskID: "t"})
		})
	}
}
