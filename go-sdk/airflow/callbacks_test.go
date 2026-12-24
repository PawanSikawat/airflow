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
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/deadline"
	"github.com/apache/airflow/go-sdk/python"
)

func cbTask(airflow.Context) error                     { return nil }
func cbCondition(airflow.Context) (bool, error)        { return true, nil }
func cbPick(airflow.Context) (*airflow.TaskRef, error) { return nil, nil }
func cbList(airflow.Context) ([]string, error)         { return nil, nil }
func cbItem(airflow.Context, string) error             { return nil }
func cbGate(airflow.Context) (bool, error)             { return true, nil }
func cbFunc(airflow.CallbackContext) error             { return nil }
func cbOther(airflow.CallbackContext) error            { return nil }
func ref(path string) airflow.Callback                 { return python.CallbackRef(path, nil) }
func refWith(path string, kwargs python.Kwargs) airflow.Callback {
	return python.CallbackRef(path, kwargs)
}

// panics returns what f panics with, or fails.
func panics(t *testing.T, f func()) (msg string) {
	t.Helper()
	defer func() { msg = fmt.Sprint(recover()) }()
	f()
	t.Fatal("expected a panic")
	return ""
}

// withTask adds the one task that a Dag needs to be serialized.
func withTask(dag *airflow.DagRef) *airflow.DagRef {
	dag.Task(cbTask)
	return dag
}

func serialized(t *testing.T, dag *airflow.DagRef) map[string]any {
	t.Helper()
	airflow.Bundle().Register(dag)
	raw, err := json.Marshal(airflow.SerializeDag(dag, "/bundles/app/etl", "etl"))
	require.NoError(t, err)
	var payload map[string]any
	require.NoError(t, json.Unmarshal(raw, &payload))
	return payload["dag"].(map[string]any)
}

func serializedOf(t *testing.T, dag map[string]any, taskID string) map[string]any {
	t.Helper()
	for _, task := range dag["tasks"].([]any) {
		fields := task.(map[string]any)["__var"].(map[string]any)
		if fields["task_id"] == taskID {
			return fields
		}
	}
	require.Failf(t, "no serialized task", "the serialized Dag has no task %q", taskID)
	return nil
}

// taskLists sets one list of a TaskSpec by the name of its field.
func taskLists(field string, list []airflow.Callback) airflow.TaskSpec {
	spec := airflow.TaskSpec{TaskID: "t"}
	switch field {
	case "OnExecuteCallback":
		spec.OnExecuteCallback = list
	case "OnSuccessCallback":
		spec.OnSuccessCallback = list
	case "OnFailureCallback":
		spec.OnFailureCallback = list
	case "OnRetryCallback":
		spec.OnRetryCallback = list
	case "OnSkippedCallback":
		spec.OnSkippedCallback = list
	default:
		panic("no task list " + field)
	}
	return spec
}

var taskListFields = map[string]string{
	"OnExecuteCallback": "on_execute_callback",
	"OnSuccessCallback": "on_success_callback",
	"OnFailureCallback": "on_failure_callback",
	"OnRetryCallback":   "on_retry_callback",
	"OnSkippedCallback": "on_skipped_callback",
}

func pyForm(path string, kwargs map[string]any) map[string]any {
	if kwargs == nil {
		kwargs = map[string]any{}
	}
	return map[string]any{"kind": "python_sync", "path": path, "kwargs": kwargs}
}

// shapes are the lists a placement can hold, with what the serializer writes for each: the flag,
// and the references in callback_defs.
var acceptedShapes = []struct {
	name  string
	list  func() []airflow.Callback
	flag  bool
	forms []any
}{
	{"nil", func() []airflow.Callback { return nil }, false, nil},
	{"empty", func() []airflow.Callback { return []airflow.Callback{} }, false, nil},
	{
		"one function",
		func() []airflow.Callback { return []airflow.Callback{airflow.CallbackFunc(cbFunc)} },
		true, nil,
	},
	{
		"one reference",
		func() []airflow.Callback { return []airflow.Callback{ref("my_plugin.notify")} },
		true,
		[]any{pyForm("my_plugin.notify", nil)},
	},
	{
		"a function and then a reference",
		func() []airflow.Callback {
			return []airflow.Callback{airflow.CallbackFunc(cbFunc), ref("my_plugin.notify")}
		},
		true,
		[]any{pyForm("my_plugin.notify", nil)},
	},
	{
		"a reference and then a function",
		func() []airflow.Callback {
			return []airflow.Callback{ref("my_plugin.notify"), airflow.CallbackFunc(cbFunc)}
		},
		true,
		[]any{pyForm("my_plugin.notify", nil)},
	},
	{
		"three functions",
		func() []airflow.Callback {
			return []airflow.Callback{
				airflow.CallbackFunc(
					cbFunc,
				), airflow.CallbackFunc(cbOther), airflow.CallbackFunc(cbFunc),
			}
		},
		true, nil,
	},
	{
		"references keep their order, and the same one twice is written twice",
		func() []airflow.Callback {
			return []airflow.Callback{ref("b.second"), ref("a.first"), ref("b.second")}
		},
		true,
		[]any{pyForm("b.second", nil), pyForm("a.first", nil), pyForm("b.second", nil)},
	},
	{
		"a path is written stripped and a nested context is data",
		func() []airflow.Callback {
			return []airflow.Callback{
				refWith(" my_plugin.notify ", python.Kwargs{"n": map[string]any{"context": 1}}),
			}
		},
		true,
		[]any{pyForm("my_plugin.notify", map[string]any{"n": map[string]any{
			"__type": "dict", "__var": map[string]any{"context": 1.0},
		}})},
	},
}

func TestADagListsItsCallbacksAsFlagsAndReferences(t *testing.T) {
	for _, field := range []string{"has_on_success_callback", "has_on_failure_callback"} {
		for _, shape := range acceptedShapes {
			t.Run(field+"/"+shape.name, func(t *testing.T) {
				spec := airflow.DagSpec{}
				if field == "has_on_success_callback" {
					spec.OnSuccessCallback = shape.list()
				} else {
					spec.OnFailureCallback = shape.list()
				}
				dag := serialized(t, withTask(airflow.Dag("d", spec)))

				if shape.flag {
					assert.Equal(t, true, dag[field])
				} else {
					assert.NotContains(t, dag, field)
				}
				if shape.forms == nil {
					assert.NotContains(t, dag, "callback_defs")
					return
				}
				assert.Equal(
					t,
					map[string]any{
						strings.TrimPrefix(field, "has_"): shape.forms,
					},
					dag["callback_defs"],
				)
			})
		}
	}
}

func TestATaskListsItsCallbacksAsFlagsAndReferences(t *testing.T) {
	for field, key := range taskListFields {
		for _, shape := range acceptedShapes {
			t.Run(field+"/"+shape.name, func(t *testing.T) {
				dag := airflow.Dag("d")
				dag.Task(cbTask, taskLists(field, shape.list()))
				task := serializedOf(t, serialized(t, dag), "t")

				for _, other := range taskListFields {
					if other != key {
						assert.NotContains(t, task, "has_"+other)
					}
				}
				if !shape.flag {
					assert.NotContains(t, task, "has_"+key)
					assert.NotContains(t, task, "callback_defs")
					return
				}
				assert.Equal(t, true, task["has_"+key])
				if shape.forms == nil {
					assert.NotContains(t, task, "callback_defs")
				} else {
					assert.Equal(t, map[string]any{key: shape.forms}, task["callback_defs"])
				}
			})
		}
	}
}

func TestATaskWritesEveryCallbackTypeApart(t *testing.T) {
	dag := airflow.Dag("d")
	dag.Task(cbTask, airflow.TaskSpec{
		TaskID:            "t",
		OnExecuteCallback: []airflow.Callback{ref("a.execute")},
		OnSuccessCallback: []airflow.Callback{airflow.CallbackFunc(cbFunc)},
		OnFailureCallback: []airflow.Callback{ref("a.fail1"), ref("a.fail2")},
		OnRetryCallback:   []airflow.Callback{airflow.CallbackFunc(cbFunc), ref("a.retry")},
		OnSkippedCallback: []airflow.Callback{ref("a.skip")},
	})

	task := serializedOf(t, serialized(t, dag), "t")

	for _, key := range taskListFields {
		assert.Equal(t, true, task["has_"+key], key)
	}
	assert.Equal(t, map[string]any{
		"on_execute_callback": []any{pyForm("a.execute", nil)},
		"on_failure_callback": []any{pyForm("a.fail1", nil), pyForm("a.fail2", nil)},
		"on_retry_callback":   []any{pyForm("a.retry", nil)},
		"on_skipped_callback": []any{pyForm("a.skip", nil)},
	}, task["callback_defs"], "a type with only functions has no entry")
}

// every kind of task takes the callbacks as a plain task does.
func TestEveryKindOfTaskTakesCallbacks(t *testing.T) {
	spec := func(id string) airflow.TaskSpec {
		return airflow.TaskSpec{
			TaskID: id, OnFailureCallback: []airflow.Callback{ref("my_plugin.notify")},
		}
	}
	dag := airflow.Dag("d")
	dag.Task(cbTask, spec("plain"))
	dag.Setup(cbTask, spec("setup"))
	dag.Teardown(cbTask, spec("teardown"))
	dag.If(cbCondition, spec("condition")).Then(dag.Task(cbTask, spec("then")))
	dag.Switch(cbPick, spec("switch")).Case(dag.Task(cbTask, spec("case")))
	dag.Task(airflow.TriggerDagRun(airflow.TriggerDagRunSpec{DagID: "o"}), spec("trigger"))
	group := dag.TaskGroup("g")
	group.Task(cbTask, spec("in_group"))
	group.TaskGroup("inner").Task(cbTask, spec("in_nested_group"))
	body := dag.TaskGroup("loop_body")
	body.Task(cbTask, spec("in_loop_body"))
	body.Loop(2)
	files := dag.Task(cbList, airflow.TaskSpec{TaskID: "files"})
	dag.MappedTask(cbItem, spec("mapped"), airflow.Inputs(airflow.Expand(files)))

	got := serialized(t, dag)

	want := map[string]any{"on_failure_callback": []any{pyForm("my_plugin.notify", nil)}}
	for _, id := range []string{
		"plain", "setup", "teardown", "condition", "then", "switch", "case", "trigger",
		"g.in_group", "g.inner.in_nested_group", "loop_body.in_loop_body",
	} {
		id = strings.TrimPrefix(id, "g.inner.")
		id = strings.TrimPrefix(id, "g.")
		id = strings.TrimPrefix(id, "loop_body.")
		task := serializedOfPrefixed(t, got, id)
		assert.Equal(t, true, task["has_on_failure_callback"], id)
		assert.Equal(t, want, task["callback_defs"], id)
	}
	mapped := serializedOfPrefixed(t, got, "mapped")
	assert.NotContains(
		t,
		mapped,
		"has_on_failure_callback",
		"a mapped task carries its settings apart",
	)
	assert.NotContains(t, mapped, "callback_defs")
	partial := mapped["partial_kwargs"].(map[string]any)
	assert.Equal(t, true, partial["has_on_failure_callback"])
	assert.Equal(t, want, partial["callback_defs"])
}

// serializedOfPrefixed finds a task by the end of its task_id, because a group prefixes it.
func serializedOfPrefixed(t *testing.T, dag map[string]any, suffix string) map[string]any {
	t.Helper()
	for _, task := range dag["tasks"].([]any) {
		fields := task.(map[string]any)["__var"].(map[string]any)
		if id := fields["task_id"].(string); id == suffix || strings.HasSuffix(id, "."+suffix) {
			return fields
		}
	}
	require.Failf(t, "no serialized task", "the serialized Dag has no task %q", suffix)
	return nil
}

func TestADeadlineAlertIsWrittenWithTheDagAndNoAlertIsNull(t *testing.T) {
	alert := airflow.DeadlineAlert{
		Name: "sla", Reference: deadline.DagRunQueuedAt(), Interval: time.Hour, Callback: ref("my_plugin.page"),
	}
	second := airflow.DeadlineAlert{
		Reference: deadline.AverageRuntime(), Interval: 1500 * time.Millisecond,
		Callback: python.AsyncCallbackRef("my_plugin.async_page", nil),
	}
	tests := []struct {
		name   string
		alerts []airflow.DeadlineAlert
		want   any
	}{
		{"nil", nil, nil},
		{"empty", []airflow.DeadlineAlert{}, nil},
		{"one", []airflow.DeadlineAlert{alert}, []any{map[string]any{
			"name": "sla", "reference": map[string]any{"kind": "dag_run_queued_at"},
			"interval": 3600.0, "callback": pyForm("my_plugin.page", nil),
		}}},
		{"two, in order", []airflow.DeadlineAlert{second, alert}, []any{
			map[string]any{
				"reference": map[string]any{"kind": "average_runtime"}, "interval": 1.5,
				"callback": map[string]any{
					"kind":   "python_async",
					"path":   "my_plugin.async_page",
					"kwargs": map[string]any{},
				},
			},
			map[string]any{
				"name": "sla", "reference": map[string]any{"kind": "dag_run_queued_at"},
				"interval": 3600.0, "callback": pyForm("my_plugin.page", nil),
			},
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dag := serialized(t, airflow.Dag("d", airflow.DagSpec{Deadline: tt.alerts}))

			require.Contains(t, dag, "deadline")
			assert.Equal(t, tt.want, dag["deadline"])
		})
	}
}

func TestADeadlineAlertIsCheckedWhereTheDagIsDeclared(t *testing.T) {
	good := airflow.DeadlineAlert{Reference: deadline.DagRunQueuedAt(), Callback: ref("a.b")}
	tests := []struct {
		name  string
		alert airflow.DeadlineAlert
		want  string
	}{
		{
			"a nil reference",
			airflow.DeadlineAlert{Callback: ref("a.b")},
			"airflow.DagSpec.Deadline[1].Reference is nil; use the deadline package or python.DeadlineReferenceRef",
		},
		{
			"a nil callback",
			airflow.DeadlineAlert{Reference: deadline.DagRunQueuedAt()},
			"airflow.DagSpec.Deadline[1].Callback is nil",
		},
		{"a negative interval", airflow.DeadlineAlert{
			Reference: deadline.DagRunQueuedAt(), Interval: -30 * time.Minute, Callback: ref("a.b"),
		}, "airflow.DagSpec.Deadline[1].Interval is -30m0s, which is before the reference. Python allows it, but " +
			"Airflow's Dag processor does not accept it for a Lang SDK Dag; use an Interval that is not negative"},
		{"a function of this SDK", airflow.DeadlineAlert{
			Reference: deadline.DagRunQueuedAt(), Callback: airflow.CallbackFunc(cbFunc),
		}, "airflow.DagSpec.Deadline[1].Callback is an airflow.CallbackFunc, which a worker runs through a " +
			"coordinator, and that needs a callback queue this SDK does not take. Pass a python.CallbackRef or a " +
			"python.AsyncCallbackRef"},
		{"a reference with a bad path", airflow.DeadlineAlert{
			Reference: deadline.DagRunQueuedAt(), Callback: ref("my plugin"),
		}, `airflow.DagSpec.Deadline[1].Callback: python.CallbackRef needs the import path of a Python callback, ` +
			`such as "my_plugin.alerts.notify", not "my plugin"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			msg := panics(t, func() {
				airflow.Dag("d", airflow.DagSpec{Deadline: []airflow.DeadlineAlert{good, tt.alert}})
			})

			assert.Equal(t, `airflow.Dag: Dag "d": `+tt.want, msg)
		})
	}
}

// rejected are the lists that no placement takes, with the text after the position of the list.
var rejectedShapes = []struct {
	name string
	list func() []airflow.Callback
	want string
}{
	{
		"a nil element", func() []airflow.Callback { return []airflow.Callback{nil} },
		"%s[0] is nil, which is not a callback; use an airflow.CallbackFunc or a python.CallbackRef",
	},
	{"a nil element after a good one", func() []airflow.Callback {
		return []airflow.Callback{airflow.CallbackFunc(cbFunc), nil}
	}, "%s[1] is nil, which is not a callback; use an airflow.CallbackFunc or a python.CallbackRef"},
	{"a typed nil pointer", func() []airflow.Callback {
		var nothing *foreignCallback
		return []airflow.Callback{nothing}
	}, "%s[0] is nil, which is not a callback; use an airflow.CallbackFunc or a python.CallbackRef"},
	{"a nil function", func() []airflow.Callback {
		return []airflow.Callback{ref("a.b"), airflow.CallbackFunc(nil)}
	}, "%s[1] is a nil airflow.CallbackFunc"},
	{"a type of another package", func() []airflow.Callback {
		return []airflow.Callback{foreignCallback{}}
	}, "%s[0] has type airflow_test.foreignCallback, which is not an airflow.CallbackFunc or a python.CallbackRef"},
	{"an async reference", func() []airflow.Callback {
		return []airflow.Callback{python.AsyncCallbackRef("a.b", nil)}
	}, "%s[0] is a python.AsyncCallbackRef, which only a deadline alert takes"},
	{"a reference with an executor", func() []airflow.Callback {
		return []airflow.Callback{
			python.CallbackRef("a.b", nil, python.CallbackOptions{Executor: "CeleryExecutor"}),
		}
	}, "%s[0] is a python.CallbackRef with an Executor, which only the callback of a deadline alert takes"},
	{
		"a bad path", func() []airflow.Callback { return []airflow.Callback{ref("my plugin")} },
		`%s[0]: python.CallbackRef needs the import path of a Python callback, such as ` +
			`"my_plugin.alerts.notify", not "my plugin"`,
	},
	{
		"an empty path", func() []airflow.Callback { return []airflow.Callback{ref("")} },
		`%s[0]: python.CallbackRef needs the import path of a Python callback, such as ` +
			`"my_plugin.alerts.notify", not ""`,
	},
	{"a context argument", func() []airflow.Callback {
		return []airflow.Callback{refWith("a.b", python.Kwargs{"context": 1})}
	}, `%s[0]: python.CallbackRef arguments cannot use the name "context", which Airflow passes the context in`},
	{"a blank executor", func() []airflow.Callback {
		return []airflow.Callback{
			python.CallbackRef("a.b", nil, python.CallbackOptions{Executor: "  "}),
		}
	}, "%s[0]: python.CallbackRef Executor must not be blank"},
}

func TestADagRefusesWhatNoCallbackListTakes(t *testing.T) {
	for _, field := range []string{"OnSuccessCallback", "OnFailureCallback"} {
		for _, shape := range rejectedShapes {
			t.Run(field+"/"+shape.name, func(t *testing.T) {
				spec := airflow.DagSpec{}
				if field == "OnSuccessCallback" {
					spec.OnSuccessCallback = shape.list()
				} else {
					spec.OnFailureCallback = shape.list()
				}

				msg := panics(t, func() { airflow.Dag("d", spec) })

				assert.Equal(t,
					`airflow.Dag: Dag "d": `+fmt.Sprintf(shape.want, "airflow.DagSpec."+field), msg)
			})
		}
	}
}

func TestATaskRefusesWhatNoCallbackListTakes(t *testing.T) {
	adders := map[string]func(dag *airflow.DagRef, spec airflow.TaskSpec){
		"airflow.DagRef.Task":     func(d *airflow.DagRef, s airflow.TaskSpec) { d.Task(cbTask, s) },
		"airflow.DagRef.Setup":    func(d *airflow.DagRef, s airflow.TaskSpec) { d.Setup(cbTask, s) },
		"airflow.DagRef.Teardown": func(d *airflow.DagRef, s airflow.TaskSpec) { d.Teardown(cbTask, s) },
		"airflow.DagRef.If":       func(d *airflow.DagRef, s airflow.TaskSpec) { d.If(cbCondition, s) },
		"airflow.DagRef.Switch":   func(d *airflow.DagRef, s airflow.TaskSpec) { d.Switch(cbPick, s) },
		"airflow.DagRef.MappedTask": func(d *airflow.DagRef, s airflow.TaskSpec) {
			d.MappedTask(cbItem, s, airflow.Inputs(airflow.Expand(airflow.Literal([]string{"a"}))))
		},
		"airflow.TaskGroupRef.Task": func(d *airflow.DagRef, s airflow.TaskSpec) { d.TaskGroup("g").Task(cbTask, s) },
	}
	for method, add := range adders {
		for field := range taskListFields {
			for _, shape := range rejectedShapes {
				t.Run(method+"/"+field+"/"+shape.name, func(t *testing.T) {
					id := "t"
					if strings.HasPrefix(method, "airflow.TaskGroupRef") {
						id = "g.t"
					}

					msg := panics(
						t,
						func() { add(airflow.Dag("d"), taskLists(field, shape.list())) },
					)

					assert.Equal(t, fmt.Sprintf(`%s: task %q of Dag "d": `, method, id)+
						fmt.Sprintf(shape.want, "airflow.TaskSpec."+field), msg)
				})
			}
		}
	}
}

func TestATriggerDagRunTaskRefusesWhatNoCallbackListTakes(t *testing.T) {
	msg := panics(t, func() {
		airflow.Dag("d").Task(
			airflow.TriggerDagRun(airflow.TriggerDagRunSpec{DagID: "o"}),
			taskLists("OnSkippedCallback", []airflow.Callback{nil}),
		)
	})

	assert.Equal(
		t,
		`airflow.DagRef.Task: task "t" of Dag "d": airflow.TaskSpec.OnSkippedCallback[0] is nil, `+
			`which is not a callback; use an airflow.CallbackFunc or a python.CallbackRef`,
		msg,
	)
}

func TestAPythonCallbackIsCopiedWhenItIsBuilt(t *testing.T) {
	kwargs := python.Kwargs{"to": "ops"}
	callback := python.CallbackRef("my_plugin.notify", kwargs)
	dag := airflow.Dag("d", airflow.DagSpec{OnFailureCallback: []airflow.Callback{callback}})
	kwargs["to"] = "changed"
	kwargs["extra"] = 1

	got := serialized(t, withTask(dag))

	assert.Equal(t, map[string]any{"on_failure_callback": []any{
		pyForm("my_plugin.notify", map[string]any{"to": "ops"}),
	}}, got["callback_defs"])
}

func TestTheListOfADagIsCopiedWhenItIsDeclared(t *testing.T) {
	list := []airflow.Callback{ref("a.first")}
	dag := airflow.Dag("d", airflow.DagSpec{OnSuccessCallback: list})
	list[0] = ref("a.changed")
	list = append(list, ref("a.added"))
	_ = list

	got := serialized(t, withTask(dag))

	assert.Equal(
		t,
		map[string]any{"on_success_callback": []any{pyForm("a.first", nil)}},
		got["callback_defs"],
	)
}

func TestSerializingACallbackDagTwiceGivesTheSameBytes(t *testing.T) {
	dag := airflow.Dag("d", airflow.DagSpec{
		OnFailureCallback: []airflow.Callback{
			refWith("a.b", python.Kwargs{"z": 1, "a": 2, "m": python.Kwargs{"y": 1, "b": 2}}),
		},
		Deadline: []airflow.DeadlineAlert{{
			Reference: deadline.DagRunQueuedAt(), Callback: refWith("a.c", python.Kwargs{"q": 1, "b": 2}),
		}},
	})
	dag.Task(cbTask, taskLists("OnRetryCallback", []airflow.Callback{ref("a.d"), ref("a.e")}))
	airflow.Bundle().Register(dag)

	first, err := json.Marshal(airflow.SerializeDag(dag, "/b", "b"))
	require.NoError(t, err)
	second, err := json.Marshal(airflow.SerializeDag(dag, "/b", "b"))
	require.NoError(t, err)

	assert.Equal(t, string(first), string(second))
}

func TestALoopGateTakesNoCallback(t *testing.T) {
	for field, key := range taskListFields {
		_ = key
		t.Run(field, func(t *testing.T) {
			dag := airflow.Dag("d")
			group := dag.TaskGroup("body")
			group.Task(cbTask)

			msg := panics(t, func() {
				group.Loop(
					2,
					airflow.Until(cbGate, taskLists(field, []airflow.Callback{ref("a.b")})),
				)
			})

			assert.Equal(
				t,
				fmt.Sprintf(
					`airflow.TaskGroupRef.Loop: task group "body" of Dag "d": the TaskSpec of `+
						`airflow.Until sets %s, which a loop gate does not take, because Airflow's loop gate carries no `+
						`callback; set the callback on a task of the body or on the Dag`,
					field,
				),
				msg,
			)
		})
	}
	t.Run("an empty list is no callback", func(t *testing.T) {
		dag := airflow.Dag("d")
		group := dag.TaskGroup("body")
		group.Task(cbTask)

		group.Loop(
			2,
			airflow.Until(cbGate, airflow.TaskSpec{OnFailureCallback: []airflow.Callback{}}),
		)
	})
}

// captureWarnings returns what the SDK logs through slog while f runs.
func captureWarnings(t *testing.T, f func()) string {
	t.Helper()
	var out bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(
		slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{Level: slog.LevelWarn})),
	)
	defer slog.SetDefault(previous)
	f()
	return out.String()
}

func TestTheEmailFieldsOfATaskWarnAndWriteNothing(t *testing.T) {
	yes, no := true, false
	tests := []struct {
		name string
		spec airflow.TaskSpec
		want []string
	}{
		{"neither", airflow.TaskSpec{TaskID: "t"}, nil},
		{
			"false is what happens anyway",
			airflow.TaskSpec{TaskID: "t", EmailOnFailure: &no, EmailOnRetry: &no},
			nil,
		},
		{"on failure", airflow.TaskSpec{TaskID: "t", EmailOnFailure: &yes}, []string{
			`airflow.DagRef.Task: task "t" of Dag "d": TaskSpec.EmailOnFailure is deprecated and has no effect; a Lang ` +
				`SDK task sends no email. Send one from OnFailureCallback, as python.CallbackRef(` +
				`"airflow.providers.smtp.notifications.smtp.SmtpNotifier", ...)`,
		}},
		{"on retry", airflow.TaskSpec{TaskID: "t", EmailOnRetry: &yes}, []string{
			`airflow.DagRef.Task: task "t" of Dag "d": TaskSpec.EmailOnRetry is deprecated and has no effect; a Lang ` +
				`SDK task sends no email. Send one from OnRetryCallback, as python.CallbackRef(` +
				`"airflow.providers.smtp.notifications.smtp.SmtpNotifier", ...)`,
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dag := airflow.Dag("d")

			logged := captureWarnings(t, func() { dag.Task(cbTask, tt.spec) })

			assert.Equal(t, len(tt.want), strings.Count(logged, "level=WARN"), logged)
			for _, want := range tt.want {
				assert.Contains(t, logged, strings.ReplaceAll(want, `"`, `\"`))
			}
			task := serializedOf(t, serialized(t, dag), "t")
			assert.NotContains(t, task, "email_on_failure")
			assert.NotContains(t, task, "email_on_retry")
		})
	}
}
