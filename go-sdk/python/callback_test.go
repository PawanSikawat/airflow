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

package python_test

import (
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/internal/pyref"
	"github.com/apache/airflow/go-sdk/python"
)

const (
	callbackExample = "my_plugin.alerts.notify"
	needsPath       = "needs the import path of a Python callback, such as \"my_plugin.alerts.notify\", not "
)

// callbackOf returns the callback a builder made, and the error it carries.
func callbackOf(t *testing.T, callback airflow.Callback) (*pyref.Callback, string) {
	t.Helper()
	ref, ok := callback.(*pyref.Callback)
	require.True(t, ok, "%T", callback)
	if ref.Err != nil {
		return ref, ref.Err.Error()
	}
	return ref, ""
}

func TestACallbackSendsTheFunctionAndItsArguments(t *testing.T) {
	sync, problem := callbackOf(
		t,
		python.CallbackRef(callbackExample, python.Kwargs{"to": "ops", "n": 3}),
	)
	require.Empty(t, problem)
	assert.Equal(t, map[string]any{
		"kind": "python_sync", "path": callbackExample,
		"kwargs": map[string]any{"to": "ops", "n": int64(3)},
	}, sync.CallbackJSON())

	async, problem := callbackOf(t, python.AsyncCallbackRef(callbackExample, nil))
	require.Empty(t, problem)
	assert.Equal(t, map[string]any{
		"kind": "python_async", "path": callbackExample, "kwargs": map[string]any{},
	}, async.CallbackJSON())
}

func TestACallbackPathIsStrippedAndIsNamesJoinedByDots(t *testing.T) {
	tests := []struct {
		path string
		want string // the stripped path, or "" when it is refused
	}{
		{"a.b", "a.b"},
		{" a.b ", "a.b"},
		{"\ta.b\n", "a.b"},
		{"a.b ", "a.b"}, // Python's str.strip takes the no-break space off, as it takes every space
		{"\u001ca.b\u001f", "a.b"},
		{"a", "a"}, // a single name is a path, as in Python
		{"_a._b1.C_2", "_a._b1.C_2"},
		{"", ""},
		{"  ", ""},
		{"a..b", ""},
		{".a", ""},
		{"a.", ""},
		{"1a.b", ""},
		{"a-b.c", ""},
		{"a b.c", ""},
		{"a.b ;", ""},
		{"ü.b", ""}, // Python's regular expression is ASCII
		{"a.\xff", ""},
	}
	for _, tt := range tests {
		for name, build := range map[string]func(string) airflow.Callback{
			"CallbackRef": func(path string) airflow.Callback {
				return python.CallbackRef(path, nil)
			},
			"AsyncCallbackRef": func(path string) airflow.Callback {
				return python.AsyncCallbackRef(path, nil)
			},
		} {
			t.Run(name+"/"+tt.path, func(t *testing.T) {
				ref, problem := callbackOf(t, build(tt.path))

				if tt.want == "" {
					assert.Equal(t, "python."+name+" "+needsPath+quote(tt.path), problem)
					return
				}
				require.Empty(t, problem)
				assert.Equal(t, tt.want, ref.Path)
				assert.Equal(t, tt.want, ref.CallbackJSON()["path"])
			})
		}
	}
}

func quote(s string) string { return strconv.Quote(s) }

func TestACallbackCannotTakeTheNameContextAtTheTopLevel(t *testing.T) {
	for _, build := range []struct {
		name string
		make func(python.Kwargs) airflow.Callback
	}{
		{"python.CallbackRef", func(k python.Kwargs) airflow.Callback { return python.CallbackRef(callbackExample, k) }},
		{"python.AsyncCallbackRef", func(k python.Kwargs) airflow.Callback { return python.AsyncCallbackRef(callbackExample, k) }},
	} {
		t.Run(build.name, func(t *testing.T) {
			_, problem := callbackOf(t, build.make(python.Kwargs{"context": 1}))
			assert.Equal(
				t,
				build.name+" arguments cannot use the name \"context\", which Airflow passes "+
					"the context in",
				problem,
			)

			nested, problem := callbackOf(t, build.make(python.Kwargs{
				"opts": map[string]any{"context": 1}, "list": []any{map[string]any{"context": 2}},
			}))
			assert.Empty(t, problem, "a nested context is data, as in Python")
			assert.Equal(t, map[string]any{
				"opts": map[string]any{
					"__type": "dict",
					"__var":  map[string]any{"context": int64(1)},
				},
				"list": []any{
					map[string]any{"__type": "dict", "__var": map[string]any{"context": int64(2)}},
				},
			}, nested.CallbackJSON()["kwargs"])
		})
	}
}

func TestACallbackEncodesItsArgumentsAsAPythonReferenceDoes(t *testing.T) {
	when := time.Date(2026, 12, 24, 10, 0, 0, 500_000_000, time.UTC)
	ref, problem := callbackOf(t, python.CallbackRef(callbackExample, python.Kwargs{
		"when":  when,
		"limit": 90 * time.Second,
		"tags":  []string{"a", "b"},
		"none":  nil,
		"ratio": 0.5,
	}))

	require.Empty(t, problem)
	assert.Equal(t, map[string]any{
		"when":  map[string]any{"__type": "datetime", "__var": 1798106400.5},
		"limit": map[string]any{"__type": "timedelta", "__var": 90.0},
		"tags":  []any{"a", "b"},
		"none":  nil,
		"ratio": 0.5,
	}, ref.CallbackJSON()["kwargs"])
}

func TestACallbackRefusesAnArgumentPythonCannotTake(t *testing.T) {
	cycle := map[string]any{}
	cycle["self"] = cycle
	tests := []struct {
		name   string
		kwargs python.Kwargs
		want   string
	}{
		{
			"NaN",
			python.Kwargs{"x": math.NaN()},
			"python.CallbackRef: kwargs[\"x\"] is NaN; Python references take finite numbers",
		},
		{
			"infinity",
			python.Kwargs{"x": math.Inf(1)},
			"python.CallbackRef: kwargs[\"x\"] is an infinite number; Python references take finite numbers",
		},
		{
			"a struct",
			python.Kwargs{"x": struct{}{}},
			"python.CallbackRef: kwargs[\"x\"] holds struct {}, which a Python reference cannot take; pass a string, a number, a bool, nil, a slice, a map[string]any, a time.Time, a time.Duration or an airflow.AssetExpression",
		},
		{
			"a cycle",
			python.Kwargs{"x": cycle},
			"python.CallbackRef: kwargs[\"x\"][\"self\"] refers back to itself, so it cannot be sent",
		},
		{
			"a string that is not UTF-8",
			python.Kwargs{"x": "a\xff"},
			"python.CallbackRef: kwargs[\"x\"] holds a string that is not valid UTF-8",
		},
		{
			"a time in the year 10000",
			python.Kwargs{"x": time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)},
			"python.CallbackRef: kwargs[\"x\"] holds a time in the year 10000, but Python takes the years 1 to 9999",
		},
		{
			"a key that is not UTF-8",
			python.Kwargs{"a\xff": 1},
			`python.CallbackRef: kwargs has a name that is not valid UTF-8: "a\xff"`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, problem := callbackOf(t, python.CallbackRef(callbackExample, tt.kwargs))

			assert.Equal(t, tt.want, problem)
		})
	}
}

func TestACallbackTakesAnyNumberOfArgumentsAndOneMapSharedByTwo(t *testing.T) {
	shared := map[string]any{"k": "v"}
	many := python.Kwargs{}
	for i := range 50 {
		many[string(rune('a'+i%26))+string(rune('a'+i/26))] = i
	}

	first, problem := callbackOf(
		t,
		python.CallbackRef(callbackExample, python.Kwargs{"a": shared, "b": shared}),
	)
	require.Empty(t, problem)
	assert.Equal(t, first.CallbackJSON()["kwargs"].(map[string]any)["a"],
		first.CallbackJSON()["kwargs"].(map[string]any)["b"])

	fifty, problem := callbackOf(t, python.CallbackRef(callbackExample, many))
	require.Empty(t, problem)
	assert.Len(t, fifty.CallbackJSON()["kwargs"], 50)
}

func TestACallbackHoldsACopyOfItsArguments(t *testing.T) {
	kwargs := python.Kwargs{"to": "ops", "opts": map[string]any{"a": 1}, "list": []any{1, 2}}
	ref, problem := callbackOf(t, python.CallbackRef(callbackExample, kwargs))
	require.Empty(t, problem)
	want := map[string]any{
		"kind": "python_sync", "path": callbackExample,
		"kwargs": map[string]any{
			"to":   "ops",
			"opts": map[string]any{"__type": "dict", "__var": map[string]any{"a": int64(1)}},
			"list": []any{int64(1), int64(2)},
		},
	}

	kwargs["to"] = "changed"
	kwargs["opts"].(map[string]any)["a"] = 2
	kwargs["list"].([]any)[0] = 9
	kwargs["extra"] = true

	assert.Equal(t, want, ref.CallbackJSON(), "a later write to the author's map changes nothing")

	got := ref.CallbackJSON()
	got["kwargs"].(map[string]any)["to"] = "mutated"
	got["kwargs"].(map[string]any)["list"].([]any)[1] = "mutated"
	got["path"] = "mutated"
	assert.Equal(t, want, ref.CallbackJSON(), "the form that was returned is a copy")
}

func TestTheFormOfACallbackIsTheSameEveryTime(t *testing.T) {
	kwargs := python.Kwargs{"z": 1, "a": 2, "m": map[string]any{"y": 1, "b": 2}}

	first := python.CallbackRef(callbackExample, kwargs).CallbackJSON()
	second := python.CallbackRef(callbackExample, kwargs).CallbackJSON()

	assert.Equal(t, first, second)
}

func TestACallbackTakesAnExecutorOrAQueueThatIsNotBlank(t *testing.T) {
	tests := []struct {
		name  string
		build func() airflow.Callback
		want  map[string]any
		wrong string
	}{
		{
			"no options",
			func() airflow.Callback { return python.CallbackRef(callbackExample, nil) },
			nil,
			"",
		},
		{
			"an empty Executor is unset",
			func() airflow.Callback {
				return python.CallbackRef(callbackExample, nil, python.CallbackOptions{})
			}, nil, "",
		},
		{
			"an executor",
			func() airflow.Callback {
				return python.CallbackRef(
					callbackExample,
					nil,
					python.CallbackOptions{Executor: "CeleryExecutor"},
				)
			},
			map[string]any{"executor": "CeleryExecutor"},
			"",
		},
		{
			"a blank executor",
			func() airflow.Callback {
				return python.CallbackRef(
					callbackExample,
					nil,
					python.CallbackOptions{Executor: "  "},
				)
			},
			nil, "python.CallbackRef Executor must not be blank",
		},
		{
			"an executor that is not UTF-8",
			func() airflow.Callback {
				return python.CallbackRef(
					callbackExample,
					nil,
					python.CallbackOptions{Executor: "a\xff"},
				)
			},
			nil, "python.CallbackRef Executor is not valid UTF-8",
		},
		{
			"two options",
			func() airflow.Callback {
				return python.CallbackRef(
					callbackExample,
					nil,
					python.CallbackOptions{},
					python.CallbackOptions{},
				)
			},
			nil, "python.CallbackRef takes at most one CallbackOptions, not 2",
		},
		{
			"a queue",
			func() airflow.Callback {
				return python.AsyncCallbackRef(
					callbackExample,
					nil,
					python.AsyncCallbackOptions{Queue: "q"},
				)
			},
			map[string]any{"queue": "q"},
			"",
		},
		{
			"a blank queue",
			func() airflow.Callback {
				return python.AsyncCallbackRef(
					callbackExample,
					nil,
					python.AsyncCallbackOptions{Queue: "\t"},
				)
			},
			nil, "python.AsyncCallbackRef Queue must not be blank",
		},
		{
			"two async options",
			func() airflow.Callback {
				return python.AsyncCallbackRef(
					callbackExample,
					nil,
					python.AsyncCallbackOptions{},
					python.AsyncCallbackOptions{},
				)
			},
			nil, "python.AsyncCallbackRef takes at most one AsyncCallbackOptions, not 2",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ref, problem := callbackOf(t, tt.build())

			assert.Equal(t, tt.wrong, problem)
			if tt.wrong != "" {
				assert.Nil(t, ref.CallbackJSON(), "a callback that failed has no form")
				return
			}
			form := ref.CallbackJSON()
			for key, value := range tt.want {
				assert.Equal(t, value, form[key])
			}
			assert.Len(t, form, 3+len(tt.want))
		})
	}
}

func TestTheFirstFailedCheckOfACallbackIsTheOneItReports(t *testing.T) {
	_, problem := callbackOf(t, python.CallbackRef("bad path", python.Kwargs{"context": 1},
		python.CallbackOptions{Executor: " "}))
	assert.Contains(t, problem, needsPath)

	_, problem = callbackOf(t, python.CallbackRef(callbackExample, python.Kwargs{"context": 1},
		python.CallbackOptions{Executor: " "}))
	assert.Contains(t, problem, "cannot use the name \"context\"")
}

func TestADeadlineReferenceFromAPluginIsItsPathAndArguments(t *testing.T) {
	ref, ok := python.DeadlineReferenceRef(" my_plugin.deadlines.Landed ",
		python.Kwargs{"context": 1, "region": "eu"}).(*pyref.DeadlineReference)
	require.True(t, ok)
	require.NoError(t, ref.Err)

	form := ref.DeadlineReferenceJSON()

	assert.Equal(t, map[string]any{
		"kind": "python", "path": "my_plugin.deadlines.Landed",
		"kwargs": map[string]any{"context": int64(1), "region": "eu"},
	}, form)
	form["kwargs"].(map[string]any)["region"] = "mutated"
	assert.Equal(t, "eu", ref.DeadlineReferenceJSON()["kwargs"].(map[string]any)["region"])
}

func TestADeadlineReferenceFromAPluginRefusesABadPathOrArgument(t *testing.T) {
	bad := python.DeadlineReferenceRef("my plugin", nil).(*pyref.DeadlineReference)
	assert.EqualError(
		t,
		bad.Err,
		"python.DeadlineReferenceRef needs the import path of a Python deadline "+
			"reference, such as \"my_plugin.deadlines.Landed\", not \"my plugin\"",
	)
	assert.Nil(t, bad.DeadlineReferenceJSON())

	nan := python.DeadlineReferenceRef("my_plugin.deadlines.Landed", python.Kwargs{"x": math.NaN()}).(*pyref.DeadlineReference)
	assert.EqualError(
		t,
		nan.Err,
		"python.DeadlineReferenceRef: kwargs[\"x\"] is NaN; Python references take finite numbers",
	)

	single := python.DeadlineReferenceRef("Landed", nil).(*pyref.DeadlineReference)
	require.NoError(t, single.Err, "a single name is a path, as in Python")
}
