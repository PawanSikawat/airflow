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
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/airflow"
	reports "github.com/apache/airflow/go-sdk/airflow/testdata/callbacknames/my.reports"
	"github.com/apache/airflow/go-sdk/airflow/testdata/callbacknames/rep"
	"github.com/apache/airflow/go-sdk/deadline"
	"github.com/apache/airflow/go-sdk/internal/pyref"
	"github.com/apache/airflow/go-sdk/python"
)

const where = "airflow.DagSpec.Deadline[0]"

func notify() airflow.Callback { return python.CallbackRef("my_plugin.alerts.notify", nil) }

// alertOf checks the alert and returns its form, or the text of the error.
func alertOf(t *testing.T, alert airflow.DeadlineAlert) (map[string]any, string) {
	t.Helper()
	form, err := airflow.CheckDeadlineAlert(where, alert)
	if err != nil {
		require.Nil(t, form)
		return nil, err.Error()
	}
	return form, ""
}

func TestAnAlertIsTheNameTheReferenceTheIntervalAndTheCallback(t *testing.T) {
	tests := []struct {
		name  string
		alert airflow.DeadlineAlert
		want  map[string]any
	}{
		{
			name: "every reference, a name and a sync callback",
			alert: airflow.DeadlineAlert{
				Name: "sla", Reference: deadline.DagRunLogicalDate(),
				Interval: time.Hour, Callback: notify(),
			},
			want: map[string]any{
				"name":      "sla",
				"reference": map[string]any{"kind": "dag_run_logical_date"},
				"interval":  3600.0,
				"callback": map[string]any{
					"kind": "python_sync", "path": "my_plugin.alerts.notify", "kwargs": map[string]any{},
				},
			},
		},
		{
			name: "no name is no key",
			alert: airflow.DeadlineAlert{
				Reference: deadline.DagRunQueuedAt(), Interval: 1500 * time.Millisecond, Callback: notify(),
			},
			want: map[string]any{
				"reference": map[string]any{"kind": "dag_run_queued_at"},
				"interval":  1.5,
				"callback": map[string]any{
					"kind": "python_sync", "path": "my_plugin.alerts.notify", "kwargs": map[string]any{},
				},
			},
		},
		{
			name: "zero interval, a fixed time and a callback with an executor",
			alert: airflow.DeadlineAlert{
				Reference: deadline.FixedDatetime(time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)),
				Callback: python.CallbackRef("my_plugin.alerts.notify", python.Kwargs{"to": "ops"},
					python.CallbackOptions{Executor: "CeleryExecutor"}),
			},
			want: map[string]any{
				"reference": map[string]any{
					"kind": "fixed_datetime", "at": "2026-12-31T00:00:00.000000+00:00",
				},
				"interval": 0.0,
				"callback": map[string]any{
					"kind": "python_sync", "path": "my_plugin.alerts.notify",
					"kwargs": map[string]any{"to": "ops"}, "executor": "CeleryExecutor",
				},
			},
		},
		{
			name: "an average runtime and an async callback with a queue",
			alert: airflow.DeadlineAlert{
				Reference: deadline.AverageRuntime(
					deadline.AverageRuntimeOptions{MaxRuns: 5, MinRuns: 2},
				),
				Interval: 30 * time.Minute,
				Callback: python.AsyncCallbackRef("my_plugin.alerts.page", nil,
					python.AsyncCallbackOptions{Queue: "triggerer-a"}),
			},
			want: map[string]any{
				"reference": map[string]any{
					"kind":     "average_runtime",
					"max_runs": 5,
					"min_runs": 2,
				},
				"interval": 1800.0,
				"callback": map[string]any{
					"kind": "python_async", "path": "my_plugin.alerts.page",
					"kwargs": map[string]any{}, "queue": "triggerer-a",
				},
			},
		},
		{
			name: "a reference from a plugin",
			alert: airflow.DeadlineAlert{
				Reference: python.DeadlineReferenceRef("my_plugin.deadlines.Landed",
					python.Kwargs{"context": 1}),
				Interval: time.Minute, Callback: notify(),
			},
			want: map[string]any{
				"reference": map[string]any{
					"kind": "python", "path": "my_plugin.deadlines.Landed",
					"kwargs": map[string]any{"context": int64(1)},
				},
				"interval": 60.0,
				"callback": map[string]any{
					"kind": "python_sync", "path": "my_plugin.alerts.notify", "kwargs": map[string]any{},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			form, problem := alertOf(t, tt.alert)
			require.Empty(t, problem)
			assert.Equal(t, tt.want, form)
		})
	}
}

func TestAnAlertTakesAnyIntervalFromZeroUpToTheLongestDuration(t *testing.T) {
	tests := []struct {
		interval time.Duration
		want     float64
	}{
		{0, 0},
		{time.Nanosecond, 0}, // a Python timedelta holds no finer than a microsecond
		{1500 * time.Microsecond, 0.0015},
		{time.Hour, 3600},
		{
			math.MaxInt64,
			float64(9223372036854775) / 1e6,
		}, // 292 years, which a Python timedelta holds
	}
	for _, tt := range tests {
		t.Run(tt.interval.String(), func(t *testing.T) {
			form, problem := alertOf(t, airflow.DeadlineAlert{
				Reference: deadline.DagRunQueuedAt(), Interval: tt.interval, Callback: notify(),
			})
			require.Empty(t, problem)
			assert.Equal(t, tt.want, form["interval"])
		})
	}
}

func TestAnAlertRefusesWhatAirflowCannotReadOrRunAndSaysWhatToDo(t *testing.T) {
	valid := airflow.DeadlineAlert{
		Reference: deadline.DagRunQueuedAt(), Interval: time.Hour, Callback: notify(),
	}
	with := func(change func(*airflow.DeadlineAlert)) airflow.DeadlineAlert {
		alert := valid
		change(&alert)
		return alert
	}
	var nilReference *pyref.DeadlineReference
	var nilCallback *pyref.Callback
	tests := []struct {
		name  string
		alert airflow.DeadlineAlert
		want  string
	}{
		{
			"no reference", with(func(a *airflow.DeadlineAlert) { a.Reference = nil }),
			where + ".Reference is nil; use the deadline package or python.DeadlineReferenceRef",
		},
		{
			"a nil reference of ours", with(func(a *airflow.DeadlineAlert) { a.Reference = nilReference }),
			where + ".Reference is nil; use the deadline package or python.DeadlineReferenceRef",
		},
		{
			"a reference of another type", with(func(a *airflow.DeadlineAlert) { a.Reference = foreignReference{} }),
			where + ".Reference has type airflow_test.foreignReference, which is not a reference " +
				"from the deadline package or python.DeadlineReferenceRef",
		},
		{
			"a nil reference of another type",
			with(func(a *airflow.DeadlineAlert) { a.Reference = (*foreignReference)(nil) }),
			where + ".Reference is nil; use the deadline package or python.DeadlineReferenceRef",
		},
		{
			"a reference that failed its check",
			with(
				func(a *airflow.DeadlineAlert) { a.Reference = deadline.FixedDatetime(time.Time{}) },
			),
			where + ".Reference: deadline.FixedDatetime takes a time, not the zero time.Time",
		},
		{
			"no callback", with(func(a *airflow.DeadlineAlert) { a.Callback = nil }),
			where + ".Callback is nil",
		},
		{
			"a nil callback of ours", with(func(a *airflow.DeadlineAlert) { a.Callback = nilCallback }),
			where + ".Callback is nil",
		},
		{
			"a callback of another type", with(func(a *airflow.DeadlineAlert) { a.Callback = foreignCallback{} }),
			where + ".Callback has type airflow_test.foreignCallback, which is not an " +
				"airflow.CallbackFunc, a python.CallbackRef or a python.AsyncCallbackRef",
		},
		{
			"a callback that failed its check",
			with(
				func(a *airflow.DeadlineAlert) { a.Callback = python.CallbackRef("my plugin", nil) },
			),
			where + `.Callback: python.CallbackRef needs the import path of a Python callback, such as ` +
				`"my_plugin.alerts.notify", not "my plugin"`,
		},
		{
			"a negative interval", with(func(a *airflow.DeadlineAlert) { a.Interval = -30 * time.Minute }),
			where + ".Interval is -30m0s, which is before the reference. Python allows it, but " +
				"Airflow's Dag processor does not accept it for a Lang SDK Dag; use an Interval that is not negative",
		},
		{
			"a name that is not UTF-8", with(func(a *airflow.DeadlineAlert) { a.Name = "sla\xff" }),
			where + ": Name is not valid UTF-8",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, problem := alertOf(t, tt.alert)
			assert.Equal(t, tt.want, problem)
		})
	}
}

type foreignReference struct{}

func (foreignReference) DeadlineReferenceJSON() map[string]any {
	return map[string]any{"kind": "dag_run_queued_at"}
}

type foreignCallback struct{}

func (foreignCallback) CallbackJSON() map[string]any { return map[string]any{"kind": "python_sync"} }

const functionRefused = where + ".Callback is an airflow.CallbackFunc, which a worker runs through a " +
	"coordinator, and that needs a callback queue this SDK does not take. Pass a python.CallbackRef " +
	"or a python.AsyncCallbackRef"

func escalate(airflow.CallbackContext) error { return nil }

func TestAnAlertWithAFunctionOfThisSDKIsRefusedWithOneMessageWhateverTheFunctionIs(t *testing.T) {
	for name, callback := range map[string]airflow.CallbackFunc{
		"a top-level function": escalate,
		"a closure":            func(airflow.CallbackContext) error { return nil },
		"a method value":       methods{}.Run,
		"a nil function":       nil,
	} {
		t.Run(name, func(t *testing.T) {
			_, problem := alertOf(t, airflow.DeadlineAlert{
				Reference: deadline.DagRunQueuedAt(), Interval: time.Hour, Callback: callback,
			})
			assert.Equal(t, functionRefused, problem)
		})
	}
}

type methods struct{}

func (methods) Run(airflow.CallbackContext) error    { return nil }
func (*methods) Point(airflow.CallbackContext) error { return nil }

func genericFunction[T any](airflow.CallbackContext) error { return nil }

func TestAFunctionIsFoundByItsNameWhenItIsTopLevel(t *testing.T) {
	made := reflect.MakeFunc(
		reflect.TypeFor[airflow.CallbackFunc](),
		func([]reflect.Value) []reflect.Value { return []reflect.Value{reflect.Zero(reflect.TypeFor[error]())} },
	)
	closure := func() airflow.CallbackFunc { return func(airflow.CallbackContext) error { return nil } }()
	tests := []struct {
		name     string
		function airflow.CallbackFunc
		want     string
		refused  string
	}{
		{
			name:     "a top-level function of the test package",
			function: escalate,
			want:     "airflow_test.escalate",
		},
		{
			name:     "a top-level function of another package",
			function: rep.Escalate,
			want:     "rep.Escalate",
		},
		{
			name: "a package whose directory name has a dot", function: reports.Top,
			want: "my%2ereports.Top",
		},
		{
			name:     "a closure",
			function: closure,
			refused:  "airflow_test.TestAFunctionIsFoundByItsNameWhenItIsTopLevel.func",
		},
		{name: "a method value", function: methods{}.Run, refused: "airflow_test.methods.Run-fm"},
		{
			name:     "a pointer method value",
			function: (&methods{}).Point,
			refused:  "airflow_test.(*methods).Point-fm",
		},
		{
			name:     "an instance of a generic function",
			function: genericFunction[int],
			refused:  "airflow_test.genericFunction[...]",
		},
		{
			name:     "a function made by reflect",
			function: made.Interface().(airflow.CallbackFunc),
			refused:  "reflect.makeFuncStub",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			name, err := airflow.CallbackFunctionName(tt.function)

			if tt.refused == "" {
				require.NoError(t, err)
				assert.Equal(t, tt.want, name)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), "is the function \"")
			assert.Contains(t, err.Error(), tt.refused)
			assert.Contains(
				t,
				err.Error(),
				"which is not a top-level function. The runtime finds the "+
					"function by its name, so declare it with a name, as in func escalate(ctx "+
					"airflow.CallbackContext) error {...}, and pass escalate",
			)
			assert.Empty(t, name)
		})
	}
}

func TestANilFunctionHasNoName(t *testing.T) {
	_, err := airflow.CallbackFunctionName(nil)

	assert.EqualError(t, err, "is a nil airflow.CallbackFunc")
}

// TestTheNameRuleReadsTheQualifiedNamesGoGives applies the rule to the qualified names that
// runtime.FuncForPC gave in a probe with Go 1.27.4 for a module whose path is example.com/my.reports.v2.
func TestTheNameRuleReadsTheQualifiedNamesGoGives(t *testing.T) {
	tests := map[string]string{
		"main.Top":                                  "main.Top",
		"example.com/my.reports.v2/rep.Escalate":    "rep.Escalate",
		"example.com/my.reports.v2/x%2ey.Q":         "x%2ey.Q",
		"example.com/my%2ereports%2ev2.Top":         "my%2ereports%2ev2.Top",
		"main.main.func1":                           "",
		"main.T.M-fm":                               "",
		"main.T.M":                                  "",
		"main.(*T).P":                               "",
		"main.Gen[...]":                             "",
		"main.init.0":                               "",
		"reflect.makeFuncStub":                      "",
		"reflect.callReflect":                       "",
		"example.com/app/rep.Escalate.func2":        "",
		"example.com/my.reports.v2/rep.Escalate-fm": "",
	}
	for full, want := range tests {
		t.Run(full, func(t *testing.T) {
			name, err := airflow.CallbackNameOf(full)

			assert.Equal(t, want, name)
			assert.Equal(t, want == "", err != nil, fmt.Sprint(err))
		})
	}
}
