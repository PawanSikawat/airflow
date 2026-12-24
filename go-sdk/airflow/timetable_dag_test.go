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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/internal/timetabledef"
	"github.com/apache/airflow/go-sdk/mapper"
	"github.com/apache/airflow/go-sdk/python"
	"github.com/apache/airflow/go-sdk/schedule"
)

func ping(airflow.Context) error { return nil }

// timetableOf registers dag and returns the timetable of its serialized form.
func timetableOf(dag *airflow.DagRef) any {
	dag.Task(ping)
	airflow.Bundle().Register(dag)
	return airflow.SerializeDag(dag, "/bundles/app/etl", "etl")["dag"].(map[string]any)["timetable"]
}

var noSchedule = map[string]any{
	"__type": "airflow.timetables.simple.NullTimetable", "__var": map[string]any{},
}

func TestADagWithNoTimetableSendsTheStoredNullTimetable(t *testing.T) {
	for name, spec := range map[string]airflow.DagSpec{
		"unset": {},
		"nil":   {Timetable: nil},
		"None":  {Timetable: schedule.None()},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, noSchedule, timetableOf(airflow.Dag("etl", spec)))
		})
	}
}

func TestADagSendsTheFormOfItsTimetable(t *testing.T) {
	assert.Equal(
		t,
		"@daily",
		timetableOf(airflow.Dag("a", airflow.DagSpec{Timetable: schedule.Literal("@daily")})),
	)
	assert.Equal(t, map[string]any{
		"__type": "airflow.timetables.trigger.CronTriggerTimetable",
		"__kwargs": map[string]any{
			"expression": "0 3 * * *", "timezone": "Europe/Amsterdam", "interval": 3600.0,
		},
	}, timetableOf(airflow.Dag("b", airflow.DagSpec{Timetable: schedule.Cron(
		"0 3 * * *", "Europe/Amsterdam", schedule.CronOptions{Interval: time.Hour},
	)})))
	assert.Equal(t, map[string]any{
		"__type": "my_plugin.timetables.Workday", "__kwargs": map[string]any{"holidays": "us"},
	}, timetableOf(airflow.Dag("c", airflow.DagSpec{Timetable: python.TimetableRef(
		"my_plugin.timetables.Workday", python.Kwargs{"holidays": "us"},
	)})))
}

func TestScheduleAndTimetableAreExclusive(t *testing.T) {
	assert.PanicsWithValue(
		t,
		`airflow.Dag: Dag "etl": DagSpec sets both Schedule and Timetable; set one`,
		func() { airflow.Dag("etl", airflow.DagSpec{Schedule: "@daily", Timetable: schedule.Once()}) },
	)
	// None() is a Timetable too, so it does not combine with a Schedule.
	assert.PanicsWithValue(
		t,
		`airflow.Dag: Dag "etl": DagSpec sets both Schedule and Timetable; set one`,
		func() { airflow.Dag("etl", airflow.DagSpec{Schedule: "@daily", Timetable: schedule.None()}) },
	)
}

func TestABuilderThatFailedACheckMakesDagPanicWithItsMessage(t *testing.T) {
	for name, tc := range map[string]struct {
		timetable airflow.Timetable
		err       string
	}{
		"a blank Literal": {
			schedule.Literal(" "),
			"schedule.Literal: the schedule is blank; leave DagSpec.Timetable unset for a Dag that runs " +
				"only when it is triggered",
		},
		"prose": {
			schedule.Literal("every day"),
			`schedule.Literal: "every day" is not a cron expression or a preset; set a cron expression ` +
				`such as "0 3 * * *", a preset such as "@daily", "@once" or "@continuous"`,
		},
		"a blank timezone": {
			schedule.Cron("@daily", ""), "schedule.Cron: timezone cannot be empty",
		},
		"a reference with a bad path": {
			python.TimetableRef("x", nil),
			`python.TimetableRef: path "x" is not the import path of a Python class, such as ` +
				`"my_plugin.timetables.Workday"`,
		},
		"a reference with a NaN": {
			python.TimetableRef("a.B", python.Kwargs{"x": math.NaN()}),
			`python.TimetableRef: kwargs["x"] is NaN; Python references take finite numbers`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			assert.PanicsWithValue(t, `airflow.Dag: Dag "etl": `+tc.err,
				func() { airflow.Dag("etl", airflow.DagSpec{Timetable: tc.timetable}) })
		})
	}
}

func TestAContinuousTimetableAllowsOneActiveRun(t *testing.T) {
	for name, tc := range map[string]struct {
		timetable airflow.Timetable
		schedule  string
		subject   string
	}{
		"schedule.Continuous":  {schedule.Continuous(), "", "airflow.DagSpec.Timetable is schedule.Continuous()"},
		"Literal @continuous":  {schedule.Literal("@continuous"), "", `airflow.DagSpec.Timetable is schedule.Literal("@continuous")`},
		"Schedule @continuous": {nil, "@continuous", `airflow.DagSpec.Schedule is "@continuous"`},
	} {
		t.Run(name, func(t *testing.T) {
			spec := func(maxActiveRuns int) airflow.DagSpec {
				return airflow.DagSpec{
					Timetable:     tc.timetable,
					Schedule:      tc.schedule,
					MaxActiveRuns: maxActiveRuns,
				}
			}
			// An unset limit is Airflow's configured default, which Airflow checks when it loads the Dag.
			assert.NotPanics(t, func() { airflow.Dag("etl", spec(0)) })
			assert.NotPanics(t, func() { airflow.Dag("etl", spec(1)) })
			assert.PanicsWithValue(
				t,
				`airflow.Dag: Dag "etl": `+tc.subject+`, which allows one active Dag run at a time; `+
					`set MaxActiveRuns to 1`,
				func() { airflow.Dag("etl", spec(2)) },
			)
		})
	}
	assert.NotPanics(t, func() {
		airflow.Dag(
			"etl",
			airflow.DagSpec{Timetable: schedule.Cron("@daily", "UTC"), MaxActiveRuns: 16},
		)
	})
}

func TestCatchupNeedsAStartDateWhereTheTimetableCreatesRuns(t *testing.T) {
	yes := true
	const message = `airflow.Dag: Dag "etl": airflow.DagSpec.Catchup is true, which needs a StartDate to ` +
		`catch up from; set StartDate`
	for name, tc := range map[string]struct {
		spec    airflow.DagSpec
		refused bool
	}{
		"no schedule":          {airflow.DagSpec{}, false},
		"None":                 {airflow.DagSpec{Timetable: schedule.None()}, false},
		"PartitionedAtRuntime": {airflow.DagSpec{Timetable: schedule.PartitionedAtRuntime()}, false},
		"a schedule string":    {airflow.DagSpec{Schedule: "@daily"}, true},
		"Literal":              {airflow.DagSpec{Timetable: schedule.Literal("@daily")}, true},
		"Cron":                 {airflow.DagSpec{Timetable: schedule.Cron("@daily", "UTC")}, true},
		"Once":                 {airflow.DagSpec{Timetable: schedule.Once()}, true},
		"Continuous":           {airflow.DagSpec{Timetable: schedule.Continuous(), MaxActiveRuns: 1}, true},
		"a plugin timetable":   {airflow.DagSpec{Timetable: python.TimetableRef("a.B", nil)}, true},
	} {
		t.Run(name, func(t *testing.T) {
			tc.spec.Catchup = &yes
			if tc.refused {
				assert.PanicsWithValue(t, message, func() { airflow.Dag("etl", tc.spec) })
			} else {
				assert.NotPanics(t, func() { airflow.Dag("etl", tc.spec) })
			}
			tc.spec.StartDate = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			assert.NotPanics(t, func() { airflow.Dag("etl", tc.spec) })
		})
	}
}

// foreignTimetable is a Timetable that package schedule did not build.
type foreignTimetable struct{ form any }

func (f *foreignTimetable) TimetableJSON() any { return f.form }

func TestATimetableFromAnotherPackageIsCheckedForItsShape(t *testing.T) {
	for name, tc := range map[string]struct {
		form any
		err  string // "" is accepted
	}{
		"a schedule string":            {"@daily", ""},
		"a type with arguments":        {map[string]any{"__type": "a.B", "__kwargs": map[string]any{"x": 1}}, ""},
		"a string that is no schedule": {"soon", `*airflow_test.foreignTimetable returned airflow.DagSpec.Timetable: "soon" is not a cron expression or a preset; set a cron expression such as "0 3 * * *", a preset such as "@daily", "@once" or "@continuous"`},
		"no form":                      {nil, "airflow.DagSpec.Timetable: *airflow_test.foreignTimetable returned no form; build the timetable with the schedule or python package, or leave Timetable unset for a Dag with no schedule"},
		"a number":                     {3, "airflow.DagSpec.Timetable: *airflow_test.foreignTimetable returned a int64, which is neither a schedule string nor {\"__type\", \"__kwargs\"}"},
		"a map without arguments":      {map[string]any{"__type": "a.B"}, `airflow.DagSpec.Timetable: *airflow_test.foreignTimetable returned a form that is not {"__type", "__kwargs"}; build the timetable with the schedule or python package`},
		"a map with an extra key":      {map[string]any{"__type": "a.B", "__kwargs": map[string]any{}, "x": 1}, `airflow.DagSpec.Timetable: *airflow_test.foreignTimetable returned a form that is not {"__type", "__kwargs"}; build the timetable with the schedule or python package`},
		"a form that holds a channel":  {map[string]any{"__type": "a.B", "__kwargs": map[string]any{"c": make(chan int)}}, `airflow.DagSpec.Timetable: *airflow_test.foreignTimetable returned a form that cannot be sent: form["__kwargs"]["c"] holds chan int, which JSON cannot hold; use a string, a number, a bool, nil, a slice or a map with string keys`},
		"a form with an __error key is data, not an error": {
			map[string]any{"__error": "mine"},
			`airflow.DagSpec.Timetable: *airflow_test.foreignTimetable returned a form that is not {"__type", "__kwargs"}; build the timetable with the schedule or python package`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			spec := airflow.DagSpec{Timetable: &foreignTimetable{tc.form}}
			if tc.err == "" {
				assert.NotPanics(t, func() { airflow.Dag("etl", spec) })
				return
			}
			assert.PanicsWithValue(
				t,
				`airflow.Dag: Dag "etl": `+tc.err,
				func() { airflow.Dag("etl", spec) },
			)
		})
	}
}

func TestATypedNilTimetableIsRefusedAndAnUntypedNilIsUnset(t *testing.T) {
	var typedNil *foreignTimetable
	for name, spec := range map[string]airflow.DagSpec{
		"a typed nil":                     {Timetable: typedNil},
		"a typed nil next to a Schedule":  {Schedule: "@daily", Timetable: typedNil},
		"a typed nil of a builder's type": {Timetable: (*timetabledef.Timetable)(nil)},
	} {
		t.Run(name, func(t *testing.T) {
			want := fmt.Sprintf(
				`airflow.Dag: Dag "etl": airflow.DagSpec.Timetable is a nil %T; `+
					"leave Timetable unset for a Dag with no schedule", spec.Timetable)
			assert.PanicsWithValue(t, want, func() { airflow.Dag("etl", spec) })
		})
	}
	assert.NotPanics(t, func() { airflow.Dag("etl", airflow.DagSpec{Timetable: nil}) })
	assert.NotPanics(
		t,
		func() { airflow.Dag("etl", airflow.DagSpec{Schedule: "@daily", Timetable: nil}) },
	)
}

func TestATimetableWithAnErrorKeyInItsArgumentsIsAccepted(t *testing.T) {
	form := map[string]any{"__type": "a.B", "__kwargs": map[string]any{"__error": "mine"}}
	assert.NotPanics(
		t,
		func() { airflow.Dag("etl", airflow.DagSpec{Timetable: &foreignTimetable{form}}) },
	)
}

func TestAPythonTimetableWithAnErrorKeyInItsKwargsIsAccepted(t *testing.T) {
	kwargs := python.Kwargs{"__error": "mine"}
	assert.NotPanics(t, func() {
		airflow.Dag("etl", airflow.DagSpec{Timetable: python.TimetableRef("my.Timetable", kwargs)})
	})
}

func TestChangingTheTimetableValueAfterDagLeavesTheDagAsItWas(t *testing.T) {
	form := map[string]any{"__type": "a.B", "__kwargs": map[string]any{"x": "before"}}
	dag := airflow.Dag("etl", airflow.DagSpec{Timetable: &foreignTimetable{form}})
	form["__kwargs"].(map[string]any)["x"] = "after"

	assert.Equal(
		t,
		map[string]any{"__type": "a.B", "__kwargs": map[string]any{"x": "before"}},
		timetableOf(dag),
	)
}

func TestAnAssetTimetableKeepsTheLimitsOfTheTimetableInsideIt(t *testing.T) {
	orders := airflow.Asset{Name: "orders"}
	yes := true
	continuous := schedule.AssetOrTime(orders, schedule.Continuous())
	assert.PanicsWithValue(
		t,
		`airflow.Dag: Dag "etl": airflow.DagSpec.Timetable is schedule.AssetOrTime(..., schedule.Continuous()), `+
			`which allows one active Dag run at a time; set MaxActiveRuns to 1`,
		func() { airflow.Dag("etl", airflow.DagSpec{Timetable: continuous, MaxActiveRuns: 2}) },
	)
	assert.PanicsWithValue(
		t,
		`airflow.Dag: Dag "etl": airflow.DagSpec.Timetable is schedule.AssetAndTime(..., schedule.Continuous()), `+
			`which allows one active Dag run at a time; set MaxActiveRuns to 1`,
		func() {
			airflow.Dag("etl", airflow.DagSpec{
				Timetable: schedule.AssetAndTime(orders, schedule.Continuous()), MaxActiveRuns: 2,
			})
		},
	)
	assert.NotPanics(t, func() {
		airflow.Dag("etl", airflow.DagSpec{Timetable: continuous, MaxActiveRuns: 1})
		airflow.Dag("etl", airflow.DagSpec{Timetable: schedule.Asset(orders), MaxActiveRuns: 16})
	})

	// Catch-up needs a start date when the timetable around the assets creates runs, and not for a
	// timetable that never does.
	const message = `airflow.Dag: Dag "etl": airflow.DagSpec.Catchup is true, which needs a StartDate to ` +
		`catch up from; set StartDate`
	for timetable, refused := range map[airflow.Timetable]bool{
		schedule.Asset(orders): true,
		schedule.AssetOrTime(orders, schedule.Cron("@daily", "UTC")):   true,
		schedule.AssetOrTime(orders, schedule.PartitionedAtRuntime()):  false,
		schedule.AssetAndTime(orders, schedule.PartitionedAtRuntime()): false,
	} {
		spec := airflow.DagSpec{Timetable: timetable, Catchup: &yes}
		if refused {
			assert.PanicsWithValue(t, message, func() { airflow.Dag("etl", spec) })
		} else {
			assert.NotPanics(t, func() { airflow.Dag("etl", spec) })
		}
	}
}

func TestADagReportsAnInvalidAssetInsideItsTimetable(t *testing.T) {
	assert.PanicsWithValue(t, `airflow.Dag: Dag "etl": airflow.Asset: set Name or URI`, func() {
		airflow.Dag(
			"etl",
			airflow.DagSpec{Timetable: schedule.Asset(airflow.AnyOf(airflow.Asset{}))},
		)
	})
}

func TestADagReportsAFailedMapperInsideItsPartitionedSchedule(t *testing.T) {
	assert.PanicsWithValue(
		t,
		`airflow.Dag: Dag "etl": mapper.FixedKey: downstreamKey cannot be empty`,
		func() {
			airflow.Dag("etl", airflow.DagSpec{Timetable: schedule.PartitionedAsset(
				airflow.Asset{
					Name: "a",
				},
				schedule.PartitionedAssetOptions{DefaultMapper: mapper.FixedKey("")},
			)})
		},
	)
	assert.NotPanics(t, func() {
		airflow.Dag("etl", airflow.DagSpec{Timetable: schedule.PartitionedAsset(
			airflow.Asset{
				Name: "a",
			},
			schedule.PartitionedAssetOptions{DefaultMapper: mapper.StartOfDay()},
		)})
	})
}
