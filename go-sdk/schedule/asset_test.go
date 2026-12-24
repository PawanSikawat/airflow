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

package schedule_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/internal/timetabledef"
	"github.com/apache/airflow/go-sdk/internal/timetabledef/snapshottest"
	"github.com/apache/airflow/go-sdk/python"
	"github.com/apache/airflow/go-sdk/schedule"
)

var (
	a, b, c = airflow.Asset{Name: "a"}, airflow.Asset{Name: "b"}, airflow.Asset{Name: "c"}
	yes, no = true, false
	aForm   = a.AssetExpressionJSON()
)

const assetsPath = "airflow.timetables.assets."

func TestAssetTimetablesSendTheConditionAndTheirOptions(t *testing.T) {
	cron := schedule.Cron("0 0 * * *", "UTC")
	cronForm := map[string]any{
		"__type":   trigger + "CronTriggerTimetable",
		"__kwargs": map[string]any{"expression": "0 0 * * *", "timezone": "UTC"},
	}
	both := airflow.AllOf(a, b)
	bothForm := both.AssetExpressionJSON()

	assert.Equal(t, typed(simple+"AssetTriggeredTimetable", map[string]any{"assets": aForm}),
		form(schedule.Asset(a)))
	assert.Equal(
		t,
		typed(
			simple+"AssetTriggeredTimetable",
			map[string]any{"assets": bothForm, "batch_asset_events": true},
		),
		form(schedule.Asset(both, schedule.AssetOptions{BatchAssetEvents: &yes})),
	)
	assert.Equal(
		t,
		typed(
			simple+"AssetTriggeredTimetable",
			map[string]any{"assets": aForm, "batch_asset_events": false},
		),
		form(schedule.Asset(a, schedule.AssetOptions{BatchAssetEvents: &no})),
	)
	assert.Equal(
		t,
		typed(
			assetsPath+"AssetOrTimeSchedule",
			map[string]any{"assets": aForm, "timetable": cronForm},
		),
		form(schedule.AssetOrTime(a, cron)),
	)
	assert.Equal(t,
		typed(assetsPath+"AssetOrTimeSchedule", map[string]any{
			"assets": bothForm, "timetable": cronForm, "batch_asset_events": true,
		}),
		form(schedule.AssetOrTime(both, cron, schedule.AssetOptions{BatchAssetEvents: &yes})))
	assert.Equal(
		t,
		typed(
			assetsPath+"AssetAndTimeSchedule",
			map[string]any{"assets": bothForm, "timetable": cronForm},
		),
		form(schedule.AssetAndTime(both, cron)),
	)
}

func TestAnAssetTimetableTakesEveryKindOfCondition(t *testing.T) {
	ref, alias := airflow.AssetRef{Name: "r"}, airflow.AssetAlias{Name: "al"}
	for name, condition := range map[string]airflow.AssetExpression{
		"an asset": a, "a reference": ref, "an alias": alias, "AllOf": airflow.AllOf(a),
		"nested": airflow.AnyOf(airflow.AllOf(a, ref), alias), "empty": airflow.AnyOf(),
	} {
		got := form(schedule.Asset(condition)).(map[string]any)["__kwargs"].(map[string]any)

		assert.Equal(t, condition.AssetExpressionJSON(), got["assets"], name)
	}
}

// Python's validate raises for an explicit batch_asset_events=False when the condition needs
// batching: an all-condition of two items or more, anywhere in it. An unset option takes a default
// that is true for such a condition.
func TestBatchingIsRefusedWhereAirflowRefusesIt(t *testing.T) {
	cron := schedule.Cron("0 0 * * *", "UTC")
	for name, tc := range map[string]struct {
		condition airflow.AssetExpression
		needs     bool
	}{
		"an asset":                  {a, false},
		"AllOf of none":             {airflow.AllOf(), false},
		"AllOf of one":              {airflow.AllOf(a), false},
		"AllOf of two":              {airflow.AllOf(a, b), true},
		"AnyOf of two":              {airflow.AnyOf(a, b), false},
		"AnyOf of an AllOf of two":  {airflow.AnyOf(airflow.AllOf(a, b), c), true},
		"AllOf of an AnyOf of two":  {airflow.AllOf(airflow.AnyOf(a, b)), false},
		"AllOf of an AllOf of two":  {airflow.AllOf(airflow.AllOf(a, b)), true},
		"AllOf of an asset and one": {airflow.AllOf(a, airflow.AllOf(b)), true},
	} {
		for option, batch := range map[string]*bool{"unset": nil, "true": &yes, "false": &no} {
			refused := tc.needs && batch == &no
			opts := schedule.AssetOptions{BatchAssetEvents: batch}
			for builder, timetable := range map[string]airflow.Timetable{
				"Asset":       schedule.Asset(tc.condition, opts),
				"AssetOrTime": schedule.AssetOrTime(tc.condition, cron, opts),
			} {
				message := errorOf(timetable)
				label := fmt.Sprintf("%s, %s, %s", name, option, builder)
				if refused {
					assert.Equal(t, "schedule."+builder+
						": BatchAssetEvents cannot be false: Asset AND conditions require batching", message, label)
				} else {
					assert.Empty(t, message, label)
				}
			}
		}
	}
}

func TestBatchAssetEventsIsOnlyWrittenWhenSet(t *testing.T) {
	kwargs := func(timetable airflow.Timetable) map[string]any {
		return form(timetable).(map[string]any)["__kwargs"].(map[string]any)
	}
	assert.NotContains(t, kwargs(schedule.Asset(a)), "batch_asset_events")
	assert.NotContains(t, kwargs(schedule.Asset(a, schedule.AssetOptions{})), "batch_asset_events")
	assert.Equal(
		t,
		false,
		kwargs(schedule.Asset(a, schedule.AssetOptions{BatchAssetEvents: &no}))["batch_asset_events"],
	)
	assert.NotContains(t, kwargs(schedule.AssetAndTime(a, schedule.Once())), "batch_asset_events")
}

func TestAnAssetTimetableRefusesWhatItCannotWrap(t *testing.T) {
	var nilCondition airflow.AssetExpression
	cron := schedule.Cron("0 0 * * *", "UTC")
	for name, tc := range map[string]struct {
		timetable airflow.Timetable
		err       string
	}{
		"Asset with no condition":       {schedule.Asset(nilCondition), "schedule.Asset: the condition is nil"},
		"AssetOrTime with no condition": {schedule.AssetOrTime(nil, cron), "schedule.AssetOrTime: the condition is nil"},
		"AssetOrTime with no timetable": {schedule.AssetOrTime(a, nil), "schedule.AssetOrTime: the timetable is nil"},
		"AssetAndTime around Literal": {
			schedule.AssetAndTime(a, schedule.Literal("@daily")),
			`schedule.AssetAndTime: the timetable cannot be schedule.Literal("@daily")`,
		},
		"AssetOrTime around None": {
			schedule.AssetOrTime(a, schedule.None()), "schedule.AssetOrTime: the timetable cannot be schedule.None()",
		},
		"AssetOrTime around an asset timetable": {
			schedule.AssetOrTime(a, schedule.Asset(b)),
			"schedule.AssetOrTime: the timetable cannot be a timetable that takes assets",
		},
		"AssetAndTime around AssetOrTime": {
			schedule.AssetAndTime(a, schedule.AssetOrTime(b, cron)),
			"schedule.AssetAndTime: the timetable cannot be a timetable that takes assets",
		},
		"a condition that holds an invalid asset": {
			schedule.Asset(airflow.AllOf(a, airflow.Asset{})), "airflow.Asset: set Name or URI",
		},
		"a timetable that carries an error": {
			schedule.AssetOrTime(a, schedule.Cron("x", "UTC")),
			`schedule.Cron: expression "x" is not a cron expression or a preset (` + timetabledef.CronPresetNames +
				`); a schedule the scheduler cannot parse would leave the Dag unschedulable`,
		},
	} {
		t.Run(name, func(t *testing.T) { assert.Equal(t, tc.err, errorOf(tc.timetable)) })
	}
}

func TestAnAssetTimetableKeepsWhatTheTimetableInsideTellsTheDag(t *testing.T) {
	type facts struct {
		canBeScheduled bool
		limit          int
		takesAssets    bool
	}
	read := func(timetable airflow.Timetable) facts {
		got := timetable.(*timetabledef.Timetable)
		return facts{got.CanBeScheduled, got.ActiveRunsLimit, got.TakesAssets}
	}
	assert.Equal(t, facts{true, 0, true}, read(schedule.Asset(a)))
	assert.Equal(
		t,
		facts{true, 0, true},
		read(schedule.AssetOrTime(a, schedule.Cron("@daily", "UTC"))),
	)
	assert.Equal(t, facts{true, 1, true}, read(schedule.AssetOrTime(a, schedule.Continuous())))
	assert.Equal(t, facts{true, 1, true}, read(schedule.AssetAndTime(a, schedule.Continuous())))
	assert.Equal(
		t,
		facts{false, 0, true},
		read(schedule.AssetOrTime(a, schedule.PartitionedAtRuntime())),
	)
	assert.Equal(
		t,
		facts{false, 0, true},
		read(schedule.AssetAndTime(a, schedule.PartitionedAtRuntime())),
	)
}

func TestAnAssetTimetableTakesAPluginTimetableInside(t *testing.T) {
	plugin := python.TimetableRef("my_plugin.timetables.Workday", python.Kwargs{"holidays": "us"})
	got := form(schedule.AssetOrTime(a, plugin)).(map[string]any)["__kwargs"].(map[string]any)

	assert.Equal(t, map[string]any{
		"__type": "my_plugin.timetables.Workday", "__kwargs": map[string]any{"holidays": "us"},
	}, got["timetable"])
}

type foreignTimetable struct{ form any }

func (f foreignTimetable) TimetableJSON() any { return f.form }

// foreignCondition is an AssetExpression that package airflow did not define.
type foreignCondition map[string]any

func (f foreignCondition) AssetExpressionJSON() map[string]any { return f }

func TestAnAssetTimetableNamesWhatIsWrongWithTheTypeOfAForeignCondition(t *testing.T) {
	const kinds = "asset, asset_alias, asset_all, asset_any, asset_ref"
	for name, tc := range map[string]struct {
		condition foreignCondition
		want      string
	}{
		"an unknown type": {
			foreignCondition{"__type": "table"},
			`schedule.Asset: schedule_test.foreignCondition returned a form with __type "table", which is none of ` + kinds,
		},
		"no type": {
			foreignCondition{},
			"schedule.Asset: schedule_test.foreignCondition returned a form without a __type string; " +
				"__type has to be one of " + kinds,
		},
		"a type that is a number": {
			foreignCondition{"__type": 5},
			"schedule.Asset: schedule_test.foreignCondition returned a form without a __type string; " +
				"__type has to be one of " + kinds,
		},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, errorOf(schedule.Asset(tc.condition)))
		})
	}
}

func TestAnAssetTimetableChecksTheShapeOfTheFormsInAForeignCondition(t *testing.T) {
	both := foreignCondition{"__type": "asset_ref", "name": "n", "uri": "u://n"}
	alias := foreignCondition{"__type": "asset_alias", "name": "al", "uri": "u://al"}
	const bothProblem = "an asset_ref form with both a name and a uri; Python's AssetRef takes exactly one"
	const aliasProblem = "an asset_alias form with a uri; Python's AssetAlias has a name and a group only"
	nested := foreignCondition{"__type": "asset_any", "objects": []any{
		map[string]any{"__type": "asset", "name": "ok", "uri": "u://ok"},
		map[string]any{"__type": "asset_all", "objects": []any{map[string]any(alias)}},
	}}
	for name, tc := range map[string]struct {
		timetable airflow.Timetable
		want      string
	}{
		"the condition is a reference with both": {
			schedule.Asset(both), "schedule.Asset: schedule_test.foreignCondition returned " + bothProblem,
		},
		"an item of AnyOf": {
			schedule.Asset(airflow.AnyOf(a, both)),
			"schedule.Asset: airflow.assetCondition returned a condition whose objects[1] is " + bothProblem,
		},
		"an item of AllOf in AnyOf": {
			schedule.Asset(airflow.AnyOf(a, airflow.AllOf(b, alias))),
			"schedule.Asset: airflow.assetCondition returned a condition whose objects[1].objects[1] is " +
				aliasProblem,
		},
		"an item of a foreign condition": {
			schedule.Asset(nested),
			"schedule.Asset: schedule_test.foreignCondition returned a condition whose " +
				"objects[1].objects[0] is " + aliasProblem,
		},
		"AssetOrTime": {
			schedule.AssetOrTime(airflow.AllOf(both), schedule.Cron("@daily", "UTC")),
			"schedule.AssetOrTime: airflow.assetCondition returned a condition whose objects[0] is " + bothProblem,
		},
		"AssetAndTime": {
			schedule.AssetAndTime(airflow.AllOf(both), schedule.Cron("@daily", "UTC")),
			"schedule.AssetAndTime: airflow.assetCondition returned a condition whose objects[0] is " + bothProblem,
		},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, errorOf(tc.timetable))
		})
	}
	assert.Empty(t, errorOf(schedule.Asset(airflow.AnyOf(a, foreignCondition{
		"__type": "asset_ref", "name": "n",
	}))), "a reference with a name only is Python's AssetRef(name=...)")
}

func TestAnAssetTimetableChecksTheShapeOfAForeignTimetable(t *testing.T) {
	ok := foreignTimetable{map[string]any{"__type": "a.B", "__kwargs": map[string]any{}}}
	assert.Empty(t, errorOf(schedule.AssetOrTime(a, ok)))
	assert.Equal(
		t,
		map[string]any{"__type": "a.B", "__kwargs": map[string]any{}},
		form(schedule.AssetOrTime(a, ok)).(map[string]any)["__kwargs"].(map[string]any)["timetable"],
	)

	for name, wrong := range map[string]foreignTimetable{
		"a string": {"@daily"}, "nil": {nil}, "a map without arguments": {map[string]any{"__type": "a.B"}},
	} {
		assert.Equal(t,
			"schedule.AssetOrTime: schedule_test.foreignTimetable returned a form that is not "+
				`{"__type", "__kwargs"}; the timetable has to come from the schedule or python package`,
			errorOf(schedule.AssetOrTime(a, wrong)), name)
	}
}

// assetTimetables use every option of the builders in this file.
var assetTimetables = func() []airflow.Timetable {
	cron := schedule.Cron("@daily", "UTC", schedule.CronOptions{Interval: time.Hour})
	return []airflow.Timetable{
		schedule.Asset(
			a,
		), schedule.Asset(airflow.AllOf(a, b), schedule.AssetOptions{BatchAssetEvents: &yes}),
		schedule.AssetOrTime(a, cron, schedule.AssetOptions{BatchAssetEvents: &no}),
		schedule.AssetAndTime(a, cron),
	}
}()

func init() { otherTimetables = append(otherTimetables, assetTimetables...) }

func TestAWatcherWhoseKwargsHoldAnErrorKeyIsAccepted(t *testing.T) {
	trigger := python.TriggerRef("my.Trigger", python.Kwargs{"__error": "mine"})
	watched := airflow.Asset{
		Name:     "w",
		Watchers: []airflow.AssetWatcher{{Name: "w", Trigger: trigger}},
	}

	assert.Empty(t, errorOf(schedule.Asset(watched)))
	assert.Empty(t, errorOf(schedule.Asset(airflow.AllOf(watched, b))))
}

func TestAssetTimetablesOnlyUseParametersThatAirflowReads(t *testing.T) {
	snapshot := snapshottest.Load(t)
	for _, timetable := range assetTimetables {
		snapshottest.RequireKnownParameters(t, snapshot, form(timetable))
	}
}
