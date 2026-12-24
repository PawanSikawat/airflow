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
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/internal/timetabledef"
	"github.com/apache/airflow/go-sdk/internal/timetabledef/snapshottest"
	"github.com/apache/airflow/go-sdk/schedule"
)

func form(timetable airflow.Timetable) any { return timetable.TimetableJSON() }

func typed(path string, kwargs map[string]any) map[string]any {
	return map[string]any{"__type": path, "__kwargs": kwargs}
}

func errorOf(timetable airflow.Timetable) string { return timetabledef.FirstError(form(timetable)) }

const (
	trigger  = "airflow.timetables.trigger."
	interval = "airflow.timetables.interval."
	simple   = "airflow.timetables.simple."
)

func TestLiteralSendsTheStringAsTyped(t *testing.T) {
	for _, expression := range []string{
		"@once", "@continuous", "@hourly", "@daily", "@weekly", "@monthly", "@quarterly", "@yearly",
		"@midnight", "@annually", "@DAILY", "0 3 * * *", "0 3 * * * *", "0 0 * * * * 2027",
		" 0 3 * * * ", "0\t3\n*  * *", "*/15 9-17 * * MON-FRI", "0 0 L * *", "R * * * *",
		"99 99 99 99 99",
	} {
		assert.Equal(t, expression, form(schedule.Literal(expression)), "%q", expression)
	}
}

func TestLiteralRefusesWhatCroniterCannotRead(t *testing.T) {
	prose := func(expression string) string {
		return `schedule.Literal: ` + quote(
			expression,
		) + ` is not a cron expression or a preset; ` +
			`set a cron expression such as "0 3 * * *", a preset such as "@daily", "@once" or "@continuous"`
	}
	for _, expression := range []string{
		"every day", "0 3 * *", "0 0 1 1 * 0 2027 2028", "0 3 * * every", "@QUARTERLY", "@Quarterly",
		"@reboot", "H * * * *", "0 3 * * *", "@daily ", " @daily", "@continuous ", "@once\n",
	} {
		assert.Equal(t, prose(expression), errorOf(schedule.Literal(expression)), "%q", expression)
	}
	for _, blank := range []string{"", " ", "\t\n", " ", "\x1c"} {
		assert.Equal(
			t,
			"schedule.Literal: the schedule is blank; leave DagSpec.Timetable unset for a Dag that "+
				"runs only when it is triggered",
			errorOf(schedule.Literal(blank)),
			"%q",
			blank,
		)
	}
}

func quote(s string) string { return fmt.Sprintf("%q", s) }

func TestCronBuilders(t *testing.T) {
	zero, minusOne := 0, -1
	for name, tc := range map[string]struct {
		timetable airflow.Timetable
		want      map[string]any
	}{
		"cron, no options": {
			schedule.Cron("0 3 * * *", "UTC"),
			typed(trigger+"CronTriggerTimetable", map[string]any{"expression": "0 3 * * *", "timezone": "UTC"}),
		},
		"cron with every option": {
			schedule.Cron("0 3 * * MON-FRI", "Europe/Amsterdam", schedule.CronOptions{
				Interval: time.Hour, RunImmediately: schedule.RunImmediately{Always: true},
			}),
			typed(trigger+"CronTriggerTimetable", map[string]any{
				"expression": "0 3 * * MON-FRI", "timezone": "Europe/Amsterdam", "interval": 3600.0,
				"run_immediately": true,
			}),
		},
		"cron that runs within a time": {
			schedule.Cron("@hourly", "UTC", schedule.CronOptions{
				RunImmediately: schedule.RunImmediately{Within: 10 * time.Minute},
			}),
			typed(trigger+"CronTriggerTimetable", map[string]any{
				"expression": "@hourly", "timezone": "UTC", "run_immediately": 600.0,
			}),
		},
		"a zero option is unset, and the Dag processor's default applies": {
			schedule.Cron("0 3 * * *", "UTC", schedule.CronOptions{}),
			typed(trigger+"CronTriggerTimetable", map[string]any{"expression": "0 3 * * *", "timezone": "UTC"}),
		},
		"a timezone is sent as typed": {
			schedule.Cron("0 3 * * *", "Mars/Olympus"),
			typed(trigger+"CronTriggerTimetable", map[string]any{
				"expression": "0 3 * * *", "timezone": "Mars/Olympus",
			}),
		},
		"cron data interval": {
			schedule.CronDataInterval("@daily", "utc"),
			typed(interval+"CronDataIntervalTimetable", map[string]any{"expression": "@daily", "timezone": "utc"}),
		},
		"multiple cron": {
			schedule.MultipleCron([]string{"0 3 * * 1-5", "0 9 * * 6"}, "UTC", schedule.CronOptions{
				RunImmediately: schedule.RunImmediately{Always: true}, Interval: 90 * time.Second,
			}),
			typed(trigger+"MultipleCronTriggerTimetable", map[string]any{
				"crons": []any{"0 3 * * 1-5", "0 9 * * 6"}, "timezone": "UTC", "run_immediately": true,
				"interval": 90.0,
			}),
		},
		"one cron in multiple cron": {
			schedule.MultipleCron([]string{"0 3 * * *"}, "UTC"),
			typed(trigger+"MultipleCronTriggerTimetable", map[string]any{
				"crons": []any{"0 3 * * *"}, "timezone": "UTC",
			}),
		},
		"cron partition, no options": {
			schedule.CronPartition("0 0 * * *", "UTC"),
			typed(trigger+"CronPartitionTimetable", map[string]any{"cron": "0 0 * * *", "timezone": "UTC"}),
		},
		"cron partition with every option": {
			schedule.CronPartition("0 0 * * *", "UTC", schedule.CronPartitionOptions{
				RunOffset: &minusOne, RunImmediately: schedule.RunImmediately{Always: true},
				KeyFormat: "%Y-%m-%d",
			}),
			typed(trigger+"CronPartitionTimetable", map[string]any{
				"cron": "0 0 * * *", "timezone": "UTC", "run_offset": int64(-1), "run_immediately": true,
				"key_format": "%Y-%m-%d",
			}),
		},
		"a run offset of 0 is sent, because nil is the unset one": {
			schedule.CronPartition("0 0 * * *", "UTC", schedule.CronPartitionOptions{RunOffset: &zero}),
			typed(trigger+"CronPartitionTimetable", map[string]any{
				"cron": "0 0 * * *", "timezone": "UTC", "run_offset": int64(0),
			}),
		},
	} {
		t.Run(name, func(t *testing.T) { assert.Equal(t, tc.want, form(tc.timetable)) })
	}
}

func TestCronBuildersRefuseWhatPythonOrCroniterRefuses(t *testing.T) {
	cron := func(method, argument, expression string) string {
		return method + ": " + argument + " " + quote(
			expression,
		) + " is not a cron expression or a preset " +
			"(@hourly, @daily, @weekly, @monthly, @quarterly, @yearly, @midnight, @annually); a schedule the " +
			"scheduler cannot parse would leave the Dag unschedulable"
	}
	for name, tc := range map[string]struct {
		timetable airflow.Timetable
		err       string
	}{
		"cron, prose": {
			schedule.Cron("every day", "UTC"), cron("schedule.Cron", "expression", "every day"),
		},
		"cron, @once is not a cron": {
			schedule.Cron("@once", "UTC"), cron("schedule.Cron", "expression", "@once"),
		},
		"cron, blank timezone": {
			schedule.Cron("0 3 * * *", " "), "schedule.Cron: timezone cannot be empty",
		},
		"cron, empty timezone": {
			schedule.Cron("0 3 * * *", ""), "schedule.Cron: timezone cannot be empty",
		},
		"cron, both run immediately settings": {
			schedule.Cron("0 3 * * *", "UTC", schedule.CronOptions{
				RunImmediately: schedule.RunImmediately{Always: true, Within: time.Hour},
			}),
			"schedule.Cron: RunImmediately sets Always and Within; set one",
		},
		"cron data interval, prose": {
			schedule.CronDataInterval("x", "UTC"), cron("schedule.CronDataInterval", "expression", "x"),
		},
		"cron data interval, blank timezone": {
			schedule.CronDataInterval("@daily", "\t"), "schedule.CronDataInterval: timezone cannot be empty",
		},
		"multiple cron with none": {
			schedule.MultipleCron(nil, "UTC"),
			"schedule.MultipleCron: expressions needs at least one cron expression",
		},
		"multiple cron, one bad": {
			schedule.MultipleCron([]string{"0 3 * * *", "soon"}, "UTC"),
			cron("schedule.MultipleCron", "expression", "soon"),
		},
		"multiple cron, blank timezone": {
			schedule.MultipleCron([]string{"@daily"}, ""), "schedule.MultipleCron: timezone cannot be empty",
		},
		"cron partition, prose": {
			schedule.CronPartition("x", "UTC"), cron("schedule.CronPartition", "expression", "x"),
		},
		"cron partition, both run immediately settings": {
			schedule.CronPartition("@daily", "UTC", schedule.CronPartitionOptions{
				RunImmediately: schedule.RunImmediately{Always: true, Within: time.Second},
			}),
			"schedule.CronPartition: RunImmediately sets Always and Within; set one",
		},
	} {
		t.Run(name, func(t *testing.T) { assert.Equal(t, tc.err, errorOf(tc.timetable)) })
	}
}

func TestDeltaBuilders(t *testing.T) {
	for name, tc := range map[string]struct {
		timetable airflow.Timetable
		want      map[string]any
	}{
		"delta": {
			schedule.Delta(6 * time.Hour),
			typed(trigger+"DeltaTriggerTimetable", map[string]any{"delta": 21600.0}),
		},
		"delta with an interval": {
			schedule.Delta(90*time.Minute, schedule.DeltaOptions{Interval: time.Hour}),
			typed(trigger+"DeltaTriggerTimetable", map[string]any{"delta": 5400.0, "interval": 3600.0}),
		},
		"delta of one microsecond": {
			schedule.Delta(time.Microsecond),
			typed(trigger+"DeltaTriggerTimetable", map[string]any{"delta": 1e-6}),
		},
		"delta of 501 nanoseconds, which Python rounds to one microsecond": {
			schedule.Delta(501 * time.Nanosecond),
			typed(trigger+"DeltaTriggerTimetable", map[string]any{"delta": 5.01e-07}),
		},
		"delta of 100 days": {
			schedule.DeltaDataInterval(100 * 24 * time.Hour),
			typed(interval+"DeltaDataIntervalTimetable", map[string]any{"delta": 8640000.0}),
		},
	} {
		t.Run(name, func(t *testing.T) { assert.Equal(t, tc.want, form(tc.timetable)) })
	}
}

func TestDeltaRefusesWhatPythonMakesZeroOrNegative(t *testing.T) {
	for _, delta := range []time.Duration{0, -time.Second, time.Nanosecond, 500 * time.Nanosecond} {
		want := "schedule.Delta: delta must be positive, got " + delta.String()
		if delta > 0 {
			want = "schedule.Delta: delta rounds to zero microseconds, got " + delta.String()
		}
		assert.Equal(t, want, errorOf(schedule.Delta(delta)), delta)
		assert.Equal(t, strings.ReplaceAll(want, "schedule.Delta", "schedule.DeltaDataInterval"),
			errorOf(schedule.DeltaDataInterval(delta)), delta)
	}
}

func TestEventsAreSortedAndWrittenAsPythonsIsoformat(t *testing.T) {
	cet := time.FixedZone("CET", 3600)
	odd := time.FixedZone("odd", -(5*3600 + 30*60 + 15))
	dates := []time.Time{
		time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC),
		time.Date(2026, 12, 24, 9, 30, 15, 123456789, cet),
		time.Date(2026, 12, 24, 9, 30, 15, 500_000_000, time.UTC),
		time.Date(2026, 1, 1, 0, 0, 0, 0, odd),
		time.Date(2026, 12, 24, 9, 30, 15, 500_000_000, time.UTC),
		time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC),
	}
	got := form(schedule.Events(dates)).(map[string]any)["__kwargs"].(map[string]any)

	assert.Equal(t, []any{
		"0001-01-01T00:00:00+00:00",
		"2026-01-01T00:00:00-05:30:15",
		"2026-12-24T09:30:15.123456+01:00",
		"2026-12-24T09:30:15.500000+00:00",
		"2026-12-24T09:30:15.500000+00:00",
		"2026-12-25T00:00:00+00:00",
		"9999-12-31T23:59:59.999999+00:00",
	}, got["event_dates"])
	// The caller's slice is as it was.
	assert.Equal(t, time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC), dates[0])
}

func TestEventsOptionsAndErrors(t *testing.T) {
	day := time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC)
	assert.Equal(
		t,
		typed("airflow.timetables.events.EventsTimetable", map[string]any{
			"event_dates": []any{
				"2026-12-24T00:00:00+00:00",
			}, "restrict_to_events": true, "description": "Holidays",
		}),
		form(
			schedule.Events(
				[]time.Time{day},
				schedule.EventsOptions{RestrictToEvents: true, Description: "Holidays"},
			),
		),
	)
	assert.Equal(t,
		typed("airflow.timetables.events.EventsTimetable", map[string]any{"event_dates": []any{}}),
		form(schedule.Events(nil)))

	assert.Equal(t,
		"schedule.Events: dates[1] is in the year 0, but Python takes the years 1 to 9999",
		errorOf(schedule.Events([]time.Time{day, time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC)})))
	assert.Equal(t,
		"schedule.Events: dates[0] is in the year 10000, but Python takes the years 1 to 9999",
		errorOf(schedule.Events([]time.Time{time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)})))
}

// Python checks the year of a date in its own offset, so a date next to the limits is accepted or refused
// by the year it shows, not by the year of its instant in UTC.
func TestEventsReadTheYearInTheOffsetOfTheDate(t *testing.T) {
	west, east := time.FixedZone("west", -3600), time.FixedZone("east", 3600)
	for name, tc := range map[string]struct {
		date time.Time
		want string // "" is accepted
	}{
		"9999 in an offset west of UTC, which is 10000 in UTC": {
			time.Date(9999, 12, 31, 23, 0, 0, 0, west), "",
		},
		"year 1 in an offset east of UTC, which is year 0 in UTC": {
			time.Date(1, 1, 1, 0, 30, 0, 0, east), "",
		},
		"10000 in an offset east of UTC, which is 9999 in UTC": {
			time.Date(10000, 1, 1, 0, 0, 0, 0, east),
			"schedule.Events: dates[0] is in the year 10000, but Python takes the years 1 to 9999",
		},
		"year 0 in an offset west of UTC, which is year 1 in UTC": {
			time.Date(0, 12, 31, 23, 30, 0, 0, west),
			"schedule.Events: dates[0] is in the year 0, but Python takes the years 1 to 9999",
		},
	} {
		t.Run(
			name,
			func(t *testing.T) { assert.Equal(t, tc.want, errorOf(schedule.Events([]time.Time{tc.date}))) },
		)
	}
}

func TestEventsNameTheDateThatIsRefusedByItsPositionInTheCallersSlice(t *testing.T) {
	// The first and the third date are one instant, and only the third shows a year Python refuses.
	west := time.FixedZone("west", -3600)
	dates := []time.Time{
		time.Date(9999, 12, 31, 23, 0, 0, 0, west),
		time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC),
	}
	assert.Equal(t,
		"schedule.Events: dates[2] is in the year 10000, but Python takes the years 1 to 9999",
		errorOf(schedule.Events(dates)))
}

func TestTheSimpleTimetables(t *testing.T) {
	assert.Equal(t, typed(simple+"OnceTimetable", map[string]any{}), form(schedule.Once()))
	assert.Equal(
		t,
		typed(simple+"ContinuousTimetable", map[string]any{}),
		form(schedule.Continuous()),
	)
	assert.Equal(
		t,
		typed(simple+"PartitionedAtRuntime", map[string]any{}),
		form(schedule.PartitionedAtRuntime()),
	)
	assert.Nil(t, form(schedule.None()))
}

func TestWhatEachTimetableTellsTheDag(t *testing.T) {
	type facts struct {
		canBeScheduled bool
		limit          int
		none           bool
	}
	for name, tc := range map[string]struct {
		timetable airflow.Timetable
		want      facts
	}{
		"cron":                   {schedule.Cron("@daily", "UTC"), facts{true, 0, false}},
		"once":                   {schedule.Once(), facts{true, 0, false}},
		"continuous":             {schedule.Continuous(), facts{true, 1, false}},
		"literal @continuous":    {schedule.Literal("@continuous"), facts{true, 1, false}},
		"literal @once":          {schedule.Literal("@once"), facts{true, 0, false}},
		"none":                   {schedule.None(), facts{false, 0, true}},
		"partitioned at runtime": {schedule.PartitionedAtRuntime(), facts{false, 0, false}},
	} {
		t.Run(name, func(t *testing.T) {
			got := tc.timetable.(*timetabledef.Timetable)
			assert.Equal(t, tc.want, facts{got.CanBeScheduled, got.ActiveRunsLimit, got.IsNone})
		})
	}
}

// otherTimetables are the timetables that the tests of the other files build, which
// TestEveryParameterOfABuiltTimetableClassIsSent adds to its own, so that together they use every
// option of every builder.
var otherTimetables []airflow.Timetable

// scheduleTimetables use every option of the builders in this file.
var scheduleTimetables = []airflow.Timetable{
	schedule.Cron("@daily", "UTC", schedule.CronOptions{
		Interval: time.Hour, RunImmediately: schedule.RunImmediately{Always: true},
	}),
	schedule.CronDataInterval("@daily", "UTC"),
	schedule.MultipleCron([]string{"@daily"}, "UTC", schedule.CronOptions{
		Interval: time.Hour, RunImmediately: schedule.RunImmediately{Within: time.Hour},
	}),
	schedule.CronPartition("@daily", "UTC", schedule.CronPartitionOptions{
		RunOffset: new(int), RunImmediately: schedule.RunImmediately{Always: true}, KeyFormat: "x",
	}),
	schedule.Delta(time.Hour, schedule.DeltaOptions{Interval: time.Hour}),
	schedule.DeltaDataInterval(time.Hour),
	schedule.Events(
		[]time.Time{{}},
		schedule.EventsOptions{RestrictToEvents: true, Description: "d"},
	),
	schedule.Once(), schedule.Continuous(), schedule.PartitionedAtRuntime(),
}

func TestEveryBuilderOnlyUsesParametersThatAirflowReads(t *testing.T) {
	snapshot := snapshottest.Load(t)
	for _, timetable := range scheduleTimetables {
		snapshottest.RequireKnownParameters(t, snapshot, form(timetable))
	}
	require.NotEmpty(t, snapshot)
}

func TestEveryParameterOfABuiltTimetableClassIsSent(t *testing.T) {
	var forms []any
	for _, timetable := range append(slices.Clone(scheduleTimetables), otherTimetables...) {
		forms = append(forms, form(timetable))
	}
	// schedule.None sends no form, so NullTimetable has no builder.
	unbuilt := []string{
		"airflow.timetables.simple.NullTimetable",
		"airflow.timetables.assets.AssetAndTimeSchedule",
		"airflow.timetables.assets.AssetOrTimeSchedule",
		"airflow.timetables.simple.AssetTriggeredTimetable",
		"airflow.timetables.simple.PartitionedAssetTimetable",
	}
	snapshottest.RequireEveryParameterSent(
		t,
		snapshottest.Load(t),
		"airflow.timetables.",
		unbuilt,
		forms...)
}

func TestInvalidUTF8IsRefusedNamingTheField(t *testing.T) {
	bad := "\xff"
	for name, tc := range map[string]struct {
		timetable airflow.Timetable
		want      string
	}{
		"a Cron timezone": {
			schedule.Cron("0 3 * * *", bad),
			"schedule.Cron: timezone is not valid UTF-8",
		},
		"a CronDataInterval timezone": {
			schedule.CronDataInterval("0 3 * * *", bad),
			"schedule.CronDataInterval: timezone is not valid UTF-8",
		},
		"a MultipleCron timezone": {
			schedule.MultipleCron([]string{"0 3 * * *"}, bad),
			"schedule.MultipleCron: timezone is not valid UTF-8",
		},
		"a CronPartition timezone": {
			schedule.CronPartition("0 3 * * *", bad),
			"schedule.CronPartition: timezone is not valid UTF-8",
		},
		"a CronPartition KeyFormat": {
			schedule.CronPartition("0 3 * * *", "UTC", schedule.CronPartitionOptions{KeyFormat: bad}),
			"schedule.CronPartition: KeyFormat is not valid UTF-8",
		},
		"an Events Description": {
			schedule.Events(nil, schedule.EventsOptions{Description: bad}),
			"schedule.Events: Description is not valid UTF-8",
		},
	} {
		t.Run(name, func(t *testing.T) { assert.Equal(t, tc.want, errorOf(tc.timetable)) })
	}
}

func TestACronExpressionWithInvalidUTF8IsRefused(t *testing.T) {
	assert.Contains(t, errorOf(schedule.Cron("0 3 * * \xff", "UTC")), "is not a cron expression")
	assert.Contains(t, errorOf(schedule.Literal("0 3 * * \xff")), "is not a cron expression")
	assert.Contains(
		t,
		errorOf(schedule.MultipleCron([]string{"\xff"}, "UTC")),
		"is not a cron expression",
	)
}
