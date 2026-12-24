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

// Package schedule builds the timetables that a Dag can run on: cron schedules, intervals, fixed
// dates, and the timetables that wait for assets. Pass one to DagSpec.Timetable.
//
// The builders check what needs no Python: that a cron expression has the shape croniter reads, that a
// timezone is not blank, that a delta is positive, and the rules that tie a timetable to an
// option of the Dag. They send the name of a timezone as typed and leave it to Airflow to refuse
// one it does not know, because no timezone database in a bundle matches the one Airflow uses.
// Airflow also checks the values of a cron expression, and refuses a Dag whose expression it
// cannot parse as an import error for that Dag.
//
// A builder that fails a check returns a Timetable that carries the error, and [airflow.Dag] panics
// with it.
package schedule

import (
	"fmt"
	"slices"
	"time"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/internal/timetabledef"
)

const (
	trigger  = "airflow.timetables.trigger."
	interval = "airflow.timetables.interval."
	simple   = "airflow.timetables.simple."
	events   = "airflow.timetables.events.EventsTimetable"
)

// Literal is a cron expression or a preset, which Airflow turns into a timetable as Python's Dag
// does for a schedule string: "@once", "@continuous", "@hourly", "@daily", "@weekly", "@monthly",
// "@quarterly", "@yearly" or a cron expression of five to seven fields. Airflow reads the expression
// in UTC.
//
// A blank expression, or one that is neither a preset nor shaped like a cron expression, makes
// [airflow.Dag] panic. Leave DagSpec.Timetable unset for a Dag that runs only when it is triggered.
func Literal(expression string) airflow.Timetable {
	const method = "schedule.Literal"
	name := fmt.Sprintf("%s(%q)", method, expression)
	if timetabledef.IsBlank(expression) {
		return failed(name, fmt.Errorf(
			"%s: the schedule is blank; leave DagSpec.Timetable unset for a Dag that runs only when "+
				"it is triggered",
			method,
		))
	}
	if err := timetabledef.CheckLiteral(method, expression); err != nil {
		return failed(name, err)
	}
	limit := 0
	if expression == "@continuous" {
		limit = 1
	}
	return &timetabledef.Timetable{
		Wire: expression, Name: name, CanBeScheduled: true, ActiveRunsLimit: limit, IsLiteral: true,
	}
}

// RunImmediately says whether a timetable runs the Dag as soon as it is set up, or within a time of
// the missed run. The zero value is Python's False. Setting both fields is an error. Python's None,
// which runs a missed run that is within a tenth of the time between two ticks, cannot be written
// because Airflow reads a null as absent, and neither can a timedelta of zero, because a Within of 0
// is unset.
type RunImmediately struct {
	// Always runs a missed run whatever its age.
	Always bool
	// Within runs a missed run that is not older than the duration.
	Within time.Duration
}

// CronOptions are the optional arguments of [Cron] and [MultipleCron].
type CronOptions struct {
	// Interval is the length of the data interval, or 0 for none.
	Interval time.Duration
	// RunImmediately says whether to run a missed run.
	RunImmediately RunImmediately
}

// Cron runs the Dag on a cron expression or a preset in a timezone, such as "Europe/Amsterdam",
// with Python's CronTriggerTimetable. Airflow refuses a timezone name it does not know.
func Cron(expression, timezone string, opts ...CronOptions) airflow.Timetable {
	const method = "schedule.Cron"
	name := fmt.Sprintf("%s(%q)", method, expression)
	if err := checkCronAndZone(method, "expression", expression, timezone); err != nil {
		return failed(name, err)
	}
	kwargs := map[string]any{"expression": expression, "timezone": timezone}
	if err := cronOptions(method, kwargs, opts); err != nil {
		return failed(name, err)
	}
	return built(trigger+"CronTriggerTimetable", kwargs, name)
}

// CronDataInterval runs the Dag on a cron expression or a preset in a timezone, with Python's
// CronDataIntervalTimetable: each run covers the interval between two ticks.
func CronDataInterval(expression, timezone string) airflow.Timetable {
	const method = "schedule.CronDataInterval"
	name := fmt.Sprintf("%s(%q)", method, expression)
	if err := checkCronAndZone(method, "expression", expression, timezone); err != nil {
		return failed(name, err)
	}
	return built(interval+"CronDataIntervalTimetable",
		map[string]any{"expression": expression, "timezone": timezone}, name)
}

// MultipleCron runs the Dag on any of several cron expressions, with Python's
// MultipleCronTriggerTimetable.
func MultipleCron(expressions []string, timezone string, opts ...CronOptions) airflow.Timetable {
	const method = "schedule.MultipleCron"
	name := fmt.Sprintf("%s(%q)", method, expressions)
	if len(expressions) == 0 {
		return failed(name,
			fmt.Errorf("%s: expressions needs at least one cron expression", method))
	}
	for _, expression := range expressions {
		if err := timetabledef.CheckCron(method, "expression", expression); err != nil {
			return failed(name, err)
		}
	}
	if err := checkTimezone(method, timezone); err != nil {
		return failed(name, err)
	}
	crons := make([]any, len(expressions))
	for i, expression := range expressions {
		crons[i] = expression
	}
	kwargs := map[string]any{"crons": crons, "timezone": timezone}
	if err := cronOptions(method, kwargs, opts); err != nil {
		return failed(name, err)
	}
	return built(trigger+"MultipleCronTriggerTimetable", kwargs, name)
}

// CronPartitionOptions are the optional arguments of [CronPartition].
type CronPartitionOptions struct {
	// RunOffset moves the run by a number of ticks. nil is Python's None.
	RunOffset *int
	// RunImmediately says whether to run a missed run.
	RunImmediately RunImmediately
	// KeyFormat is the strftime format of the partition key. "" takes Python's default.
	KeyFormat string
}

// CronPartition runs the Dag on a cron expression and gives each run the partition key of its tick,
// with Python's CronPartitionTimetable.
func CronPartition(expression, timezone string, opts ...CronPartitionOptions) airflow.Timetable {
	const method = "schedule.CronPartition"
	name := fmt.Sprintf("%s(%q)", method, expression)
	if err := checkCronAndZone(method, "expression", expression, timezone); err != nil {
		return failed(name, err)
	}
	kwargs := map[string]any{"cron": expression, "timezone": timezone}
	for _, opt := range opts {
		if opt.RunOffset != nil {
			kwargs["run_offset"] = int64(*opt.RunOffset)
		}
		if err := runImmediately(method, kwargs, opt.RunImmediately); err != nil {
			return failed(name, err)
		}
		if err := timetabledef.CheckUTF8(method, "KeyFormat", opt.KeyFormat); err != nil {
			return failed(name, err)
		}
		if opt.KeyFormat != "" {
			kwargs["key_format"] = opt.KeyFormat
		}
	}
	return built(trigger+"CronPartitionTimetable", kwargs, name)
}

// DeltaOptions are the optional arguments of [Delta].
type DeltaOptions struct {
	// Interval is the length of the data interval, or 0 for none.
	Interval time.Duration
}

// Delta runs the Dag every delta, with Python's DeltaTriggerTimetable. The delta is positive and does
// not round to zero microseconds, which is all a Python timedelta holds.
func Delta(delta time.Duration, opts ...DeltaOptions) airflow.Timetable {
	const method = "schedule.Delta"
	name := fmt.Sprintf("%s(%s)", method, delta)
	if err := checkDelta(method, delta); err != nil {
		return failed(name, err)
	}
	kwargs := map[string]any{"delta": delta.Seconds()}
	for _, opt := range opts {
		if opt.Interval != 0 {
			kwargs["interval"] = opt.Interval.Seconds()
		}
	}
	return built(trigger+"DeltaTriggerTimetable", kwargs, name)
}

// DeltaDataInterval runs the Dag every delta, with Python's DeltaDataIntervalTimetable: each run
// covers the interval between two runs.
func DeltaDataInterval(delta time.Duration) airflow.Timetable {
	const method = "schedule.DeltaDataInterval"
	name := fmt.Sprintf("%s(%s)", method, delta)
	if err := checkDelta(method, delta); err != nil {
		return failed(name, err)
	}
	return built(
		interval+"DeltaDataIntervalTimetable",
		map[string]any{"delta": delta.Seconds()},
		name,
	)
}

// EventsOptions are the optional arguments of [Events].
type EventsOptions struct {
	// RestrictToEvents limits the Dag to its event dates.
	RestrictToEvents bool
	// Description describes the events in the Airflow UI.
	Description string
}

// Events runs the Dag at each of the dates, with Python's EventsTimetable. Airflow sorts the dates, as
// the SDK does, and a Python datetime holds nothing finer than a microsecond, so a date is
// truncated to one. A date is in the years 1 to 9999 in its own location.
func Events(dates []time.Time, opts ...EventsOptions) airflow.Timetable {
	const method = "schedule.Events"
	name := fmt.Sprintf("%s(%d dates)", method, len(dates))
	for i, date := range dates {
		if year := date.Year(); year < 1 || year > 9999 {
			return failed(name, fmt.Errorf(
				"%s: dates[%d] is in the year %d, but Python takes the years 1 to 9999",
				method,
				i,
				year,
			))
		}
	}
	sorted := slices.Clone(dates)
	slices.SortStableFunc(sorted, time.Time.Compare)
	written := make([]any, len(sorted))
	for i, date := range sorted {
		written[i] = isoDate(date)
	}
	kwargs := map[string]any{"event_dates": written}
	for _, opt := range opts {
		if opt.RestrictToEvents {
			kwargs["restrict_to_events"] = true
		}
		if err := timetabledef.CheckUTF8(method, "Description", opt.Description); err != nil {
			return failed(name, err)
		}
		if opt.Description != "" {
			kwargs["description"] = opt.Description
		}
	}
	return built(events, kwargs, name)
}

// Once runs the Dag one time, with Python's OnceTimetable.
func Once() airflow.Timetable {
	return built(simple+"OnceTimetable", map[string]any{}, "schedule.Once()")
}

// Continuous runs the Dag again as soon as its last run is done, with Python's ContinuousTimetable.
// It allows one active Dag run, so DagSpec.MaxActiveRuns has to be 1: Airflow refuses a Dag that leaves
// it unset, because the default of 16 is more.
func Continuous() airflow.Timetable {
	timetable := built(simple+"ContinuousTimetable", map[string]any{}, "schedule.Continuous()")
	timetable.ActiveRunsLimit = 1
	return timetable
}

// None runs the Dag only when something triggers it. Leaving DagSpec.Timetable unset does the same.
func None() airflow.Timetable {
	return &timetabledef.Timetable{Name: "schedule.None()", IsNone: true}
}

// PartitionedAtRuntime lets the Dag's tasks decide the partition key of a run, which is how Python's
// PartitionedAtRuntime works. It never creates a run on its own.
func PartitionedAtRuntime() airflow.Timetable {
	timetable := built(
		simple+"PartitionedAtRuntime",
		map[string]any{},
		"schedule.PartitionedAtRuntime()",
	)
	timetable.CanBeScheduled = false
	return timetable
}

func built(path string, kwargs map[string]any, name string) *timetabledef.Timetable {
	return &timetabledef.Timetable{
		Wire: map[string]any{"__type": path, "__kwargs": kwargs}, Name: name, CanBeScheduled: true,
	}
}

// failed returns a Timetable that carries err. It can still be nested in another timetable, whose own
// form then carries the error up to [airflow.Dag].
func failed(name string, err error) *timetabledef.Timetable {
	return &timetabledef.Timetable{
		Wire: timetabledef.ErrorForm(err.Error()), Name: name, CanBeScheduled: true,
	}
}

func checkCronAndZone(method, argument, expression, timezone string) error {
	if err := timetabledef.CheckCron(method, argument, expression); err != nil {
		return err
	}
	return checkTimezone(method, timezone)
}

// checkTimezone refuses a blank timezone. The name itself is Airflow's check.
func checkTimezone(method, timezone string) error {
	if err := timetabledef.CheckUTF8(method, "timezone", timezone); err != nil {
		return err
	}
	if timetabledef.IsBlank(timezone) {
		return fmt.Errorf("%s: timezone cannot be empty", method)
	}
	return nil
}

func cronOptions(method string, kwargs map[string]any, opts []CronOptions) error {
	for _, opt := range opts {
		if opt.Interval != 0 {
			kwargs["interval"] = opt.Interval.Seconds()
		}
		if err := runImmediately(method, kwargs, opt.RunImmediately); err != nil {
			return err
		}
	}
	return nil
}

func runImmediately(method string, kwargs map[string]any, setting RunImmediately) error {
	switch {
	case setting.Always && setting.Within != 0:
		return fmt.Errorf("%s: RunImmediately sets Always and Within; set one", method)
	case setting.Always:
		kwargs["run_immediately"] = true
	case setting.Within != 0:
		kwargs["run_immediately"] = setting.Within.Seconds()
	}
	return nil
}

// checkDelta refuses a delta that Python's timedelta would make zero or negative. A timedelta holds
// whole microseconds and rounds half to even, so 500ns is zero and 501ns is one microsecond.
func checkDelta(method string, delta time.Duration) error {
	if delta <= 0 {
		return fmt.Errorf("%s: delta must be positive, got %s", method, delta)
	}
	if delta <= 500*time.Nanosecond {
		return fmt.Errorf("%s: delta rounds to zero microseconds, got %s", method, delta)
	}
	return nil
}

// isoDate writes a date as Python's datetime.isoformat does: the microseconds, six digits, only when
// they are not zero, and the offset as +hh:mm, with :ss when the offset has seconds.
func isoDate(date time.Time) string {
	text := date.Format("2006-01-02T15:04:05")
	if micros := date.Nanosecond() / 1000; micros != 0 {
		text += fmt.Sprintf(".%06d", micros)
	}
	_, offset := date.Zone()
	sign := '+'
	if offset < 0 {
		sign, offset = '-', -offset
	}
	text += fmt.Sprintf("%c%02d:%02d", sign, offset/3600, offset%3600/60)
	if seconds := offset % 60; seconds != 0 {
		text += fmt.Sprintf(":%02d", seconds)
	}
	return text
}
