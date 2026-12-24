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
	"errors"
	"fmt"

	"github.com/apache/airflow/go-sdk/internal/timetabledef"
)

// Timetable is when a Dag runs. The builders of package schedule and [python.TimetableRef] return
// one, and a Dag takes it in DagSpec.Timetable.
type Timetable interface {
	// TimetableJSON returns the parse-time form of the timetable: a string, which Airflow turns into
	// a timetable as Python's DAG does for a schedule, or {"__type": path, "__kwargs": {...}}. It is
	// exported only because a type in another package cannot implement an unexported method.
	TimetableJSON() any
}

// PartitionMapper turns the partition key of an asset event into the key of the Dag run it
// triggers. The builders of package mapper and [python.PartitionMapperRef] return one.
type PartitionMapper interface {
	// PartitionMapperJSON returns {"__type": path, "__kwargs": {...}}. It is exported only because a
	// type in another package cannot implement an unexported method.
	PartitionMapperJSON() map[string]any
}

// resolvedTimetable is what Dag freezes of the Schedule or the Timetable of a DagSpec, so that
// serializing the Dag runs none of the author's code.
type resolvedTimetable struct {
	// wire is the schedule string, the form of the timetable, or nil for a Dag with no schedule.
	wire any
	// description says what the author wrote, such as "@continuous" or schedule.Continuous(), and
	// field the DagSpec field that holds it, for an error message.
	description, field string
	// activeRunsLimit is the most active Dag runs the timetable allows, or 0 for no limit.
	activeRunsLimit int
	// canBeScheduled is false for a Dag with no schedule and for a timetable that never creates a
	// run on its own.
	canBeScheduled bool
}

// resolveTimetable returns the schedule of spec, or the error that Python raises when it builds the
// Dag's timetable or the check of its shape that needs no Python.
func resolveTimetable(spec DagSpec) (resolvedTimetable, error) {
	// An untyped nil leaves the Timetable unset. A nil pointer in the interface is a value the author
	// set, so it is refused and not taken for no schedule.
	if spec.Timetable != nil && isNil(spec.Timetable) {
		return resolvedTimetable{}, fmt.Errorf(
			"airflow.DagSpec.Timetable is a nil %T; leave Timetable unset for a Dag with no schedule",
			spec.Timetable,
		)
	}
	hasString, hasTimetable := spec.Schedule != "", spec.Timetable != nil
	switch {
	case hasString && hasTimetable:
		return resolvedTimetable{}, errors.New("DagSpec sets both Schedule and Timetable; set one")
	case hasString:
		if err := checkSchedule(spec.Schedule); err != nil {
			return resolvedTimetable{}, err
		}
		limit := 0
		if spec.Schedule == "@continuous" {
			limit = 1
		}
		return resolvedTimetable{
			wire: spec.Schedule, description: fmt.Sprintf("%q", spec.Schedule),
			field: "Schedule", activeRunsLimit: limit, canBeScheduled: true,
		}, nil
	case hasTimetable:
		return resolveTimetableValue(spec.Timetable)
	}
	return resolvedTimetable{field: "Schedule"}, nil
}

func resolveTimetableValue(timetable Timetable) (resolvedTimetable, error) {
	resolved := resolvedTimetable{field: "Timetable", canBeScheduled: true}
	built, ours := timetable.(*timetabledef.Timetable)
	if ours {
		resolved.description = built.Name
		resolved.activeRunsLimit = built.ActiveRunsLimit
		resolved.canBeScheduled = built.CanBeScheduled
	} else {
		resolved.description = fmt.Sprintf("%T", timetable)
	}
	wire, err := timetabledef.CopyJSON("form", timetable.TimetableJSON())
	if err != nil {
		return resolvedTimetable{}, fmt.Errorf(
			"airflow.DagSpec.Timetable: %s returned a form that cannot be sent: %w",
			resolved.description,
			err,
		)
	}
	if message := timetabledef.FirstError(wire); message != "" {
		return resolvedTimetable{}, errors.New(message)
	}
	switch wire := wire.(type) {
	case nil:
		if !ours || !built.IsNone {
			return resolvedTimetable{}, fmt.Errorf(
				"airflow.DagSpec.Timetable: %s returned no form; build the timetable with the schedule "+
					"or python package, or leave Timetable unset for a Dag with no schedule",
				resolved.description)
		}
		resolved.canBeScheduled = false
		return resolved, nil
	case string:
		if !ours {
			if err := timetabledef.CheckLiteral("airflow.DagSpec.Timetable", wire); err != nil {
				return resolvedTimetable{}, fmt.Errorf("%s returned %w", resolved.description, err)
			}
		}
	case map[string]any:
		if !timetabledef.IsTypeAndKwargs(wire) {
			return resolvedTimetable{}, fmt.Errorf(
				"airflow.DagSpec.Timetable: %s returned a form that is not {\"__type\", \"__kwargs\"}; "+
					"build the timetable with the schedule or python package", resolved.description)
		}
	default:
		return resolvedTimetable{}, fmt.Errorf(
			"airflow.DagSpec.Timetable: %s returned a %T, which is neither a schedule string nor "+
				"{\"__type\", \"__kwargs\"}", resolved.description, wire)
	}
	resolved.wire = wire
	return resolved, nil
}

// checkSchedule returns an error unless the Schedule is "@once", "@continuous", a preset, or shaped
// like a cron expression of five to seven fields. Airflow does not check a cron expression when it
// loads a serialized Dag. Without this check, a Schedule such as "every day" would reach Airflow,
// and Airflow would never schedule the Dag, with only a line in its log to say why.
func checkSchedule(schedule string) error {
	if schedule == "@once" || schedule == "@continuous" || timetabledef.IsCronExpression(schedule) {
		return nil
	}
	return fmt.Errorf(
		"airflow.DagSpec.Schedule is %q, which is not a cron expression or a preset; set a "+
			"cron expression such as \"0 3 * * *\", a preset such as \"@daily\", \"@once\" or "+
			"\"@continuous\", or no Schedule for a Dag that runs only when something triggers it",
		schedule,
	)
}
