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

package timetabledef

import (
	"fmt"
	"regexp"
	"strings"
)

// CronPresetNames are the presets an author can type, which Airflow expands when it builds the
// timetable from the schedule string.
const CronPresetNames = "@hourly, @daily, @weekly, @monthly, @quarterly, @yearly, @midnight, @annually"

// corePresets are what cron_presets of Airflow's core expands, which core matches as typed, so
// "@QUARTERLY" is not one.
var corePresets = map[string]bool{
	"@hourly": true, "@daily": true, "@weekly": true, "@monthly": true, "@quarterly": true, "@yearly": true,
}

// croniterAliases are the aliases that croniter reads itself, in any letter case, which is how it
// takes "@DAILY" and "@midnight".
var croniterAliases = map[string]bool{
	"@midnight": true, "@annually": true, "@hourly": true, "@daily": true, "@weekly": true,
	"@monthly": true, "@yearly": true,
}

// cronItem matches one comma-separated item of a field of a cron expression. An item is one value,
// or values joined by -, / or #. A value is one of these:
//   - a number, with or without an L or a W before or after it, such as 15W or L5
//   - one of *, ?, L, W and R
//   - R with a range, such as R(0-30)
//   - three letters, as in a month or weekday name such as JAN or MON
//
// It checks only the shape of an item. It takes some items that croniter rejects, such as a minute
// of 61 or a weekday of 5L. croniter rejects those when Airflow parses the Dag, as an import error for
// that Dag.
var cronItem = regexp.MustCompile(`^(?i:` + cronValue + `(?:[-/#]` + cronValue + `)*)$`)

const cronValue = `(?:[0-9]+[LW]?|[LW][0-9]+|[*?LWR]|R\([0-9]+-[0-9]+\)|[A-Z]{3})`

func isCronSpace(r rune) bool {
	return r == ' ' || r == '\t' || r == '\n' || r == '\r' || r == '\v' || r == '\f'
}

// IsCronExpression reports whether expression has the shape Airflow's Dag processor accepts, which is
// what croniter reads once core has expanded its own presets: five to seven fields separated by
// ASCII white space, which may also begin or end the expression, or an alias taken as typed. Core
// matches its presets by case and croniter its aliases without.
//
// It is a check of shape, not a parse: croniter validates the values and the ranges, so
// "99 99 99 99 99" has the shape and fails when Airflow parses the Dag. What this catches is prose,
// such as "every tuesday", which would otherwise be written into a Dag that Airflow then cannot
// build a timetable for.
func IsCronExpression(expression string) bool {
	if corePresets[expression] || croniterAliases[strings.ToLower(expression)] {
		return true
	}
	fields := strings.FieldsFunc(expression, isCronSpace)
	if len(fields) < 5 || len(fields) > 7 {
		return false
	}
	for _, field := range fields {
		for item := range strings.SplitSeq(field, ",") {
			if !cronItem.MatchString(item) {
				return false
			}
		}
	}
	return true
}

// CheckLiteral returns an error unless schedule is "@once", "@continuous", a preset or a cron
// expression. method names the caller, as in "schedule.Literal".
func CheckLiteral(method, schedule string) error {
	if schedule == "@once" || schedule == "@continuous" || IsCronExpression(schedule) {
		return nil
	}
	return fmt.Errorf(
		"%s: %q is not a cron expression or a preset; set a cron expression such as \"0 3 * * *\", "+
			"a preset such as \"@daily\", \"@once\" or \"@continuous\"",
		method,
		schedule,
	)
}

// CheckCron returns an error unless expression is a cron expression or a preset. It is the check of a
// builder that takes a cron expression, where "@once" and "@continuous" are not accepted.
func CheckCron(method, argument, expression string) error {
	if IsCronExpression(expression) {
		return nil
	}
	return fmt.Errorf(
		"%s: %s %q is not a cron expression or a preset (%s); a schedule the scheduler cannot parse "+
			"would leave the Dag unschedulable",
		method,
		argument,
		expression,
		CronPresetNames,
	)
}
