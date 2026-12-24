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

package deadline_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/deadline"
	"github.com/apache/airflow/go-sdk/internal/pyref"
)

// refOf returns the form of a reference, or the text of the error it carries.
func refOf(t *testing.T, reference airflow.DeadlineReference) (map[string]any, string) {
	t.Helper()
	ref, ok := reference.(*pyref.DeadlineReference)
	require.True(t, ok, "%T", reference)
	if ref.Err != nil {
		assert.Nil(t, ref.DeadlineReferenceJSON(), "a reference that failed has no form")
		return nil, ref.Err.Error()
	}
	return ref.DeadlineReferenceJSON(), ""
}

func TestTheBuiltInReferencesAreTheirKind(t *testing.T) {
	form, problem := refOf(t, deadline.DagRunLogicalDate())
	require.Empty(t, problem)
	assert.Equal(t, map[string]any{"kind": "dag_run_logical_date"}, form)

	form, problem = refOf(t, deadline.DagRunQueuedAt())
	require.Empty(t, problem)
	assert.Equal(t, map[string]any{"kind": "dag_run_queued_at"}, form)
}

func at(
	offset string,
	year int,
	month time.Month,
	day, hour, minute, second, nanosecond int,
) time.Time {
	zone := time.UTC
	switch offset {
	case "+05:30":
		zone = time.FixedZone("", 5*3600+30*60)
	case "-08:00":
		zone = time.FixedZone("", -8*3600)
	}
	return time.Date(year, month, day, hour, minute, second, nanosecond, zone)
}

func TestAFixedTimeIsWrittenInUTCWithSixDigitsAndAnOffset(t *testing.T) {
	tests := []struct {
		name string
		time time.Time
		want string
	}{
		{"UTC", at("", 2026, 12, 31, 0, 0, 0, 0), "2026-12-31T00:00:00.000000+00:00"},
		{
			"east of UTC",
			at("+05:30", 2026, 12, 31, 5, 30, 0, 0),
			"2026-12-31T00:00:00.000000+00:00",
		},
		{
			"west of UTC",
			at("-08:00", 2026, 12, 30, 16, 0, 0, 0),
			"2026-12-31T00:00:00.000000+00:00",
		},
		{
			"the nanoseconds are cut, not rounded",
			at("", 2026, 12, 31, 0, 0, 1, 999_999_999),
			"2026-12-31T00:00:01.999999+00:00",
		},
		{"a microsecond", at("", 2026, 12, 31, 0, 0, 0, 1000), "2026-12-31T00:00:00.000001+00:00"},
		{"before 1900", at("", 1850, 6, 1, 12, 0, 0, 0), "1850-06-01T12:00:00.000000+00:00"},
		{
			"a leap second is the next second",
			at("", 2016, 12, 31, 23, 59, 60, 0),
			"2017-01-01T00:00:00.000000+00:00",
		},
		{
			"the first microsecond after the zero time",
			at("", 1, 1, 1, 0, 0, 0, 1000),
			"0001-01-01T00:00:00.000001+00:00",
		},
		{
			"the last time of the year 9999 Airflow can read back",
			at("", 9999, 12, 31, 23, 59, 59, 999_984_000),
			"9999-12-31T23:59:59.999984+00:00",
		},
		{
			"the last second of the year 9999",
			at("", 9999, 12, 31, 23, 59, 59, 0),
			"9999-12-31T23:59:59.000000+00:00",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			form, problem := refOf(t, deadline.FixedDatetime(tt.time))

			require.Empty(t, problem)
			assert.Equal(t, map[string]any{"kind": "fixed_datetime", "at": tt.want}, form)
		})
	}
}

func TestAFixedTimeAirflowCannotHoldIsRefused(t *testing.T) {
	tests := []struct {
		name string
		time time.Time
		want string
	}{
		{
			"the zero time",
			time.Time{},
			"deadline.FixedDatetime takes a time, not the zero time.Time",
		},
		{
			"the year 0", at("", 0, 12, 31, 23, 59, 59, 0),
			"deadline.FixedDatetime takes a time from the year 1 to 9999 in UTC, not 0000-12-31 23:59:59 +0000 UTC",
		},
		{
			"the year 10000", at("", 10000, 1, 1, 0, 0, 0, 0),
			"deadline.FixedDatetime takes a time from the year 1 to 9999 in UTC, not 10000-01-01 00:00:00 +0000 UTC",
		},
		{
			"the year 1 in a zone that makes it the year 0 in UTC", at("+05:30", 1, 1, 1, 0, 0, 0, 0),
			"deadline.FixedDatetime takes a time from the year 1 to 9999 in UTC, not 0000-12-31 18:30:00 +0000 UTC",
		},
		{
			"the year 9999 in a zone that makes it the year 10000 in UTC", at("-08:00", 9999, 12, 31, 20, 0, 0, 0),
			"deadline.FixedDatetime takes a time from the year 1 to 9999 in UTC, not 10000-01-01 04:00:00 +0000 UTC",
		},
		{
			"the last microsecond of the year 9999, which Airflow reads back as the year 10000",
			at("", 9999, 12, 31, 23, 59, 59, 999_999_000),
			"deadline.FixedDatetime takes a time up to 9999-12-31 23:59:59.999984 UTC, which Airflow can " +
				"read back; not 9999-12-31 23:59:59.999999 UTC",
		},
		{
			"the first microsecond after the last one Airflow reads back",
			at("", 9999, 12, 31, 23, 59, 59, 999_985_000),
			"deadline.FixedDatetime takes a time up to 9999-12-31 23:59:59.999984 UTC, which Airflow can " +
				"read back; not 9999-12-31 23:59:59.999985 UTC",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, problem := refOf(t, deadline.FixedDatetime(tt.time))

			assert.Equal(t, tt.want, problem)
		})
	}
}

func TestAnAverageRuntimeWritesOnlyWhatTheAuthorSet(t *testing.T) {
	tests := []struct {
		name string
		opts []deadline.AverageRuntimeOptions
		want map[string]any
	}{
		{"no options", nil, map[string]any{"kind": "average_runtime"}},
		{
			"empty options",
			[]deadline.AverageRuntimeOptions{{}},
			map[string]any{"kind": "average_runtime"},
		},
		{
			"MaxRuns",
			[]deadline.AverageRuntimeOptions{{MaxRuns: 5}},
			map[string]any{"kind": "average_runtime", "max_runs": 5},
		},
		{
			"both",
			[]deadline.AverageRuntimeOptions{{MaxRuns: 5, MinRuns: 2}},
			map[string]any{"kind": "average_runtime", "max_runs": 5, "min_runs": 2},
		},
		{
			"MinRuns only, so MaxRuns is Python's default of 10",
			[]deadline.AverageRuntimeOptions{{MinRuns: 2}},
			map[string]any{"kind": "average_runtime", "min_runs": 2},
		},
		{
			"MinRuns above MaxRuns, which Python takes",
			[]deadline.AverageRuntimeOptions{{MaxRuns: 2, MinRuns: 5}},
			map[string]any{"kind": "average_runtime", "max_runs": 2, "min_runs": 5},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			form, problem := refOf(t, deadline.AverageRuntime(tt.opts...))

			require.Empty(t, problem)
			assert.Equal(t, tt.want, form)
		})
	}
}

func TestAnAverageRuntimeRefusesANegativeCount(t *testing.T) {
	tests := []struct {
		name string
		opts []deadline.AverageRuntimeOptions
		want string
	}{
		{
			"MaxRuns",
			[]deadline.AverageRuntimeOptions{{MaxRuns: -1}},
			"deadline.AverageRuntime: MaxRuns is -1; use 0 for Python's default of 10, or a positive count",
		},
		{
			"MinRuns",
			[]deadline.AverageRuntimeOptions{{MaxRuns: 3, MinRuns: -2}},
			"deadline.AverageRuntime: MinRuns is -2; use 0 for Python's default of MaxRuns, or a positive count",
		},
		{
			"both, MaxRuns first",
			[]deadline.AverageRuntimeOptions{{MaxRuns: -3, MinRuns: -2}},
			"deadline.AverageRuntime: MaxRuns is -3; use 0 for Python's default of 10, or a positive count",
		},
		{
			"two options",
			[]deadline.AverageRuntimeOptions{{}, {}},
			"deadline.AverageRuntime takes at most one AverageRuntimeOptions, not 2",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, problem := refOf(t, deadline.AverageRuntime(tt.opts...))

			assert.Equal(t, tt.want, problem)
		})
	}
}

func TestAReferenceHoldsAFormNobodyCanChange(t *testing.T) {
	reference := deadline.AverageRuntime(deadline.AverageRuntimeOptions{MaxRuns: 5})

	first := reference.DeadlineReferenceJSON()
	first["max_runs"] = 99
	first["kind"] = "changed"

	assert.Equal(
		t,
		map[string]any{"kind": "average_runtime", "max_runs": 5},
		reference.DeadlineReferenceJSON(),
	)
}
