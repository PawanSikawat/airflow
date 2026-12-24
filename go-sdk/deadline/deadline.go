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

// Package deadline builds the references that a deadline alert counts its interval from: the
// logical date of a Dag run, when it was queued, a fixed time, or the average runtime of earlier
// runs. They are the built-in deadline references of Airflow, and python.DeadlineReferenceRef
// refers to one that a Python plugin registers.
package deadline

import (
	"fmt"
	"math/big"
	"time"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/internal/pyref"
)

// DagRunLogicalDate is the logical date of the Dag run, as Python's DeadlineReference.DAGRUN_LOGICAL_DATE.
func DagRunLogicalDate() airflow.DeadlineReference {
	return form("dag_run_logical_date")
}

// DagRunQueuedAt is when the Dag run was queued, as Python's DeadlineReference.DAGRUN_QUEUED_AT.
func DagRunQueuedAt() airflow.DeadlineReference {
	return form("dag_run_queued_at")
}

// maxFixedSeconds is the first number of seconds since the epoch that is no longer a time in the year
// 9999, which Airflow reads back as the year 10000.
const maxFixedSeconds = 253402300800.0

// FixedDatetime is a fixed point in time, as Python's DeadlineReference.FIXED_DATETIME. It is written
// in UTC with microseconds, since Python's datetime holds nothing finer, and the nanoseconds of at
// are cut off.
//
// A time that Airflow cannot hold makes [airflow.Dag] panic: the zero time.Time, which a forgotten
// value would be and which would fire in the year 1; a time outside the years 1 to 9999 in UTC; and a
// time in the last 16 microseconds of the year 9999, which Airflow stores as a floating-point number of
// seconds and reads back as the year 10000. That float holds microseconds exactly only near the
// present, so a time far from 1970 can read back a few microseconds off.
func FixedDatetime(at time.Time) airflow.DeadlineReference {
	const method = "deadline.FixedDatetime"
	utc := at.UTC()
	switch {
	case at.IsZero():
		return failed(fmt.Errorf("%s takes a time, not the zero time.Time", method))
	case utc.Year() < 1 || utc.Year() > 9999:
		return failed(fmt.Errorf(
			"%s takes a time from the year 1 to 9999 in UTC, not %s", method, utc))
	case timestamp(utc) >= maxFixedSeconds:
		return failed(fmt.Errorf(
			"%s takes a time up to 9999-12-31 23:59:59.999984 UTC, which Airflow can read back; not %s",
			method,
			utc.Format("2006-01-02 15:04:05.000000 MST"),
		))
	}
	return &pyref.DeadlineReference{Form: map[string]any{
		"kind": "fixed_datetime",
		"at":   utc.Format("2006-01-02T15:04:05.000000") + "+00:00",
	}}
}

// timestamp is the number of seconds since the epoch that Python's datetime.timestamp() gives for the
// time cut to microseconds: the whole microseconds, divided by a million and rounded to the nearest
// float64, which is what Airflow stores.
func timestamp(utc time.Time) float64 {
	microseconds := utc.Unix()*1_000_000 + int64(utc.Nanosecond()/1000)
	seconds, _ := new(big.Rat).SetFrac64(microseconds, 1_000_000).Float64()
	return seconds
}

// AverageRuntimeOptions are the optional arguments of [AverageRuntime]. A zero field takes Python's
// default.
type AverageRuntimeOptions struct {
	// MaxRuns is how many of the latest runs of the Dag it averages. The default is 10.
	MaxRuns int
	// MinRuns is how few runs it takes to have an average. The default is MaxRuns. Python takes a
	// MinRuns above MaxRuns too, which then never has an average.
	MinRuns int
}

// AverageRuntime is the average runtime of the latest runs of the Dag, as Python's
// DeadlineReference.AVERAGE_RUNTIME. A negative MaxRuns or MinRuns makes [airflow.Dag] panic.
func AverageRuntime(opts ...AverageRuntimeOptions) airflow.DeadlineReference {
	const method = "deadline.AverageRuntime"
	if len(opts) > 1 {
		return failed(
			fmt.Errorf("%s takes at most one AverageRuntimeOptions, not %d", method, len(opts)),
		)
	}
	reference := map[string]any{"kind": "average_runtime"}
	if len(opts) == 1 {
		for _, field := range []struct {
			name     string
			key      string
			fallback string
			value    int
		}{
			{"MaxRuns", "max_runs", "10", opts[0].MaxRuns},
			{"MinRuns", "min_runs", "MaxRuns", opts[0].MinRuns},
		} {
			if field.value < 0 {
				return failed(fmt.Errorf(
					"%s: %s is %d; use 0 for Python's default of %s, or a positive count",
					method, field.name, field.value, field.fallback))
			}
			if field.value > 0 {
				reference[field.key] = field.value
			}
		}
	}
	return &pyref.DeadlineReference{Form: reference}
}

func form(kind string) airflow.DeadlineReference {
	return &pyref.DeadlineReference{Form: map[string]any{"kind": kind}}
}

func failed(err error) airflow.DeadlineReference { return &pyref.DeadlineReference{Err: err} }
