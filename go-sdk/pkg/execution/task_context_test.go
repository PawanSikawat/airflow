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

package execution

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/contexttest"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

// runContext runs details through RunTask and returns the Context the task function got.
func runContext(
	t *testing.T,
	details *genmodels.StartupDetails,
	logger *slog.Logger,
) contexttest.Context {
	t.Helper()
	var got contexttest.Context
	ran := false
	b := buildBundle(t, func(r testBundle) {
		r.AddDag("test_dag").
			AddTaskWithName(details.TI.TaskID, func(actx contexttest.Context) error {
				got, ran = actx, true
				return nil
			})
	})
	comm := NewCoordinatorComm(bytes.NewReader(nil), io.Discard, logger)

	assertSucceedTask(t, RunTask(context.Background(), b, details, comm, logger))
	require.True(t, ran)
	return got
}

func TestTaskInstanceCarriesMaxTriesAndStartDate(t *testing.T) {
	start := time.Date(2026, 12, 1, 8, 30, 0, 0, time.UTC)
	zone := time.FixedZone("UTC+5", 5*3600)
	for name, tc := range map[string]struct {
		startDate  time.Time
		maxTries   int
		wantMaxTry int
	}{
		"zero max_tries":     {startDate: start, maxTries: 0, wantMaxTry: 0},
		"positive max_tries": {startDate: start, maxTries: 3, wantMaxTry: 3},
		"negative max_tries": {startDate: start, maxTries: -1, wantMaxTry: -1},
		"start date in another zone is UTC": {
			startDate: start.In(zone), maxTries: 1, wantMaxTry: 1,
		},
	} {
		t.Run(name, func(t *testing.T) {
			details := newStartupDetails("grab")
			details.StartDate = genmodels.Time(tc.startDate)
			details.TIContext.MaxTries = tc.maxTries

			ti := runContext(t, details, discardLogger()).TaskInstance()

			assert.Equal(t, tc.wantMaxTry, ti.MaxTries)
			assert.Equal(t, start, ti.StartDate)
			assert.Equal(t, time.UTC, ti.StartDate.Location())
		})
	}
}

func TestMapIndexOfTheTaskInstance(t *testing.T) {
	for name, tc := range map[string]struct {
		in   *int
		want *int
	}{
		"absent":   {in: nil, want: nil},
		"minus 1":  {in: ptr(-1), want: nil},
		"zero":     {in: ptr(0), want: ptr(0)},
		"positive": {in: ptr(5), want: ptr(5)},
	} {
		t.Run(name, func(t *testing.T) {
			details := newStartupDetails("grab")
			details.TI.MapIndex = tc.in

			assert.Equal(
				t,
				tc.want,
				runContext(t, details, discardLogger()).TaskInstance().MapIndex,
			)
		})
	}
}

func TestDagRunFieldsOfTheContext(t *testing.T) {
	start := time.Date(2026, 12, 1, 8, 30, 0, 0, time.UTC)
	partition := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)
	zone := time.FixedZone("UTC-3", -3*3600)
	set := func(d *genmodels.DagRun) {
		d.StartDate = genmodels.TimePtr(start.In(zone))
		d.ClearNumber = 4
		d.PartitionKey = "p1"
		d.PartitionDate = genmodels.TimePtr(partition.In(zone))
		d.TriggeringUserName = "alice"
		d.Note = "loaded 3 rows"
	}
	str := func(s string) *string { return &s }

	for name, tc := range map[string]struct {
		edit func(d *genmodels.DagRun)
		want sdk.DagRun
	}{
		"nothing set": {
			edit: func(*genmodels.DagRun) {},
			want: sdk.DagRun{DagID: "test_dag", RunID: "run1"},
		},
		"every field set, in another zone": {
			edit: set,
			want: sdk.DagRun{
				DagID: "test_dag", RunID: "run1", ClearNumber: 4, StartDate: &start,
				PartitionKey: str("p1"), PartitionDate: &partition, TriggeringUserName: str("alice"),
				Note: str("loaded 3 rows"),
			},
		},
		"empty strings stay empty strings": {
			edit: func(d *genmodels.DagRun) { d.PartitionKey, d.TriggeringUserName = "", "" },
			want: sdk.DagRun{
				DagID: "test_dag", RunID: "run1", PartitionKey: str(""), TriggeringUserName: str(""),
			},
		},
		"explicit nil strings": {
			edit: func(d *genmodels.DagRun) { d.PartitionKey, d.TriggeringUserName, d.Note = nil, nil, nil },
			want: sdk.DagRun{DagID: "test_dag", RunID: "run1"},
		},
		"an empty note is not a missing one": {
			edit: func(d *genmodels.DagRun) { d.Note = "" },
			want: sdk.DagRun{DagID: "test_dag", RunID: "run1", Note: str("")},
		},
		"a note with non-ASCII text and a newline": {
			edit: func(d *genmodels.DagRun) { d.Note = "caf\u00e9\n\U0001F600" },
			want: sdk.DagRun{DagID: "test_dag", RunID: "run1", Note: str("caf\u00e9\n\U0001F600")},
		},
		"clear number absent is 0": {
			edit: func(d *genmodels.DagRun) { d.ClearNumber = 0 },
			want: sdk.DagRun{DagID: "test_dag", RunID: "run1"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			details := newStartupDetails("grab")
			tc.edit(&details.TIContext.DagRun)

			got := runContext(t, details, discardLogger()).DagRun()

			assert.Equal(t, tc.want, got)
		})
	}
}

// A value of another type than the schema says is a producer bug. It is read as nil, and the task
// log says which field.
func TestNonStringDagRunFieldIsReadAsNilWithAWarning(t *testing.T) {
	for _, field := range []string{"partition_key", "triggering_user_name", "note"} {
		t.Run(field, func(t *testing.T) {
			details := newStartupDetails("grab")
			dagRun := &details.TIContext.DagRun
			switch field {
			case "partition_key":
				dagRun.PartitionKey = 5
			case "triggering_user_name":
				dagRun.TriggeringUserName = 5
			case "note":
				dagRun.Note = 5
			}
			var logs bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logs, nil))

			got := runContext(t, details, logger).DagRun()

			assert.Nil(t, got.PartitionKey)
			assert.Nil(t, got.TriggeringUserName)
			assert.Nil(t, got.Note)
			assert.Contains(t, logs.String(), "level=WARN")
			assert.Contains(t, logs.String(), "field="+field)
			assert.Contains(t, logs.String(), "Ignoring a value that is not a string")
		})
	}
}
