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
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/sdk"
)

// testNow is the time of a try that does not say otherwise.
var testNow = time.Date(2026, 12, 1, 9, 30, 15, 123_000_000, time.UTC)

// execute runs ExecuteResumable for the try number try over store, and returns what it returned
// with the try, whose logs the test reads.
func execute[ID any](
	t *testing.T,
	store sdk.TaskStateStore,
	try int,
	job ResumableJob[ID],
	opts ...ResumableOption,
) (tryResult, *resumableTry) {
	t.Helper()
	return executeAt(t, store, try, testNow, job, opts...)
}

// executeAt is execute with the clock of the try set to now.
func executeAt[ID any](
	t *testing.T,
	store sdk.TaskStateStore,
	try int,
	now time.Time,
	job ResumableJob[ID],
	opts ...ResumableOption,
) (tryResult, *resumableTry) {
	t.Helper()
	attempt := newResumableTry(t, store, try)
	return runWith(t, attempt, now, job, opts...), attempt
}

// runWith runs ExecuteResumable in the try attempt, with the clock set to now.
func runWith[ID any](
	t *testing.T,
	attempt *resumableTry,
	now time.Time,
	job ResumableJob[ID],
	opts ...ResumableOption,
) tryResult {
	t.Helper()
	env := resumableEnv{
		now: func() time.Time { return now },
		sleep: func(_ context.Context, d time.Duration) error {
			attempt.sleeps = append(attempt.sleeps, d)
			return nil
		},
	}
	return runTry(
		t,
		func() (any, error) { return executeResumable(attempt.actx, job, env, opts...) },
	)
}

func TestExecuteResumableFirstTrySubmitsStoresTheIDAndWaits(t *testing.T) {
	store, job := newMemStore(), stringJobs()

	result, _ := execute[string](t, store, 1, job)

	require.NoError(t, result.err)
	assert.Equal(t, `result-"job-1"`, result.value)
	assert.Equal(t, 1, job.submits)
	assert.Equal(t, []string{"job-1"}, job.polled)
	assert.Equal(t, []string{"job-1"}, job.resulted)
	assert.Equal(t, []storeCall{
		{op: "get", key: "remote_job_id"},
		{op: "set", key: "remote_job_id", value: "job-1"},
	}, store.callsOn("remote_job_id"), "the default key, and no SetOption: the default retention")
	for _, call := range store.allCalls() {
		assert.Zero(
			t,
			call.options,
			"every write follows the deployment's default retention: %v",
			call,
		)
	}
}

func TestExecuteResumableKeysAreUsedAsTyped(t *testing.T) {
	// Python accepts every key, so the helper passes each to the store as it is.
	for _, key := range []string{"spark_app_id", "", "a key with spaces"} {
		t.Run(key, func(t *testing.T) {
			store, job := newMemStore(), stringJobs()

			result, _ := execute[string](t, store, 1, job, ExternalIDKey(key))

			require.NoError(t, result.err)
			stored, ok := store.stored(key)
			assert.True(t, ok)
			assert.Equal(t, "job-1", stored)
			assert.Empty(t, store.callsOn("remote_job_id"))
		})
	}
}

func TestExecuteResumableTheReservedKeyIsOverwrittenByTheRecord(t *testing.T) {
	// Python accepts the key of the durable execution record as an ID key too, and its record then
	// overwrites the ID, so a retry cannot reconnect. The helper does the same.
	store, job := newMemStore(), stringJobs()

	result, _ := execute[string](t, store, 1, job, ExternalIDKey("__airflow_durable__"))

	require.NoError(t, result.err)
	stored, _ := store.stored("__airflow_durable__")
	assert.Contains(t, stored, "tries", "the record replaced the ID")
}

func TestExecuteResumableNotDurableTouchesNoStore(t *testing.T) {
	job := stringJobs()
	attempt := newResumableTry(t, nil, 2) // a client with no store: any store access would panic

	result := runTry(t, func() (any, error) {
		return ExecuteResumable[string](attempt.actx, job, NotDurable())
	})

	require.NoError(t, result.err)
	assert.Equal(t, `result-"job-1"`, result.value)
	assert.Equal(t, 1, job.submits)
	assert.Empty(t, attempt.logs.records(t), "no decision is logged")
}

func TestExecuteResumableNotDurableSubmitsAgainOnEveryTry(t *testing.T) {
	store, job := newMemStore(), stringJobs()

	for try := 1; try <= 3; try++ {
		result, _ := execute[string](t, store, try, job, NotDurable())
		require.NoError(t, result.err)
	}

	assert.Equal(t, 3, job.submits)
	assert.Equal(t, []string{"job-1", "job-2", "job-3"}, job.polled)
	assert.Empty(t, store.allCalls(), "nothing is read or written, so a retry cannot find a job")
}

func TestExecuteResumableNotDurableAcceptsANilID(t *testing.T) {
	// ADR-0030 d3: a task that is not durable stores no ID, so there is none to reject.
	job := newFakeJob(func(int) *string { return nil })
	store := newMemStore()

	result, _ := execute[*string](t, store, 1, job, NotDurable())

	require.NoError(t, result.err)
	assert.Equal(t, "result-null", result.value)
	assert.Equal(t, []*string{nil}, job.polled)
	assert.Empty(t, store.allCalls())
}

func TestExecuteResumableRetryDecision(t *testing.T) {
	type outcome struct {
		submits  int
		polled   []string
		resulted []string
		log      string // the one decision record, or "" for none
		stored   string // the ID the store holds afterwards
	}
	tests := []struct {
		name   string
		seeded bool   // whether an earlier try stored the ID of a job
		status string // the status of that job
		active func(string) bool
		done   func(string) bool
		want   outcome
	}{
		{
			name: "no stored ID submits",
			want: outcome{
				submits: 1, polled: []string{"job-1"}, resulted: []string{"job-1"}, stored: "job-1",
			},
		},
		{
			name: "an active job is reconnected to", seeded: true, status: statusRunning,
			want: outcome{
				polled: []string{"job-1"}, resulted: []string{"job-1"},
				log: "Reconnecting to existing job", stored: "job-1",
			},
		},
		{
			name: "a succeeded job is not waited for", seeded: true, status: statusDone,
			want: outcome{
				resulted: []string{"job-1"},
				log:      "Job already completed successfully, skipping resubmission", stored: "job-1",
			},
		},
		{
			name: "a failed job is replaced", seeded: true, status: statusFailed,
			want: outcome{
				submits: 1, polled: []string{"job-2"}, resulted: []string{"job-2"},
				log: "Prior job in terminal state, resubmitting fresh", stored: "job-2",
			},
		},
		{
			name: "a status that is neither is a failure", seeded: true, status: "",
			active: func(string) bool { return false }, done: func(string) bool { return false },
			want: outcome{
				submits: 1, polled: []string{"job-2"}, resulted: []string{"job-2"},
				log: "Prior job in terminal state, resubmitting fresh", stored: "job-2",
			},
		},
		{
			name: "active wins over succeeded", seeded: true, status: statusDone,
			active: func(string) bool { return true }, done: func(string) bool { return true },
			want: outcome{
				polled: []string{"job-1"}, resulted: []string{"job-1"},
				log: "Reconnecting to existing job", stored: "job-1",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store, job := newMemStore(), stringJobs()
			job.active, job.succeeded = tt.active, tt.done
			if tt.seeded {
				store.put("remote_job_id", job.seed(tt.status))
			}

			result, attempt := execute[string](t, store, 2, job)

			require.NoError(t, result.err)
			got := outcome{
				submits: job.submits, polled: job.polled, resulted: job.resulted,
				stored: mustString(t, store, "remote_job_id"),
			}
			if records := attempt.logs.records(t); len(records) > 0 {
				require.Len(t, records, 1)
				got.log = records[0]["msg"].(string)
				assert.Equal(t, "remote_job_id", records[0]["external_id_key"])
			}
			assert.Equal(t, tt.want, got)
		})
	}
}

func mustString(t *testing.T, store *memStore, key string) string {
	t.Helper()
	value, ok := store.stored(key)
	require.True(t, ok, "the store holds %q", key)
	text, isString := value.(string)
	require.True(t, isString, "%q holds %T", key, value)
	return text
}

func TestExecuteResumableDecisionLogsCarryTheirAttributes(t *testing.T) {
	for _, tt := range []struct {
		status, msg, level string
	}{
		{statusRunning, "Reconnecting to existing job", "INFO"},
		{statusDone, "Job already completed successfully, skipping resubmission", "INFO"},
		{statusFailed, "Prior job in terminal state, resubmitting fresh", "WARN"},
	} {
		t.Run(tt.status, func(t *testing.T) {
			store, job := newMemStore(), stringJobs()
			store.put("spark_app_id", job.seed(tt.status))

			_, attempt := execute[string](t, store, 2, job, ExternalIDKey("spark_app_id"))

			records := attempt.logs.with(t, tt.msg)
			require.Len(t, records, 1)
			assert.Equal(t, tt.level, records[0]["level"])
			assert.Equal(t, "spark_app_id", records[0]["external_id_key"])
			assert.Equal(t, "job-1", records[0]["external_id"])
			assert.Equal(t, tt.status, records[0]["status"])
		})
	}
}

func TestExecuteResumableReturnsTheErrorsOfTheJobUnchanged(t *testing.T) {
	boom := errors.New("boom")
	t.Run("JobStatus", func(t *testing.T) {
		store, job := newMemStore(), stringJobs()
		store.put("remote_job_id", job.seed(statusRunning))
		job.statusHook = func(int, string) (string, error) { return "", boom }

		result, _ := execute[string](t, store, 2, job)

		assert.Same(t, boom, result.err)
		assert.Nil(t, result.value)
		assert.Zero(t, job.submits)
		assert.Empty(t, job.polled)
		assert.Len(t, store.allCalls(), 1, "only the read")
	})
	t.Run("a failing poll", func(t *testing.T) {
		store, job := newMemStore(), stringJobs()
		job.pollHook = func(string) error { return boom }

		result, _ := execute[string](t, store, 1, job)

		assert.Same(t, boom, result.err)
		assert.Empty(t, job.resulted)
		stored, _ := store.stored("remote_job_id")
		assert.Equal(t, "job-1", stored, "the ID was stored before the poll")
	})
	t.Run("a failing store read", func(t *testing.T) {
		store, job := newMemStore(), stringJobs()
		store.before = func(call storeCall) error {
			if call.op == "get" {
				return boom
			}
			return nil
		}

		result, _ := execute[string](t, store, 2, job)

		assert.Same(t, boom, result.err)
		assert.Zero(t, job.submits, "a guess could start a second job")
		assert.Empty(t, job.statusReads)
	})
	t.Run("a stored value that is not an ID", func(t *testing.T) {
		store, job := newMemStore(), newFakeJob(func(n int) int { return n })
		store.put("remote_job_id", "not a number")

		result, _ := execute[int](t, store, 2, job)

		var typeErr *json.UnmarshalTypeError
		require.ErrorAs(t, result.err, &typeErr)
		assert.Zero(t, job.submits)
		assert.Empty(t, job.statusReads)
	})
	t.Run("a failing store write", func(t *testing.T) {
		store, job := newMemStore(), stringJobs()
		store.before = func(call storeCall) error {
			if call.op == "set" {
				return boom
			}
			return nil
		}

		result, attempt := execute[string](t, store, 1, job)

		assert.Same(t, boom, result.err)
		assert.Equal(t, 1, job.submits)
		assert.Empty(t, job.polled, "a job that no retry can find is not waited for")
		records := attempt.logs.with(t,
			"Job submitted but its ID could not be stored; a retry cannot reconnect to it")
		require.Len(t, records, 1)
		assert.Equal(t, "ERROR", records[0]["level"])
		assert.Equal(t, "job-1", records[0]["external_id"])
	})
}

func TestExecuteResumableDurableNilIDFailsAfterTheJobStarted(t *testing.T) {
	// Python's set rejects None after the job started, and so does the client's Set. The error is
	// the client's own, returned as it is.
	job := newFakeJob(func(int) *string { return nil })
	store := newMemStore()

	result, attempt := execute[*string](t, store, 1, job)

	require.EqualError(t, result.err,
		`cannot set task state key "remote_job_id": value must not be nil`)
	assert.Equal(t, 1, job.submits)
	assert.Empty(t, job.polled)
	assert.Len(t, attempt.logs.with(t,
		"Job submitted but its ID could not be stored; a retry cannot reconnect to it"), 1)
}

func TestExecuteResumableCrashPoints(t *testing.T) {
	t.Run("P0 before the job is accepted: the retry submits the only job", func(t *testing.T) {
		store, job := newMemStore(), stringJobs()
		job.submitHook = crash

		first, _ := execute[string](t, store, 1, job)
		job.submitHook = nil
		second, _ := execute[string](t, store, 2, job)

		assert.True(t, first.crashed)
		require.NoError(t, second.err)
		assert.Equal(t, 1, job.jobCount())
		assert.Equal(t, []string{"job-1"}, job.polled)
	})
	t.Run("P0 with an earlier terminal ID: the retry replaces it", func(t *testing.T) {
		store, job := newMemStore(), stringJobs()
		store.put("remote_job_id", job.seed(statusFailed))
		job.submitHook = crash

		first, _ := execute[string](t, store, 1, job)
		job.submitHook = nil
		second, _ := execute[string](t, store, 2, job)

		assert.True(t, first.crashed)
		require.NoError(t, second.err)
		assert.Equal(t, 2, job.jobCount(), "the failed job and its replacement")
		assert.Equal(t, "job-2", mustString(t, store, "remote_job_id"))
	})
	t.Run(
		"P1 accepted, then died: the retry submits again",
		func(t *testing.T) {
			// The documented gap, in Python too: no atomic submit and store exists across an external
			// system. The first job is left running and nothing refers to it.
			store, job := newMemStore(), stringJobs()
			job.acceptedHook = crash

			first, _ := execute[string](t, store, 1, job)
			job.acceptedHook = nil
			second, _ := execute[string](t, store, 2, job)

			assert.True(t, first.crashed)
			require.NoError(t, second.err)
			assert.Equal(t, 2, job.jobCount(), "two jobs for one task")
			assert.Equal(t, statusRunning, job.jobs[`"job-1"`].status, "the first job is orphaned")
			assert.Equal(t, "job-2", mustString(t, store, "remote_job_id"))
		},
	)
	t.Run("P1 the store write fails: the retry submits again", func(t *testing.T) {
		store, job := newMemStore(), stringJobs()
		failWrite := true
		store.before = func(call storeCall) error {
			if call.op == "set" && failWrite {
				return errors.New("store unavailable")
			}
			return nil
		}

		first, _ := execute[string](t, store, 1, job)
		failWrite = false
		second, _ := execute[string](t, store, 2, job)

		require.EqualError(t, first.err, "store unavailable")
		require.NoError(t, second.err)
		assert.Equal(t, 2, job.jobCount(), "two jobs for one task")
	})
	t.Run("P1 with an earlier terminal ID: the retry resubmits", func(t *testing.T) {
		store, job := newMemStore(), stringJobs()
		store.put("remote_job_id", job.seed(statusFailed))
		job.acceptedHook = crash

		first, _ := execute[string](t, store, 1, job)
		job.acceptedHook = nil
		second, attempt := execute[string](t, store, 2, job)

		assert.True(t, first.crashed)
		require.NoError(t, second.err)
		assert.Equal(t, 3, job.jobCount())
		assert.Len(t, attempt.logs.with(t, "Prior job in terminal state, resubmitting fresh"), 1)
	})
	t.Run("P3 the poll was abandoned: the retry reconnects", func(t *testing.T) {
		store, job := newMemStore(), stringJobs()
		job.pollHook = func(string) error { crash(); return nil }

		first, _ := execute[string](t, store, 1, job)
		job.pollHook = nil
		second, attempt := execute[string](t, store, 2, job)

		assert.True(t, first.crashed)
		require.NoError(t, second.err)
		assert.Equal(t, 1, job.jobCount())
		assert.Len(t, attempt.logs.with(t, "Reconnecting to existing job"), 1)
	})
	t.Run(
		"P4 poll done, result unread: the retry takes it",
		func(t *testing.T) {
			store, job := newMemStore(), stringJobs()
			job.resultHook = func(string) { crash() }

			first, _ := execute[string](t, store, 1, job)
			job.resultHook = nil
			second, attempt := execute[string](t, store, 2, job)

			assert.True(t, first.crashed)
			require.NoError(t, second.err)
			assert.Equal(t, `result-"job-1"`, second.value)
			assert.Equal(t, []string{"job-1"}, job.polled, "the retry does not poll")
			assert.Len(
				t,
				attempt.logs.with(t, "Job already completed successfully, skipping resubmission"),
				1,
			)
		},
	)
	t.Run("P6 not durable: every retry submits", func(t *testing.T) {
		store, job := newMemStore(), stringJobs()
		job.pollHook = func(string) error { crash(); return nil }

		first, _ := execute[string](t, store, 1, job, NotDurable())
		job.pollHook = nil
		second, _ := execute[string](t, store, 2, job, NotDurable())

		assert.True(t, first.crashed)
		require.NoError(t, second.err)
		assert.Equal(t, 2, job.jobCount(), "the first job runs on, and a second is submitted")
		assert.Empty(t, store.allCalls())
	})
}

// idCase is one ID type of the matrix of TestExecuteResumableIDTypes.
type idCase[ID any] struct {
	name string
	mint func(n int) ID
}

// checkIDType runs a first try and the three retries that find a stored job, for one ID type: the
// retry must see an ID of the same Go type and value as the first try's.
func checkIDType[ID any](t *testing.T, c idCase[ID]) {
	t.Helper()
	t.Run(c.name, func(t *testing.T) {
		store, job := newMemStore(), newFakeJob(c.mint)
		first, _ := execute[ID](t, store, 1, job)
		require.NoError(t, first.err)
		want := c.mint(1)
		require.Equal(t, []ID{want}, job.polled)

		// A retry that finds the job active.
		job.jobs[keyOf(want)].status = statusRunning
		job.polled, job.resulted = nil, nil
		again, _ := execute[ID](t, store, 2, job)
		require.NoError(t, again.err)
		assert.Equal(t, []ID{want}, job.polled, "reconnects to the ID of the first try")
		assert.Equal(t, []ID{want}, job.resulted)
		assert.Equal(t, 1, job.submits)

		// A retry that finds it done.
		job.polled, job.resulted = nil, nil
		done, _ := execute[ID](t, store, 3, job)
		require.NoError(t, done.err)
		assert.Empty(t, job.polled)
		assert.Equal(t, []ID{want}, job.resulted)
		assert.Equal(t, 1, job.submits)

		// A retry that finds it failed submits a new one.
		job.jobs[keyOf(want)].status = statusFailed
		job.polled, job.resulted = nil, nil
		replaced, _ := execute[ID](t, store, 4, job)
		require.NoError(t, replaced.err)
		assert.Equal(t, 2, job.submits)
		assert.Equal(t, []ID{c.mint(2)}, job.polled)
	})
}

type namedID string

type structID struct {
	Cluster string `json:"cluster"`
	Run     int    `json:"run_id"`
}

type textID struct{ n int }

func (i textID) MarshalJSON() ([]byte, error) { return json.Marshal(map[string]int{"n": i.n}) }
func (i *textID) UnmarshalJSON(b []byte) error {
	var m map[string]int
	if err := json.Unmarshal(b, &m); err != nil {
		return err
	}
	i.n = m["n"]
	return nil
}

func TestExecuteResumableIDTypes(t *testing.T) {
	checkIDType(
		t,
		idCase[string]{"string", func(n int) string { return "id-" + strings.Repeat("x", n) }},
	)
	checkIDType(
		t,
		idCase[string]{"empty string", func(n int) string { return strings.Repeat("y", n-1) }},
	)
	checkIDType(t, idCase[int]{"int", func(n int) int { return n * 10 }})
	checkIDType(t, idCase[int]{"zero int", func(n int) int { return n - 1 }})
	checkIDType(t, idCase[int64]{"int64 above 2^53", func(n int) int64 { return 1<<53 + int64(n) }})
	checkIDType(
		t,
		idCase[uint64]{"uint64 max", func(n int) uint64 { return math.MaxUint64 - uint64(n) }},
	)
	checkIDType(t, idCase[float64]{"float64", func(n int) float64 { return float64(n) + 0.5 }})
	checkIDType(t, idCase[float64]{"whole float64", func(n int) float64 { return float64(n) }})
	checkIDType(t, idCase[bool]{"bool", func(n int) bool { return n%2 == 0 }})
	checkIDType(
		t,
		idCase[namedID]{
			"named string",
			func(n int) namedID { return namedID(strings.Repeat("n", n)) },
		},
	)
	checkIDType(
		t,
		idCase[[]string]{
			"slice",
			func(n int) []string { return []string{"a", strings.Repeat("b", n)} },
		},
	)
	checkIDType(t, idCase[structID]{"struct", func(n int) structID { return structID{"c", n} }})
	checkIDType(t, idCase[map[string]any]{
		"map", func(n int) map[string]any { return map[string]any{"name": strings.Repeat("m", n)} },
	})
	checkIDType(
		t,
		idCase[*structID]{"pointer to struct", func(n int) *structID { return &structID{"c", n} }},
	)
	checkIDType(t, idCase[time.Time]{
		"time", func(n int) time.Time { return time.Date(2026, 12, n, 1, 2, 3, 0, time.UTC) },
	})
	checkIDType(t, idCase[json.RawMessage]{
		"raw message", func(n int) json.RawMessage { return json.RawMessage(`{"raw":` + strings.Repeat("1", n) + `}`) },
	})
	checkIDType(
		t,
		idCase[textID]{"type with its own JSON", func(n int) textID { return textID{n} }},
	)
	checkIDType(
		t,
		idCase[any]{"any holding a string", func(n int) any { return strings.Repeat("a", n) }},
	)
}

func TestExecuteResumableIDOfTypeAnyReadsBackAsTheJSONDecoderGivesIt(t *testing.T) {
	// Documented: a concrete type is advised, because any decodes a number as a float64.
	store := newMemStore()
	job := newFakeJob(func(n int) any { return n })
	first, _ := execute[any](t, store, 1, job)
	require.NoError(t, first.err)
	job.jobs[keyOf(1)].status = statusRunning

	retry, _ := execute[any](t, store, 2, job)

	require.NoError(t, retry.err)
	assert.Equal(t, []any{1, float64(1)}, job.polled)
}

func TestExecuteResumableOfAStoppedTaskSubmitsNothing(t *testing.T) {
	// The durable path stops at its first store call, and the path that is not durable makes none,
	// so the helper checks the context itself.
	for _, opts := range [][]ResumableOption{nil, {NotDurable()}} {
		store, job := newMemStore(), stringJobs()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		attempt := newResumableTryIn(ctx, store, 1)

		result := runWith(t, attempt, testNow, job, opts...)

		require.ErrorIs(t, result.err, context.Canceled)
		assert.Zero(t, job.submits, "no job was started: %d options", len(opts))
		assert.Empty(t, store.allCalls())
	}
}
