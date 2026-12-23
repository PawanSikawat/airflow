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
	"os"
	"regexp"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// requiredRecordKeys and optionalRecordKeys are the keys of an entry of the durable execution
// record. Airflow drops without an error the entry that lacks a required key, so the banner row of a
// task whose entries lack one vanishes.
var (
	requiredRecordKeys = []string{
		"try_number", "decision", "external_id", "status", "submitted_at", "saved_seconds",
	}
	optionalRecordKeys = []string{"previous_external_id"}
)

// recordTries returns the entries of the record that the store holds.
func recordTries(t *testing.T, store *memStore) []map[string]any {
	t.Helper()
	stored, ok := store.stored(durableRecordKey)
	if !ok {
		return nil
	}
	record, ok := stored.(map[string]any)
	require.True(t, ok, "the record is an object: %T", stored)
	require.Equal(t, []string{"tries"}, mapKeys(record), "the record has no other key")
	var tries []map[string]any
	for _, entry := range record["tries"].([]any) {
		tries = append(tries, entry.(map[string]any))
	}
	return tries
}

func mapKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

// entry builds the stored form of an entry of an earlier try.
func entry(try int, decision string, id any, submittedAt any) map[string]any {
	return map[string]any{
		"try_number": try, "decision": decision, "external_id": id,
		"status": nil, "submitted_at": submittedAt, "saved_seconds": nil,
	}
}

func putRecord(store *memStore, entries ...map[string]any) {
	tries := make([]any, len(entries))
	for i, e := range entries {
		tries[i] = e
	}
	store.put(durableRecordKey, map[string]any{"tries": tries})
}

func TestRecordFirstTryWritesASubmittedEntry(t *testing.T) {
	store, job := newMemStore(), stringJobs()

	result, _ := execute[string](t, store, 1, job)

	require.NoError(t, result.err)
	assert.Equal(t, []map[string]any{{
		"try_number": int64(1), "decision": "submitted", "external_id": "job-1",
		"status": nil, "submitted_at": "2026-12-01T09:30:15.123Z", "saved_seconds": nil,
	}}, recordTries(t, store))
	for _, call := range store.allCalls() {
		assert.Zero(t, call.options, "the record is written with the default retention: %v", call)
	}
}

func TestRecordEntriesHaveExactlyTheKeysAndTypesOfAnyDecision(t *testing.T) {
	type scenario struct {
		name     string
		try      int
		seed     func(store *memStore, job *fakeJob[string])
		poll     func(job *fakeJob[string]) func(string) error
		decision string
		status   any
		previous bool
	}
	failedAfterwards := func(job *fakeJob[string]) func(string) error {
		return func(id string) error {
			job.jobs[keyOf(id)].status = statusFailed
			return errors.New("the job failed")
		}
	}
	tests := []scenario{
		{
			name: "submitted", try: 1, decision: "submitted", status: nil,
		},
		{
			name: "resubmitted", try: 2, decision: "resubmitted", status: nil, previous: true,
			seed: func(store *memStore, job *fakeJob[string]) {
				store.put("remote_job_id", job.seed(statusFailed))
			},
		},
		{
			name: "reconnected, finished", try: 2, decision: "reconnected", status: "success",
			seed: func(store *memStore, job *fakeJob[string]) {
				store.put("remote_job_id", job.seed(statusRunning))
			},
		},
		{
			name: "reconnected, failed", try: 2, decision: "reconnected", status: "failed",
			seed: func(store *memStore, job *fakeJob[string]) {
				store.put("remote_job_id", job.seed(statusRunning))
			},
			poll: failedAfterwards,
		},
		{
			name: "already succeeded", try: 2, decision: "already_succeeded", status: "success",
			seed: func(store *memStore, job *fakeJob[string]) {
				store.put("remote_job_id", job.seed(statusDone))
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store, job := newMemStore(), stringJobs()
			if tt.seed != nil {
				tt.seed(store, job)
			}
			if tt.poll != nil {
				job.pollHook = tt.poll(job)
			}

			execute[string](t, store, tt.try, job)

			tries := recordTries(t, store)
			require.Len(t, tries, 1)
			got := tries[0]
			wantKeys := slices.Clone(requiredRecordKeys)
			if tt.previous {
				wantKeys = append(wantKeys, optionalRecordKeys...)
			}
			slices.Sort(wantKeys)
			assert.Equal(t, wantKeys, mapKeys(got))
			assert.Equal(t, tt.decision, got["decision"])
			assert.Equal(t, tt.status, got["status"])
			assert.IsType(t, int64(0), got["try_number"])
			assert.IsType(t, "", got["external_id"])
			if tt.previous {
				assert.Equal(t, "job-1", got["previous_external_id"])
			}
		})
	}
}

// fixture is testdata/durable_record.json, the entries that Python's mixin writes for each decision
// and that Airflow's tests pin as readable by its endpoint.
type fixture struct {
	RequiredKeys []string         `json:"required_keys"`
	OptionalKeys []string         `json:"optional_keys"`
	Tries        []map[string]any `json:"tries"`
}

func loadFixture(t *testing.T) fixture {
	t.Helper()
	blob, err := os.ReadFile("testdata/durable_record.json")
	require.NoError(t, err)
	var f fixture
	require.NoError(t, json.Unmarshal(blob, &f))
	return f
}

func TestRecordKeysAreThoseOfTheFixture(t *testing.T) {
	f := loadFixture(t)

	assert.Equal(t, requiredRecordKeys, f.RequiredKeys)
	assert.Equal(t, optionalRecordKeys, f.OptionalKeys)
	for _, try := range f.Tries {
		for _, key := range f.RequiredKeys {
			assert.Contains(t, try, key)
		}
	}
}

// normalized is the entry as JSON, decoded with the types of a JSON decoder, so that it compares
// with an entry of the fixture.
func normalized(t *testing.T, entry map[string]any) map[string]any {
	t.Helper()
	blob, err := json.Marshal(entry)
	require.NoError(t, err)
	var decoded map[string]any
	require.NoError(t, json.Unmarshal(blob, &decoded))
	return decoded
}

// fixtureScenarios build, for the fixture entry at an index, the try that writes it. The ID type is
// any, because the fixture has IDs of different shapes.
func fixtureScenarios() map[int]func(t *testing.T) map[string]any {
	idOf := func(n int) any {
		return []any{"jr_8f3a", map[string]any{"jobRunId": "jr_9c1d", "region": "eu-west-1"}}[n-1]
	}
	last := func(t *testing.T, store *memStore) map[string]any {
		tries := recordTries(t, store)
		require.NotEmpty(t, tries)
		return tries[len(tries)-1]
	}
	at := func(s string) time.Time {
		moment, err := time.Parse(time.RFC3339Nano, s)
		if err != nil {
			panic(err)
		}
		return moment
	}
	return map[int]func(t *testing.T) map[string]any{
		0: func(t *testing.T) map[string]any { // submitted
			store, job := newMemStore(), newFakeJob(idOf)
			executeAt[any](t, store, 1, at("2026-12-01T09:30:15.123Z"), job)
			return last(t, store)
		},
		1: func(t *testing.T) map[string]any { // resubmitted under an object ID
			store, job := newMemStore(), newFakeJob(idOf)
			store.put("remote_job_id", job.seed(statusFailed))
			job.mint = func(n int) any { return idOf(2) }
			executeAt[any](t, store, 2, at("2026-12-01T09:45:00.000Z"), job)
			return last(t, store)
		},
		2: func(t *testing.T) map[string]any { // reconnected, still running
			store, job := newMemStore(), newFakeJob(func(int) any { return "jr_9c1d" })
			store.put("remote_job_id", job.seed(statusRunning))
			putRecord(store, entry(2, "resubmitted", "jr_9c1d", "2026-12-01T09:45:00.000Z"))
			job.pollHook = func(any) error { return errors.New("the poll was cut short") }
			executeAt[any](t, store, 3, at("2026-12-01T09:50:00.000Z"), job)
			return last(t, store)
		},
		3: func(t *testing.T) map[string]any { // reconnected, finished 20 minutes after the submit
			store, job := newMemStore(), newFakeJob(func(int) any { return "jr_9c1d" })
			store.put("remote_job_id", job.seed(statusRunning))
			putRecord(store, entry(2, "resubmitted", "jr_9c1d", "2026-12-01T09:45:00.000Z"))
			executeAt[any](t, store, 3, at("2026-12-01T10:05:00.000Z"), job)
			return last(t, store)
		},
		4: func(t *testing.T) map[string]any { // reconnected, failed, no submitted_at
			store, job := newMemStore(), newFakeJob(func(int) any { return "jr_9c1d" })
			store.put("remote_job_id", job.seed(statusRunning))
			job.pollHook = func(id any) error {
				job.jobs[keyOf(id)].status = statusFailed
				return errors.New("the job failed")
			}
			executeAt[any](t, store, 2, at("2026-12-01T10:05:00.000Z"), job)
			return last(t, store)
		},
		5: func(t *testing.T) map[string]any { // already succeeded, an ID of 0
			store, job := newMemStore(), newFakeJob(func(int) any { return 0 })
			store.put("remote_job_id", job.seed(statusDone))
			executeAt[any](t, store, 2, at("2026-12-01T10:05:00.000Z"), job)
			return last(t, store)
		},
	}
}

func TestRecordEntriesEqualThoseOfTheFixture(t *testing.T) {
	f := loadFixture(t)
	for index, scenario := range fixtureScenarios() {
		t.Run(f.Tries[index]["decision"].(string), func(t *testing.T) {
			assert.Equal(t, f.Tries[index], normalized(t, scenario(t)))
		})
	}
}

func TestRecordKeepsOneEntryPerTryAndTheCurrentTryLast(t *testing.T) {
	store, job := newMemStore(), stringJobs()
	store.put("remote_job_id", job.seed(statusRunning))
	putRecord(store,
		entry(1, "submitted", "job-1", "2026-12-01T09:00:00.000Z"),
		entry(3, "reconnected", "job-1", "2026-12-01T09:00:00.000Z"),
	)

	execute[string](t, store, 2, job)

	tries := recordTries(t, store)
	var order []any
	for _, try := range tries {
		order = append(order, try["try_number"])
	}
	assert.Equal(t, []any{int64(1), int64(3), int64(2)}, order, "one entry for try 2, last")
	assert.Equal(t, "success", tries[2]["status"], "the running entry was replaced")
}

func TestRecordCarriesSubmittedAtByAnEqualID(t *testing.T) {
	const at = "2026-12-01T08:00:00.000Z"
	tests := []struct {
		name   string
		stored any // the external_id of the earlier entry
		id     any // the ID of the job
	}{
		{"string", "abc", "abc"},
		{
			"struct against its object",
			map[string]any{"cluster": "c", "run_id": 4},
			structID{"c", 4},
		},
		{"number 1 against 1.0", 1, 1.0},
		{"number 1.0 against 1", 1.0, 1},
		{"zero", 0, 0},
		{"empty string", "", ""},
		{"false", false, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store, job := newMemStore(), newFakeJob(func(int) any { return tt.id })
			store.put("remote_job_id", job.seed(statusRunning))
			putRecord(store, entry(1, "submitted", tt.stored, at))

			execute[any](t, store, 2, job)

			tries := recordTries(t, store)
			assert.Equal(t, at, tries[1]["submitted_at"])
			assert.InDelta(
				t,
				5415.123,
				tries[1]["saved_seconds"],
				1e-9,
				"09:30:15.123 minus 08:00:00",
			)
		})
	}
	t.Run("a different ID carries nothing", func(t *testing.T) {
		store, job := newMemStore(), newFakeJob(func(int) any { return "abc" })
		store.put("remote_job_id", job.seed(statusRunning))
		putRecord(store, entry(1, "submitted", "abd", at), entry(1, "submitted", 1, at))

		execute[any](t, store, 2, job)

		tries := recordTries(t, store)
		assert.Nil(t, tries[2]["submitted_at"])
		assert.Nil(t, tries[2]["saved_seconds"])
	})
	t.Run("an earlier entry with no submitted_at is skipped", func(t *testing.T) {
		store, job := newMemStore(), stringJobs()
		store.put("remote_job_id", job.seed(statusRunning))
		putRecord(store,
			entry(1, "submitted", "job-1", at),
			entry(2, "reconnected", "job-1", nil),
			entry(3, "reconnected", "job-1", ""),
		)

		execute[string](t, store, 4, job)

		assert.Equal(t, at, recordTries(t, store)[3]["submitted_at"])
	})
}

func TestRecordSavedSecondsOnlyForAReconnectThatFinished(t *testing.T) {
	for _, tt := range []struct {
		name  string
		state string
		poll  func(job *fakeJob[string]) func(string) error
		want  any
	}{
		{"finished", statusRunning, nil, 3600.0},
		{"already succeeded", statusDone, nil, nil},
		{"still running after a failed poll", statusRunning, func(*fakeJob[string]) func(string) error {
			return func(string) error { return errors.New("cut short") }
		}, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store, job := newMemStore(), stringJobs()
			store.put("remote_job_id", job.seed(tt.state))
			putRecord(store, entry(1, "submitted", "job-1", "2026-12-01T08:30:15.123Z"))
			if tt.poll != nil {
				job.pollHook = tt.poll(job)
			}

			execute[string](t, store, 2, job)

			assert.Equal(t, tt.want, recordTries(t, store)[1]["saved_seconds"])
		})
	}
	t.Run("an unparseable submitted_at gives none, and no error", func(t *testing.T) {
		store, job := newMemStore(), stringJobs()
		store.put("remote_job_id", job.seed(statusRunning))
		putRecord(store, entry(1, "submitted", "job-1", "yesterday at noon"))

		result, attempt := execute[string](t, store, 2, job)

		require.NoError(t, result.err)
		tries := recordTries(t, store)
		assert.Equal(t, "yesterday at noon", tries[1]["submitted_at"])
		assert.Nil(t, tries[1]["saved_seconds"])
		assert.Empty(t, attempt.logs.with(t, "Could not record durable execution history"))
	})
	t.Run("a submitted_at that Python wrote", func(t *testing.T) {
		store, job := newMemStore(), stringJobs()
		store.put("remote_job_id", job.seed(statusRunning))
		putRecord(store, entry(1, "submitted", "job-1", "2026-12-01T09:30:00.123456+00:00"))

		execute[string](t, store, 2, job)

		assert.InDelta(t, 14.999544, recordTries(t, store)[1]["saved_seconds"], 1e-9)
	})
}

var submittedAtPattern = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$`)

func TestRecordWritesSubmittedAtInUTCMilliseconds(t *testing.T) {
	for _, now := range []time.Time{
		testNow,
		time.Date(2026, 12, 1, 9, 30, 15, 0, time.UTC),
		time.Date(2026, 12, 1, 9, 30, 15, 999_999_999, time.UTC),
		time.Date(2026, 12, 1, 12, 30, 15, 5_000_000, time.FixedZone("UTC+3", 3*3600)),
	} {
		store, job := newMemStore(), stringJobs()

		executeAt[string](t, store, 1, now, job)

		at := recordTries(t, store)[0]["submitted_at"].(string)
		assert.Regexp(t, submittedAtPattern, at)
		parsed, err := time.Parse(time.RFC3339Nano, at)
		require.NoError(t, err)
		assert.WithinDuration(t, now, parsed, time.Millisecond)
	}
}

func TestRecordPreviousIDIsKeptForZeroAndEmpty(t *testing.T) {
	t.Run("int 0", func(t *testing.T) {
		store, job := newMemStore(), newFakeJob(func(n int) int { return n })
		store.put("remote_job_id", job.seed(statusFailed)-1) // the ID 0, written by an earlier try
		job.jobs["0"] = &externalJob{status: statusFailed}

		execute[int](t, store, 2, job)

		tries := recordTries(t, store)
		assert.Contains(t, tries[0], "previous_external_id")
		assert.Equal(t, int64(0), tries[0]["previous_external_id"])
	})
	t.Run("empty string", func(t *testing.T) {
		store, job := newMemStore(), newFakeJob(func(n int) string { return string(rune('a' + n)) })
		store.put("remote_job_id", "")
		job.jobs[`""`] = &externalJob{status: statusFailed}

		execute[string](t, store, 2, job)

		tries := recordTries(t, store)
		assert.Equal(t, "resubmitted", tries[0]["decision"])
		assert.Contains(t, tries[0], "previous_external_id")
		assert.Equal(t, "", tries[0]["previous_external_id"])
	})
}

func TestRecordRewritesAStoredRecordThatHasAnotherShape(t *testing.T) {
	good := entry(1, "submitted", "job-1", "2026-12-01T08:00:00.000Z")
	tests := []struct {
		name   string
		stored any
		want   int // the entries of earlier tries that survive
	}{
		{"a string", "just text", 0},
		{"a list", []any{"a", "b"}, 0},
		{"an object without tries", map[string]any{"other": 1}, 0},
		{"tries that is not a list", map[string]any{"tries": "x"}, 0},
		{"an object with extra keys", map[string]any{"tries": []any{good}, "extra": true}, 1},
		{"an entry that is not an object", map[string]any{"tries": []any{"x", 3, nil, good}}, 1},
		{
			"an entry without try_number",
			map[string]any{"tries": []any{map[string]any{"decision": "submitted"}, good}},
			2,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store, job := newMemStore(), stringJobs()
			store.put("remote_job_id", job.seed(statusRunning))
			store.put(durableRecordKey, tt.stored)

			result, attempt := execute[string](t, store, 2, job)

			require.NoError(t, result.err)
			tries := recordTries(t, store)
			require.Len(t, tries, tt.want+1)
			assert.Equal(t, int64(2), tries[len(tries)-1]["try_number"])
			assert.Empty(t, attempt.logs.with(t, "Could not record durable execution history"))
		})
	}
}

func TestRecordReadsATryNumberOfAnyNumericType(t *testing.T) {
	for _, number := range []any{int8(2), uint8(2), int64(2), uint64(2), float64(2), json.Number("2")} {
		store, job := newMemStore(), stringJobs()
		store.put("remote_job_id", job.seed(statusRunning))
		store.put(durableRecordKey, map[string]any{"tries": []any{map[string]any{
			"try_number": number, "decision": "reconnected", "external_id": "job-1",
			"status": "running", "submitted_at": nil, "saved_seconds": nil,
		}}})

		execute[string](t, store, 2, job)

		assert.Len(t, recordTries(t, store), 1, "the entry of try 2 was replaced: %T", number)
	}
}

func TestRecordNeverFailsTheTask(t *testing.T) {
	boom := errors.New("store unavailable")
	t.Run("a read error skips the write and keeps the history", func(t *testing.T) {
		store, job := newMemStore(), stringJobs()
		store.put("remote_job_id", job.seed(statusRunning))
		putRecord(store, entry(1, "submitted", "job-1", "2026-12-01T08:00:00.000Z"))
		before, _ := store.stored(durableRecordKey)
		store.before = func(call storeCall) error {
			if call.op == "get" && call.key == durableRecordKey {
				return boom
			}
			return nil
		}

		result, attempt := execute[string](t, store, 2, job)

		require.NoError(t, result.err)
		assert.Equal(t, `result-"job-1"`, result.value)
		after, _ := store.stored(durableRecordKey)
		assert.Equal(t, before, after, "one failed read must not erase the earlier tries")
		for _, call := range store.callsOn(durableRecordKey) {
			assert.NotEqual(t, "set", call.op, "no write was made")
		}
		warned := attempt.logs.with(t, "Could not record durable execution history")
		require.Len(t, warned, 2, "the reconnect and its outcome")
		assert.Equal(t, "WARN", warned[0]["level"])
		assert.Contains(t, warned[0]["error"], "store unavailable")
	})
	t.Run("a record that is not found is written from empty", func(t *testing.T) {
		store, job := newMemStore(), stringJobs()
		store.put("remote_job_id", job.seed(statusRunning))

		result, attempt := execute[string](t, store, 2, job)

		require.NoError(t, result.err)
		assert.Len(t, recordTries(t, store), 1)
		assert.Empty(t, attempt.logs.with(t, "Could not record durable execution history"))
	})
	t.Run("a write error is logged and the result is unchanged", func(t *testing.T) {
		store, job := newMemStore(), stringJobs()
		store.before = func(call storeCall) error {
			if call.op == "set" && call.key == durableRecordKey {
				return boom
			}
			return nil
		}

		result, attempt := execute[string](t, store, 1, job)

		require.NoError(t, result.err)
		assert.Equal(t, `result-"job-1"`, result.value)
		warned := attempt.logs.with(t, "Could not record durable execution history")
		require.Len(t, warned, 1)
		assert.Equal(t, "store unavailable", warned[0]["error"])
		assert.Equal(t, "job-1", mustString(t, store, "remote_job_id"))
	})
	t.Run("an ID whose encoding panics", func(t *testing.T) {
		store := newMemStore()
		job := newFakeJob(func(int) panicsWhenArmed { return panicsWhenArmed{} })
		// The record is read right before it is written, and that is when the ID starts to panic.
		store.before = func(call storeCall) error {
			encodingPanics = call.op == "get" && call.key == durableRecordKey
			return nil
		}
		job.pollHook = func(panicsWhenArmed) error { encodingPanics = false; return nil }
		t.Cleanup(func() { encodingPanics = false })

		result, attempt := execute[panicsWhenArmed](t, store, 1, job)

		require.NoError(t, result.err)
		warned := attempt.logs.with(t, "Could not record durable execution history")
		require.Len(t, warned, 1)
		assert.Equal(t, "panic: the ID cannot be encoded now", warned[0]["error"])
	})
}

// panicsWhenArmed is an ID whose encoding panics while encodingPanics is set.
type panicsWhenArmed struct{}

var encodingPanics bool

func (panicsWhenArmed) MarshalJSON() ([]byte, error) {
	if encodingPanics {
		panic("the ID cannot be encoded now")
	}
	return []byte(`"once"`), nil
}

func TestRecordTwoKeysInOneTaskShareOneRecord(t *testing.T) {
	// The record is one per task instance. A second helper in the same try replaces the entry of the
	// first, as Python's does: two jobs in a task need two keys, and share one record.
	store := newMemStore()
	first, second := stringJobs(), stringJobs()
	attempt := newResumableTry(t, store, 1)
	env := resumableEnv{now: func() time.Time { return testNow }}

	_, err := executeResumable[string](attempt.actx, first, env, ExternalIDKey("first"))
	require.NoError(t, err)
	_, err = executeResumable[string](attempt.actx, second, env, ExternalIDKey("second"))
	require.NoError(t, err)

	assert.Len(t, recordTries(t, store), 1)
	assert.Equal(t, "job-1", mustString(t, store, "first"))
	assert.Equal(t, "job-1", mustString(t, store, "second"))
}

func TestRecordOfAPollThatEnds(t *testing.T) {
	boom := errors.New("the poll ended")
	const startedAt = "2026-12-01T08:00:00.000Z"
	reconnecting := func(store *memStore, job *fakeJob[string]) {
		store.put("remote_job_id", job.seed(statusRunning))
		putRecord(store, entry(1, "submitted", "job-1", startedAt))
	}
	// finishes the job in a status, and makes the poll return boom.
	failsAs := func(job *fakeJob[string], status string) {
		job.pollHook = func(id string) error {
			job.jobs[keyOf(id)].status = status
			return boom
		}
	}
	tests := []struct {
		name       string
		seed       func(store *memStore, job *fakeJob[string])
		poll       func(job *fakeJob[string])
		try        int
		wantErr    bool
		wantStatus any
	}{
		{
			name: "reconnect, the job failed", seed: reconnecting, try: 2, wantErr: true,
			poll: func(job *fakeJob[string]) { failsAs(job, statusFailed) }, wantStatus: "failed",
		},
		{
			name: "reconnect, the job is still active", seed: reconnecting, try: 2, wantErr: true,
			poll: func(job *fakeJob[string]) { failsAs(job, statusRunning) }, wantStatus: "running",
		},
		{
			name: "reconnect, the job succeeded after all", seed: reconnecting, try: 2, wantErr: true,
			poll: func(job *fakeJob[string]) { failsAs(job, statusDone) }, wantStatus: "running",
		},
		{
			name: "reconnect, the poll returned and the job is still active", seed: reconnecting, try: 2,
			poll: func(job *fakeJob[string]) {
				job.pollHook = func(string) error { return nil }
				job.active = func(string) bool { return true }
			},
			wantStatus: "running",
		},
		{
			name: "first try, the job failed: nothing is recorded", try: 1, wantErr: true,
			poll: func(job *fakeJob[string]) { failsAs(job, statusFailed) }, wantStatus: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store, job := newMemStore(), stringJobs()
			if tt.seed != nil {
				tt.seed(store, job)
			}
			tt.poll(job)

			result, _ := execute[string](t, store, tt.try, job)

			if tt.wantErr {
				assert.Same(t, boom, result.err)
			} else {
				require.NoError(t, result.err)
			}
			tries := recordTries(t, store)
			assert.Equal(t, int64(tt.try), tries[len(tries)-1]["try_number"])
			assert.Equal(t, tt.wantStatus, tries[len(tries)-1]["status"])
		})
	}
	t.Run("a stopped task writes nothing", func(t *testing.T) {
		store, job := newMemStore(), stringJobs()
		reconnecting(store, job)
		ctx, cancel := context.WithTimeout(t.Context(), testDeadline)
		defer cancel()
		attempt := newResumableTryIn(ctx, store, 2)
		job.pollHook = func(id string) error {
			job.jobs[keyOf(id)].status = statusFailed
			cancel()
			return boom
		}

		result := runWith(t, attempt, testNow, job)

		assert.Same(t, boom, result.err)
		assert.Equal(t, "running", recordTries(t, store)[1]["status"], "the entry is as it was")
		assert.Len(t, job.statusReads, 1, "the status was read for the decision only")
	})
	t.Run("a status that cannot be read leaves the entry running", func(t *testing.T) {
		for _, pollEnds := range []error{nil, boom} {
			store, job := newMemStore(), stringJobs()
			reconnecting(store, job)
			job.statusHook = func(read int, id string) (string, error) {
				if read == 1 {
					return statusRunning, nil
				}
				return "", errors.New("status unavailable")
			}
			job.pollHook = func(string) error { return pollEnds }

			result, attempt := execute[string](t, store, 2, job)

			assert.Equal(t, pollEnds, result.err)
			assert.Equal(t, "running", recordTries(t, store)[1]["status"])
			warned := attempt.logs.with(
				t,
				"Could not read job status for durable execution history",
			)
			require.Len(t, warned, 1)
			assert.Equal(t, "status unavailable", warned[0]["error"])
			assert.Equal(t, "job-1", warned[0]["external_id"])
		}
	})
}

func TestRecordAfterACrashInTheSubmitPath(t *testing.T) {
	t.Run(
		"P2 the ID was stored and the record was not: the retry has no submitted_at",
		func(t *testing.T) {
			store, job := newMemStore(), stringJobs()
			store.before = func(call storeCall) error {
				if call.op == "set" && call.key == durableRecordKey {
					crash()
				}
				return nil
			}

			first, _ := execute[string](t, store, 1, job)
			store.before = nil
			second, attempt := execute[string](t, store, 2, job)

			assert.True(t, first.crashed)
			require.NoError(t, second.err)
			assert.Len(t, attempt.logs.with(t, "Reconnecting to existing job"), 1)
			tries := recordTries(t, store)
			require.Len(t, tries, 1)
			assert.Equal(t, "reconnected", tries[0]["decision"])
			assert.Nil(t, tries[0]["submitted_at"])
			assert.Nil(t, tries[0]["saved_seconds"])
		},
	)
	t.Run(
		"P3 the poll was abandoned: the retry's entry carries the submit time",
		func(t *testing.T) {
			store, job := newMemStore(), stringJobs()
			job.pollHook = func(string) error { crash(); return nil }

			first, _ := execute[string](t, store, 1, job)
			job.pollHook = nil
			later := testNow.Add(90 * time.Second)
			second, _ := executeAt[string](t, store, 2, later, job)

			assert.True(t, first.crashed)
			require.NoError(t, second.err)
			tries := recordTries(t, store)
			require.Len(t, tries, 2)
			assert.Equal(t, "submitted", tries[0]["decision"])
			assert.Equal(t, "reconnected", tries[1]["decision"])
			assert.Equal(t, tries[0]["submitted_at"], tries[1]["submitted_at"])
			assert.Equal(t, 90.0, tries[1]["saved_seconds"])
		},
	)
}

func TestSameJSONComparesWhatTwoValuesEncodeTo(t *testing.T) {
	raw := func(s string) json.RawMessage { return json.RawMessage(s) }
	tests := []struct {
		name string
		a, b any
		want bool
	}{
		{"equal strings", "a", "a", true},
		{"different strings", "a", "b", false},
		{"1 and 1.0 as numbers", 1, 1.0, true},
		{"1 and 1.0 as written", raw("1"), raw("1.0"), true},
		{"100 and 1e2 as written", raw("100"), raw("1e2"), true},
		{"0.1 and 0.10 as written", raw("0.1"), raw("0.10"), true},
		{"1 and 2", 1, 2, false},
		{"1 and 1.5", raw("1"), raw("1.5"), false},
		{
			"a number above 2^53 and its neighbour",
			raw("9007199254740993"),
			raw("9007199254740992"),
			false,
		},
		{"the number 1 and the string 1", 1, "1", false},
		{"true and 1", true, 1, false},
		{"false and false", false, false, true},
		{"null and null", nil, nil, true},
		{"null and 0", nil, 0, false},
		{"zero and empty string", 0, "", false},
		{
			"a struct and its object",
			structID{"c", 4},
			map[string]any{"cluster": "c", "run_id": 4},
			true,
		},
		{"objects whose numbers are written differently", raw(`{"n":1}`), raw(`{"n":1.0}`), true},
		{"objects with another key", map[string]any{"a": 1}, map[string]any{"b": 1}, false},
		{"objects of another size", map[string]any{"a": 1}, map[string]any{"a": 1, "b": 2}, false},
		{"lists in order", []int{1, 2}, []int{1, 2}, true},
		{"lists out of order", []int{1, 2}, []int{2, 1}, false},
		{"lists of another size", []int{1}, []int{1, 2}, false},
		{"an object and a list", map[string]any{}, []any{}, false},
		{"a value that does not encode", make(chan int), make(chan int), false},
		{"a value that does not encode, on the right", 1, make(chan int), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, sameJSON(tt.a, tt.b))
			assert.Equal(t, tt.want, sameJSON(tt.b, tt.a), "symmetric")
		})
	}
}

func TestRecordCarriesTheSubmitTimeOfTheLatestEntryForAnEqualID(t *testing.T) {
	// Python searches the earlier tries newest first, so a job that was submitted again under an
	// ID it had before takes the time of the later submit.
	store, job := newMemStore(), stringJobs()
	store.put("remote_job_id", job.seed(statusRunning))
	putRecord(store,
		entry(1, "submitted", "job-1", "2026-12-01T08:00:00.000Z"),
		entry(2, "submitted", "job-1", "2026-12-01T09:00:00.000Z"),
	)

	execute[string](t, store, 3, job)

	tries := recordTries(t, store)
	assert.Equal(t, "2026-12-01T09:00:00.000Z", tries[2]["submitted_at"])
	assert.InDelta(t, 1815.123, tries[2]["saved_seconds"], 1e-9, "09:30:15.123 minus 09:00:00")
}
