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
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// resumingJob is a fakeJob that also implements FailedJobResumer.
type resumingJob[ID any] struct {
	*fakeJob[ID]

	// resume is what ResumeFailedJob does. The default declines.
	resume       func(call int, id ID, status string) (*ID, error)
	resumeCalls  []ID
	resumeStatus []string
	// resumeCreated counts the jobs that a resume started under a new ID.
	resumeCreated int
}

func (j *resumingJob[ID]) ResumeFailedJob(_ Context, id ID, status string) (*ID, error) {
	j.resumeCalls = append(j.resumeCalls, id)
	j.resumeStatus = append(j.resumeStatus, status)
	if j.resume == nil {
		return nil, nil
	}
	return j.resume(len(j.resumeCalls), id, status)
}

var _ FailedJobResumer[string] = (*resumingJob[string])(nil)

func newResumingJob() *resumingJob[string] {
	return &resumingJob[string]{fakeJob: stringJobs()}
}

// resumeUnderNewID makes ResumeFailedJob start a job under a new ID, as an engine does that cannot
// resume a job under the ID it had.
func resumeUnderNewID(j *resumingJob[string]) {
	j.resume = func(int, string, string) (*string, error) {
		j.resumeCreated++
		id := j.mint(len(j.jobs) + 1)
		j.jobs[keyOf(id)] = &externalJob{status: statusRunning}
		return &id, nil
	}
}

// reads makes the status reads of the job follow script, one entry per read, and the status of the
// job after that. An entry that starts with "error:" is a read that fails with the rest of it.
func reads[ID any](job *fakeJob[ID], script ...string) {
	job.statusHook = func(read int, id ID) (string, error) {
		if read <= len(script) {
			if text, failed := strings.CutPrefix(script[read-1], "error:"); failed {
				return "", errors.New(text)
			}
			return script[read-1], nil
		}
		return job.jobs[keyOf(id)].status, nil
	}
}

// stored runs a retry over a stored ID of a failed job, and returns what the helper did.
type resumeRun struct {
	result tryResult
	try    *resumableTry
	store  *memStore
	job    *resumingJob[string]
}

func (r resumeRun) lastEntry(t *testing.T) map[string]any {
	t.Helper()
	tries := recordTries(t, r.store)
	require.NotEmpty(t, tries)
	return tries[len(tries)-1]
}

func retryFailedJob(t *testing.T, job *resumingJob[string], opts ...ResumableOption) resumeRun {
	t.Helper()
	store := newMemStore()
	store.put("remote_job_id", job.seed(statusFailed))
	result, attempt := execute[string](t, store, 2, job, opts...)
	return resumeRun{result: result, try: attempt, store: store, job: job}
}

func TestResumeFailedJobUnderTheSameIDIsWaitedFor(t *testing.T) {
	job := newResumingJob()
	job.resume = func(_ int, id, _ string) (*string, error) { return &id, nil }

	run := retryFailedJob(t, job)

	require.NoError(t, run.result.err)
	assert.Equal(t, `result-"job-1"`, run.result.value)
	assert.Zero(t, job.submits)
	assert.Equal(t, []string{"job-1"}, job.polled)
	assert.Equal(t, []string{"job-1"}, job.resumeCalls)
	assert.Equal(t, []string{statusFailed}, job.resumeStatus, "the stored status is passed on")
	assert.Empty(t, run.store.callsOn("remote_job_id")[1:], "the ID is stored already: no write")
	entry := run.lastEntry(t)
	assert.Equal(t, "resumed", entry["decision"])
	assert.Equal(t, "success", entry["status"])
	assert.NotContains(t, entry, "previous_external_id")
	logs := run.try.logs.with(t, "Resuming failed job from where it stopped")
	require.Len(t, logs, 1)
	assert.Equal(t, "INFO", logs[0]["level"])
	assert.Equal(t, "job-1", logs[0]["external_id"])
	assert.Equal(t, "job-1", logs[0]["resumed_id"])
	assert.Equal(t, statusFailed, logs[0]["status"])
	assert.Equal(t, "remote_job_id", logs[0]["external_id_key"])
	assert.Empty(t, run.try.logs.with(t, "Prior job in terminal state, resubmitting fresh"))
}

func TestResumeFailedJobUnderANewIDStoresItBeforeTheWait(t *testing.T) {
	job := newResumingJob()
	resumeUnderNewID(job)

	run := retryFailedJob(t, job)

	require.NoError(t, run.result.err)
	assert.Equal(t, `result-"job-2"`, run.result.value)
	assert.Zero(t, job.submits)
	assert.Equal(t, []string{"job-2"}, job.polled)
	assert.Equal(t, "job-2", mustString(t, run.store, "remote_job_id"))
	sets := run.store.callsOn("remote_job_id")[1:]
	assert.Equal(t, []storeCall{{op: "set", key: "remote_job_id", value: "job-2"}}, sets)
	entry := run.lastEntry(t)
	assert.Equal(t, "resumed", entry["decision"])
	assert.Equal(t, "job-2", entry["external_id"])
	assert.Equal(t, "job-1", entry["previous_external_id"])
	assert.Equal(t, "success", entry["status"])
}

func TestResumeFailedJobThatDeclinesSubmitsANewJob(t *testing.T) {
	job := newResumingJob() // resume is nil: it returns nil

	run := retryFailedJob(t, job)

	require.NoError(t, run.result.err)
	assert.Equal(t, 1, job.submits)
	assert.Equal(t, []string{"job-2"}, job.polled)
	assert.Equal(t, []string{"job-1"}, job.resumeCalls)
	assert.Len(t, run.try.logs.with(t, "Prior job in terminal state, resubmitting fresh"), 1)
	assert.Empty(t, run.try.logs.with(t, "Resuming failed job from where it stopped"))
	entry := run.lastEntry(t)
	assert.Equal(t, "resubmitted", entry["decision"])
	assert.Equal(t, "job-1", entry["previous_external_id"])
	assert.Equal(t, "job-2", mustString(t, run.store, "remote_job_id"))
}

func TestResumeFailedJobIsNotAskedForAJobThatIsActiveOrSucceeded(t *testing.T) {
	for _, status := range []string{statusRunning, statusDone} {
		job := newResumingJob()
		job.resume = func(int, string, string) (*string, error) { panic("not called") }
		store := newMemStore()
		store.put("remote_job_id", job.seed(status))

		result, _ := execute[string](t, store, 2, job)

		require.NoError(t, result.err)
		assert.Empty(t, job.resumeCalls, status)
	}
}

func TestResumeFailedJobIsAskedForAnyOtherStatus(t *testing.T) {
	job := newResumingJob()
	job.active = func(string) bool { return false }
	job.succeeded = func(string) bool { return false }
	store := newMemStore()
	store.put("remote_job_id", job.seed("who knows"))

	execute[string](t, store, 2, job)

	assert.Equal(t, []string{"who knows"}, job.resumeStatus)
}

func TestNoResumeOnRetryDoesNotAskTheJob(t *testing.T) {
	job := newResumingJob()
	job.resume = func(int, string, string) (*string, error) { panic("not called") }

	run := retryFailedJob(t, job, NoResumeOnRetry())

	require.NoError(t, run.result.err)
	assert.Empty(t, job.resumeCalls)
	assert.Equal(t, 1, job.submits)
	assert.Len(t, run.try.logs.with(t, "Prior job in terminal state, resubmitting fresh"), 1)
	assert.Equal(t, "resubmitted", run.lastEntry(t)["decision"])
}

func TestAJobWithoutAResumerIsNotAskedToResume(t *testing.T) {
	// stringJobs has no ResumeFailedJob method.
	var job ResumableJob[string] = stringJobs()
	_, isResumer := job.(FailedJobResumer[string])
	assert.False(t, isResumer)
}

func TestResumeThatRaisedIsCheckedForAReplyThatWasLost(t *testing.T) {
	boom := errors.New("the reply was lost")
	raises := func(int, string, string) (*string, error) { return nil, boom }
	tests := []struct {
		name       string
		reads      []string // the status reads after the decision's
		options    []ResumableOption
		wantSleeps []time.Duration
		wantReads  int // status reads after the decision's, up to the end of the re-check
		resumedAny bool
	}{
		{
			name: "active on the first read", reads: []string{statusRunning},
			wantReads: 1, resumedAny: true,
		},
		{
			name: "succeeded on the first read", reads: []string{statusDone},
			wantReads: 1, resumedAny: true,
		},
		{
			name: "active on the third read", reads: []string{statusFailed, statusFailed, statusRunning},
			wantSleeps: []time.Duration{
				10 * time.Second,
				10 * time.Second,
			}, wantReads: 3, resumedAny: true,
		},
		{
			name: "failed on every read", reads: []string{statusFailed, statusFailed, statusFailed},
			wantSleeps: []time.Duration{10 * time.Second, 10 * time.Second}, wantReads: 3,
		},
		{
			name: "five checks 3 seconds apart", reads: []string{"F", "F", "F", "F", "F"},
			options: []ResumableOption{
				ResumeStatusChecks(5),
				ResumeStatusCheckInterval(3 * time.Second),
			},
			wantSleeps: []time.Duration{
				3 * time.Second,
				3 * time.Second,
				3 * time.Second,
				3 * time.Second,
			},
			wantReads: 5,
		},
		{
			name: "one check does not wait", reads: []string{statusFailed},
			options:   []ResumableOption{ResumeStatusChecks(1)},
			wantReads: 1,
		},
		{
			name: "an interval of zero still waits, for no time", reads: []string{"F", "F"},
			options:    []ResumableOption{ResumeStatusChecks(2), ResumeStatusCheckInterval(0)},
			wantSleeps: []time.Duration{0}, wantReads: 2,
		},
		{
			name: "a negative interval is passed on", reads: []string{"F", "F"},
			options: []ResumableOption{
				ResumeStatusChecks(2),
				ResumeStatusCheckInterval(-time.Second),
			},
			wantSleeps: []time.Duration{-time.Second}, wantReads: 2,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := newResumingJob()
			job.resume = raises
			reads(job.fakeJob, append([]string{statusFailed}, tt.reads...)...)

			run := retryFailedJob(t, job, tt.options...)

			require.NoError(t, run.result.err)
			assert.Equal(t, tt.wantSleeps, run.try.sleeps)
			assert.Equal(t, []string{"job-1"}, job.resumeCalls, "asked once")
			warns := run.try.logs.with(
				t,
				"Resume of failed job raised, checking whether it started anyway",
			)
			require.Len(t, warns, 1)
			assert.Equal(t, "the reply was lost", warns[0]["error"])
			if tt.resumedAny {
				assert.Zero(t, job.submits, "the job went through: no second job")
				assert.Len(t, run.try.logs.with(
					t,
					"Resume raised but the job resumed anyway, watching it instead of submitting a new one",
				), 1)
				assert.Equal(t, []string{"job-1"}, job.polled)
				assert.Empty(t, run.try.logs.with(t, "Resuming failed job from where it stopped"),
					"the resume raised, so it did not resume it from where it stopped")
				entry := run.lastEntry(t)
				assert.Equal(t, "resumed", entry["decision"])
				assert.NotContains(t, entry, "previous_external_id")
				assert.Equal(
					t,
					1,
					len(run.store.callsOn("remote_job_id"))-1+1,
					"the stored ID is not written again",
				)
			} else {
				assert.Equal(t, 1, job.submits)
				assert.Len(t, run.try.logs.with(t,
					"Job still failed after its resume raised, resubmitting fresh"), 1)
				assert.Len(t, run.try.logs.with(t, "Prior job in terminal state, resubmitting fresh"), 1)
				assert.Equal(t, "resubmitted", run.lastEntry(t)["decision"])
			}
			assert.GreaterOrEqual(t, len(job.statusReads), 1+tt.wantReads)
		})
	}
}

func TestResumeThatRaisedAndAStatusThatCannotBeReadFailsTheTry(t *testing.T) {
	boom := errors.New("the reply was lost")
	tests := []struct {
		name       string
		reads      []string
		wantSleeps []time.Duration
	}{
		{"the first read fails", []string{"error:status unavailable"}, nil},
		{
			"the second read fails",
			[]string{statusFailed, "error:status unavailable"},
			[]time.Duration{10 * time.Second},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := newResumingJob()
			job.resume = func(int, string, string) (*string, error) { return nil, boom }
			reads(job.fakeJob, append([]string{statusFailed}, tt.reads...)...)

			run := retryFailedJob(t, job)

			assert.Same(
				t,
				boom,
				run.result.err,
				"the error of the resume, not the one of the status",
			)
			assert.Zero(t, job.submits, "a guess could start a second job")
			assert.Empty(t, job.polled)
			assert.Equal(t, tt.wantSleeps, run.try.sleeps)
			logs := run.try.logs.with(
				t,
				"Could not read job status after its resume raised, failing this try",
			)
			require.Len(t, logs, 1)
			assert.Equal(t, "ERROR", logs[0]["level"])
			assert.Equal(t, "status unavailable", logs[0]["error"])
			assert.Equal(t, "job-1", logs[0]["external_id"])
			assert.Len(t, recordTries(t, run.store), 0, "nothing was recorded")
		})
	}
}

func TestResumeThatRaisedInAStoppedTaskIsNotCheckedAgain(t *testing.T) {
	boom := errors.New("stopped while resuming")
	job := newResumingJob()
	store := newMemStore()
	store.put("remote_job_id", job.seed(statusFailed))
	ctx, cancel := context.WithTimeout(t.Context(), testDeadline)
	defer cancel()
	attempt := newResumableTryIn(ctx, store, 2)
	job.resume = func(int, string, string) (*string, error) {
		cancel()
		return nil, boom
	}

	result := runWith(t, attempt, testNow, job)

	assert.Same(t, boom, result.err)
	assert.Len(t, job.statusReads, 1, "the decision's read only")
	assert.Empty(t, attempt.sleeps)
	assert.Zero(t, job.submits)
	assert.Empty(
		t,
		attempt.logs.with(t, "Resume of failed job raised, checking whether it started anyway"),
	)
	assert.Empty(t, recordTries(t, store))
}

func TestAnErrorFromTheWaitBetweenReadsEndsTheTry(t *testing.T) {
	stop := errors.New("stopped while waiting")
	job := newResumingJob()
	job.resume = func(int, string, string) (*string, error) { return nil, errors.New("lost") }
	reads(job.fakeJob, statusFailed, statusFailed, statusFailed)
	store := newMemStore()
	store.put("remote_job_id", job.seed(statusFailed))
	attempt := newResumableTry(t, store, 2)
	env := resumableEnv{
		now:   func() time.Time { return testNow },
		sleep: func(context.Context, time.Duration) error { return stop },
	}

	result := runTry(
		t,
		func() (any, error) { return executeResumable[string](attempt.actx, job, env) },
	)

	assert.Same(t, stop, result.err)
	assert.Len(t, job.statusReads, 2, "the decision's read and the first check")
	assert.Zero(t, job.submits)
}

func TestTheWaitBetweenReadsIsNotCutShortByAStop(t *testing.T) {
	// Python's time.sleep does not end when the task is stopped, and nor does this wait. The default
	// sleep is given the context and ignores it.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	start := time.Now()

	err := sleepThrough(ctx, 30*time.Millisecond)

	require.NoError(t, err)
	assert.GreaterOrEqual(t, time.Since(start), 30*time.Millisecond)
}

func TestResumeStatusChecksOfZeroOrLessSubmitAJobThatMayHaveBeenResumed(t *testing.T) {
	// Python accepts these, and so does the helper: there is no re-check, so a resume that went
	// through and whose reply was lost is submitted again. Two jobs run, the first one orphaned.
	for _, n := range []int{0, -1} {
		job := newResumingJob()
		job.resume = func(int, string, string) (*string, error) {
			job.resumeCreated++
			job.jobs[`"job-1"`].status = statusRunning // the engine resumed it
			return nil, errors.New("the reply was lost")
		}

		run := retryFailedJob(t, job, ResumeStatusChecks(n))

		require.NoError(t, run.result.err)
		assert.Equal(t, 2, job.jobCount(), "the resumed job and a second one: n=%d", n)
		assert.Equal(t, 1, job.submits)
		assert.Len(t, job.statusReads, 1, "no re-check: the decision's read only")
		assert.Empty(t, run.try.sleeps)
		assert.Len(t, run.try.logs.with(t,
			"Job still failed after its resume raised, resubmitting fresh"), 1)
	}
}

func TestCrashPointsOfAResume(t *testing.T) {
	t.Run(
		"P5 new ID stored, poll lost: reconnect",
		func(t *testing.T) {
			job := newResumingJob()
			resumeUnderNewID(job)
			store := newMemStore()
			store.put("remote_job_id", job.seed(statusFailed))
			job.pollHook = func(string) error { crash(); return nil }

			first, _ := execute[string](t, store, 2, job)
			job.pollHook = nil
			second, attempt := execute[string](t, store, 3, job)

			assert.True(t, first.crashed)
			require.NoError(t, second.err)
			assert.Equal(t, 1, job.resumeCreated)
			assert.Len(t, job.resumeCalls, 1, "the second try did not resume again")
			assert.Equal(t, []string{"job-2"}, job.polled[1:], "the retry waits for the new job")
			assert.Len(t, attempt.logs.with(t, "Reconnecting to existing job"), 1)
			tries := recordTries(t, store)
			require.Len(t, tries, 2)
			assert.Equal(
				t,
				"job-1",
				tries[0]["previous_external_id"],
				"the old ID is only in the record",
			)
			assert.Equal(t, "reconnected", tries[1]["decision"])
			assert.Equal(t, "job-2", tries[1]["external_id"])
		},
	)
	t.Run("a resume under the same ID has no window", func(t *testing.T) {
		job := newResumingJob()
		job.resume = func(_ int, id, _ string) (*string, error) {
			job.jobs[keyOf(id)].status = statusRunning
			return &id, nil
		}
		store := newMemStore()
		store.put("remote_job_id", job.seed(statusFailed))
		job.pollHook = func(string) error { crash(); return nil }

		first, _ := execute[string](t, store, 2, job)
		job.pollHook = nil
		second, _ := execute[string](t, store, 3, job)

		assert.True(t, first.crashed)
		require.NoError(t, second.err)
		assert.Equal(t, 1, job.jobCount(), "one job in all")
		assert.Len(t, job.resumeCalls, 1)
	})
	t.Run(
		"P5a died before the new ID is stored: resume again",
		func(t *testing.T) {
			// The second gap, as in Python: the engine started a job under a new ID and nothing refers to
			// it, so the retry finds the failed job again and starts another. The first job is orphaned.
			job := newResumingJob()
			resumeUnderNewID(job)
			store := newMemStore()
			store.put("remote_job_id", job.seed(statusFailed))
			store.before = func(call storeCall) error {
				if call.op == "set" && call.key == "remote_job_id" {
					crash()
				}
				return nil
			}

			first, _ := execute[string](t, store, 2, job)
			store.before = nil
			second, _ := execute[string](t, store, 3, job)

			assert.True(t, first.crashed)
			require.NoError(t, second.err)
			assert.Equal(t, 2, job.resumeCreated, "two jobs for one resume")
			assert.Equal(t, []string{"job-1", "job-1"}, job.resumeCalls)
			assert.Equal(
				t,
				statusRunning,
				job.jobs[`"job-2"`].status,
				"job-2 is orphaned and running",
			)
			assert.Equal(t, "job-3", mustString(t, store, "remote_job_id"))
		},
	)
	t.Run(
		"P5b new ID not stored: try fails, resume again",
		func(t *testing.T) {
			boom := errors.New("store unavailable")
			job := newResumingJob()
			resumeUnderNewID(job)
			store := newMemStore()
			store.put("remote_job_id", job.seed(statusFailed))
			store.before = func(call storeCall) error {
				if call.op == "set" && call.key == "remote_job_id" {
					return boom
				}
				return nil
			}

			first, attempt := execute[string](t, store, 2, job)
			assert.Empty(t, job.polled, "the first try did not wait for the job")
			store.before = nil
			second, _ := execute[string](t, store, 3, job)

			assert.Same(t, boom, first.err)
			logs := attempt.logs.with(
				t,
				"Job resumed under a new ID but it could not be stored; a retry cannot reconnect to it",
			)
			require.Len(t, logs, 1)
			assert.Equal(t, "ERROR", logs[0]["level"])
			assert.Equal(t, "job-2", logs[0]["external_id"], "the log names the new ID")
			require.NoError(t, second.err)
			assert.Equal(t, 2, job.resumeCreated, "two jobs for one resume")
		},
	)
}

func TestResumeWithAnIDThatEncodesAlikeIsTheSameJob(t *testing.T) {
	// 1 and 1.0 are the same ID for Python's ==, so the stored ID is not written again and the
	// resumed entry has no previous ID.
	job := &resumingJob[json.RawMessage]{fakeJob: newFakeJob(func(n int) json.RawMessage {
		return json.RawMessage("1")
	})}
	job.resume = func(_ int, _ json.RawMessage, _ string) (*json.RawMessage, error) {
		same := json.RawMessage("1.0")
		return &same, nil
	}
	store := newMemStore()
	store.put("remote_job_id", job.seed(statusFailed))
	job.jobs["1.0"] = job.jobs["1"]

	result, _ := execute[json.RawMessage](t, store, 2, job)

	require.NoError(t, result.err)
	assert.Equal(t, []json.RawMessage{json.RawMessage("1.0")}, job.polled)
	assert.Len(t, store.callsOn("remote_job_id"), 1, "the read only")
	tries := recordTries(t, store)
	assert.NotContains(t, tries[0], "previous_external_id")
}

func TestResumedEntryOfTheFixture(t *testing.T) {
	f := loadFixture(t)
	job := &resumingJob[any]{fakeJob: newFakeJob(func(int) any { return 0 })}
	job.resume = func(int, any, string) (*any, error) {
		id := any(7)
		job.jobs[keyOf(id)] = &externalJob{status: statusRunning}
		return &id, nil
	}
	store := newMemStore()
	store.put("remote_job_id", job.seed(statusFailed))

	result, _ := executeAt[any](t, store, 2, testNow, job)

	require.NoError(t, result.err)
	tries := recordTries(t, store)
	assert.Equal(t, f.Tries[6], normalized(t, tries[len(tries)-1]))
}

func TestResumedEntryCarriesTheSubmitTimeOfAnEqualID(t *testing.T) {
	job := newResumingJob()
	job.resume = func(_ int, id, _ string) (*string, error) { return &id, nil }
	store := newMemStore()
	store.put("remote_job_id", job.seed(statusFailed))
	putRecord(store, entry(1, "submitted", "job-1", "2026-12-01T08:00:00.000Z"))

	execute[string](t, store, 2, job)

	tries := recordTries(t, store)
	assert.Equal(t, "2026-12-01T08:00:00.000Z", tries[1]["submitted_at"])
	assert.Nil(t, tries[1]["saved_seconds"], "only a reconnect has saved_seconds")
}

func TestResumeThatFailsInThePollIsRecordedAsFailedWithItsPreviousID(t *testing.T) {
	boom := errors.New("the resumed job failed")
	job := newResumingJob()
	resumeUnderNewID(job)
	job.pollHook = func(id string) error {
		job.jobs[keyOf(id)].status = statusFailed
		return boom
	}

	run := retryFailedJob(t, job)

	assert.Same(t, boom, run.result.err)
	entry := run.lastEntry(t)
	assert.Equal(t, "resumed", entry["decision"])
	assert.Equal(t, "failed", entry["status"])
	assert.Equal(t, "job-1", entry["previous_external_id"])
}

func TestResumeIsNotAskedWhenTheTaskIsNotDurable(t *testing.T) {
	job := newResumingJob()
	job.resume = func(int, string, string) (*string, error) { panic("not called") }
	store := newMemStore()
	store.put("remote_job_id", "job-1")

	result, _ := execute[string](t, store, 2, job, NotDurable())

	require.NoError(t, result.err)
	assert.Empty(t, job.resumeCalls)
	assert.Equal(t, 1, job.submits, "a retry always submits a new job")
	assert.Len(t, store.allCalls(), 0)
}

func TestExecuteResumableStopsBeforeItsFirstCallWhenTheTaskIsStopped(t *testing.T) {
	job := newResumingJob()
	store := newMemStore()
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(errors.New("stopped"))
	attempt := newResumableTryIn(ctx, store, 1)

	result := runWith(t, attempt, testNow, job)

	require.ErrorIs(t, result.err, context.Canceled)
	assert.Zero(t, job.submits)
	assert.Empty(t, store.allCalls(), "no call reached the store")
}

func TestResumeKeepsTheIDItReturnedWhenTheJobChangesItsPointee(t *testing.T) {
	// The job returns a pointer to a value of its own and changes the value while the helper waits.
	// What was stored, and what the record says, is the ID that was returned.
	job := &resumingJob[structID]{
		fakeJob: newFakeJob(func(n int) structID { return structID{"c", n} }),
	}
	owned := structID{"c", 2}
	job.resume = func(int, structID, string) (*structID, error) {
		job.jobs[keyOf(owned)] = &externalJob{status: statusRunning}
		return &owned, nil
	}
	job.pollHook = func(structID) error {
		owned.Run = 99
		return nil
	}
	// The record reads the status of the job after the wait, whatever ID it holds.
	job.statusHook = func(read int, id structID) (string, error) {
		if read == 1 {
			return statusFailed, nil
		}
		return statusDone, nil
	}
	store := newMemStore()
	store.put("remote_job_id", job.seed(statusFailed))

	result, _ := execute[structID](t, store, 2, job)

	require.NoError(t, result.err)
	assert.Equal(t, []structID{{"c", 2}}, job.polled)
	stored, _ := store.stored("remote_job_id")
	assert.Equal(t, map[string]any{"cluster": "c", "run_id": int64(2)}, stored)
	tries := recordTries(t, store)
	assert.Equal(t, map[string]any{"cluster": "c", "run_id": int64(2)}, tries[0]["external_id"])
	assert.Equal(
		t,
		map[string]any{"cluster": "c", "run_id": int64(1)},
		tries[0]["previous_external_id"],
	)
}
