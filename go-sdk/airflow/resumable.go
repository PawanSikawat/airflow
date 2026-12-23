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
	"errors"
	"log/slog"
	"time"

	"github.com/apache/airflow/go-sdk/sdk"
)

// defaultExternalIDKey is the task state key that holds the ID of the job, as Python's
// ResumableJobMixin.external_id_key does.
const defaultExternalIDKey = "remote_job_id"

// ResumableJob is a job that a task starts in an external system, and that a retry of the task can
// find again. [ExecuteResumable] runs it.
//
// ID is any type that encodes to JSON and not to null. It is stored as encoding/json writes it,
// and a retry decodes it into ID, so a concrete type such as string or a struct comes back as the
// same type. An ID of type any comes back as the JSON decoder gives it, which is a float64 for a
// number.
//
// A job is used by one task at a time and need not be safe for concurrent use.
type ResumableJob[ID any] interface {
	// SubmitJob starts the job and returns its ID. Return an ID only when the external system has
	// accepted the job.
	SubmitJob(actx Context) (ID, error)

	// JobStatus returns the status that the external system reports for the job.
	JobStatus(actx Context, id ID) (string, error)

	// IsJobActive reports whether status is one of a job that is still running, which a retry
	// reconnects to.
	IsJobActive(status string) bool

	// IsJobSucceeded reports whether status is one of a job that has finished successfully, which a
	// retry does not run again.
	IsJobSucceeded(status string) bool

	// PollUntilComplete returns when the job succeeds and returns an error when it fails. Stop
	// waiting when actx is done.
	PollUntilComplete(actx Context, id ID) error

	// JobResult returns the result of a job that has finished. It may be called without a
	// PollUntilComplete in the same process: a retry that finds the job already succeeded calls it
	// alone.
	JobResult(actx Context, id ID) (any, error)
}

// FailedJobResumer is optional for a [ResumableJob]. A job that has it is asked, on a retry that
// finds the stored job neither active nor succeeded, to resume it from where it stopped, as
// Python's resume_failed_job is. A job without it, or a run with [NoResumeOnRetry], submits a new
// job instead.
//
// A job that resumes under a new ID can be started twice: when the worker dies after the engine
// started the new job and before the helper stored its ID, the retry finds the old failed ID and
// asks again. An engine that resumes under a new ID must handle a lost reply itself. A resume
// under the same ID has no such window, so it is the safe form.
type FailedJobResumer[ID any] interface {
	// ResumeFailedJob resumes the failed job id, whose status is status, and returns the ID to wait
	// for, which is id when the engine resumed the job under it. It returns nil to submit a new
	// job instead.
	//
	// An error means the resume may have gone through. The helper then reads the status of id up
	// to [ResumeStatusChecks] times, [ResumeStatusCheckInterval] apart: a job that is active or
	// succeeded is waited for, and one that still reads failed is replaced by a new job. When the
	// status cannot be read, the try fails with the error returned here, because a guess could
	// start a second job.
	ResumeFailedJob(actx Context, id ID, status string) (*ID, error)
}

// ResumableOption changes how [ExecuteResumable] runs a job.
type ResumableOption func(*resumableOptions)

type resumableOptions struct {
	externalIDKey             string
	notDurable                bool
	noResumeOnRetry           bool
	resumeStatusChecks        int
	resumeStatusCheckInterval time.Duration
}

func defaultResumableOptions() resumableOptions {
	return resumableOptions{
		externalIDKey:             defaultExternalIDKey,
		resumeStatusChecks:        3,
		resumeStatusCheckInterval: 10 * time.Second,
	}
}

// ExternalIDKey sets the task state key that holds the ID of the job. The default is
// "remote_job_id". A task that runs [ExecuteResumable] for more than one job needs a key for each.
func ExternalIDKey(key string) ResumableOption {
	return func(o *resumableOptions) { o.externalIDKey = key }
}

// NotDurable makes [ExecuteResumable] submit a new job on every try. It stores no ID, reads
// nothing from the task state store and writes no durable execution record.
func NotDurable() ResumableOption {
	return func(o *resumableOptions) { o.notDurable = true }
}

// NoResumeOnRetry makes a retry that finds the stored job failed submit a new job, even when the
// job implements [FailedJobResumer].
func NoResumeOnRetry() ResumableOption {
	return func(o *resumableOptions) { o.noResumeOnRetry = true }
}

// ResumeStatusChecks sets how many times the helper reads the status of a failed job whose
// [FailedJobResumer.ResumeFailedJob] returned an error, to see whether the resume went through
// anyway. The default is 3. With 0 or less it reads none, and a resume that went through is
// submitted again as a new job.
func ResumeStatusChecks(n int) ResumableOption {
	return func(o *resumableOptions) { o.resumeStatusChecks = n }
}

// ResumeStatusCheckInterval sets how long the helper waits between the status reads of
// [ResumeStatusChecks]. The default is 10 seconds. The engine of a resume can take a few seconds
// to show the resumed job as active. The wait does not end when the task is stopped, as Python's
// does not, so it adds at most one interval per read to the time a stopped task takes to end.
func ResumeStatusCheckInterval(d time.Duration) ResumableOption {
	return func(o *resumableOptions) { o.resumeStatusCheckInterval = d }
}

// ExecuteResumable runs job so that a retry of the task finds the job again instead of starting a
// second one, as Python's ResumableJobMixin.execute_resumable does. It returns the result of
// [ResumableJob.JobResult].
//
// On the first try it submits the job, stores its ID in the task state store under the key of
// [ExternalIDKey], waits for the job and returns its result. On a retry it reads the stored ID and
// asks the job for its status:
//
//   - a job that is active is reconnected to: ExecuteResumable waits for it;
//   - a job that has succeeded is not waited for: ExecuteResumable returns its result;
//   - any other status means the job failed: when job implements [FailedJobResumer], and
//     [NoResumeOnRetry] was not passed, ExecuteResumable asks it to resume the job, and otherwise
//     it submits a new one.
//
// A worker that dies after the external system accepted the job and before the ID is stored leaves
// a job that no retry finds, so the retry submits a second one. This is also the case in Python.
//
// The ID is stored without a retention, so it expires as any task state does, after
// [state_store] default_retention_days. A job that outlives it, or a retry delay that does, is
// submitted again.
//
// An error that the job or the task state store returns is returned as it is, so errors.Is and
// errors.As work on it.
func ExecuteResumable[ID any](
	actx Context,
	job ResumableJob[ID],
	opts ...ResumableOption,
) (any, error) {
	return executeResumable(
		actx, job, resumableEnv{now: time.Now, sleep: sleepThrough}, opts...,
	)
}

// resumableEnv is what a test replaces to run ExecuteResumable without the real clock.
type resumableEnv struct {
	now func() time.Time
	// sleep waits between the status reads after a failed resume. An error ends the try with it.
	sleep func(ctx context.Context, d time.Duration) error
}

// sleepThrough waits the whole of d, as Python's time.sleep does: the wait does not end when the
// task is stopped.
func sleepThrough(_ context.Context, d time.Duration) error {
	time.Sleep(d)
	return nil
}

func executeResumable[ID any](
	actx Context,
	job ResumableJob[ID],
	env resumableEnv,
	opts ...ResumableOption,
) (any, error) {
	// A task that was stopped before it began starts no job. The durable path would stop at its
	// first call to the store, and the path that is not durable makes none.
	if err := actx.Err(); err != nil {
		return nil, err
	}
	options := defaultResumableOptions()
	for _, apply := range opts {
		apply(&options)
	}
	engine := resumableEngine[ID]{
		actx: actx, job: job, options: options, env: env, log: actx.Logger(),
	}
	if options.notDurable {
		return engine.runNotDurable()
	}
	engine.store = actx.Client().TaskStateStore()
	return engine.runDurable()
}

// resumableEngine is one run of ExecuteResumable.
type resumableEngine[ID any] struct {
	actx    Context
	job     ResumableJob[ID]
	options resumableOptions
	env     resumableEnv
	store   sdk.TaskStateStore
	log     *slog.Logger
}

// runNotDurable submits a job and waits for it. Nothing is read or written.
func (e *resumableEngine[ID]) runNotDurable() (any, error) {
	id, err := e.job.SubmitJob(e.actx)
	if err != nil {
		return nil, err
	}
	return e.wait(id)
}

// runDurable finds the job of an earlier try, or submits one.
func (e *resumableEngine[ID]) runDurable() (any, error) {
	var stored ID
	err := e.store.UnmarshalJSONValue(e.actx, e.options.externalIDKey, &stored)
	switch {
	case err == nil:
		return e.retry(stored)
	case errors.Is(err, sdk.TaskStateNotFound):
		return e.submit(nil)
	default:
		// The store could not be read, or its value is not an ID. A guess could start a second job.
		return nil, err
	}
}

// retry decides what to do with the job of an earlier try. Active comes before succeeded, as in
// Python.
func (e *resumableEngine[ID]) retry(stored ID) (any, error) {
	status, err := e.job.JobStatus(e.actx, stored)
	if err != nil {
		return nil, err
	}
	switch {
	case e.job.IsJobActive(status):
		e.log.InfoContext(e.actx, "Reconnecting to existing job", e.attrs(stored, status)...)
		e.record(decisionReconnected, stored, recordRunning, nil)
		return e.watch(decisionReconnected, stored, nil)
	case e.job.IsJobSucceeded(status):
		e.log.InfoContext(
			e.actx,
			"Job already completed successfully, skipping resubmission",
			e.attrs(stored, status)...,
		)
		e.record(decisionAlreadySucceeded, stored, recordSuccess, nil)
		return e.job.JobResult(e.actx, stored)
	}
	if resumer, ok := e.job.(FailedJobResumer[ID]); ok && !e.options.noResumeOnRetry {
		resumed, err := e.resumeStoredJob(resumer, stored, status)
		if err != nil {
			return nil, err
		}
		if resumed != nil {
			return e.watch(decisionResumed, resumed.id, resumed.previous)
		}
	}
	e.log.WarnContext(
		e.actx,
		"Prior job in terminal state, resubmitting fresh",
		e.attrs(stored, status)...,
	)
	return e.submit(&stored)
}

// resumedJob is the job that a resume returned for a failed one.
type resumedJob[ID any] struct {
	id ID
	// previous is the failed job that the resumed one replaces, or nil when it was resumed under
	// the same ID.
	previous *ID
}

// resumeStoredJob asks the job to resume the failed job stored, and returns the job to wait for,
// or nil to submit a new one. A resume that returned a new ID has the ID stored before it is
// waited for, so that a retry finds it.
func (e *resumableEngine[ID]) resumeStoredJob(
	resumer FailedJobResumer[ID],
	stored ID,
	status string,
) (*resumedJob[ID], error) {
	returned, err := resumer.ResumeFailedJob(e.actx, stored, status)
	raised := err != nil
	var id ID
	switch {
	case raised:
		// A stopped task is not asked again: Python's timeout is not an error it catches.
		if e.actx.Err() != nil {
			return nil, err
		}
		e.log.WarnContext(
			e.actx,
			"Resume of failed job raised, checking whether it started anyway",
			"external_id_key", e.options.externalIDKey, "external_id", stored, "error", err,
		)
		started, checkErr := e.resumedDespiteError(stored, err)
		if checkErr != nil || !started {
			return nil, checkErr
		}
		id = stored
	case returned == nil:
		return nil, nil
	default:
		id = *returned // a copy: the job's pointer is not kept
	}

	if !raised {
		e.log.InfoContext(
			e.actx,
			"Resuming failed job from where it stopped",
			"external_id_key", e.options.externalIDKey, "external_id", stored,
			"resumed_id", id, "status", status,
		)
	}
	var previous *ID
	if !sameJSON(id, stored) {
		if err := e.store.Set(e.actx, e.options.externalIDKey, id); err != nil {
			e.log.ErrorContext(
				e.actx,
				"Job resumed under a new ID but it could not be stored; a retry cannot reconnect to it",
				"external_id_key",
				e.options.externalIDKey,
				"external_id",
				id,
				"error",
				err,
			)
			return nil, err
		}
		previous = &stored
	}
	e.record(decisionResumed, id, recordRunning, previous)
	return &resumedJob[ID]{id: id, previous: previous}, nil
}

// resumedDespiteError reads the status of the stored job after its resume returned an error, and
// reports whether it is active or succeeded: the resume went through, and its reply was lost.
// It returns resumeErr when the status cannot be read, because guessing could start a second job.
func (e *resumableEngine[ID]) resumedDespiteError(stored ID, resumeErr error) (bool, error) {
	for check := range e.options.resumeStatusChecks {
		if check > 0 {
			// The engine can take a few seconds to show an accepted resume as active.
			if err := e.env.sleep(e.actx, e.options.resumeStatusCheckInterval); err != nil {
				return false, err
			}
		}
		status, err := e.job.JobStatus(e.actx, stored)
		if err != nil {
			e.log.ErrorContext(
				e.actx,
				"Could not read job status after its resume raised, failing this try",
				"external_id_key", e.options.externalIDKey, "external_id", stored, "error", err,
			)
			return false, resumeErr
		}
		if e.job.IsJobActive(status) || e.job.IsJobSucceeded(status) {
			e.log.WarnContext(
				e.actx,
				"Resume raised but the job resumed anyway, watching it instead of submitting a new one",
				e.attrs(stored, status)...,
			)
			return true, nil
		}
	}
	e.log.WarnContext(
		e.actx,
		"Job still failed after its resume raised, resubmitting fresh",
		"external_id_key", e.options.externalIDKey, "external_id", stored,
	)
	return false, nil
}

// submit starts a job, stores its ID, records the try and waits for the job. replaced is the ID
// of the failed job that the new one replaces, or nil when there was none.
func (e *resumableEngine[ID]) submit(replaced *ID) (any, error) {
	id, err := e.job.SubmitJob(e.actx)
	if err != nil {
		return nil, err
	}
	if err := e.store.Set(e.actx, e.options.externalIDKey, id); err != nil {
		e.log.ErrorContext(
			e.actx,
			"Job submitted but its ID could not be stored; a retry cannot reconnect to it",
			"external_id_key", e.options.externalIDKey, "external_id", id, "error", err,
		)
		return nil, err
	}
	if replaced == nil {
		e.record(decisionSubmitted, id, "", nil)
	} else {
		e.record(decisionResubmitted, id, "", replaced)
	}
	return e.wait(id)
}

// watch waits for a job that an earlier try submitted, and records how the wait ended. A poll that
// fails is recorded as failed only when the job is not active and has not succeeded, and not at all
// when the task was stopped: Python's poll is interrupted by an exception that its record skips,
// so the entry stays as it was, running.
func (e *resumableEngine[ID]) watch(
	decision durableDecision,
	id ID,
	previous *ID,
) (any, error) {
	if err := e.job.PollUntilComplete(e.actx, id); err != nil {
		if e.actx.Err() == nil {
			e.recordPollFailure(decision, id, previous)
		}
		return nil, err
	}
	e.recordPollOutcome(decision, id, previous)
	return e.job.JobResult(e.actx, id)
}

// recordPollOutcome marks the entry of the try as succeeded when the job is no longer active.
func (e *resumableEngine[ID]) recordPollOutcome(decision durableDecision, id ID, previous *ID) {
	status, ok := e.statusForRecord(id)
	if ok && !e.job.IsJobActive(status) {
		e.record(decision, id, recordSuccess, previous)
	}
}

// recordPollFailure marks the entry of the try as failed when the job is neither active nor
// succeeded. A job that is still active leaves the entry running.
func (e *resumableEngine[ID]) recordPollFailure(decision durableDecision, id ID, previous *ID) {
	status, ok := e.statusForRecord(id)
	if ok && !e.job.IsJobActive(status) && !e.job.IsJobSucceeded(status) {
		e.record(decision, id, recordFailed, previous)
	}
}

// statusForRecord reads the status of the job for the record. The record only feeds the UI, so a
// status that cannot be read is logged and the entry is left as it is.
func (e *resumableEngine[ID]) statusForRecord(id ID) (string, bool) {
	status, err := e.job.JobStatus(e.actx, id)
	if err != nil {
		e.log.WarnContext(
			e.actx,
			"Could not read job status for durable execution history",
			"external_id_key", e.options.externalIDKey, "external_id", id, "error", err,
		)
		return "", false
	}
	return status, true
}

// wait waits for the job and returns its result.
func (e *resumableEngine[ID]) wait(id ID) (any, error) {
	if err := e.job.PollUntilComplete(e.actx, id); err != nil {
		return nil, err
	}
	return e.job.JobResult(e.actx, id)
}

// attrs are the attributes of the log record of a decision.
func (e *resumableEngine[ID]) attrs(id ID, status string) []any {
	return []any{
		"external_id_key", e.options.externalIDKey,
		"external_id", id,
		"status", status,
	}
}
