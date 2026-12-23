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

// Package resumable holds the jobs of the Go SDK resumable job e2e test. They run a background job
// on the mock job server of the e2e stack, which fails the first job of an input that starts with
// "fail-once" and can resume a job under a new ID, and a task that runs one through
// airflow.ExecuteResumable finds the job again after its process is killed.
package resumable

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"github.com/apache/airflow/go-sdk/airflow"
)

// ServerURLVariable names the environment variable that holds the URL of the mock job server.
const ServerURLVariable = "MOCK_JOB_SERVER_URL"

// defaultServerURL is the service of the mock job server in the e2e compose stack.
const defaultServerURL = "http://mock-job-server:8787"

// pollInterval is the time between two reads of the status of a job.
const pollInterval = 300 * time.Millisecond

// requestTimeout bounds one request to the server.
const requestTimeout = 30 * time.Second

// Where a job kills its own process, on the try it is asked to.
const (
	// KillNever never kills the process.
	KillNever = ""
	// KillInSubmit kills it after the server accepted the job, before SubmitJob returns its ID.
	KillInSubmit = "submit"
	// KillInPoll kills it at the start of PollUntilComplete, before the job is read.
	KillInPoll = "poll"
	// KillInResult kills it in JobResult, after the job completed.
	KillInResult = "result"
	// KillInResume kills it after the server accepted the resume, before ResumeFailedJob returns.
	KillInResume = "resume"
)

// Job is a job on the mock job server. It implements airflow.ResumableJob without a resumer, so a
// retry that finds the job failed submits a new one.
type Job struct {
	// Input is the prompt the server echoes. A prompt that starts with "fail-once" fails the first
	// job that is created for it.
	Input string
	// KillAt is where the process kills itself, or KillNever. KillTry is the try that does it.
	KillAt  string
	KillTry int
	// BaseURL is the server's URL. The environment variable ServerURLVariable, or the compose
	// service, is the default.
	BaseURL string
	// Client sends the requests. The default is an http.Client with a timeout.
	Client *http.Client
}

// ResumingJob is a Job that also implements airflow.FailedJobResumer: the server resumes the failed
// job, which keeps its ID, or takes a new one for an input that contains "resume-as-new".
type ResumingJob struct{ Job }

var (
	_ airflow.ResumableJob[string]     = (*Job)(nil)
	_ airflow.ResumableJob[string]     = (*ResumingJob)(nil)
	_ airflow.FailedJobResumer[string] = (*ResumingJob)(nil)
)

// view is what the server answers for a job.
type view struct {
	ID         string `json:"id"`
	Status     string `json:"status"`
	Attempts   int    `json:"attempts"`
	OutputText string `json:"output_text"`
}

func (j *Job) baseURL() string {
	if j.BaseURL != "" {
		return j.BaseURL
	}
	if url := os.Getenv(ServerURLVariable); url != "" {
		return url
	}
	return defaultServerURL
}

func (j *Job) client() *http.Client {
	if j.Client != nil {
		return j.Client
	}
	return &http.Client{Timeout: requestTimeout}
}

// call sends a request to the server and decodes its answer.
func (j *Job) call(ctx context.Context, method, path string, body any) (view, error) {
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return view{}, err
		}
		reader = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, j.baseURL()+path, reader)
	if err != nil {
		return view{}, err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := j.client().Do(request)
	if err != nil {
		return view{}, err
	}
	defer response.Body.Close()
	answer, err := io.ReadAll(response.Body)
	if err != nil {
		return view{}, err
	}
	if response.StatusCode != http.StatusOK {
		return view{}, fmt.Errorf("%s %s answered %s: %s", method, path, response.Status, answer)
	}
	var got view
	if err := json.Unmarshal(answer, &got); err != nil {
		return view{}, fmt.Errorf(
			"%s %s answered something that is not a job: %w",
			method,
			path,
			err,
		)
	}
	return got, nil
}

// DeathKey is the Variable that a job sets just before it kills its process, so that a test can tell
// that the kill happened. A killed process leaves no other evidence: its logs may not be sent.
func DeathKey(runID, taskID string) string {
	return "go_resumable_death_" + runID + "_" + taskID
}

// dieHere kills the process when this is the try and the place the job was told to. It returns when
// it is not, and an error when the kill did not happen.
func (j *Job) dieHere(actx airflow.Context, where string) error {
	ti := actx.TaskInstance()
	if j.KillAt != where || ti.TryNumber != j.KillTry {
		return nil
	}
	note := fmt.Sprintf("try %d killed in %s", ti.TryNumber, where)
	if err := actx.Client().SetVariable(
		actx, DeathKey(actx.DagRun().RunID, ti.TaskID), note, "",
	); err != nil {
		return fmt.Errorf("recording the kill: %w", err)
	}
	actx.Logger().WarnContext(actx, "Killing this process", "where", where)
	process, err := os.FindProcess(os.Getpid())
	if err != nil {
		return err
	}
	if err := process.Kill(); err != nil {
		return fmt.Errorf("killing the process: %w", err)
	}
	// Kill is asynchronous. Nothing runs past this, except when the signal did not arrive.
	time.Sleep(time.Minute)
	return errors.New("the process was not killed")
}

// SubmitJob creates the job on the server.
func (j *Job) SubmitJob(actx airflow.Context) (string, error) {
	created, err := j.call(
		actx,
		http.MethodPost,
		"/v1/responses",
		map[string]string{"input": j.Input},
	)
	if err != nil {
		return "", err
	}
	if err := j.dieHere(actx, KillInSubmit); err != nil {
		return "", err
	}
	return created.ID, nil
}

// JobStatus reads the status of the job. The server moves a job on with each read.
func (j *Job) JobStatus(actx airflow.Context, id string) (string, error) {
	got, err := j.call(actx, http.MethodGet, "/v1/responses/"+id, nil)
	return got.Status, err
}

// IsJobActive is true for a job that is queued or in progress.
func (*Job) IsJobActive(status string) bool { return status == "queued" || status == "in_progress" }

// IsJobSucceeded is true for a job that completed.
func (*Job) IsJobSucceeded(status string) bool { return status == "completed" }

// PollUntilComplete reads the job until it completes, and fails when it fails or the task is stopped.
func (j *Job) PollUntilComplete(actx airflow.Context, id string) error {
	// The server moves a job on with each read and completes it 600 ms after the first, so a job is
	// killed before it is read, or the retry would find it already complete.
	if err := j.dieHere(actx, KillInPoll); err != nil {
		return err
	}
	for {
		got, err := j.call(actx, http.MethodGet, "/v1/responses/"+id, nil)
		if err != nil {
			return err
		}
		switch got.Status {
		case "completed":
			return nil
		case "failed":
			return fmt.Errorf("LLM job %s failed", id)
		}
		select {
		case <-time.After(pollInterval):
		case <-actx.Done():
			return context.Cause(actx)
		}
	}
}

// JobResult reads the output of a job that completed.
func (j *Job) JobResult(actx airflow.Context, id string) (any, error) {
	got, err := j.call(actx, http.MethodGet, "/v1/responses/"+id, nil)
	if err != nil {
		return nil, err
	}
	if got.Status != "completed" {
		return nil, fmt.Errorf("LLM job %s is %s, not completed", id, got.Status)
	}
	if err := j.dieHere(actx, KillInResult); err != nil {
		return nil, err
	}
	return map[string]any{"id": got.ID, "text": got.OutputText}, nil
}

// ResumeFailedJob asks the server to run the failed job again, from where it stopped. It returns the
// ID the server gives the resumed job, which is the job's own unless the input says otherwise.
func (j *ResumingJob) ResumeFailedJob(
	actx airflow.Context,
	id string,
	_ string,
) (*string, error) {
	resumed, err := j.call(actx, http.MethodPost, "/v1/responses/"+id+"/resume", nil)
	if err != nil {
		return nil, err
	}
	if err := j.dieHere(actx, KillInResume); err != nil {
		return nil, err
	}
	return &resumed.ID, nil
}

// Reconnect is the handler of a stub task: the job it runs is killed in its poll on the first try, so
// the retry has to find it again.
func Reconnect(actx airflow.Context) (any, error) {
	job := &Job{
		Input:   "stub reconnect " + actx.DagRun().RunID,
		KillAt:  KillInPoll,
		KillTry: 1,
	}
	return airflow.ExecuteResumable[string](actx, job, airflow.ExternalIDKey("job_id"))
}
