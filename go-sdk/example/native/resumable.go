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

package main

import (
	"time"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/example/bundle/resumable"
)

// newResumableDag has a task for each way a retry finds, resumes or replaces the job of an earlier
// try, and one that is not durable. The jobs run on the mock job server of the e2e stack. A task
// whose first try kills its own process, with SIGKILL, leaves a job that only the stored ID leads
// back to. The input of each job carries the Dag run's id, so a test counts the jobs of one run.
func newResumableDag() *airflow.DagRef {
	dag := airflow.Dag("go_resumable", airflow.DagSpec{
		Queue: "golang",
		Tags:  []string{"go", "native", "resumable"},
	})
	// A short delay keeps the run fast.
	retryDelay := time.Second
	retried := func(id string, retries int) airflow.TaskSpec {
		return airflow.TaskSpec{TaskID: id, Retries: retries, RetryDelay: &retryDelay}
	}

	// The job is killed in its poll, so the retry finds it active.
	dag.Task(jobReconnect, retried("job_reconnect", 1))
	// The job is polled to the end and the process is killed reading its result, so the retry finds
	// it succeeded.
	dag.Task(jobAlreadySucceeded, retried("job_already_succeeded", 1))
	// The server fails the job once. The first try fails, and the retry resumes the job.
	dag.Task(jobResume, retried("job_resume", 1))
	// The same, with no resumer: the retry replaces the job.
	dag.Task(jobResubmit, retried("job_resubmit", 1))
	// Not durable: nothing is stored, and nothing is recorded.
	dag.Task(jobNotDurable, retried("job_not_durable", 1))
	// The process is killed after the server accepted the job and before the ID is stored: the retry
	// cannot find the job, and submits another. The gap of the helper, pinned.
	dag.Task(jobLostID, retried("job_lost_id", 1))
	// The job is resumed under a new ID, and the process is killed after the server accepted the
	// resume and before the ID is stored: the retry resumes it again. The second gap, pinned.
	dag.Task(jobResumeLostID, retried("job_resume_lost_id", 2))
	return dag
}

// input is the prompt of a job of this run, so that no two runs share a job.
func input(actx airflow.Context, prompt string) string { return prompt + " " + actx.DagRun().RunID }

func jobReconnect(actx airflow.Context) (any, error) {
	job := &resumable.Job{
		Input: input(actx, "reconnect"), KillAt: resumable.KillInPoll, KillTry: 1,
	}
	return airflow.ExecuteResumable[string](actx, job, airflow.ExternalIDKey("job_id"))
}

func jobAlreadySucceeded(actx airflow.Context) (any, error) {
	job := &resumable.Job{
		Input: input(actx, "already-succeeded"), KillAt: resumable.KillInResult, KillTry: 1,
	}
	return airflow.ExecuteResumable[string](actx, job, airflow.ExternalIDKey("job_id"))
}

func jobResume(actx airflow.Context) (any, error) {
	job := &resumable.ResumingJob{Job: resumable.Job{Input: input(actx, "fail-once resume")}}
	return airflow.ExecuteResumable[string](actx, job, airflow.ExternalIDKey("job_id"))
}

func jobResubmit(actx airflow.Context) (any, error) {
	job := &resumable.Job{Input: input(actx, "fail-once resubmit")}
	return airflow.ExecuteResumable[string](actx, job, airflow.ExternalIDKey("job_id"))
}

func jobNotDurable(actx airflow.Context) (any, error) {
	job := &resumable.Job{Input: input(actx, "not-durable")}
	return airflow.ExecuteResumable[string](actx, job, airflow.NotDurable())
}

func jobLostID(actx airflow.Context) (any, error) {
	job := &resumable.Job{
		Input: input(actx, "lost-id"), KillAt: resumable.KillInSubmit, KillTry: 1,
	}
	return airflow.ExecuteResumable[string](actx, job, airflow.ExternalIDKey("job_id"))
}

func jobResumeLostID(actx airflow.Context) (any, error) {
	job := &resumable.ResumingJob{Job: resumable.Job{
		Input: input(actx, "fail-once resume-as-new"), KillAt: resumable.KillInResume, KillTry: 2,
	}}
	return airflow.ExecuteResumable[string](actx, job, airflow.ExternalIDKey("job_id"))
}
