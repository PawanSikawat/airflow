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

package resumable

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/sdk"
)

// jobServer is a stand-in for the mock job server: a job completes on its second read, and the
// first job of a "fail-once" input fails.
type jobServer struct {
	mu    sync.Mutex
	jobs  map[string]*view
	reads map[string]int
	paths []string
}

func newJobServer(t *testing.T) (*jobServer, string) {
	t.Helper()
	server := &jobServer{jobs: map[string]*view{}, reads: map[string]int{}}
	listener := httptest.NewServer(server)
	t.Cleanup(listener.Close)
	return server, listener.URL
}

func (s *jobServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.paths = append(s.paths, r.Method+" "+r.URL.Path)
	reply := func(code int, body any) {
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(body)
	}
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/v1/responses":
		var body struct{ Input string }
		_ = json.NewDecoder(r.Body).Decode(&body)
		job := &view{ID: "resp_" + string(rune('0'+len(s.jobs)+1)), Status: "queued", Attempts: 1}
		s.jobs[job.ID] = job
		s.reads[job.ID] = 0
		if strings.HasPrefix(body.Input, "fail-once") {
			job.OutputText = "fail"
		} else {
			job.OutputText = "echo: " + body.Input
		}
		reply(http.StatusOK, job)
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1/responses/"):
		job, ok := s.jobs[strings.TrimPrefix(r.URL.Path, "/v1/responses/")]
		if !ok {
			reply(http.StatusNotFound, map[string]string{"error": "not found"})
			return
		}
		s.reads[job.ID]++
		if s.reads[job.ID] >= 2 {
			job.Status = "completed"
			if job.OutputText == "fail" && job.Attempts == 1 {
				job.Status = "failed"
			}
		} else {
			job.Status = "in_progress"
		}
		reply(http.StatusOK, job)
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/resume"):
		id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/responses/"), "/resume")
		s.jobs[id].Attempts = 2
		s.jobs[id].Status = "queued"
		s.reads[id] = 0
		reply(http.StatusOK, s.jobs[id])
	default:
		reply(http.StatusMethodNotAllowed, map[string]string{"error": "no"})
	}
}

// settingClient records the Variables a job sets, and refuses the other calls.
type settingClient struct {
	sdk.Client

	mu  sync.Mutex
	set map[string]string
}

func (c *settingClient) SetVariable(_ context.Context, key, value, _ string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.set[key] = value
	return nil
}

func testContext(t *testing.T, try int) (airflow.Context, *settingClient) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	client := &settingClient{set: map[string]string{}}
	return airflow.NewContext(
		ctx,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		client,
		airflow.TaskInstance{DagID: "go_resumable", RunID: "run1", TaskID: "task", TryNumber: try},
		airflow.DagRun{DagID: "go_resumable", RunID: "run1"},
	), client
}

func TestAJobRunsToItsResult(t *testing.T) {
	server, url := newJobServer(t)
	actx, client := testContext(t, 1)
	job := &Job{Input: "hello", BaseURL: url}

	id, err := job.SubmitJob(actx)
	require.NoError(t, err)
	status, err := job.JobStatus(actx, id)
	require.NoError(t, err)
	require.NoError(t, job.PollUntilComplete(actx, id))
	result, err := job.JobResult(actx, id)

	require.NoError(t, err)
	assert.Equal(t, "in_progress", status)
	assert.True(t, job.IsJobActive(status))
	assert.False(t, job.IsJobSucceeded(status))
	assert.Equal(t, map[string]any{"id": id, "text": "echo: hello"}, result)
	assert.True(t, job.IsJobSucceeded("completed"))
	assert.False(t, job.IsJobActive("completed"))
	assert.Empty(t, client.set, "a job that is not told to die records nothing")
	assert.Equal(t, "POST /v1/responses", server.paths[0])
}

func TestAFailedJobFailsItsPollAndItsResultIsRefused(t *testing.T) {
	_, url := newJobServer(t)
	actx, _ := testContext(t, 1)
	job := &Job{Input: "fail-once x", BaseURL: url}
	id, err := job.SubmitJob(actx)
	require.NoError(t, err)

	err = job.PollUntilComplete(actx, id)
	_, resultErr := job.JobResult(actx, id)

	require.EqualError(t, err, "LLM job "+id+" failed")
	require.EqualError(t, resultErr, "LLM job "+id+" is failed, not completed")
}

func TestAResumedJobKeepsItsID(t *testing.T) {
	_, url := newJobServer(t)
	actx, _ := testContext(t, 2)
	job := &ResumingJob{Job{Input: "fail-once x", BaseURL: url}}
	id, err := job.SubmitJob(actx)
	require.NoError(t, err)
	require.Error(t, job.PollUntilComplete(actx, id))

	resumed, err := job.ResumeFailedJob(actx, id, "failed")

	require.NoError(t, err)
	assert.Equal(t, id, *resumed)
	require.NoError(t, job.PollUntilComplete(actx, id))
}

func TestAServerThatAnswersAnErrorFailsTheCall(t *testing.T) {
	_, url := newJobServer(t)
	actx, _ := testContext(t, 1)
	job := &Job{Input: "x", BaseURL: url}

	_, err := job.JobStatus(actx, "resp_missing")

	require.ErrorContains(t, err, "GET /v1/responses/resp_missing answered 404")
}

func TestAJobDoesNotKillTheProcessOnAnotherTryOrAtAnotherPlace(t *testing.T) {
	// A kill that did happen would end this test binary, so passing is the proof. The Variable is
	// what a job sets just before it kills.
	_, url := newJobServer(t)
	for _, job := range []*Job{
		{Input: "a", BaseURL: url, KillAt: KillInPoll, KillTry: 2},
		{Input: "b", BaseURL: url, KillAt: KillInResult, KillTry: 1},
		{Input: "c", BaseURL: url, KillAt: KillInResume, KillTry: 1},
		{Input: "d", BaseURL: url, KillAt: KillNever, KillTry: 1},
	} {
		actx, client := testContext(t, 1)
		id, err := job.SubmitJob(actx)
		require.NoError(t, err)
		if job.KillAt != KillInResult {
			require.NoError(t, job.PollUntilComplete(actx, id))
		}
		assert.Empty(t, client.set)
	}
}

func TestTheKeyOfTheDeathVariableNamesTheRunAndTheTask(t *testing.T) {
	assert.Equal(t, "go_resumable_death_run1_task", DeathKey("run1", "task"))
}

func TestTheServerURLComesFromTheEnvironment(t *testing.T) {
	t.Setenv(ServerURLVariable, "http://example.test:9")
	assert.Equal(t, "http://example.test:9", (&Job{}).baseURL())
	assert.Equal(t, "http://given", (&Job{BaseURL: "http://given"}).baseURL())
	t.Setenv(ServerURLVariable, "")
	assert.Equal(t, defaultServerURL, (&Job{}).baseURL())
}
