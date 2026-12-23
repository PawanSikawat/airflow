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

package airflow_test

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/sdk"
)

// The examples of Go ADR-0020 call ExecuteResumable without naming the ID type: it is inferred from
// the methods of the job. These types are the shapes an author writes.

// valueJob has value receivers.
type valueJob struct{}

func (valueJob) SubmitJob(airflow.Context) (string, error)         { return "v-1", nil }
func (valueJob) JobStatus(airflow.Context, string) (string, error) { return "DONE", nil }
func (valueJob) IsJobActive(string) bool                           { return false }
func (valueJob) IsJobSucceeded(s string) bool                      { return s == "DONE" }
func (valueJob) PollUntilComplete(airflow.Context, string) error   { return nil }
func (valueJob) JobResult(_ airflow.Context, id string) (any, error) {
	return "done " + id, nil
}

// pointerJob has pointer receivers and keeps state.
type pointerJob struct{ submitted int }

func (j *pointerJob) SubmitJob(airflow.Context) (int, error) { j.submitted++; return 7, nil }
func (*pointerJob) JobStatus(airflow.Context, int) (string, error) {
	return "DONE", nil
}
func (*pointerJob) IsJobActive(string) bool                      { return false }
func (*pointerJob) IsJobSucceeded(s string) bool                 { return s == "DONE" }
func (*pointerJob) PollUntilComplete(airflow.Context, int) error { return nil }
func (*pointerJob) JobResult(_ airflow.Context, id int) (any, error) {
	return id * 2, nil
}

// embeddedJob gets all its methods from an embedded struct.
type embeddedJob struct{ valueJob }

// idJob has an ID type that only some of its methods mention.
type idJob struct{}

type ticket struct {
	Number int `json:"number"`
}

func (idJob) SubmitJob(airflow.Context) (ticket, error)         { return ticket{3}, nil }
func (idJob) JobStatus(airflow.Context, ticket) (string, error) { return "RUNNING", nil }
func (idJob) IsJobActive(s string) bool                         { return s == "RUNNING" }
func (idJob) IsJobSucceeded(string) bool                        { return false }
func (idJob) PollUntilComplete(airflow.Context, ticket) error   { return nil }
func (idJob) JobResult(airflow.Context, ticket) (any, error)    { return "ok", nil }

// inferenceDeadline bounds the context of the tests below.
const inferenceDeadline = 10 * time.Second

type inferenceClient struct {
	sdk.Client

	store sdk.TaskStateStore
}

func (c inferenceClient) TaskStateStore() sdk.TaskStateStore { return c.store }

// notDurableContext is the context of a task whose helper touches no store.
func notDurableContext(t *testing.T) airflow.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), inferenceDeadline)
	t.Cleanup(cancel)
	return airflow.NewContext(
		ctx,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		inferenceClient{},
		airflow.TaskInstance{DagID: "d", RunID: "r", TaskID: "t", TryNumber: 1},
		airflow.DagRun{DagID: "d", RunID: "r"},
	)
}

func TestExecuteResumableInfersTheIDTypeFromTheJob(t *testing.T) {
	actx := notDurableContext(t)

	byValue, err := airflow.ExecuteResumable(actx, valueJob{}, airflow.NotDurable())
	require.NoError(t, err)
	assert.Equal(t, "done v-1", byValue)

	pointer := &pointerJob{}
	byPointer, err := airflow.ExecuteResumable(actx, pointer, airflow.NotDurable())
	require.NoError(t, err)
	assert.Equal(t, 14, byPointer)
	assert.Equal(t, 1, pointer.submitted)

	embedded, err := airflow.ExecuteResumable(actx, embeddedJob{}, airflow.NotDurable())
	require.NoError(t, err)
	assert.Equal(t, "done v-1", embedded)

	partial, err := airflow.ExecuteResumable(
		actx, idJob{}, airflow.NotDurable(), airflow.ExternalIDKey("ticket"),
	)
	require.NoError(t, err)
	assert.Equal(t, "ok", partial)
}

// The variable assignments make the compiler check that the types satisfy the interface of their ID.
var (
	_ airflow.ResumableJob[string] = valueJob{}
	_ airflow.ResumableJob[int]    = (*pointerJob)(nil)
	_ airflow.ResumableJob[string] = embeddedJob{}
	_ airflow.ResumableJob[ticket] = idJob{}
)
