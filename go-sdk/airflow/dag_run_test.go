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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/sdk"
)

// dagRunClient is an sdk.Client that can also read the previous successful Dag run.
type dagRunClient struct {
	fakeClient
	prev *sdk.PreviousSuccessfulDagRun
	err  error
	ctxs []context.Context
	// notes is every note UpdateDagRunNote was given, in order.
	notes []string
}

func (c *dagRunClient) UpdateDagRunNote(ctx context.Context, note string) error {
	c.ctxs = append(c.ctxs, ctx)
	c.notes = append(c.notes, note)
	return c.err
}

func (c *dagRunClient) GetPreviousSuccessfulDagRun(
	ctx context.Context,
) (*sdk.PreviousSuccessfulDagRun, error) {
	c.ctxs = append(c.ctxs, ctx)
	return c.prev, c.err
}

func TestGetPreviousSuccessfulDagRun(t *testing.T) {
	logger, _, ti, dagRun := testValues()
	start := time.Date(2026, 12, 1, 8, 30, 0, 0, time.UTC)

	t.Run("returns what the client returns", func(t *testing.T) {
		want := &PreviousSuccessfulDagRun{DataIntervalStart: &start, StartDate: &start}
		client := &dagRunClient{prev: want}
		actx := NewContext(context.Background(), logger, client, ti, dagRun)

		got, err := GetPreviousSuccessfulDagRun(actx)

		require.NoError(t, err)
		assert.Same(t, want, got)
		require.Len(t, client.ctxs, 1)
		assert.Equal(t, actx, client.ctxs[0], "the call must carry the task's context")
	})
	t.Run("nil, nil when there is no previous run", func(t *testing.T) {
		actx := NewContext(context.Background(), logger, &dagRunClient{}, ti, dagRun)

		got, err := GetPreviousSuccessfulDagRun(actx)

		require.NoError(t, err)
		assert.Nil(t, got)
	})
	t.Run("returns the client's error unchanged", func(t *testing.T) {
		sendErr := errors.New("supervisor said no")
		actx := NewContext(context.Background(), logger, &dagRunClient{err: sendErr}, ti, dagRun)

		got, err := GetPreviousSuccessfulDagRun(actx)

		assert.Nil(t, got)
		assert.Same(t, sendErr, err, "the client's error is returned unchanged")
	})
	t.Run("a client that cannot read it is an error, not a missing run", func(t *testing.T) {
		actx := NewContext(context.Background(), logger, &fakeClient{}, ti, dagRun)

		got, err := GetPreviousSuccessfulDagRun(actx)

		assert.Nil(t, got)
		assert.EqualError(
			t,
			err,
			"airflow.GetPreviousSuccessfulDagRun: this client cannot read the previous successful Dag run",
		)
	})
}

func TestPreviousSuccessfulDagRunIsTheSdkType(t *testing.T) {
	var _ sdk.PreviousSuccessfulDagRun = PreviousSuccessfulDagRun{}
}

func TestUpdateDagRunNote(t *testing.T) {
	logger, _, ti, dagRun := testValues()

	t.Run("sends the note through the client, with the task's context", func(t *testing.T) {
		client := &dagRunClient{}
		actx := NewContext(context.Background(), logger, client, ti, dagRun)

		require.NoError(t, UpdateDagRunNote(actx, "loaded 3 rows"))

		assert.Equal(t, []string{"loaded 3 rows"}, client.notes)
		require.Len(t, client.ctxs, 1)
		assert.Equal(t, actx, client.ctxs[0])
	})
	t.Run("an empty note is passed on, to remove the note", func(t *testing.T) {
		client := &dagRunClient{}
		actx := NewContext(context.Background(), logger, client, ti, dagRun)

		require.NoError(t, UpdateDagRunNote(actx, ""))

		assert.Equal(t, []string{""}, client.notes)
	})
	t.Run("returns the client's error unchanged", func(t *testing.T) {
		sendErr := errors.New("the note has 1001 characters")
		actx := NewContext(context.Background(), logger, &dagRunClient{err: sendErr}, ti, dagRun)

		assert.Same(t, sendErr, UpdateDagRunNote(actx, "x"))
	})
	t.Run("a client that cannot update it is an error", func(t *testing.T) {
		actx := NewContext(context.Background(), logger, &fakeClient{}, ti, dagRun)

		assert.EqualError(t, UpdateDagRunNote(actx, "x"),
			"airflow.UpdateDagRunNote: this client cannot update the Dag run note")
	})
}
