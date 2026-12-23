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
	t.Run("returns the client's error, wrapped", func(t *testing.T) {
		sendErr := errors.New("supervisor said no")
		actx := NewContext(context.Background(), logger, &dagRunClient{err: sendErr}, ti, dagRun)

		got, err := GetPreviousSuccessfulDagRun(actx)

		assert.Nil(t, got)
		assert.ErrorIs(t, err, sendErr)
		assert.EqualError(t, err, "airflow.GetPreviousSuccessfulDagRun: supervisor said no")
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
