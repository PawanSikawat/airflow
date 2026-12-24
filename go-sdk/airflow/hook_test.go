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
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/sdk"
)

// connectionClient answers GetConnection from a table, and counts the reads.
type connectionClient struct {
	fakeClient
	reads atomic.Int64
	// connections is what each connection ID answers; an ID that is not in it is not found.
	connections map[string]sdk.Connection
	// failures is how many reads fail with fail before one succeeds.
	failures atomic.Int64
	fail     error
	// gate, when set, holds every read until it is closed, so concurrent callers overlap.
	gate chan struct{}
	ids  []string
	idMu sync.Mutex
}

func (c *connectionClient) GetConnection(
	ctx context.Context,
	connID string,
) (sdk.Connection, error) {
	c.reads.Add(1)
	c.idMu.Lock()
	c.ids = append(c.ids, connID)
	c.idMu.Unlock()
	if c.gate != nil {
		<-c.gate
	}
	if c.failures.Add(-1) >= 0 {
		return sdk.Connection{}, c.fail
	}
	conn, ok := c.connections[connID]
	if !ok {
		return sdk.Connection{}, fmt.Errorf("connection %q: %w", connID, sdk.ConnectionNotFound)
	}
	return conn, nil
}

func hookContext(t *testing.T, client sdk.Client) Context {
	t.Helper()
	logger, _, ti, dagRun := testValues()
	return NewContext(t.Context(), logger, client, ti, dagRun)
}

func newConnectionClient() *connectionClient {
	return &connectionClient{connections: map[string]sdk.Connection{
		"db": {
			ID: "db", Type: "postgres", Host: "db.local", Port: 5432,
			Login: ptr("user"), Password: ptr(""), Path: "main",
			Extra: map[string]any{
				"sslmode": "require",
				"nested":  map[string]any{"list": []any{"a", "b"}},
			},
		},
		"other": {ID: "other", Type: "http", Host: "other.local"},
	}}
}

func TestHookConnectionReadsOncePerHook(t *testing.T) {
	client := newConnectionClient()
	actx := hookContext(t, client)
	hook := &Hook{ConnID: "db", ConnTypes: []string{"postgres"}}

	first, err := hook.Connection(actx)
	require.NoError(t, err)
	second, err := hook.Connection(actx)
	require.NoError(t, err)

	assert.Equal(t, client.connections["db"], first)
	assert.Equal(t, first, second)
	assert.EqualValues(t, 1, client.reads.Load())
}

func TestHookConnectionReadsForTheHooksOwnConnectionID(t *testing.T) {
	client := newConnectionClient()
	actx := hookContext(t, client)
	a, b := &Hook{ConnID: "db"}, &Hook{ConnID: "other"}

	connA, errA := a.Connection(actx)
	connB, errB := b.Connection(actx)

	require.NoError(t, errA)
	require.NoError(t, errB)
	assert.Equal(t, "db", connA.ID)
	assert.Equal(t, "other", connB.ID)
	assert.Equal(t, []string{"db", "other"}, client.ids)
}

func TestHookConnectionDoesNotKeepAFailedRead(t *testing.T) {
	client := newConnectionClient()
	client.fail = errors.New("supervisor unreachable")
	client.failures.Store(2)
	actx := hookContext(t, client)
	hook := &Hook{ConnID: "db"}

	_, first := hook.Connection(actx)
	_, second := hook.Connection(actx)
	conn, third := hook.Connection(actx)
	_, fourth := hook.Connection(actx)

	assert.EqualError(t, first, "supervisor unreachable")
	assert.EqualError(t, second, "supervisor unreachable")
	require.NoError(t, third)
	require.NoError(t, fourth)
	assert.Equal(t, "db", conn.ID)
	assert.EqualValues(t, 3, client.reads.Load())
}

func TestHookConnectionErrorIsTheClientsOwn(t *testing.T) {
	client := newConnectionClient()
	hook := &Hook{ConnID: "missing"}

	conn, err := hook.Connection(hookContext(t, client))

	require.ErrorIs(t, err, sdk.ConnectionNotFound)
	assert.EqualError(t, err, `connection "missing": connection not found`)
	assert.Equal(t, sdk.Connection{}, conn)
}

func TestHookConnectionNeedsAConnID(t *testing.T) {
	client := newConnectionClient()
	hook := &Hook{}

	_, err := hook.Connection(hookContext(t, client))

	assert.EqualError(
		t,
		err,
		"airflow.Hook.Connection: ConnID is empty; set it when the hook is built",
	)
	assert.Zero(t, client.reads.Load())
}

func TestHookConnectionReadsAgainWhenTheConnIDChanges(t *testing.T) {
	client := newConnectionClient()
	actx := hookContext(t, client)
	hook := &Hook{ConnID: "db"}

	first, err := hook.Connection(actx)
	require.NoError(t, err)
	hook.ConnID = "other"
	second, err := hook.Connection(actx)
	require.NoError(t, err)
	hook.ConnID = "other"
	third, err := hook.Connection(actx)
	require.NoError(t, err)

	assert.Equal(t, "db", first.ID)
	assert.Equal(t, "other", second.ID)
	assert.Equal(t, second, third)
	assert.EqualValues(t, 2, client.reads.Load())
}

func TestHookConnectionKeepsANilLoginAndAnEmptyPassword(t *testing.T) {
	client := newConnectionClient()
	actx := hookContext(t, client)
	withLogin := &Hook{ConnID: "db"}
	without := &Hook{ConnID: "other"}

	for range 2 {
		a, err := withLogin.Connection(actx)
		require.NoError(t, err)
		require.NotNil(t, a.Login)
		require.NotNil(t, a.Password)
		assert.Equal(t, "user", *a.Login)
		assert.Equal(t, "", *a.Password)

		b, err := without.Connection(actx)
		require.NoError(t, err)
		assert.Nil(t, b.Login)
		assert.Nil(t, b.Password)
		assert.Nil(t, b.Extra)
	}
}

func TestHookConnectionReturnsACopyOfTheCachedConnection(t *testing.T) {
	client := newConnectionClient()
	actx := hookContext(t, client)
	hook := &Hook{ConnID: "db"}

	first, err := hook.Connection(actx)
	require.NoError(t, err)
	*first.Login = "changed"
	*first.Password = "changed"
	first.Extra["sslmode"] = "disable"
	first.Extra["nested"].(map[string]any)["list"].([]any)[0] = "changed"
	first.Extra["added"] = true
	second, err := hook.Connection(actx)
	require.NoError(t, err)

	assert.Equal(t, "user", *second.Login)
	assert.Equal(t, "", *second.Password)
	assert.Equal(t, map[string]any{
		"sslmode": "require", "nested": map[string]any{"list": []any{"a", "b"}},
	}, second.Extra)
	// A change to the copy of a later call does not reach the hook either.
	*second.Login = "changed again"
	second.Extra["nested"].(map[string]any)["list"].([]any)[1] = "changed again"
	third, err := hook.Connection(actx)
	require.NoError(t, err)
	assert.Equal(t, "user", *third.Login)
	assert.Equal(t, []any{"a", "b"}, third.Extra["nested"].(map[string]any)["list"])
	// The client's own value is not what the hook hands out either.
	assert.Equal(t, "user", *client.connections["db"].Login)
	assert.Equal(t, "require", client.connections["db"].Extra["sslmode"])
}

func TestHookConnectionIsSafeForConcurrentCallers(t *testing.T) {
	client := newConnectionClient()
	client.gate = make(chan struct{})
	actx := hookContext(t, client)
	hook := &Hook{ConnID: "db"}

	const callers = 16
	var wg sync.WaitGroup
	results := make([]sdk.Connection, callers)
	errs := make([]error, callers)
	for i := range callers {
		wg.Go(func() { results[i], errs[i] = hook.Connection(actx) })
	}
	close(client.gate)
	wg.Wait()

	for i := range callers {
		require.NoError(t, errs[i])
		assert.Equal(t, "db", results[i].ID)
	}
	assert.EqualValues(t, 1, client.reads.Load())
}

// dbHook is a hook as a provider writes it: it embeds Hook and implements ConnHook.
type dbHook struct{ Hook }

func (h *dbHook) Conn(actx Context) (string, error) {
	conn, err := h.Connection(actx)
	if err != nil {
		return "", err
	}
	return conn.GetURI().Host, nil
}

var _ ConnHook[string] = (*dbHook)(nil)

func TestAHookThatEmbedsHookImplementsConnHook(t *testing.T) {
	client := newConnectionClient()
	hook := &dbHook{Hook{ConnID: "db", ConnTypes: []string{"postgres"}}}

	host, err := hook.Conn(hookContext(t, client))

	require.NoError(t, err)
	assert.Equal(t, "db.local:5432", host)
	assert.Equal(t, []string{"postgres"}, hook.ConnTypes)
}
