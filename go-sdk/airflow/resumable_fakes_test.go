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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/jsonvalue"
	"github.com/apache/airflow/go-sdk/sdk"
)

// testDeadline bounds every try of the resumable tests, so that a bug fails the test fast instead
// of hanging it.
const testDeadline = 10 * time.Second

// storeCall is one call that a try made on the task state store.
type storeCall struct {
	op      string // "get" or "set"
	key     string
	value   any // the encoded value of a set
	options int // how many SetOptions a set got
}

// memStore is an in-memory sdk.TaskStateStore that keeps every call and persists across the tries
// of a test, as the store of a task instance does. It stores values as the real client does: encoded
// as encoding/json writes them, with numbers resolved, and it hands out a copy on every read.
type memStore struct {
	sdk.TaskStateStore // the methods that a test does not use panic

	mu    sync.Mutex
	data  map[string]any
	calls []storeCall

	// before runs ahead of every call, outside the lock, with the call about to be made. It returns
	// the error for the call to return, or ends the goroutine with crash to model a process that
	// dies there.
	before func(call storeCall) error
}

func newMemStore() *memStore { return &memStore{data: map[string]any{}} }

// crash ends the calling goroutine at once, as a process that is killed does: no deferred recover
// sees it, and nothing after it runs.
func crash() { runtime.Goexit() }

func (s *memStore) record(call storeCall) error {
	if s.before != nil {
		if err := s.before(call); err != nil {
			s.mu.Lock()
			s.calls = append(s.calls, call)
			s.mu.Unlock()
			return err
		}
	}
	s.mu.Lock()
	s.calls = append(s.calls, call)
	s.mu.Unlock()
	return nil
}

// encoded returns value as the real client sends it, and whether that is null.
func encoded(value any) (any, bool, error) {
	blob, err := json.Marshal(value)
	if err != nil {
		return nil, false, err
	}
	dec := json.NewDecoder(bytes.NewReader(blob))
	dec.UseNumber()
	var decoded any
	if err := dec.Decode(&decoded); err != nil {
		return nil, false, err
	}
	decoded, err = jsonvalue.ResolveNumbersOf(decoded, value, "value")
	return decoded, decoded == nil, err
}

func (s *memStore) Get(ctx context.Context, key string) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := s.record(storeCall{op: "get", key: key}); err != nil {
		return nil, err
	}
	s.mu.Lock()
	value, ok := s.data[key]
	s.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("%w: %s", sdk.TaskStateNotFound, key)
	}
	copied, _, err := encoded(value)
	return copied, err
}

func (s *memStore) UnmarshalJSONValue(ctx context.Context, key string, pointer any) error {
	value, err := s.Get(ctx, key)
	if err != nil {
		return err
	}
	blob, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return json.Unmarshal(blob, pointer)
}

func (s *memStore) Set(ctx context.Context, key string, value any, opts ...sdk.SetOption) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	stored, isNull, err := encoded(value)
	if err != nil {
		return fmt.Errorf("cannot set task state key %q: %w", key, err)
	}
	if isNull {
		return fmt.Errorf("cannot set task state key %q: value must not be nil", key)
	}
	if err := s.record(storeCall{op: "set", key: key, value: stored, options: len(opts)}); err != nil {
		return err
	}
	s.mu.Lock()
	s.data[key] = stored
	s.mu.Unlock()
	return nil
}

// stored returns a copy of what the store holds under key, and whether it holds anything.
func (s *memStore) stored(key string) (any, bool) {
	s.mu.Lock()
	value, ok := s.data[key]
	s.mu.Unlock()
	if !ok {
		return nil, false
	}
	copied, _, err := encoded(value)
	if err != nil {
		panic(err)
	}
	return copied, true
}

// put stores value as a worker of an earlier try would have.
func (s *memStore) put(key string, value any) {
	stored, _, err := encoded(value)
	if err != nil {
		panic(err)
	}
	s.mu.Lock()
	s.data[key] = stored
	s.mu.Unlock()
}

// callsOn returns the calls made on key.
func (s *memStore) callsOn(key string) []storeCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	var calls []storeCall
	for _, call := range s.calls {
		if call.key == key {
			calls = append(calls, call)
		}
	}
	return calls
}

// allCalls returns every call.
func (s *memStore) allCalls() []storeCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]storeCall(nil), s.calls...)
}

// resumableClient is the client of a test task: it gives out the store and nothing else.
type resumableClient struct {
	sdk.Client

	store sdk.TaskStateStore
}

func (c resumableClient) TaskStateStore() sdk.TaskStateStore { return c.store }

// logSink collects the structured records of a logger.
type logSink struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logSink) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *logSink) logger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(l, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// records returns every record that was logged, in order.
func (l *logSink) records(t *testing.T) []map[string]any {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	var records []map[string]any
	for _, line := range bytes.Split(bytes.TrimSpace(l.buf.Bytes()), []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		var record map[string]any
		require.NoError(t, json.Unmarshal(line, &record))
		records = append(records, record)
	}
	return records
}

// messages returns the message of every record, in order.
func (l *logSink) messages(t *testing.T) []string {
	t.Helper()
	var messages []string
	for _, record := range l.records(t) {
		messages = append(messages, record["msg"].(string))
	}
	return messages
}

// with returns the records whose message is msg.
func (l *logSink) with(t *testing.T, msg string) []map[string]any {
	t.Helper()
	var found []map[string]any
	for _, record := range l.records(t) {
		if record["msg"] == msg {
			found = append(found, record)
		}
	}
	return found
}

// resumableTry is one try of a task: the context it runs under and what it logged.
type resumableTry struct {
	actx Context
	logs *logSink
	// sleeps are the waits that the try asked for, which the test does not wait for.
	sleeps []time.Duration
}

// newResumableTry builds the context of try number try over store. Its context ends at
// testDeadline, so a hung call fails the test.
func newResumableTry(t *testing.T, store sdk.TaskStateStore, try int) *resumableTry {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), testDeadline)
	t.Cleanup(cancel)
	return newResumableTryIn(ctx, store, try)
}

func newResumableTryIn(ctx context.Context, store sdk.TaskStateStore, try int) *resumableTry {
	logs := &logSink{}
	actx := NewContext(
		ctx,
		logs.logger(),
		resumableClient{store: store},
		TaskInstance{DagID: "d", RunID: "r", TaskID: "t", TryNumber: try},
		DagRun{DagID: "d", RunID: "r"},
	)
	return &resumableTry{actx: actx, logs: logs}
}

// tryResult is what a try returned, or that the process died in it.
type tryResult struct {
	value   any
	err     error
	crashed bool
}

// runTry runs fn in a goroutine of its own, so that a hook can end it with crash, and fails the
// test when it takes longer than testDeadline.
func runTry(t *testing.T, fn func() (any, error)) tryResult {
	t.Helper()
	var result tryResult
	done := make(chan struct{})
	go func() {
		defer close(done)
		result.crashed = true
		result.value, result.err = fn()
		result.crashed = false
	}()
	select {
	case <-done:
	case <-time.After(testDeadline):
		t.Fatalf("the try did not end in %s", testDeadline)
	}
	return result
}

// Job statuses of the fake external system.
const (
	statusRunning = "RUNNING"
	statusDone    = "DONE"
	statusFailed  = "FAILED"
)

// externalJob is a job of the fake external system.
type externalJob struct {
	status string
}

// fakeJob is a ResumableJob over a fake external system that counts what it is asked. It
// is not safe for concurrent use, as ResumableJob does not need to be.
type fakeJob[ID any] struct {
	// mint returns the ID of the n-th job, counting from 1.
	mint func(n int) ID

	jobs         map[string]*externalJob // by the JSON of the ID
	submits      int
	statusReads  []ID
	polled       []ID
	resulted     []ID
	submitHook   func() // runs inside SubmitJob before the job exists
	acceptedHook func() // runs inside SubmitJob after the job exists, before the ID is returned
	pollHook     func(id ID) error
	resultHook   func(id ID)
	statusHook   func(read int, id ID) (string, error)
	active       func(status string) bool
	succeeded    func(status string) bool
}

func newFakeJob[ID any](mint func(n int) ID) *fakeJob[ID] {
	return &fakeJob[ID]{mint: mint, jobs: map[string]*externalJob{}}
}

func keyOf[ID any](id ID) string {
	blob, err := json.Marshal(id)
	if err != nil {
		panic(err)
	}
	return string(blob)
}

// seed adds a job that an earlier try started, in status, and returns its ID.
func (j *fakeJob[ID]) seed(status string) ID {
	id := j.mint(len(j.jobs) + 1)
	j.jobs[keyOf(id)] = &externalJob{status: status}
	return id
}

// jobCount is how many jobs the external system holds.
func (j *fakeJob[ID]) jobCount() int { return len(j.jobs) }

func (j *fakeJob[ID]) SubmitJob(Context) (ID, error) {
	if j.submitHook != nil {
		j.submitHook()
	}
	j.submits++
	id := j.mint(len(j.jobs) + 1)
	j.jobs[keyOf(id)] = &externalJob{status: statusRunning}
	if j.acceptedHook != nil {
		j.acceptedHook()
	}
	return id, nil
}

func (j *fakeJob[ID]) JobStatus(_ Context, id ID) (string, error) {
	j.statusReads = append(j.statusReads, id)
	if j.statusHook != nil {
		return j.statusHook(len(j.statusReads), id)
	}
	job, ok := j.jobs[keyOf(id)]
	if !ok {
		return "", errors.New("no such job")
	}
	return job.status, nil
}

func (j *fakeJob[ID]) IsJobActive(status string) bool {
	if j.active != nil {
		return j.active(status)
	}
	return status == statusRunning
}

func (j *fakeJob[ID]) IsJobSucceeded(status string) bool {
	if j.succeeded != nil {
		return j.succeeded(status)
	}
	return status == statusDone
}

func (j *fakeJob[ID]) PollUntilComplete(_ Context, id ID) error {
	j.polled = append(j.polled, id)
	if j.pollHook != nil {
		if err := j.pollHook(id); err != nil {
			return err
		}
	}
	if job, ok := j.jobs[keyOf(id)]; ok {
		job.status = statusDone
	}
	return nil
}

func (j *fakeJob[ID]) JobResult(_ Context, id ID) (any, error) {
	j.resulted = append(j.resulted, id)
	if j.resultHook != nil {
		j.resultHook(id)
	}
	return "result-" + keyOf(id), nil
}

// stringJobs mints the IDs job-1, job-2 and so on.
func stringJobs() *fakeJob[string] {
	return newFakeJob(func(n int) string { return fmt.Sprintf("job-%d", n) })
}
