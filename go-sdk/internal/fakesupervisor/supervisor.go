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

// Package fakesupervisor is a supervisor for tests of packages that import pkg/execution: it
// answers the requests of a running task over the comm protocol and keeps them in order.
package fakesupervisor

import (
	"encoding/binary"
	"io"
	"log/slog"
	"sync"
	"testing"

	"github.com/vmihailenco/msgpack/v5"

	"github.com/apache/airflow/go-sdk/pkg/execution"
)

// Supervisor keeps the requests of a task.
type Supervisor struct {
	mu       sync.Mutex
	requests []map[string]any
	// Reply returns the body of the response to a request, or the body of an ErrorResponse. When
	// it is nil, or returns two nils, the response is empty.
	Reply func(request map[string]any) (body, errBody map[string]any)
}

// Comm starts the supervisor and returns the comm that a task runs against.
func (s *Supervisor) Comm(t *testing.T) *execution.CoordinatorComm {
	t.Helper()
	reqR, reqW := io.Pipe()
	respR, respW := io.Pipe()
	t.Cleanup(func() {
		reqR.Close()
		reqW.Close()
		respR.Close()
		respW.Close()
	})
	go func() {
		for {
			prefix := make([]byte, 4)
			if _, err := io.ReadFull(reqR, prefix); err != nil {
				return
			}
			payload := make([]byte, binary.BigEndian.Uint32(prefix))
			if _, err := io.ReadFull(reqR, payload); err != nil {
				return
			}
			var frame struct {
				_msgpack struct{} `msgpack:",as_array"`
				ID       int64
				Body     map[string]any
			}
			if err := msgpack.Unmarshal(payload, &frame); err != nil {
				return
			}
			s.mu.Lock()
			s.requests = append(s.requests, frame.Body)
			s.mu.Unlock()
			var body, errBody map[string]any
			if s.Reply != nil {
				body, errBody = s.Reply(frame.Body)
			}
			response, err := msgpack.Marshal([]any{frame.ID, body, errBody})
			if err != nil {
				return
			}
			out := make([]byte, 4+len(response))
			binary.BigEndian.PutUint32(out, uint32(len(response)))
			copy(out[4:], response)
			if _, err := respW.Write(out); err != nil {
				return
			}
		}
	}()
	return execution.NewCoordinatorComm(respR, reqW, slog.New(slog.DiscardHandler))
}

// Requests returns the requests that the task sent, in order.
func (s *Supervisor) Requests() []map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]map[string]any(nil), s.requests...)
}
