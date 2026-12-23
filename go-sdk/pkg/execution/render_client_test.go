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

package execution

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func renderedResult(values map[string]any) map[string]any {
	return map[string]any{"type": "RenderedTemplateFieldsResult", "values": values}
}

func errorResponse(code string, detail map[string]any) map[string]any {
	body := map[string]any{"type": "ErrorResponse", "error": code}
	if detail != nil {
		body["detail"] = detail
	}
	return body
}

func TestRenderTemplateFieldsSendsTheValuesAndReturnsTheRenderedOnes(t *testing.T) {
	supervisor := &lifecycleSupervisor{
		reply: func(map[string]any) (map[string]any, map[string]any) {
			return renderedResult(
				map[string]any{"cmd": "echo 2026-12-23", "n": 3, "l": []any{"a"}},
			), nil
		},
	}
	client := NewCoordinatorClient(supervisor.comm(t), "ti")

	got, err := client.RenderTemplateFields(
		t.Context(), map[string]any{"cmd": "echo {{ ds }}", "n": 3, "l": []any{"a"}},
	)

	require.NoError(t, err)
	assert.Equal(t, map[string]any{"cmd": "echo 2026-12-23", "n": int64(3), "l": []any{"a"}}, got)
	sent := supervisor.sent()
	require.Len(t, sent, 1)
	assert.Equal(t, "RenderTemplateFields", sent[0]["type"])
	assert.Equal(t,
		map[string]any{"cmd": "echo {{ ds }}", "n": int8(3), "l": []any{"a"}}, sent[0]["values"])
}

func TestRenderTemplateFieldsErrors(t *testing.T) {
	tests := []struct {
		name  string
		reply func(map[string]any) (map[string]any, map[string]any)
		want  string
	}{
		{
			name: "the supervisor's message is the error",
			reply: func(map[string]any) (map[string]any, map[string]any) {
				return nil, errorResponse("GENERIC_ERROR", map[string]any{
					"message": "Template field 'cmd' failed to render: UndefinedError: 'nope' is undefined",
				})
			},
			want: "Template field 'cmd' failed to render: UndefinedError: 'nope' is undefined",
		},
		{
			name: "an error without a message",
			reply: func(map[string]any) (map[string]any, map[string]any) {
				return nil, errorResponse("GENERIC_ERROR", map[string]any{"status_code": 500})
			},
			want: "RenderTemplateFields failed: [GENERIC_ERROR] map[status_code:500]",
		},
		{
			name: "an error without a detail",
			reply: func(map[string]any) (map[string]any, map[string]any) {
				return nil, errorResponse("GENERIC_ERROR", nil)
			},
			want: "RenderTemplateFields failed: GENERIC_ERROR",
		},
		{
			name: "a reply of another type",
			reply: func(map[string]any) (map[string]any, map[string]any) {
				return map[string]any{"type": "OKResponse"}, nil
			},
			want: `RenderTemplateFields: unexpected response type "OKResponse"`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			supervisor := &lifecycleSupervisor{reply: tt.reply}
			client := NewCoordinatorClient(supervisor.comm(t), "ti")

			got, err := client.RenderTemplateFields(t.Context(), map[string]any{"cmd": "x"})

			assert.Nil(t, got)
			assert.EqualError(t, err, tt.want)
		})
	}
}

func TestRenderTemplateFieldsGivesUpAfterTheTimeout(t *testing.T) {
	saved := renderTimeout
	renderTimeout = 50 * time.Millisecond
	t.Cleanup(func() { renderTimeout = saved })
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	supervisor := &lifecycleSupervisor{
		reply: func(map[string]any) (map[string]any, map[string]any) {
			<-release
			return nil, nil
		},
	}
	client := NewCoordinatorClient(supervisor.comm(t), "ti")

	_, err := client.RenderTemplateFields(t.Context(), map[string]any{"cmd": "x"})

	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.ErrorContains(t, err, "RenderTemplateFields failed")
}

func TestRenderTemplateFieldsStopsWhenTheTaskContextIsCancelled(t *testing.T) {
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	supervisor := &lifecycleSupervisor{
		reply: func(map[string]any) (map[string]any, map[string]any) {
			<-release
			return nil, nil
		},
	}
	client := NewCoordinatorClient(supervisor.comm(t), "ti")
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(50*time.Millisecond, cancel)

	_, err := client.RenderTemplateFields(ctx, map[string]any{"cmd": "x"})

	require.ErrorIs(t, err, context.Canceled)
}

func TestRenderTemplateFieldsOnAClosedComm(t *testing.T) {
	supervisor := &lifecycleSupervisor{}
	comm := supervisor.comm(t)
	require.NoError(t, comm.SendFinal(1000, map[string]any{"type": "SucceedTask"}))
	client := NewCoordinatorClient(comm, "ti")

	_, err := client.RenderTemplateFields(t.Context(), map[string]any{"cmd": "x"})

	require.ErrorIs(t, err, ErrCommClosed)
	assert.ErrorContains(t, err, "RenderTemplateFields failed")
}

// TestTheRenderTimeoutCoversTheSidecarAndASupervisorThatStartsOne pins the 150 seconds: 60 for the
// sidecar to render, up to 60 for the supervisor to start one, and a margin.
func TestTheRenderTimeoutCoversTheSidecarAndASupervisorThatStartsOne(t *testing.T) {
	assert.Equal(t, 150*time.Second, renderTimeout)
}
