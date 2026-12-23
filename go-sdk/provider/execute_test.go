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

package provider_test

import (
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/internal/fakesupervisor"
	"github.com/apache/airflow/go-sdk/pkg/binding"
	"github.com/apache/airflow/go-sdk/pkg/execution"
	"github.com/apache/airflow/go-sdk/pkg/sdkcontext"
	"github.com/apache/airflow/go-sdk/sdk"
)

// TestAnOperatorTaskExecuteRunsTheSameStepsAsTheRuntime drives the Execute method of a plain Task:
// it binds, runs the hooks and pushes the result, through bundle.RunSteps.
func TestAnOperatorTaskExecuteRunsTheSameStepsAsTheRuntime(t *testing.T) {
	c := &calls{}
	task := defineHooked(c, "both", failures{})(hookedArgs{Text: airflow.Of("")})
	supervisor := &fakesupervisor.Supervisor{Reply: echoRender}
	client := execution.NewCoordinatorClient(supervisor.Comm(t), "ti")
	ti := sdk.TaskInstance{DagID: "dag", RunID: "run1", TaskID: "op"}
	ti.DagRun = &sdk.DagRun{DagID: "dag", RunID: "run1"}
	ctx := context.WithValue(
		context.Background(),
		sdkcontext.SdkClientContextKey,
		sdk.Client(client),
	)
	ctx = context.WithValue(
		ctx,
		sdkcontext.RuntimeContextKey,
		sdk.NewTIRunContext(ctx, ti, *ti.DagRun),
	)
	args := []binding.Arg{
		binding.LiteralArg{Kind: "literal", Name: "text", Value: "hello"},
		binding.LiteralArg{Kind: "literal", Name: "n", Value: 2},
	}

	err := task.Execute(ctx, slog.Default(), args, bundle.NoExecutionTimeout)

	require.NoError(t, err)
	assert.Equal(t, []string{"pre", "execute", "post"}, c.order)
	var pushed []any
	for _, request := range supervisor.Requests() {
		if request["type"] == "SetXCom" {
			pushed = append(pushed, request["value"])
		}
	}
	assert.Equal(t, []any{"result of hello"}, pushed)
}
