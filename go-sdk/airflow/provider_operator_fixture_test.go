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
	"encoding/json"
	"flag"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/provider"
)

type bashArgs struct {
	BashCommand airflow.Templated[string] `airflow:"bash_command,required"`
	Env         map[string]string         `airflow:"env"`
	AppendEnv   *bool                     `airflow:"append_env"`
	Cwd         *string                   `airflow:"cwd"`
}

var bashOperator = provider.Define[bashArgs, any](
	provider.Meta{
		Module:    "airflow.providers.standard.operators.bash",
		ClassName: "BashOperator",
	},
	nil,
)

// TestWriteProviderOperatorFixture writes a Dag with an operator that Python implements, once from a
// binding and once from UseOperator, as the Airflow core tests load it:
// airflow-core/tests/unit/dag_processing/lang_sdk_fixtures/go_provider_operator.json holds this
// test's output. test_dagbag.py checks that Airflow loads it, and that a Python worker builds the
// operator from the arguments that it sends. After a change to how such a task is serialized,
// rewrite it from the repository root with
//
//	go -C go-sdk test ./airflow -count=1 -run '^TestWriteProviderOperatorFixture$' -args \
//	  $PWD/airflow-core/tests/unit/dag_processing/lang_sdk_fixtures/go_provider_operator.json
//
// A plain go test run passes no path, so the test skips.
func TestWriteProviderOperatorFixture(t *testing.T) {
	args := flag.Args()
	if len(args) != 1 {
		t.Skip("pass the path of the fixture after -args")
	}
	dag := airflow.Dag("go_provider_operator", airflow.DagSpec{Queue: "golang"})
	produce := dag.Task(produce)
	appendEnv := true
	dag.Task(bashOperator(bashArgs{
		BashCommand: airflow.ResultOf[string](produce), Env: map[string]string{"STAGE": "{{ ds }}"},
		AppendEnv: &appendEnv,
	}), airflow.TaskSpec{TaskID: "bound", Retries: 1, ExecutionTimeout: 90 * time.Second})
	dag.Task(airflow.UseOperator("airflow.providers.standard.operators.bash.BashOperator", map[string]any{
		"append_env": true, "bash_command": "echo {{ ds }}", "cwd": "/tmp",
	}), airflow.TaskSpec{TaskID: "shell"}).
		After(produce)
	airflow.Bundle().Register(dag)
	doc := airflow.SerializeDag(dag, "/bundles/app/providers", "providers")
	data, err := json.MarshalIndent(map[string]any{"go_provider_operator": doc}, "", "  ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(args[0], append(data, '\n'), 0o644))
}
