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

package main

import (
	"fmt"
	"time"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/provider"
)

// bashArgs are the arguments of Airflow's BashOperator that this example sets. The operator is
// implemented in Python: a nil constructor binds it, and a Python worker builds it from the class
// path and these arguments. The Templated field is a template field of the Python operator, so it
// takes a literal or the result of another task.
type bashArgs struct {
	BashCommand airflow.Templated[string] `airflow:"bash_command,required"`
	Env         map[string]string         `airflow:"env"`
	AppendEnv   *bool                     `airflow:"append_env"`
}

var newBash = provider.Define[bashArgs, any](
	provider.Meta{
		Module:    "airflow.providers.standard.operators.bash",
		ClassName: "BashOperator",
	},
	nil,
)

const bashClass = "airflow.providers.standard.operators.bash.BashOperator"

func makeCommand(airflow.Context) (string, error) { return "echo made-by-go", nil }

// describeOutput is a Go task that reads what a Python operator pushed.
func describeOutput(_ airflow.Context, output any) (string, error) {
	return fmt.Sprintf("Go read %q", output), nil
}

// newProvidersDag shows the operators of Airflow providers in a Go Dag, each run by a Python worker:
// one added by its class path with UseOperator, taking the result of a Go task and a time.Duration,
// one bound with provider.Define and a nil constructor, and a Go task that reads the result of the
// first. The Dag's queue routes to the Go coordinator, so these tasks keep the queue of their own.
func newProvidersDag() *airflow.DagRef {
	dag := airflow.Dag("go_native_providers", airflow.DagSpec{
		Queue: "golang",
		Tags:  []string{"go", "native"},
	})
	command := dag.Task(makeCommand)
	shell := dag.Task(airflow.UseOperator(bashClass, map[string]any{
		"bash_command":      command,
		"execution_timeout": 2 * time.Minute,
	}), airflow.TaskSpec{TaskID: "shell"})
	dag.Task(describeOutput, airflow.Inputs(shell))
	appendEnv := true
	dag.Task(newBash(bashArgs{
		BashCommand: airflow.Of(`echo "{{ ds }} $STAGE"`),
		Env:         map[string]string{"STAGE": "prod"},
		AppendEnv:   &appendEnv,
	}), airflow.TaskSpec{TaskID: "bound"})
	return dag
}

// newProvidersErrorsDag shows how a task of a Python operator fails: the operator itself fails and
// Airflow retries it, an operator that runs past its execution_timeout, and three tasks that the
// worker cannot build and fails without a retry.
func newProvidersErrorsDag() *airflow.DagRef {
	dag := airflow.Dag("go_native_providers_errors", airflow.DagSpec{
		Queue: "golang",
		Tags:  []string{"go", "native"},
	})
	command := dag.Task(makeCommand)
	second := time.Second
	dag.Task(newBash(bashArgs{BashCommand: airflow.Of("exit 3")}),
		airflow.TaskSpec{TaskID: "fails", Retries: 1, RetryDelay: &second})
	dag.Task(newBash(bashArgs{BashCommand: airflow.Of("sleep 60")}),
		airflow.TaskSpec{TaskID: "times_out", ExecutionTimeout: 3 * time.Second})
	dag.Task(
		airflow.UseOperator(
			bashClass,
			map[string]any{"bash_command": "true", "output_encoding": command},
		),
		airflow.TaskSpec{TaskID: "result_for_a_plain_argument", Retries: 1},
	)
	dag.Task(airflow.UseOperator("go_native.providers.NoSuchOperator", nil),
		airflow.TaskSpec{TaskID: "unknown_class", Retries: 1})
	dag.Task(airflow.UseOperator(bashClass, map[string]any{"no_such_argument": 1}),
		airflow.TaskSpec{TaskID: "unknown_argument", Retries: 1})
	return dag
}
