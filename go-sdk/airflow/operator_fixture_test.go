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
)

// TestWriteOperatorFixture writes the Dag of a task from provider.Define as the Airflow core tests
// load it: airflow-core/tests/unit/dag_processing/lang_sdk_fixtures/go_operator.json holds this
// test's output, and test_dagbag.py checks that Airflow loads it and marks its tasks as stubs. After
// a change to how an operator task is serialized, rewrite it from the repository root with
//
//	go -C go-sdk test ./airflow -count=1 -run '^TestWriteOperatorFixture$' -args \
//	  $PWD/airflow-core/tests/unit/dag_processing/lang_sdk_fixtures/go_operator.json
//
// A plain go test run passes no path, so the test skips.
func TestWriteOperatorFixture(t *testing.T) {
	args := flag.Args()
	if len(args) != 1 {
		t.Skip("pass the path of the fixture after -args")
	}
	dag := airflow.Dag("go_operator", airflow.DagSpec{Queue: "golang"})
	up := dag.Task(produce)
	dag.Task(newEcho(echoArgs{
		Text: airflow.ResultOf[string](
			up,
		), Wait: 1500 * time.Millisecond, Labels: map[string]string{"a": "{{ ds }}"},
		Since: &time.Time{},
	}), airflow.TaskSpec{TaskID: "echo"})
	dag.Task(newEcho(echoArgs{Text: airflow.Of("{{ ds }}"), Wait: time.Second}),
		airflow.TaskSpec{TaskID: "plain"}).After(up)
	airflow.Bundle().Register(dag)
	doc := airflow.SerializeDag(dag, "/bundles/app/operators", "operators")
	data, err := json.MarshalIndent(map[string]any{"go_operator": doc}, "", "  ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(args[0], append(data, '\n'), 0o644))
}
