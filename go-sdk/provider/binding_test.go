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
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/pkg/binding"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/provider"
)

func TestDefineWithANilConstructorBindsAnOperatorThatPythonImplements(t *testing.T) {
	binding := provider.Define[okArgs, any](meta, nil)

	task := binding(okArgs{A: airflow.Of("{{ ds }}")})

	assert.True(t, task.PythonImplemented())
	module, name := task.Class()
	assert.Equal(t, "m", module)
	assert.Equal(t, "Op", name)
	assert.Equal(t, []string{"a"}, task.Schema().TemplateFields())
	assert.Equal(t, "{{ ds }}", task.Arguments()[0].Value)
	assert.False(t, provider.Define(meta, newOK)(okArgs{A: airflow.Of("x")}).PythonImplemented())
}

func TestBindingStillChecksItsMetaAndItsArgumentStruct(t *testing.T) {
	assert.PanicsWithValue(t, "provider.Define: Meta.Module is empty", func() {
		provider.Define[okArgs, any](provider.Meta{ClassName: "Op"}, nil)
	})
	assert.PanicsWithValue(t, "provider.Define: Meta.ClassName is empty", func() {
		provider.Define[okArgs, any](provider.Meta{Module: "m"}, nil)
	})
	assert.PanicsWithValue(
		t,
		`provider.Define: noTag.A has no airflow tag; name its Python argument as airflow:"python_name[,required]"`,
		func() { provider.Define[noTag, any](meta, nil) },
	)
}

func TestAGoRuntimeThatReachesAPythonOperatorFailsTheTaskWithoutARetry(t *testing.T) {
	tasks := map[string]struct {
		task airflow.OperatorTask
		want string
	}{
		"a binding": {
			provider.Define[okArgs, any](meta, nil)(okArgs{A: airflow.Of("x")}),
			"operator m.Op is implemented in Python, so a Python worker has to run it; " +
				"do not route its queue to a Go coordinator",
		},
		"UseOperator": {
			airflow.UseOperator("airflow.providers.standard.operators.bash.BashOperator", nil),
			"operator airflow.providers.standard.operators.bash.BashOperator is implemented in Python, " +
				"so a Python worker has to run it; do not route its queue to a Go coordinator",
		},
	}
	for name, tt := range tasks {
		for _, shouldRetry := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/should_retry=%t", name, shouldRetry), func(t *testing.T) {
				got := run(t, tt.task, runOptions{
					shouldRetry: shouldRetry, kwargs: []genmodels.TaskArgBinding{literalBinding("a", "x")},
				})

				assertFailed(t, got.terminal, false)
				assert.Equal(t, []string{"resolve"}, got.steps)
				assert.Empty(t, got.requestTypes())
				var reasons []any
				for _, record := range got.log.records(t) {
					if record["msg"] == "Task failed" {
						reasons = append(reasons, record["error"])
					}
				}
				assert.Equal(t, []any{tt.want}, reasons)
			})
		}
	}
}

func TestExecutingAPythonOperatorTaskWithoutARuntimeReturnsTheSameFailure(t *testing.T) {
	for _, task := range []airflow.OperatorTask{
		provider.Define[okArgs, any](meta, nil)(okArgs{A: airflow.Of("x")}),
		airflow.UseOperator("a.B", nil),
	} {
		err := task.Execute(t.Context(), nil, []binding.Arg{}, bundle.NoExecutionTimeout)

		var failure *bundle.PermanentFailure
		require.ErrorAs(t, err, &failure)
		assert.Contains(t, failure.Message, "is implemented in Python")
	}
}
