/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package contexttest

import (
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/apache/airflow/go-sdk/sdk"
)

// New builds the Context as airflow.NewContext does, so a test of the packages airflow imports
// sees what a task sees.
func TestNewKeepsOneTaskInstanceWithTheDagRunNestedInIt(t *testing.T) {
	logger := slog.Default()
	build := func(ti sdk.TaskInstance, dagRun sdk.DagRun) Context {
		return New(context.Background(), logger, nil, ti, dagRun)
	}
	dagRun := sdk.DagRun{DagID: "d", RunID: "r"}

	t.Run("the nested Dag run is dagRun", func(t *testing.T) {
		actx := build(sdk.TaskInstance{DagID: "d", RunID: "r", TaskID: "t"}, dagRun)

		assert.Equal(t, dagRun, actx.DagRun())
		assert.Equal(t, dagRun, *actx.TaskInstance().DagRun)
	})
	t.Run("writing to what TaskInstance returns changes nothing", func(t *testing.T) {
		actx := build(sdk.TaskInstance{TaskID: "t"}, dagRun)

		got := actx.TaskInstance()
		got.DagRun.RunID = "x"

		assert.Equal(t, dagRun, actx.DagRun())
		assert.Equal(t, "r", actx.TaskInstance().DagRun.RunID)
	})
	t.Run("a v1.0.0 caller whose ids disagree sees what it passed", func(t *testing.T) {
		v1 := sdk.TaskInstance{DagID: "a", RunID: "r1"}
		v1Run := sdk.DagRun{DagID: "b", RunID: "r2"}

		var actx Context
		assert.NotPanics(t, func() { actx = build(v1, v1Run) })

		assert.Equal(t, v1Run, actx.DagRun())
		assert.Equal(t, "a", actx.TaskInstance().DagID)
	})
	t.Run("a nested Dag run that differs from dagRun panics, naming the field", func(t *testing.T) {
		assert.PanicsWithValue(t,
			`contexttest.New: ti.DagRun.RunID "x" and dagRun.RunID "r" differ`,
			func() { build(sdk.TaskInstance{DagRun: &sdk.DagRun{DagID: "d", RunID: "x"}}, dagRun) },
		)
	})
	t.Run("a nested Dag run with a zero dagRun is used as it is", func(t *testing.T) {
		actx := build(sdk.TaskInstance{DagRun: &dagRun}, sdk.DagRun{})

		assert.Equal(t, dagRun, actx.DagRun())
	})
	t.Run("the zero Context reports zero values", func(t *testing.T) {
		assert.Equal(t, sdk.TaskInstance{}, Context{}.TaskInstance())
		assert.Equal(t, sdk.DagRun{}, Context{}.DagRun())
	})
}
