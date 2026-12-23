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
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestBundleSaysWhichTasksPushTheirReturnValue pins what the runtime reads to honour do_xcom_push:
// false only for a task of a Dag from airflow.Dag that sets it to false.
func TestBundleSaysWhichTasksPushTheirReturnValue(t *testing.T) {
	no, yes := false, true
	dag := Dag("dag")
	dag.Task(noop, TaskSpec{TaskID: "off", DoXComPush: &no})
	dag.Task(noop, TaskSpec{TaskID: "on", DoXComPush: &yes})
	dag.Task(noop, TaskSpec{TaskID: "unset"})
	b := Bundle()
	b.Register(dag, TaskHandler("py_dag", "stub", noop))
	source := coordinatorSource{&b.taskHandlers, &b.dags}

	tests := []struct {
		dagID, taskID string
		want          bool
	}{
		{"dag", "off", false},
		{"dag", "on", true},
		{"dag", "unset", true},
		{"dag", "missing", true},
		{"py_dag", "stub", true},
		{"missing", "off", true},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, source.PushesReturnValue(tt.dagID, tt.taskID),
			"%s.%s", tt.dagID, tt.taskID)
	}
}
