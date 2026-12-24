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
	"reflect"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
)

// A field that a later change adds to TaskSpec has to be put in a class of python_operator.go, or
// a Dag could set it on an operator that Python implements and see it ignored.
func TestEveryTaskSpecFieldIsInOneClassOfAPythonOperator(t *testing.T) {
	var fields []string
	for i := range reflect.TypeFor[TaskSpec]().NumField() {
		fields = append(fields, reflect.TypeFor[TaskSpec]().Field(i).Name)
	}
	classified := pythonSpecFields()

	counts := map[string]int{}
	for _, name := range classified {
		counts[name]++
	}
	var inTwo, inNone, unknown []string
	for name, n := range counts {
		if n > 1 {
			inTwo = append(inTwo, name)
		}
		if !slices.Contains(fields, name) {
			unknown = append(unknown, name)
		}
	}
	for _, name := range fields {
		if counts[name] == 0 {
			inNone = append(inNone, name)
		}
	}
	slices.Sort(inTwo)
	slices.Sort(inNone)
	slices.Sort(unknown)

	assert.Empty(t, inNone, "TaskSpec fields in no class of python_operator.go")
	assert.Empty(t, inTwo, "TaskSpec fields in two classes of python_operator.go")
	assert.Empty(t, unknown, "names in python_operator.go that TaskSpec has no field for")
}
