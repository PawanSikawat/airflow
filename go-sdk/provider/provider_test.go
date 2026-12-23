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
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/provider"
)

type okArgs struct {
	A airflow.Templated[string] `airflow:"a,required"`
}

type okOperator struct{}

func (okOperator) Execute(airflow.Context, okArgs) (string, error) { return "", nil }

func newOK() airflow.Operator[okArgs, string] { return okOperator{} }

var meta = provider.Meta{Module: "m", ClassName: "Op"}

type fnResult struct{}

func (fnResult) Execute(airflow.Context, okArgs) (func(), error) { return nil, nil }

type chanResult struct{}

func (chanResult) Execute(airflow.Context, okArgs) (chan int, error) { return nil, nil }

type notStruct struct{}

func (notStruct) Execute(airflow.Context, int) (string, error) { return "", nil }

type noTag struct{ A string }

type noTagOperator struct{}

func (noTagOperator) Execute(airflow.Context, noTag) (string, error) { return "", nil }

func TestDefinePanics(t *testing.T) {
	tests := []struct {
		name string
		call func()
		want string
	}{
		{
			"nil newOperator", func() { provider.Define[okArgs, string](meta, nil) },
			"provider.Define: newOperator is nil",
		},
		{
			"empty module", func() { provider.Define(provider.Meta{ClassName: "Op"}, newOK) },
			"provider.Define: Meta.Module is empty",
		},
		{
			"empty class name", func() { provider.Define(provider.Meta{Module: "m"}, newOK) },
			"provider.Define: Meta.ClassName is empty",
		},
		{"arguments that are not a struct", func() {
			provider.Define(meta, func() airflow.Operator[int, string] { return notStruct{} })
		}, "provider.Define: m.Op: the arguments type must be a struct, not int"},
		{"a field without a tag", func() {
			provider.Define(meta, func() airflow.Operator[noTag, string] { return noTagOperator{} })
		}, `provider.Define: noTag.A has no airflow tag; name its Python argument as airflow:"python_name[,required]"`},
		{"a func result", func() {
			provider.Define(meta, func() airflow.Operator[okArgs, func()] { return fnResult{} })
		}, "provider.Define: m.Op: the result type func() cannot be pushed as an XCom"},
		{"a chan result", func() {
			provider.Define(meta, func() airflow.Operator[okArgs, chan int] { return chanResult{} })
		}, "provider.Define: m.Op: the result type chan int cannot be pushed as an XCom"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.PanicsWithValue(t, tt.want, tt.call)
		})
	}
}

func TestDefineReturnsTasksThatShareNothing(t *testing.T) {
	task := provider.Define(meta, newOK)

	first := task(okArgs{A: airflow.Of("one")})
	second := task(okArgs{A: airflow.Of("two")})

	assert.Equal(t, "one", first.Arguments()[0].Value)
	assert.Equal(t, "two", second.Arguments()[0].Value)
	module, name := first.Class()
	assert.Equal(t, "m", module)
	assert.Equal(t, "Op", name)
}
