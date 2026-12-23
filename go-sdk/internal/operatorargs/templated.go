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

// Package operatorargs is the one walker over the argument struct of an operator: it reads the
// airflow tags, checks the struct, writes its arguments as the argument bindings of a serialized
// Dag, and fills a new struct from the bindings of a run. The airflow package re-exports Templated
// as airflow.Templated.
package operatorargs

import (
	"fmt"
	"reflect"
)

type templatedKind int

const (
	notSet templatedKind = iota
	literalKind
	resultKind
)

// Templated is an operator argument that Airflow renders before PreExecute. Make one with
// airflow.Of or airflow.ResultOf. The zero value is "not passed", and a required field must not
// be one.
type Templated[T any] struct {
	value T
	kind  templatedKind
	// ref and taskID name the task of a ResultOf. ref is the *airflow.TaskRef, which this package
	// cannot name.
	ref    any
	taskID string
}

// Of sets a literal. A string may hold a Jinja template.
func Of[T any](value T) Templated[T] { return Templated[T]{value: value, kind: literalKind} }

// ResultOf sets the return_value XCom of the task that ref and taskID name.
func ResultOf[T any](ref any, taskID string) Templated[T] {
	return Templated[T]{kind: resultKind, ref: ref, taskID: taskID}
}

// Value returns the value of the argument. Inside the operator it is the rendered value, or the
// value of the upstream task's result.
func (t Templated[T]) Value() T { return t.value }

// templatedField is what the walker needs from a Templated[T] of any T.
type templatedField interface {
	state() (kind templatedKind, value reflect.Value, ref any, taskID string)
	valueType() reflect.Type
	// assign sets the value, and marks the argument as passed.
	assign(value reflect.Value)
}

func (t *Templated[T]) state() (templatedKind, reflect.Value, any, string) {
	return t.kind, reflect.ValueOf(&t.value).Elem(), t.ref, t.taskID
}

func (*Templated[T]) valueType() reflect.Type { return reflect.TypeFor[T]() }

func (t *Templated[T]) assign(value reflect.Value) {
	t.value = value.Interface().(T)
	if t.kind == notSet {
		t.kind = literalKind
	}
}

// isTemplated reports whether t is some Templated[T].
func isTemplated(t reflect.Type) bool {
	_, ok := reflect.New(t).Interface().(templatedField)
	return ok
}

func describe(t reflect.Type) string { return fmt.Sprint(t) }
