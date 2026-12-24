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

package operatorargs

import (
	"reflect"

	"github.com/apache/airflow/go-sdk/internal/bundle"
)

// Task is an operator with its arguments: what provider.Define's function returns, and what
// DagRef.Task and TaskGroupRef.Task take as airflow.OperatorTask. Its methods are for the airflow
// package, which writes it into the Dag, and for the runtime, which runs it.
type Task interface {
	bundle.OperatorTask
	// Class returns the module and the class name of the operator's Python class.
	Class() (module, name string)
	// Schema describes the arguments of the operator.
	Schema() *Schema
	// Arguments returns what the call passed, in field order.
	Arguments() []Argument
	// ResultType is the type of the result, or nil when the operator returns none.
	ResultType() reflect.Type
	// PythonImplemented reports whether Python, or another SDK, runs the operator from its class
	// path and arguments, so no Go code runs it.
	PythonImplemented() bool
}

// SensorTask is implemented by a task of an operator that Python implements, to say that its class
// is a sensor. Airflow then holds a task of it that reschedules until its next poke, as it does for
// a Python sensor: the serialized task carries _is_sensor.
type SensorTask interface {
	Task
	// IsSensor reports whether the Python class is a sensor.
	IsSensor() bool
}

// ObjectStoragePathMessage is why an operator that Python implements cannot take an
// ObjectStoragePath: the worker passes a literal to the operator as it is, so the operator would get the
// dict that the path is written as.
const ObjectStoragePathMessage = "holds an airflow.ObjectStoragePath, which a Python worker passes to the " +
	"operator as a dict and not as a path; pass a string, such as the text of the path"

// objectStoragePathClassname is the class that the envelope of an ObjectStoragePath names.
const objectStoragePathClassname = "airflow.sdk.io.path.ObjectStoragePath"

// HoldsObjectStoragePath reports whether value, which is JSON as Encode writes it, holds the envelope
// of an ObjectStoragePath at any depth.
func HoldsObjectStoragePath(value any) bool {
	switch v := value.(type) {
	case map[string]any:
		if name, ok := v["__classname__"].(string); ok && name == objectStoragePathClassname {
			return true
		}
		for _, item := range v {
			if HoldsObjectStoragePath(item) {
				return true
			}
		}
	case []any:
		for _, item := range v {
			if HoldsObjectStoragePath(item) {
				return true
			}
		}
	}
	return false
}

// NotRunnableMessage is why a Go runtime cannot run an operator that Python implements.
func NotRunnableMessage(classPath string) string {
	return "operator " + classPath + " is implemented in Python, so a Python worker has to run it; " +
		"do not route its queue to a Go coordinator"
}
