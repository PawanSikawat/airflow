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
}
