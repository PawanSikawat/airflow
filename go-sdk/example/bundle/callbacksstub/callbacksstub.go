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

// Package callbacksstub holds the task handlers of go_callbacks_stub, a Python Dag whose stub
// tasks run Go: one succeeds and one fails.
package callbacksstub

import (
	"errors"

	"github.com/apache/airflow/go-sdk/airflow"
)

// Ok returns a value, so that the test reads it as the XCom of the task.
func Ok(airflow.Context) (string, error) { return "stub ok", nil }

// Fail fails on purpose, which fails the Dag run that the Dag's own callback is called for.
func Fail(airflow.Context) error { return errors.New("stub_fail failed on purpose") }
