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

// Package loopstub holds the task handlers of a Python Dag's loop body: the Python side declares
// the loop and its gate, and the handlers read their iteration from actx.Loop().
package loopstub

import "github.com/apache/airflow/go-sdk/airflow"

// Improve adds the iteration to the previous iteration's result, which is 0 in the first.
func Improve(actx airflow.Context) (int, error) {
	loop, err := actx.Loop()
	if err != nil {
		return 0, err
	}
	previous := 0
	if err := loop.UnmarshalPrevious(&previous); err != nil {
		return 0, err
	}
	return previous + loop.Index, nil
}

// Evaluate is the terminal task of the body, so its result is what the next iteration reads as
// the previous result.
func Evaluate(actx airflow.Context, estimate int) (int, error) {
	return estimate * 10, nil
}
