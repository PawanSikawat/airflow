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
	"errors"
	"fmt"

	"github.com/apache/airflow/go-sdk/sdk"
)

// PreviousSuccessfulDagRun is the most recent earlier run of the same Dag that succeeded.
// See [sdk.PreviousSuccessfulDagRun].
type PreviousSuccessfulDagRun = sdk.PreviousSuccessfulDagRun

// GetPreviousSuccessfulDagRun returns the previous successful run of the Dag of actx's task, as
// Python's prev_start_date_success, prev_end_date_success, prev_data_interval_start_success and
// prev_data_interval_end_success give it. It is the run of the same Dag with the latest logical
// date before this run's whose state is success, of any run type. Airflow skips a run in any other
// state.
//
// It returns nil, nil when there is no such run: for a first run, for a Dag run without a logical
// date, and when no earlier run succeeded. Each call asks Airflow again.
//
// A client that cannot read it, such as a test double, gets an error and not nil, because nil would
// say there is no previous run. Server and transport failures are returned as the
// [github.com/apache/airflow/go-sdk/pkg/execution.APIError] they arrive as.
func GetPreviousSuccessfulDagRun(actx Context) (*PreviousSuccessfulDagRun, error) {
	reader, ok := actx.Client().(sdk.DagRunClient)
	if !ok {
		return nil, errors.New(
			"airflow.GetPreviousSuccessfulDagRun: this client cannot read the previous successful Dag run",
		)
	}
	prev, err := reader.GetPreviousSuccessfulDagRun(actx)
	if err != nil {
		return nil, fmt.Errorf("airflow.GetPreviousSuccessfulDagRun: %w", err)
	}
	return prev, nil
}
