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

package execution

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/internal/contexttest"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
)

// TestTheRunnerGivesASensorTheEnvironmentOfTheProcess pins that the default timeout of a sensor that
// sets none comes from AIRFLOW__SENSORS__DEFAULT_TIMEOUT through the SensorRun that RunTask builds.
func TestTheRunnerGivesASensorTheEnvironmentOfTheProcess(t *testing.T) {
	t.Setenv("AIRFLOW__SENSORS__DEFAULT_TIMEOUT", "0")
	// A zero timeout fails the first poke that is not done. Without it the sensor would sleep its
	// default 60 seconds, so the deadline turns that into a failure within seconds.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	task, err := bundle.NewPositionalSensorFunction(func(contexttest.Context) (bool, error) {
		time.Sleep(time.Millisecond)
		return false, nil
	})
	require.NoError(t, err)
	details := newStartupDetails("task")
	details.TIContext.ShouldRetry = true

	result := RunTask(
		ctx,
		testBundle{"test_dag": testDag{"task": task}},
		details,
		(&lifecycleSupervisor{}).comm(t),
		(&logRecorder{}).logger(),
	)

	assertTaskState(t, result, genmodels.TaskStateStateFailed)
}
