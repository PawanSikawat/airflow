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

// Package sensorstub holds the body of a sensor for a stub task of a Python Dag.
package sensorstub

import (
	"errors"
	"time"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/sdk"
)

// ReadyKeyPrefix and the run_id of the Dag run name the Variable that tells WaitForReport the report
// is there, so each Dag run waits for its own.
const ReadyKeyPrefix = "go_sensors_stub_ready_"

func ptr[T any](v T) *T { return &v }

// poke is done once the Variable of the Dag run exists, with its value.
func poke(actx airflow.Context) (string, bool, error) {
	value, err := actx.Client().GetVariable(actx, ReadyKeyPrefix+actx.DagRun().RunID)
	if errors.Is(err, sdk.VariableNotFound) {
		return "", false, nil
	}
	return value, err == nil, err
}

// WaitForReport is the body of a stub task that sensors in reschedule mode: Airflow holds the task
// in up_for_reschedule between pokes, and the Python Dag declares nothing about it.
var WaitForReport = airflow.Sensor(poke, airflow.SensorSpec{
	Mode:         ptr(airflow.SensorModeReschedule),
	PokeInterval: ptr(5 * time.Second),
	Timeout:      ptr(5 * time.Minute),
})
