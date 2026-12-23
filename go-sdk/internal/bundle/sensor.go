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

package bundle

import (
	"context"
	"time"
)

// RescheduleRequest is the error that a sensor in reschedule mode returns when its poke is not
// done: the run ends with RescheduleTask, and Airflow runs the task again at At. It is Python's
// AirflowRescheduleException.
type RescheduleRequest struct {
	// At is the date from which Airflow may run the task again.
	At time.Time
}

func (r *RescheduleRequest) Error() string {
	return "the sensor asks to run again at " + r.At.UTC().Format(time.RFC3339Nano)
}

// SensorFailure is a sensor failure that Airflow does not retry: the sensor's own timeout, which is
// Python's AirflowSensorTimeout and ends the task as failed whatever retries it has, and a
// misconfiguration that would fail the same way on every try.
type SensorFailure struct {
	Message string
}

func (f *SensorFailure) Error() string { return f.Message }

// SensorRun is what a sensor needs of the run it is in: how often this try has rescheduled, and
// when it first did. It is not on sdk.TIRunContext, so a task cannot read the count, as ADR-0028
// decision 5 says.
type SensorRun struct {
	// RescheduleCount is ti_context.task_reschedule_count: the reschedules of this try.
	RescheduleCount int
	// FirstStart is ti_context.first_task_reschedule_start_date: the date of the try's first
	// reschedule, which Airflow's API server records. It is nil when the context has none.
	FirstStart *time.Time
	// FetchFirstStart asks the supervisor for that date, for a context that has a count and no
	// date. It returns nil when the supervisor has none.
	FetchFirstStart func(ctx context.Context) (*time.Time, error)
	// Getenv reads the environment, for AIRFLOW__SENSORS__DEFAULT_TIMEOUT. The runtime passes
	// os.Getenv. A nil Getenv reads nothing, so the default timeout is Python's.
	Getenv func(string) string
}

type sensorRunKey struct{}

// WithSensorRun returns a copy of ctx that carries run.
func WithSensorRun(ctx context.Context, run SensorRun) context.Context {
	return context.WithValue(ctx, sensorRunKey{}, run)
}

// SensorRunFrom returns the SensorRun that the runtime put in ctx.
func SensorRunFrom(ctx context.Context) (SensorRun, bool) {
	run, ok := ctx.Value(sensorRunKey{}).(SensorRun)
	return run, ok
}
