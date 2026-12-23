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
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSensorRunTravelsInTheContext(t *testing.T) {
	first := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	run := SensorRun{RescheduleCount: 3, FirstStart: &first}

	got, ok := SensorRunFrom(WithSensorRun(context.Background(), run))

	require.True(t, ok)
	assert.Equal(t, 3, got.RescheduleCount)
	assert.Equal(t, &first, got.FirstStart)
}

func TestSensorRunFromReportsAContextThatHasNone(t *testing.T) {
	_, ok := SensorRunFrom(context.Background())

	assert.False(t, ok)
}

func TestRescheduleRequestNamesTheTimeItAsksFor(t *testing.T) {
	at := time.Date(2026, 12, 23, 10, 0, 5, 123456000, time.UTC)

	err := fmt.Errorf("poke: %w", &RescheduleRequest{At: at})

	var request *RescheduleRequest
	require.True(t, errors.As(err, &request))
	assert.Equal(t, at, request.At)
	assert.Equal(t, "the sensor asks to run again at 2026-12-23T10:00:05.123456Z", request.Error())
}

func TestSensorFailureIsItsMessage(t *testing.T) {
	var err error = &SensorFailure{Message: "Sensor has timed out"}

	assert.EqualError(t, err, "Sensor has timed out")
}
