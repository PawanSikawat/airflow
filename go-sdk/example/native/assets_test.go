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

package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/airflow"
)

// The Dags are built with checked builders, so a mistake in one panics when it is built, and a
// registered Dag serialized with Airflow's own Python twin is what the end-to-end test compares.
func TestTheAssetsExampleDagsRegister(t *testing.T) {
	var dags []airflow.Registerable
	require.NotPanics(t, func() { dags = newAssetsDags() })

	assert.Len(t, dags, 7)
	assert.NotPanics(t, func() { airflow.Bundle().Register(dags...) })
}
