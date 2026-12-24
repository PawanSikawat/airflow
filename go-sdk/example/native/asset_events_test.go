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
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/sdk"
)

func TestTheAssetEventsExampleDagsRegister(t *testing.T) {
	var dags []airflow.Registerable
	require.NotPanics(t, func() { dags = newAssetEventsDags() })

	assert.Len(t, dags, 4)
	assert.NotPanics(t, func() { airflow.Bundle().Register(dags...) })
}

// The e2e helpers in airflow-e2e-tests compare these reports with what Airflow's REST API says about the
// same events, so the keys and the nulls are what e2e_test_utils/asset_events.py documents.
func TestTheReportsOfAnEventHaveTheShapeThatTheE2EHelpersCompare(t *testing.T) {
	at := time.Date(2026, 12, 24, 10, 30, 0, 123456000, time.FixedZone("x", 3600))
	index := -1
	event := sdk.AssetEvent{
		ID: 4, Timestamp: at, Extra: sdk.AssetExtra{"a": 1},
		Asset:       sdk.AssetInfo{Name: "n", URI: "u", Group: "g"},
		SourceDagID: "d", SourceTaskID: "t", SourceRunID: "r", SourceMapIndex: &index, PartitionKey: "p",
	}

	assert.Equal(t, map[string]any{
		"id": 4, "timestamp": "2026-12-24T09:30:00.123456Z", "extra": sdk.AssetExtra{"a": 1},
		"asset_name": "n", "asset_uri": "u", "asset_group": "g", "source_dag_id": "d",
		"source_task_id": "t", "source_run_id": "r", "source_map_index": -1, "partition_key": "p",
	}, describeEvent(&event))
	assert.Nil(t, describeEvent(nil))
	assert.Equal(t, []any{}, describeEvents(nil))

	bare := describeEvent(&sdk.AssetEvent{}).(map[string]any)
	for _, key := range []string{"timestamp", "source_dag_id", "source_task_id", "source_run_id", "source_map_index", "partition_key"} {
		assert.Nil(t, bare[key], key)
	}

	triggering := describeTriggering([]sdk.TriggeringAssetEvent{{
		Timestamp: at, Asset: sdk.AssetInfo{Name: "n", URI: "u"}, SourceAliases: []string{"x"},
	}})[0].(map[string]any)
	assert.Equal(t, []string{"x"}, triggering["source_aliases"])
	assert.Nil(t, triggering["asset_group"])
	assert.NotContains(t, triggering, "id")
	assert.Equal(t, []any{}, describeTriggering(nil))
}
