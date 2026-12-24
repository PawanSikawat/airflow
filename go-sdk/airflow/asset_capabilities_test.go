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

package airflow_test

import (
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/mapper"
	"github.com/apache/airflow/go-sdk/python"
	"github.com/apache/airflow/go-sdk/schedule"
)

// The manifest says what the SDK can do, so it is checked against what the SDK has.
type manifest struct {
	SupervisorSchemaVersion string                    `yaml:"supervisor_schema_version"`
	Capabilities            map[string]map[string]any `yaml:"capabilities"`
}

func readManifest(t *testing.T) manifest {
	t.Helper()
	raw, err := os.ReadFile("../capabilities.yaml")
	require.NoError(t, err)
	var m manifest
	require.NoError(t, yaml.Unmarshal(raw, &m))
	return m
}

func TestTheCapabilitiesThatAuthoringAndParsingMakeTrueAreDeclared(t *testing.T) {
	m := readManifest(t)
	for _, key := range []string{"timetable", "asset-definition", "asset-scheduling"} {
		capability := m.Capabilities[key]
		assert.Equal(t, true, capability["supported"], key)
		assert.Equal(t, "3.5.0", capability["since"], key)
		assert.Equal(t, "1.1.0", capability["sdk_version"], key)
	}
}

// A task's outlets are declared and sent to Airflow, and the runtime reports none when a task
// succeeds, so no task emits an event and the capabilities that need the runtime stay off.
func TestTheCapabilitiesThatNeedTheRuntimeAreNotDeclared(t *testing.T) {
	m := readManifest(t)
	for _, key := range []string{"asset-state-store", "asset-event-emit", "asset-event-read"} {
		assert.Equal(t, false, m.Capabilities[key]["supported"], key)
	}
	inletsAndOutlets := m.Capabilities["asset-inlets-outlets"]
	for _, mode := range []string{"dag-definition", "stub-task-handler"} {
		assert.Equal(t, false, inletsAndOutlets[mode].(map[string]any)["supported"], mode)
	}
}

func TestTheDeclaredSchemaVersionIsNotOlderThanTheOneThatAddsTheTaskAssets(t *testing.T) {
	assert.GreaterOrEqual(t, readManifest(t).SupervisorSchemaVersion, "2027-02-28")
}

// Each declared capability has the API it names. A reference to the function is a compile error
// when the function goes away.
func TestEachDeclaredCapabilityHasTheAPIItNames(t *testing.T) {
	for name, api := range map[string]any{
		"airflow.AllOf": airflow.AllOf, "airflow.AnyOf": airflow.AnyOf,
		"python.TimetableRef": python.TimetableRef, "python.PartitionMapperRef": python.PartitionMapperRef,
		"python.TriggerRef": python.TriggerRef,
		"schedule.Literal":  schedule.Literal, "schedule.Cron": schedule.Cron, "schedule.Asset": schedule.Asset,
		"schedule.AssetOrTime": schedule.AssetOrTime, "schedule.AssetAndTime": schedule.AssetAndTime,
		"schedule.PartitionedAsset": schedule.PartitionedAsset, "mapper.Rollup": mapper.Rollup,
	} {
		assert.NotNil(t, api, name)
	}
	var _ airflow.AssetLike = airflow.Asset{}
	var _ airflow.AssetLike = airflow.AssetRef{}
	var _ airflow.AssetLike = airflow.AssetAlias{}
	_ = airflow.AssetWatcher{}
}
