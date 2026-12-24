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

// A task that succeeds reports its outlets and the events its code records, so the capabilities that
// need only that are on.
func TestTheCapabilitiesThatTheRuntimeMakesTrueAreDeclared(t *testing.T) {
	m := readManifest(t)
	emit := m.Capabilities["asset-event-emit"]
	read := m.Capabilities["asset-event-read"]
	dagDefinition := m.Capabilities["asset-inlets-outlets"]["dag-definition"].(map[string]any)
	for name, capability := range map[string]map[string]any{
		"asset-event-emit":                         emit,
		"asset-event-read":                         read,
		"asset-inlets-outlets in a Dag definition": dagDefinition,
	} {
		assert.Equal(t, true, capability["supported"], name)
		assert.Equal(t, "3.5.0", capability["since"], name)
		assert.Equal(t, "1.1.0", capability["sdk_version"], name)
	}
}

func TestTheCapabilitiesThatNeedMoreThanThatAreNotDeclared(t *testing.T) {
	m := readManifest(t)
	for _, key := range []string{"asset-state-store"} {
		assert.Equal(t, false, m.Capabilities[key]["supported"], key)
	}
	stub := m.Capabilities["asset-inlets-outlets"]["stub-task-handler"].(map[string]any)
	assert.Equal(t, false, stub["supported"])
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
		"airflow.Context.OutletEvents":          airflow.Context.OutletEvents,
		"airflow.Context.TriggeringAssetEvents": airflow.Context.TriggeringAssetEvents,
		"airflow.InletEvents":                   airflow.InletEvents,
	} {
		assert.NotNil(t, api, name)
	}
	var _ airflow.AssetLike = airflow.Asset{}
	var _ airflow.AssetLike = airflow.AssetRef{}
	var _ airflow.AssetLike = airflow.AssetAlias{}
	_ = airflow.AssetWatcher{}
}
