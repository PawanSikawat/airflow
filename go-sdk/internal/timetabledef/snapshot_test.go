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

package timetabledef

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The snapshot lists every built-in timetable and partition mapper class with the parameters Airflow
// accepts for it. Every builder is tested against it, so it has to be there, be readable and match
// airflow-core's copy when the monorepo is around.
const (
	vendoredSnapshotPath = "../../schema/timetable-params.json"
	monorepoSnapshotPath = "../../../airflow-core/src/airflow/serialization/lang_sdk_timetable_params.json"
)

type snapshotParam struct {
	Name     string `json:"name"`
	Kind     string `json:"kind"`
	Required *bool  `json:"required"`
}

type snapshotClass struct {
	Params []snapshotParam `json:"params"`
}

func loadSnapshot(t *testing.T) map[string]snapshotClass {
	t.Helper()
	raw, err := os.ReadFile(vendoredSnapshotPath)
	require.NoError(t, err)
	var snapshot map[string]snapshotClass
	require.NoError(t, json.Unmarshal(raw, &snapshot))
	return snapshot
}

func TestSnapshotListsEveryBuiltInClassWithItsParameters(t *testing.T) {
	snapshot := loadSnapshot(t)

	assert.Len(t, snapshot, 37)
	for path, class := range snapshot {
		assert.Regexp(t, `^airflow\.`, path)
		require.NotNil(t, class.Params, path)
		for _, param := range class.Params {
			assert.NotEmpty(t, param.Name, path)
			assert.Contains(t, []string{"positional", "keyword", "varargs"}, param.Kind, path)
			assert.NotNil(t, param.Required, path)
		}
	}
}

func TestSnapshotEqualsAirflowCoresCopyWhenTheMonorepoIsPresent(t *testing.T) {
	monorepo, err := os.ReadFile(monorepoSnapshotPath)
	if os.IsNotExist(err) {
		t.Skip("airflow-core is not next to this module")
	}
	require.NoError(t, err)
	vendored, err := os.ReadFile(vendoredSnapshotPath)
	require.NoError(t, err)

	assert.Equal(t, string(monorepo), string(vendored))
}
