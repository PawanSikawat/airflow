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
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/apache/airflow/go-sdk/sdk"
)

// pointerKey is an AssetKeyer that a nil pointer of its type would panic in.
type pointerKey struct{ key sdk.AssetKey }

func (p *pointerKey) AssetKey() sdk.AssetKey { return p.key }

func TestTheClientRefusesAnInletThatCannotBeRead(t *testing.T) {
	supervisor := &lifecycleSupervisor{}
	client := NewCoordinatorClient(supervisor.comm(t), "ti")
	client.assets = &runAssets{}
	for name, tc := range map[string]struct {
		asset sdk.AssetKeyer
		want  string
	}{
		"nil":          {nil, "airflow.InletEvents: asset cannot be nil"},
		"a typed nil":  {(*pointerKey)(nil), "airflow.InletEvents: asset cannot be nil"},
		"an empty key": {sdk.AssetKey{}, `airflow.InletEvents: an asset key with Name "", URI "" and AliasName ""`},
		"a name and alias": {
			sdk.AssetKey{Name: "n", AliasName: "a"},
			`airflow.InletEvents: an asset key with Name "n", URI "" and AliasName "a"`,
		},
		"bad UTF-8": {
			sdk.AssetKey{Name: "a\xff"}, "airflow.InletEvents: the asset's name or URI is not valid UTF-8",
		},
	} {
		_, err := client.InletEvents(tc.asset).Query(t.Context())
		if assert.Error(t, err, name) {
			assert.EqualError(t, err, tc.want, name)
		}
	}
	// A client the runtime did not give a task has no assets to read from.
	_, err := NewCoordinatorClient(supervisor.comm(t), "ti").InletEvents(sdk.AssetKey{Name: "n"}).
		First(t.Context())
	assert.EqualError(t, err, "airflow.InletEvents: this client has no task assets")
	assert.Empty(t, supervisor.types())
}
