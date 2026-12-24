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
	err = NewCoordinatorClient(supervisor.comm(t), "ti").AssetStateStore(sdk.AssetKey{Name: "n"}).
		Clear(t.Context())
	assert.EqualError(t, err, "airflow.AssetStateStore: this client has no task assets")
	assert.Empty(t, supervisor.types())
}

func TestOnlyARequestToTheStateStoreGivesUpAfterTheTimeout(t *testing.T) {
	saved := stateStoreTimeout
	stateStoreTimeout = 50 * time.Millisecond
	t.Cleanup(func() { stateStoreTimeout = saved })
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	key := sdk.AssetKey{Name: "orders", URI: "s3://orders"}
	clientOf := func(supervisor *lifecycleSupervisor) *CoordinatorClient {
		client := NewCoordinatorClient(supervisor.comm(t), "ti")
		client.assets = &runAssets{
			client: client, inlets: []profile{{Name: "orders", URI: "s3://orders"}}, normalized: true,
			lookups: map[string]*foundAsset{}, normalizedURIs: map[string]string{},
		}
		return client
	}

	// The state store never answers.
	stuck := clientOf(&lifecycleSupervisor{
		reply: func(map[string]any) (map[string]any, map[string]any) {
			<-release
			return nil, nil
		},
	})
	start := time.Now()
	_, stateErr := stuck.AssetStateStore(key).Get(t.Context(), "k")
	assert.ErrorIs(t, stateErr, context.DeadlineExceeded)
	assert.Less(t, time.Since(start), 5*time.Second)

	// Every other request takes longer than the timeout and then is answered, since the supervisor
	// bounds those itself.
	const slow = 150 * time.Millisecond
	slowClient := clientOf(&lifecycleSupervisor{
		reply: func(request map[string]any) (map[string]any, map[string]any) {
			time.Sleep(slow)
			switch request["type"] {
			case "GetAssetByName":
				return map[string]any{
					"type": "AssetResult", "name": "orders", "uri": "s3://orders", "group": "asset",
				}, nil
			case "GetAssetEventByAsset":
				return map[string]any{"type": "AssetEventsResult", "asset_events": []any{}}, nil
			case "ValidateInletsAndOutlets":
				return map[string]any{
					"type":            "InactiveAssetsResult",
					"inactive_assets": []any{},
				}, nil
			}
			return map[string]any{"type": "NormalizedAssetUris", "uris": map[string]any{}}, nil
		},
	})
	found, lookupErr := slowClient.getAssetByName(t.Context(), "orders")
	assert.NoError(t, lookupErr)
	assert.NotNil(t, found)
	_, queryErr := slowClient.InletEvents(key).Query(t.Context())
	assert.NoError(t, queryErr)
	_, validateErr := slowClient.validateInletsAndOutlets(t.Context())
	assert.NoError(t, validateErr)
	_, normalizeErr := slowClient.normalizeAssetURIs(t.Context(), []string{"s3://orders"})
	assert.NoError(t, normalizeErr)
}
