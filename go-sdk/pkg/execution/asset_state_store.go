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
	"errors"
	"fmt"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/apache/airflow/go-sdk/internal/assetkey"
	"github.com/apache/airflow/go-sdk/internal/timetabledef"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

// stateStoreTimeout is how long a request to the state store waits for the supervisor. The supervisor
// answers it through a sidecar that runs the state store backend: it waits up to 60 seconds for the
// sidecar to start and up to 60 seconds for its reply, and this adds a margin, as for rendering a
// template field. It backstops a backend that never answers, and only fires after the supervisor's own
// limits would have. The other requests about assets have none, because the supervisor bounds them.
var stateStoreTimeout = 150 * time.Second

// stateStoreCall is [CoordinatorClient.assetCall] that waits at most stateStoreTimeout.
func (c *CoordinatorClient) stateStoreCall(
	ctx context.Context,
	call, want string,
	request, result any,
) error {
	ctx, cancel := context.WithTimeout(ctx, stateStoreTimeout)
	defer cancel()
	return c.assetCall(ctx, call, want, request, result)
}

// reservedStateKey is the key that Airflow wraps a reference to a value kept outside its database in,
// so a value cannot carry it at its top level.
const reservedStateKey = "__airflow_state_ref__"

// AssetStateStore returns the state store of an asset that the task declares as an inlet or an outlet.
// Its methods return an error for any other asset, and for an alias.
func (c *CoordinatorClient) AssetStateStore(asset sdk.AssetKeyer) sdk.AssetStateStore {
	if c.assets == nil {
		return stateStoreError{
			errors.New("airflow.AssetStateStore: this client has no task assets"),
		}
	}
	if isNilKeyer(asset) {
		return stateStoreError{errors.New("airflow.AssetStateStore: asset cannot be nil")}
	}
	key := asset.AssetKey()
	if assetkey.KindOf(key) == assetkey.Invalid {
		return stateStoreError{fmt.Errorf("airflow.AssetStateStore: %s", assetkey.Label(key))}
	}
	if !validKey(key) {
		return stateStoreError{errors.New(
			"airflow.AssetStateStore: the asset's name or URI is not valid UTF-8")}
	}
	target, err := c.assets.stateTarget(key)
	if err != nil {
		return stateStoreError{err}
	}
	return &assetStateStore{client: c, target: target}
}

// stateStoreError is the store of an asset that has none: every method returns err.
type stateStoreError struct{ err error }

func (e stateStoreError) Get(
	context.Context,
	string,
) (any, error) {
	return nil, e.err
}
func (e stateStoreError) UnmarshalJSONValue(context.Context, string, any) error { return e.err }
func (e stateStoreError) Set(context.Context, string, any) error                { return e.err }
func (e stateStoreError) Delete(context.Context, string) error                  { return e.err }
func (e stateStoreError) Clear(context.Context) error                           { return e.err }

// stateTarget says how the state store addresses an asset: by its name, or by a URI.
type stateTarget struct{ name, uri string }

// stateTarget finds how the state store addresses key, as Python's AssetStateStoreAccessors does: an
// asset or a reference by name by its name, whatever the asset's URI, since unlike the other accessors it
// does not key on the URI, and a reference by URI by the URI it was declared with. The asset has to be
// an inlet or an outlet of the task. An alias is not expanded.
func (a *runAssets) stateTarget(key sdk.AssetKey) (stateTarget, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	label := assetkey.Label(key)
	kind := assetkey.KindOf(key)
	if kind == assetkey.Alias {
		return stateTarget{}, fmt.Errorf("airflow.AssetStateStore: %s is an alias; "+
			"the asset state store takes an asset or a reference", label)
	}
	declared := slices.Concat(a.inlets, a.outlets)
	switch kind {
	case assetkey.URIRef:
		if slices.ContainsFunc(declared, func(p profile) bool {
			return assetkey.KindOf(p) == assetkey.URIRef && p.URI == key.URI
		}) {
			return stateTarget{uri: key.URI}, nil
		}
	default:
		// Only an asset and a reference by name have a Name, so an alias and a reference by URI do not match.
		if slices.ContainsFunc(declared, func(p profile) bool { return p.Name == key.Name }) {
			return stateTarget{name: key.Name}, nil
		}
	}
	return stateTarget{}, fmt.Errorf(
		"airflow.AssetStateStore: %s is neither an inlet nor an outlet of this task", label)
}

// assetStateStore serves sdk.AssetStateStore over the coordinator comm.
type assetStateStore struct {
	client *CoordinatorClient
	target stateTarget
}

// pick returns the message for the asset: the one by name, or the one by URI.
func (s *assetStateStore) pick(byName, byURI any) any {
	if s.target.name != "" {
		return byName
	}
	return byURI
}

func (s *assetStateStore) Get(ctx context.Context, key string) (any, error) {
	if err := checkStateKey("Get", key); err != nil {
		return nil, err
	}
	var result genmodels.AssetStateStoreResult
	err := s.client.stateStoreCall(ctx, "GetAssetStateStore", genmodels.TypeAssetStateStoreResult,
		s.pick(
			genmodels.GetAssetStateStoreByName{Name: s.target.name, Key: key},
			genmodels.GetAssetStateStoreByURI{URI: s.target.uri, Key: key}), &result)
	if isAPIError(err, string(genmodels.ErrorTypeASSETSTORENOTFOUND)) {
		return nil, fmt.Errorf("%w: %q", sdk.AssetStateNotFound, key)
	}
	if err != nil {
		return nil, err
	}
	return result.Value, nil
}

func (s *assetStateStore) UnmarshalJSONValue(ctx context.Context, key string, pointer any) error {
	value, err := s.Get(ctx, key)
	if err != nil {
		return err
	}
	return unmarshalDecoded(value, pointer, "asset state value")
}

func (s *assetStateStore) Set(ctx context.Context, key string, value any) error {
	if err := checkStateKey("Set", key); err != nil {
		return err
	}
	fail := func(reason string) error {
		return fmt.Errorf("airflow.AssetStateStore: cannot set key %q: %s", key, reason)
	}
	// The value is checked as the extra of an asset is, so that what is stored is what the author
	// wrote: only JSON kinds, and no cycle, NaN, infinity or string that is not valid UTF-8, which Go
	// would write as U+FFFD. The error names the element that is refused.
	copied, err := timetabledef.CopyJSON("value", value)
	if err != nil {
		return fail(err.Error())
	}
	encoded, decoded, err := encodeJSONForm(copied)
	if err != nil {
		return fail(err.Error())
	}
	if decoded == nil {
		return fail("value must not be nil, which Airflow reads as no value")
	}
	if object, ok := decoded.(map[string]any); ok {
		if _, reserved := object[reservedStateKey]; reserved {
			return fail(
				"'" + reservedStateKey + "' is reserved and cannot be a top-level key of the value",
			)
		}
	}
	return s.send(ctx, "SetAssetStateStore",
		genmodels.SetAssetStateStoreByName{Name: s.target.name, Key: key, Value: encoded},
		genmodels.SetAssetStateStoreByURI{URI: s.target.uri, Key: key, Value: encoded})
}

func (s *assetStateStore) Delete(ctx context.Context, key string) error {
	if err := checkStateKey("Delete", key); err != nil {
		return err
	}
	return s.send(ctx, "DeleteAssetStateStore",
		genmodels.DeleteAssetStateStoreByName{Name: s.target.name, Key: key},
		genmodels.DeleteAssetStateStoreByURI{URI: s.target.uri, Key: key})
}

func (s *assetStateStore) Clear(ctx context.Context) error {
	return s.send(ctx, "ClearAssetStateStore",
		genmodels.ClearAssetStateStoreByName{Name: s.target.name},
		genmodels.ClearAssetStateStoreByURI{URI: s.target.uri})
}

// send sends the message for the asset and waits for the supervisor to acknowledge it.
func (s *assetStateStore) send(ctx context.Context, call string, byName, byURI any) error {
	var result genmodels.OKResponse
	return s.client.stateStoreCall(
		ctx,
		call,
		genmodels.TypeOKResponse,
		s.pick(byName, byURI),
		&result,
	)
}

// checkStateKey refuses a key that is not valid UTF-8, which the supervisor cannot decode.
func checkStateKey(method, key string) error {
	if !utf8.ValidString(key) {
		return fmt.Errorf("airflow.AssetStateStore: %s: the key is not valid UTF-8", method)
	}
	return nil
}
