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
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

// stateTask runs fn as the task of a Dag that lists these inlets and outlets.
func stateTask(
	t *testing.T,
	inlets, outlets []airflow.AssetLike,
	reply supervisorReply,
	fn func(actx airflow.Context),
) runResult {
	t.Helper()
	b := oneTask(func(actx airflow.Context) error {
		fn(actx)
		return nil
	}, inlets, outlets)
	run := runDagTask(t, b, "d", "t", reply, nil)
	require.IsType(t, genmodels.SucceedTask{}, run.result)
	return run
}

var ok = map[string]any{"type": "OKResponse", "ok": true}

func stateValue(value any) map[string]any {
	return map[string]any{"type": "AssetStateStoreResult", "value": value}
}

func TestTheAssetStateStoreAddressesAnAssetByNameAndAURIReferenceByURI(t *testing.T) {
	byURI := airflow.AssetRef{URI: "s3://lake/by_uri"}
	for name, tc := range map[string]struct {
		asset       airflow.AssetLike
		inlets      []airflow.AssetLike
		outlets     []airflow.AssetLike
		wantName    any
		wantURI     any
		wantRequest string
	}{
		"an asset that is an inlet":  {evOrders, list(evOrders), nil, "orders", nil, "ByName"},
		"an asset that is an outlet": {evOrders, nil, list(evOrders), "orders", nil, "ByName"},
		"an asset of the same name and another URI": {
			airflow.Asset{Name: "orders", URI: "s3://lake/elsewhere"}, list(evOrders), nil, "orders", nil, "ByName",
		},
		"a reference by name to an asset":      {airflow.AssetRef{Name: "orders"}, list(evOrders), nil, "orders", nil, "ByName"},
		"an asset to a reference by name":      {evOrders, nil, list(airflow.AssetRef{Name: "orders"}), "orders", nil, "ByName"},
		"a reference by URI":                   {byURI, list(byURI), nil, nil, "s3://lake/by_uri", "ByUri"},
		"a reference by URI that is an outlet": {byURI, nil, list(byURI), nil, "s3://lake/by_uri", "ByUri"},
	} {
		t.Run(name, func(t *testing.T) {
			reply := replyAll(
				answer("GetAssetByUri", assetResultBody("by_uri", "s3://lake/by_uri", nil)),
				answer("GetAssetStateStore"+tc.wantRequest, stateValue("v")),
				answer("SetAssetStateStore"+tc.wantRequest, ok),
				answer("DeleteAssetStateStore"+tc.wantRequest, ok),
				answer("ClearAssetStateStore"+tc.wantRequest, ok),
			)
			run := stateTask(t, tc.inlets, tc.outlets, reply, func(actx airflow.Context) {
				store := airflow.AssetStateStore(actx, tc.asset)
				got, err := store.Get(actx, "k")
				require.NoError(t, err)
				assert.Equal(t, "v", got)
				require.NoError(t, store.Set(actx, "k", map[string]any{"n": 1}))
				require.NoError(t, store.Delete(actx, "k"))
				require.NoError(t, store.Clear(actx))
			})

			var requests []map[string]any
			for _, request := range run.requests {
				if strings.Contains(request["type"].(string), "AssetStateStore") {
					requests = append(requests, request)
				}
			}
			var types []string
			for _, request := range requests {
				types = append(types, request["type"].(string))
			}
			assert.Equal(t, []string{
				"GetAssetStateStore" + tc.wantRequest, "SetAssetStateStore" + tc.wantRequest,
				"DeleteAssetStateStore" + tc.wantRequest, "ClearAssetStateStore" + tc.wantRequest,
			}, types)
			for _, request := range requests {
				if tc.wantRequest == "ByName" {
					assert.Equal(t, "orders", request["name"])
					assert.NotContains(t, request, "uri")
				} else {
					assert.Equal(t, "s3://lake/by_uri", request["uri"])
					assert.NotContains(t, request, "name")
				}
			}
			set := requests[1]
			assert.Equal(t, "k", set["key"])
			assert.Equal(t, map[string]any{"n": int8(1)}, set["value"])
			assert.Equal(t, "k", requests[0]["key"])
			assert.Equal(t, "k", requests[2]["key"])
			assert.NotContains(t, requests[3], "key")
		})
	}
}

func TestTheAssetStateStoreRefusesWhatTheTaskDoesNotDeclare(t *testing.T) {
	errs := map[string]error{}
	byURI := airflow.AssetRef{URI: "s3://lake/by_uri"}
	stateTask(
		t,
		list(evOrders, byURI, evExports),
		list(evReports),
		answer("GetAssetByUri", assetResultBody("by_uri", "s3://lake/by_uri", nil)),
		func(actx airflow.Context) {
			for name, asset := range map[string]airflow.AssetLike{
				"an asset that is neither":            evOther,
				"a URI reference to a declared asset": airflow.AssetRef{URI: "s3://lake/orders"},
				"a name reference to a URI reference": airflow.AssetRef{Name: "by_uri"},
				"an alias":                            evExports,
				"an undeclared alias":                 airflow.AssetAlias{Name: "nope"},
				"an asset named as a URI that is declared": airflow.Asset{
					Name: "s3://lake/orders", URI: "s3://elsewhere",
				},
			} {
				errs[name] = airflow.AssetStateStore(actx, asset).Delete(actx, "k")
			}
		},
	)

	assert.EqualError(t, errs["an asset that is neither"], `airflow.AssetStateStore: `+
		`airflow.Asset{Name: "other", URI: "s3://lake/other"} is neither an inlet nor an outlet of this task`)
	assert.EqualError(t, errs["a URI reference to a declared asset"], `airflow.AssetStateStore: `+
		`airflow.AssetRef{URI: "s3://lake/orders"} is neither an inlet nor an outlet of this task`)
	assert.EqualError(
		t,
		errs["an asset named as a URI that is declared"],
		`airflow.AssetStateStore: `+
			`airflow.Asset{Name: "s3://lake/orders", URI: "s3://elsewhere"} is neither an inlet nor an outlet of this task`,
	)
	assert.EqualError(t, errs["a name reference to a URI reference"], `airflow.AssetStateStore: `+
		`airflow.AssetRef{Name: "by_uri"} is neither an inlet nor an outlet of this task`)
	for _, name := range []string{"an alias", "an undeclared alias"} {
		assert.Contains(
			t,
			errs[name].Error(),
			"is an alias; the asset state store takes an asset or a reference",
			name,
		)
	}
}

func TestTheAssetStateStoreReadsAbsentAsNotFoundAndKeepsOtherErrors(t *testing.T) {
	type watermark struct {
		At   string `json:"at"`
		Rows int    `json:"rows"`
	}
	var absent, broken, decoded, bad error
	var read watermark
	stateTask(
		t,
		list(evOrders),
		nil,
		func(request map[string]any) (map[string]any, map[string]any, bool) {
			if request["type"] != "GetAssetStateStoreByName" {
				return nil, nil, false
			}
			switch request["key"] {
			case "absent":
				return nil, map[string]any{
					"type":  "ErrorResponse",
					"error": "ASSET_STORE_NOT_FOUND",
				}, true
			case "broken":
				return nil, map[string]any{"type": "ErrorResponse", "error": "GENERIC_ERROR"}, true
			case "bad":
				return stateValue("not an object"), nil, true
			}
			return stateValue(map[string]any{"at": "2026-12-24", "rows": 7}), nil, true
		},
		func(actx airflow.Context) {
			store := airflow.AssetStateStore(actx, evOrders)
			_, absent = store.Get(actx, "absent")
			_, broken = store.Get(actx, "broken")
			decoded = store.UnmarshalJSONValue(actx, "present", &read)
			bad = store.UnmarshalJSONValue(actx, "bad", &read)
		},
	)

	assert.ErrorIs(t, absent, sdk.AssetStateNotFound)
	assert.EqualError(t, absent, `asset state not found: "absent"`)
	assert.NotErrorIs(t, broken, sdk.AssetStateNotFound)
	assert.EqualError(t, broken, "GENERIC_ERROR")
	require.NoError(t, decoded)
	assert.Equal(t, watermark{At: "2026-12-24", Rows: 7}, read)
	assert.Error(t, bad)
}

func TestTheAssetStateStoreCheckedWhatItSets(t *testing.T) {
	type payload struct {
		Name string
		When time.Time
	}
	var nilPointer *payload
	nested := map[string]any{"inner": map[string]any{"__airflow_state_ref__": "x"}}
	errs := map[string]error{}
	good := map[string]error{}
	run := stateTask(
		t,
		list(evOrders),
		nil,
		answer("SetAssetStateStoreByName", ok),
		func(actx airflow.Context) {
			store := airflow.AssetStateStore(actx, evOrders)
			for name, value := range map[string]any{
				"nil": nil, "a typed nil pointer": nilPointer, "a nil map": map[string]any(nil),
				"the reserved key": map[string]any{"__airflow_state_ref__": "x", "a": 1},
				"NaN":              math.NaN(), "infinity": math.Inf(1), "a channel": make(chan int),
				"bad UTF-8":              "a\xff",
				"bad UTF-8 in a map key": map[string]any{"\xff": 1},
				"bad UTF-8 deep":         []any{map[string]any{"k": []string{"\xfe"}}},
			} {
				errs[name] = store.Set(actx, "k", value)
			}
			for name, value := range map[string]any{
				"a string": "2026", "a number": 3.5, "a list": []int{1, 2}, "the reserved key below the top": nested,
				"false": false, "a nil slice inside": map[string]any{"a": []int(nil)},
			} {
				good[name] = store.Set(actx, "k", value)
			}
			errs["a key that is not UTF-8"] = store.Set(actx, "\xff", "v")
		},
	)

	const set = `airflow.AssetStateStore: cannot set key "k": `
	for name, want := range map[string]string{
		"nil":                     set + `value must not be nil, which Airflow reads as no value`,
		"a typed nil pointer":     set + `value must not be nil`,
		"a nil map":               set + `value must not be nil`,
		"the reserved key":        set + `'__airflow_state_ref__' is reserved and cannot be a top-level key of the value`,
		"NaN":                     set + `value holds NaN, which JSON cannot hold`,
		"infinity":                set + `value holds an infinite number, which JSON cannot hold`,
		"a channel":               set + `value holds chan int, which JSON cannot hold`,
		"bad UTF-8":               set + `value holds a string that is not valid UTF-8`,
		"bad UTF-8 in a map key":  set + `value has a key that is not valid UTF-8: "\xff"`,
		"bad UTF-8 deep":          set + `value[0]["k"][0] holds a string that is not valid UTF-8`,
		"a key that is not UTF-8": `airflow.AssetStateStore: Set: the key is not valid UTF-8`,
	} {
		require.Error(t, errs[name], name)
		assert.Contains(t, errs[name].Error(), want, name)
	}
	for name, err := range good {
		assert.NoError(t, err, name)
	}
	// Only the values that were accepted reached the supervisor.
	assert.Len(t, run.requestsOf("SetAssetStateStoreByName"), len(good))
}

type stateEmbedded struct{ Name string }

type stateOuter struct {
	stateEmbedded
	Count int
}

func TestTheAssetStateStoreSetsOnlyWhatAnAssetExtraCouldHold(t *testing.T) {
	// A value that refers back to itself, which json.Marshal fails on and a walk with no memory of
	// where it has been never leaves.
	loop := map[string]any{"name": "loop"}
	loop["self"] = loop
	looping := []any{1}
	looping[0] = looping
	// A child that two fields share is not a cycle.
	shared := map[string]any{"n": 1}
	sharedValue := map[string]any{"a": shared, "b": shared, "c": []any{shared, shared}}
	errs := map[string]error{}
	good := map[string]error{}
	var elapsed time.Duration
	run := stateTask(
		t,
		list(evOrders),
		nil,
		answer("SetAssetStateStoreByName", ok),
		func(actx airflow.Context) {
			store := airflow.AssetStateStore(actx, evOrders)
			start := time.Now()
			errs["a map that holds itself"] = store.Set(actx, "k", loop)
			errs["a slice that holds itself"] = store.Set(actx, "k", looping)
			elapsed = time.Since(start)
			errs["a json.RawMessage"] = store.Set(actx, "k", json.RawMessage(`{"a": 1}`))
			errs["a struct"] = store.Set(actx, "k", struct{ Name string }{"n"})
			errs["an embedded struct"] = store.Set(actx, "k", stateOuter{stateEmbedded{"n"}, 1})
			errs["a struct in a map"] = store.Set(actx, "k", map[string]any{"a": []any{time.Now()}})
			errs["a byte slice"] = store.Set(actx, "k", []byte("ab"))
			good["shared children"] = store.Set(actx, "k", sharedValue)
			good["a defined type"] = store.Set(actx, "k", map[string][]int{"a": {1}})
		},
	)

	assert.Less(t, elapsed, 5*time.Second)
	const set = `airflow.AssetStateStore: cannot set key "k": `
	for name, want := range map[string]string{
		"a map that holds itself":   set + `value["self"] refers back to itself, so it cannot be sent`,
		"a slice that holds itself": set + `value[0] refers back to itself, so it cannot be sent`,
		// Go 1.27 names the type jsontext.Value, and older Go json.RawMessage, so the name is left out.
		"a json.RawMessage":  "which JSON cannot hold; use a string, or a slice of ints",
		"a struct":           set + `value holds struct { Name string }, which JSON cannot hold`,
		"an embedded struct": set + `value holds airflow_test.stateOuter, which JSON cannot hold`,
		"a struct in a map":  set + `value["a"][0] holds time.Time, which JSON cannot hold`,
		"a byte slice":       set + `value holds []uint8, which JSON cannot hold`,
	} {
		require.Error(t, errs[name], name)
		assert.Contains(t, errs[name].Error(), want, name)
	}
	for name, err := range good {
		assert.NoError(t, err, name)
	}
	requests := run.requestsOf("SetAssetStateStoreByName")
	require.Len(t, requests, 2)
	one := map[string]any{"n": int8(1)}
	assert.Equal(t, map[string]any{"a": one, "b": one, "c": []any{one, one}}, requests[0]["value"])
	assert.Equal(t, map[string]any{"a": []any{int8(1)}}, requests[1]["value"])
}

func TestTheAssetStateStoreOfWhatCannotBeReachedReturnsTheErrorFromEveryMethod(t *testing.T) {
	actx := airflow.NewContext(
		context.Background(),
		slog.New(slog.DiscardHandler),
		noClient{},
		airflow.TaskInstance{},
		airflow.DagRun{},
	)
	for name, tc := range map[string]struct {
		store sdk.AssetStateStore
		want  string
	}{
		"a client that cannot reach it": {
			airflow.AssetStateStore(actx, evOrders),
			"airflow.AssetStateStore: this client cannot reach the asset state store, such as a test double",
		},
		"a nil asset":      {airflow.AssetStateStore(actx, nil), "airflow.AssetStateStore: asset cannot be nil"},
		"a typed nil":      {airflow.AssetStateStore(actx, (*airflow.AssetRef)(nil)), "airflow.AssetStateStore: asset cannot be nil"},
		"an invalid asset": {airflow.AssetStateStore(actx, airflow.Asset{}), "airflow.Asset: set Name or URI"},
	} {
		_, err := tc.store.Get(actx, "k")
		require.Error(t, err, name)
		assert.Contains(t, err.Error(), tc.want, name)
		assert.Error(t, tc.store.UnmarshalJSONValue(actx, "k", new(string)), name)
		assert.Error(t, tc.store.Set(actx, "k", "v"), name)
		assert.Error(t, tc.store.Delete(actx, "k"), name)
		assert.Error(t, tc.store.Clear(actx), name)
	}
}

func TestTheAssetStateStoreErrorsOfTheSupervisorReachTheTask(t *testing.T) {
	var errs []error
	stateTask(t, list(evOrders), nil, replyAll(
		refuse("SetAssetStateStoreByName", "GENERIC_ERROR"),
		answer("DeleteAssetStateStoreByName", map[string]any{"type": "AssetStateStoreResult"}),
	), func(actx airflow.Context) {
		store := airflow.AssetStateStore(actx, evOrders)
		errs = append(errs, store.Set(actx, "k", "v"), store.Delete(actx, "k"))
	})

	assert.EqualError(t, errs[0], "GENERIC_ERROR")
	assert.EqualError(
		t,
		errs[1],
		`DeleteAssetStateStore: unexpected response type "AssetStateStoreResult"`,
	)
	assert.False(t, errors.Is(errs[0], sdk.AssetStateNotFound))
}
