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
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

// eventBody is an event of an asset as the supervisor answers an inlet query with it.
func eventBody(id int, name, uri string) map[string]any {
	return map[string]any{
		"id": id, "timestamp": eventTime, "extra": map[string]any{"rows": id},
		"asset": map[string]any{
			"name":  name,
			"uri":   uri,
			"group": "sales",
			"extra": map[string]any{"k": "v"},
		},
		"created_dagruns": []any{}, "source_dag_id": "producer", "source_task_id": "write",
		"source_run_id": "run1", "source_map_index": -1, "partition_key": "2026-12-20",
	}
}

// eventsOf answers the inlet query call with these events.
func eventsOf(call string, events ...map[string]any) supervisorReply {
	items := []any{}
	for _, event := range events {
		items = append(items, event)
	}
	return answer(call, map[string]any{"type": "AssetEventsResult", "asset_events": items})
}

// inletTask runs fn as the task of a Dag that lists the inlets, and returns the run.
func inletTask(
	t *testing.T,
	inlets []airflow.AssetLike,
	reply supervisorReply,
	fn func(actx airflow.Context),
) runResult {
	t.Helper()
	b := oneTask(func(actx airflow.Context) error {
		fn(actx)
		return nil
	}, inlets, nil)
	run := runDagTask(t, b, "d", "t", reply, nil)
	require.IsType(t, genmodels.SucceedTask{}, run.result)
	return run
}

func TestAnInletQuerySendsOnlyWhatTheParamsSet(t *testing.T) {
	zone := time.FixedZone("IST", 5*3600+1800)
	after := time.Date(2026, 12, 1, 5, 30, 0, 0, zone)
	before := time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)
	for name, tc := range map[string]struct {
		params airflow.InletEventQueryParams
		want   map[string]any
	}{
		"none":           {airflow.InletEventQueryParams{}, map[string]any{"ascending": true}},
		"After":          {airflow.InletEventQueryParams{After: after}, map[string]any{"ascending": true, "after": after}},
		"Before":         {airflow.InletEventQueryParams{Before: before}, map[string]any{"ascending": true, "before": before}},
		"Descending":     {airflow.InletEventQueryParams{Order: airflow.Descending}, map[string]any{"ascending": false}},
		"Ascending":      {airflow.InletEventQueryParams{Order: airflow.Ascending}, map[string]any{"ascending": true}},
		"Limit":          {airflow.InletEventQueryParams{Limit: 10}, map[string]any{"ascending": true, "limit": int8(10)}},
		"PartitionKey":   {airflow.InletEventQueryParams{PartitionKey: "k"}, map[string]any{"ascending": true, "partition_key": "k"}},
		"a regexp":       {airflow.InletEventQueryParams{PartitionKeyRegexpPattern: "^2026-"}, map[string]any{"ascending": true, "partition_key_regexp_pattern": "^2026-"}},
		"Extra":          {airflow.InletEventQueryParams{Extra: map[string]string{"a": "1", "b": "2"}}, map[string]any{"ascending": true, "extra": map[string]any{"a": "1", "b": "2"}}},
		"an empty Extra": {airflow.InletEventQueryParams{Extra: map[string]string{}}, map[string]any{"ascending": true}},
		"everything": {
			airflow.InletEventQueryParams{
				After: after, Before: before, Order: airflow.Descending, Limit: 3, PartitionKey: "k",
				PartitionKeyRegexpPattern: "^k", Extra: map[string]string{"a": "1"},
			},
			map[string]any{
				"after": after, "before": before, "ascending": false, "limit": int8(3), "partition_key": "k",
				"partition_key_regexp_pattern": "^k", "extra": map[string]any{"a": "1"},
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			run := inletTask(
				t,
				list(evOrders),
				eventsOf("GetAssetEventByAsset"),
				func(actx airflow.Context) {
					_, err := airflow.InletEvents(actx, evOrders).Query(actx, tc.params)
					require.NoError(t, err)
				},
			)

			request := run.requestsOf("GetAssetEventByAsset")[0]
			delete(request, "type")
			want := map[string]any{"name": "orders", "uri": "s3://lake/orders"}
			for key, value := range tc.want {
				want[key] = value
			}
			// An instant is sent as the instant, whatever zone it was written in.
			for _, key := range []string{"after", "before"} {
				if got, ok := request[key].(time.Time); ok {
					assert.True(t, want[key].(time.Time).Equal(got), key)
					want[key] = got
				}
			}
			assert.Equal(t, want, request)
		})
	}
}

func TestAnInletQueryNamesTheAssetItAsksAbout(t *testing.T) {
	refInlets := list(evOrders, evRefName, evRefURI, evExports)
	reply := replyAll(
		answer("GetAssetByName", assetResultBody("by_name", "s3://lake/found-by-name", nil)),
		answer("GetAssetByUri", assetResultBody("found_by_uri", "s3://lake/by_uri", nil)),
		eventsOf("GetAssetEventByAsset"), eventsOf("GetAssetEventByAssetAlias"),
	)
	for name, tc := range map[string]struct {
		asset airflow.AssetLike
		want  map[string]any
	}{
		"an asset sends its name and URI":      {evOrders, map[string]any{"name": "orders", "uri": "s3://lake/orders"}},
		"a reference by name sends the name":   {airflow.AssetRef{Name: "orders"}, map[string]any{"name": "orders", "uri": nil}},
		"a reference by URI sends the URI":     {airflow.AssetRef{URI: "s3://lake/orders"}, map[string]any{"name": nil, "uri": "s3://lake/orders"}},
		"an inlet that is a reference by name": {airflow.Asset{Name: "by_name", URI: "s3://lake/found-by-name"}, map[string]any{"name": "by_name", "uri": "s3://lake/found-by-name"}},
		"a reference to that asset":            {airflow.AssetRef{Name: "found_by_uri"}, map[string]any{"name": "found_by_uri", "uri": nil}},
		"an alias":                             {evExports, nil},
	} {
		t.Run(name, func(t *testing.T) {
			run := inletTask(t, refInlets, reply, func(actx airflow.Context) {
				_, err := airflow.InletEvents(actx, tc.asset).Query(actx)
				require.NoError(t, err)
			})

			if tc.want == nil {
				request := run.requestsOf("GetAssetEventByAssetAlias")[0]
				assert.Equal(t, "exports", request["alias_name"])
				assert.NotContains(t, request, "name")
				return
			}
			request := run.requestsOf("GetAssetEventByAsset")[0]
			assert.Equal(t, tc.want["name"], request["name"])
			assert.Equal(t, tc.want["uri"], request["uri"])
			assert.Equal(t, 1, len(run.requestsOf("GetAssetByName")))
		})
	}
}

func TestFirstAndLastAskForOneEventAtEachEndOfTheOrder(t *testing.T) {
	var first, last, none *airflow.AssetEvent
	run := inletTask(
		t,
		list(evOrders),
		eventsOf("GetAssetEventByAsset", eventBody(1, "orders", "s3://lake/orders")),
		func(actx airflow.Context) {
			var err error
			first, err = airflow.InletEvents(actx, evOrders).
				First(actx, airflow.InletEventQueryParams{PartitionKey: "k"})
			require.NoError(t, err)
			last, err = airflow.InletEvents(actx, evOrders).Last(actx)
			require.NoError(t, err)
		},
	)

	requests := run.requestsOf("GetAssetEventByAsset")
	require.Len(t, requests, 2)
	assert.Equal(t, true, requests[0]["ascending"])
	assert.Equal(t, false, requests[1]["ascending"])
	assert.EqualValues(t, 1, requests[0]["limit"])
	assert.EqualValues(t, 1, requests[1]["limit"])
	assert.Equal(t, "k", requests[0]["partition_key"])
	assert.Equal(t, 1, first.ID)
	assert.Equal(t, 1, last.ID)

	// No event is nil, and not an error.
	inletTask(t, list(evOrders), eventsOf("GetAssetEventByAsset"), func(actx airflow.Context) {
		var err error
		none, err = airflow.InletEvents(actx, evOrders).First(actx)
		require.NoError(t, err)
		assert.Nil(t, none)
		none, err = airflow.InletEvents(actx, evOrders).Last(actx)
		require.NoError(t, err)
		assert.Nil(t, none)
	})
}

func TestFirstAndLastRefuseWhatTheySetThemselves(t *testing.T) {
	errs := map[string]error{}
	run := inletTask(
		t,
		list(evOrders),
		eventsOf("GetAssetEventByAsset"),
		func(actx airflow.Context) {
			accessor := airflow.InletEvents(actx, evOrders)
			_, errs["First with a Limit"] = accessor.First(
				actx,
				airflow.InletEventQueryParams{Limit: 5},
			)
			_, errs["First descending"] = accessor.First(
				actx,
				airflow.InletEventQueryParams{Order: airflow.Descending},
			)
			_, errs["First ascending"] = accessor.First(
				actx,
				airflow.InletEventQueryParams{Order: airflow.Ascending},
			)
			_, errs["Last ascending"] = accessor.Last(
				actx,
				airflow.InletEventQueryParams{Order: airflow.Ascending},
			)
			_, errs["Last with a Limit"] = accessor.Last(
				actx,
				airflow.InletEventQueryParams{Limit: 5},
			)
			_, errs["Last descending"] = accessor.Last(
				actx,
				airflow.InletEventQueryParams{Order: airflow.Descending},
			)
		},
	)

	for name, method := range map[string]string{
		"First with a Limit": "First", "First descending": "First", "First ascending": "First",
		"Last with a Limit": "Last", "Last descending": "Last", "Last ascending": "Last",
	} {
		assert.EqualError(
			t,
			errs[name],
			"airflow.InletEvents: "+method+": params cannot set Limit or Order, "+
				"which "+method+" sets itself",
			name,
		)
	}
	assert.Empty(t, run.requestsOf("GetAssetEventByAsset"))
}

func TestAnInletEventHasEveryFieldTheSupervisorSends(t *testing.T) {
	var got []airflow.AssetEvent
	unmapped := eventBody(2, "orders", "s3://lake/orders")
	unmapped["source_map_index"] = 4
	noTask := eventBody(3, "orders", "s3://lake/orders")
	for _, key := range []string{"source_dag_id", "source_task_id", "source_run_id", "source_map_index", "partition_key"} {
		noTask[key] = nil
	}
	noTask["extra"] = nil
	inletTask(
		t,
		list(evOrders),
		eventsOf(
			"GetAssetEventByAsset",
			eventBody(1, "orders", "s3://lake/orders"),
			unmapped,
			noTask,
		),
		func(actx airflow.Context) {
			var err error
			got, err = airflow.InletEvents(actx, evOrders).Query(actx)
			require.NoError(t, err)
		},
	)

	require.Len(t, got, 3)
	minusOne, four := -1, 4
	assert.Equal(t, airflow.AssetEvent{
		ID: 1, Timestamp: eventTime, Extra: sdk.AssetExtra{"rows": int64(1)},
		Asset: sdk.AssetInfo{
			Name:  "orders",
			URI:   "s3://lake/orders",
			Group: "sales",
			Extra: sdk.AssetExtra{"k": "v"},
		},
		SourceDagID: "producer", SourceTaskID: "write", SourceRunID: "run1", SourceMapIndex: &minusOne,
		PartitionKey: "2026-12-20",
	}, got[0])
	assert.Equal(t, &four, got[1].SourceMapIndex)
	assert.Equal(t, airflow.AssetEvent{
		ID: 3, Timestamp: eventTime, Extra: sdk.AssetExtra{},
		Asset: sdk.AssetInfo{
			Name:  "orders",
			URI:   "s3://lake/orders",
			Group: "sales",
			Extra: sdk.AssetExtra{"k": "v"},
		},
	}, got[2])
}

func TestAnInletEventQueryRefusesWhatIsNotAnInlet(t *testing.T) {
	other := airflow.Asset{Name: "orders", URI: "s3://lake/orders-copy"}
	errs := map[string]error{}
	run := inletTask(t, list(evOrders, evRefName), replyAll(
		normalizing(), answer("GetAssetByName", assetResultBody("by_name", "s3://lake/found", nil)),
	), func(actx airflow.Context) {
		for name, asset := range map[string]airflow.AssetLike{
			"an asset": evOther, "the same name and another URI": other,
			"an alias": evExports, "a reference by name": airflow.AssetRef{Name: "unknown"},
			"a reference by URI":         airflow.AssetRef{URI: "s3://lake/unknown"},
			"an outlet that is no inlet": evReports,
		} {
			_, errs[name] = airflow.InletEvents(actx, asset).Query(actx)
		}
	})

	for name, want := range map[string]string{
		"an asset":                      `airflow.Asset{Name: "other", URI: "s3://lake/other"}`,
		"the same name and another URI": `airflow.Asset{Name: "orders", URI: "s3://lake/orders-copy"}`,
		"an alias":                      `airflow.AssetAlias{Name: "exports"}`, "a reference by name": `airflow.AssetRef{Name: "unknown"}`,
		"a reference by URI":         `airflow.AssetRef{URI: "s3://lake/unknown"}`,
		"an outlet that is no inlet": `airflow.Asset{Name: "reports", URI: "s3://lake/reports"}`,
	} {
		assert.EqualError(
			t,
			errs[name],
			"airflow.InletEvents: "+want+" is not an inlet of this task",
			name,
		)
	}
	assert.Empty(t, run.requestsOf("GetAssetEventByAsset"))
	assert.Empty(t, run.requestsOf("GetAssetEventByAssetAlias"))
}

func TestAnInletQueryRefusesBadFilters(t *testing.T) {
	errs := map[string]error{}
	run := inletTask(
		t,
		list(evOrders),
		eventsOf("GetAssetEventByAsset"),
		func(actx airflow.Context) {
			accessor := airflow.InletEvents(actx, evOrders)
			query := func(name string, params ...airflow.InletEventQueryParams) {
				_, errs[name] = accessor.Query(actx, params...)
			}
			query("a bad PartitionKey", airflow.InletEventQueryParams{PartitionKey: "a\xff"})
			query("a bad pattern", airflow.InletEventQueryParams{PartitionKeyRegexpPattern: "\xfe"})
			query(
				"a bad Extra key",
				airflow.InletEventQueryParams{Extra: map[string]string{"\xff": "v"}},
			)
			query(
				"a bad Extra value",
				airflow.InletEventQueryParams{Extra: map[string]string{"k": "\xff"}},
			)
			query("an unknown Order", airflow.InletEventQueryParams{Order: 7})
			query("a negative Limit", airflow.InletEventQueryParams{Limit: -1})
			query(
				"an Extra key with an equals sign",
				airflow.InletEventQueryParams{Extra: map[string]string{"a=b": "v"}},
			)
			query("two params", airflow.InletEventQueryParams{}, airflow.InletEventQueryParams{})
			_, errs["First with a bad key"] = accessor.First(
				actx,
				airflow.InletEventQueryParams{PartitionKey: "\xff"},
			)
		},
	)

	for name, want := range map[string]string{
		"a bad PartitionKey": "airflow.InletEvents: Query: PartitionKey is not valid UTF-8",
		"a bad pattern":      "airflow.InletEvents: Query: PartitionKeyRegexpPattern is not valid UTF-8",
		"a bad Extra key":    "airflow.InletEvents: Query: an Extra key is not valid UTF-8",
		"a bad Extra value":  "airflow.InletEvents: Query: an Extra value is not valid UTF-8",
		"an unknown Order":   "airflow.InletEvents: Query: Order 7 is neither Ascending nor Descending",
		"a negative Limit":   "airflow.InletEvents: Query: Limit -1 is negative; use 0 for no limit",
		"an Extra key with an equals sign": `airflow.InletEvents: Query: the Extra key "a=b" contains "=", ` +
			"which Airflow reads as the end of the key",
		"two params":           "airflow.InletEvents: Query takes at most one InletEventQueryParams, got 2",
		"First with a bad key": "airflow.InletEvents: First: PartitionKey is not valid UTF-8",
	} {
		assert.EqualError(t, errs[name], want, name)
	}
	assert.Empty(t, run.requestsOf("GetAssetEventByAsset"))
}

func TestInletEventErrorsReachTheTask(t *testing.T) {
	var errs []error
	inletTask(t, list(evOrders, evExports), replyAll(
		refuse("GetAssetEventByAsset", "GENERIC_ERROR"),
		answer("GetAssetEventByAssetAlias", map[string]any{"type": "OKResponse"}),
	), func(actx airflow.Context) {
		_, err := airflow.InletEvents(actx, evOrders).Query(actx)
		errs = append(errs, err)
		_, err = airflow.InletEvents(actx, evExports).Query(actx)
		errs = append(errs, err)
	})

	assert.EqualError(t, errs[0], "GENERIC_ERROR")
	assert.EqualError(
		t,
		errs[1],
		`GetAssetEventByAssetAlias: unexpected response type "OKResponse"`,
	)
}

func TestInletEventsOfWhatCannotBeReadReturnTheErrorFromEveryMethod(t *testing.T) {
	actx := airflow.NewContext(
		context.Background(),
		slog.New(slog.DiscardHandler),
		noClient{},
		airflow.TaskInstance{},
		airflow.DagRun{},
	)
	for name, tc := range map[string]struct {
		accessor airflow.InletEventAccessor
		want     string
	}{
		"a client that cannot read": {
			airflow.InletEvents(actx, evOrders),
			"airflow.InletEvents: this client cannot read inlet events, such as a test double",
		},
		"a nil asset":       {airflow.InletEvents(actx, nil), "airflow.InletEvents: asset cannot be nil"},
		"a typed nil asset": {airflow.InletEvents(actx, (*airflow.Asset)(nil)), "airflow.InletEvents: asset cannot be nil"},
		"an invalid asset":  {airflow.InletEvents(actx, airflow.Asset{}), "airflow.Asset: set Name or URI"},
		"the zero Context": {
			airflow.InletEvents(airflow.Context{}, evOrders),
			"airflow.InletEvents: this client cannot read inlet events, such as a test double",
		},
	} {
		_, err := tc.accessor.Query(actx)
		require.Error(t, err, name)
		assert.True(t, strings.HasPrefix(err.Error(), tc.want), "%s: %v", name, err)
		_, err = tc.accessor.First(actx)
		assert.Error(t, err, name)
		_, err = tc.accessor.Last(actx)
		assert.Error(t, err, name)
	}
}
