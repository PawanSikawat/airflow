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
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

var (
	evOrders = airflow.Asset{
		Name:  "orders",
		URI:   "s3://lake/orders",
		Extra: airflow.AssetExtra{"owner": "sales"},
	}
	evReports = airflow.Asset{Name: "reports", URI: "s3://lake/reports"}
	evOther   = airflow.Asset{Name: "other", URI: "s3://lake/other"}
	evExports = airflow.AssetAlias{Name: "exports"}
	evRefName = airflow.AssetRef{Name: "by_name"}
	evRefURI  = airflow.AssetRef{URI: "s3://lake/by_uri"}

	ordersKey  = `{"name": "orders", "uri": "s3://lake/orders"}`
	reportsKey = `{"name": "reports", "uri": "s3://lake/reports"}`
)

func list(items ...airflow.AssetLike) []airflow.AssetLike { return items }

func profile(name, uri string) genmodels.AssetProfile {
	return genmodels.AssetProfile{Type: "Asset", Name: name, URI: uri}
}

func TestATouchedOutletIsReportedAndAnUntouchedOneIsOnlyListed(t *testing.T) {
	b := oneTask(func(actx airflow.Context) error {
		actx.OutletEvents(evOrders)
		return nil
	}, nil, list(evOrders, evReports))

	run := runDagTask(t, b, "d", "t", nil, nil)

	outlets, _ := run.reported(t)
	assert.Equal(t, genmodels.TaskOutlets{
		profile("orders", "s3://lake/orders"), profile("reports", "s3://lake/reports"),
	}, outlets)
	// Getting the accessor records the event with an empty extra, as in Python. The outlet that the task
	// never touched has no event of its own: Airflow makes one for it from task_outlets.
	run.requireEvents(t, `[{"dest_asset_key": `+ordersKey+`, "extra": {}}]`)
}

func TestATaskWithNoOutletReportsEmptyLists(t *testing.T) {
	b := oneTask(func(airflow.Context) error { return nil }, list(evOrders), nil)

	run := runDagTask(t, b, "d", "t", nil, nil)

	outlets, events := run.reported(t)
	assert.Empty(t, outlets)
	assert.NotNil(t, outlets)
	assert.JSONEq(t, `[]`, events)
}

func TestSetExtraLastCallWinsAndTheMapIsCopied(t *testing.T) {
	var errs []error
	b := oneTask(func(actx airflow.Context) error {
		accessor := actx.OutletEvents(evOrders)
		extra := airflow.AssetExtra{
			"rows":   1,
			"nested": map[string]any{"a": []any{1, "x", nil, true, 2.5}},
		}
		errs = append(errs, accessor.SetExtra(extra))
		errs = append(errs, accessor.SetExtra(airflow.AssetExtra{"rows": 2}))
		later := airflow.AssetExtra{"rows": 3, "list": []any{1}}
		errs = append(errs, accessor.SetExtra(later))
		// The accessor holds a copy: writing to what was passed changes nothing.
		later["rows"] = 99
		later["list"].([]any)[0] = 99
		return nil
	}, nil, list(evOrders))

	run := runDagTask(t, b, "d", "t", nil, nil)

	assert.Equal(t, []error{nil, nil, nil}, errs)
	run.requireEvents(t, `[{"dest_asset_key": `+ordersKey+`, "extra": {"rows": 3, "list": [1]}}]`)
}

func TestSetExtraTakesNilAndKeepsTheKindsOfNumbers(t *testing.T) {
	var errs []error
	b := oneTask(func(actx airflow.Context) error {
		accessor := actx.OutletEvents(evOrders)
		errs = append(errs, accessor.SetExtra(airflow.AssetExtra{"a": 1}), accessor.SetExtra(nil))
		other := actx.OutletEvents(evReports)
		errs = append(
			errs,
			other.SetExtra(
				airflow.AssetExtra{"whole": 2.0, "big": uint64(math.MaxUint64), "i8": int8(3)},
			),
		)
		return nil
	}, nil, list(evOrders, evReports))

	run := runDagTask(t, b, "d", "t", nil, nil)

	assert.Equal(t, []error{nil, nil, nil}, errs)
	_, events := run.reported(t)
	assert.JSONEq(t, `[
		{"dest_asset_key": `+ordersKey+`, "extra": {}},
		{"dest_asset_key": `+reportsKey+`, "extra": {"whole": 2, "big": 18446744073709551615, "i8": 3}}]`, events)
}

func TestSetExtraRefusesWhatIsNotAJSONObjectAndKeepsTheEarlierExtra(t *testing.T) {
	type unsupported struct{ A int }
	bad := map[string]airflow.AssetExtra{
		"a channel":          {"c": make(chan int)},
		"a struct":           {"s": unsupported{1}},
		"NaN":                {"n": math.NaN()},
		"an infinity":        {"n": math.Inf(1)},
		"a bad string":       {"s": "\xff"},
		"a bad nested value": {"l": []any{map[string]any{"k": "\xfe"}}},
	}
	errs := map[string]error{}
	b := oneTask(func(actx airflow.Context) error {
		accessor := actx.OutletEvents(evOrders)
		_ = accessor.SetExtra(airflow.AssetExtra{"kept": true})
		for name, extra := range bad {
			errs[name] = accessor.SetExtra(extra)
		}
		return nil
	}, nil, list(evOrders))

	run := runDagTask(t, b, "d", "t", nil, nil)

	for name := range bad {
		require.Error(t, errs[name], name)
		assert.Contains(
			t,
			errs[name].Error(),
			"airflow.OutletEvents: extra must be a JSON object: ",
			name,
		)
	}
	assert.Contains(t, errs["a bad string"].Error(), "holds a string that is not valid UTF-8")
	run.requireEvents(t, `[{"dest_asset_key": `+ordersKey+`, "extra": {"kept": true}}]`)
}

func TestPartitionKeysAreSentOnePerKeyInCodePointOrderWithoutRepeats(t *testing.T) {
	// U+00E9 is two bytes in UTF-8, U+FFEE three and U+1F600 four, and code point order is the order of
	// the bytes.
	e, halfwidth, emoji := string(rune(0xe9)), string(rune(0xffee)), string(rune(0x1f600))
	b := oneTask(func(actx airflow.Context) error {
		accessor := actx.OutletEvents(evOrders)
		_ = accessor.SetExtra(airflow.AssetExtra{"n": 1})
		_ = accessor.AddPartitions("b", "a", e, "Z")
		_ = accessor.AddPartitions("a", emoji, halfwidth)
		_ = accessor.AddPartitions()
		return nil
	}, nil, list(evOrders))

	run := runDagTask(t, b, "d", "t", nil, nil)

	var want []string
	for _, key := range []string{"Z", "a", "b", e, halfwidth, emoji} {
		quoted, _ := json.Marshal(key)
		want = append(
			want,
			`{"dest_asset_key": `+ordersKey+`, "extra": {"n": 1}, "partition_key": `+string(
				quoted,
			)+`}`,
		)
	}
	run.requireEvents(t, "["+strings.Join(want, ",")+"]")
}

func TestNoPartitionKeyIsOneEventAndOneKeyIsOne(t *testing.T) {
	for name, keys := range map[string][]string{"none": nil, "one": {"2026-12-24"}} {
		t.Run(name, func(t *testing.T) {
			b := oneTask(func(actx airflow.Context) error {
				return actx.OutletEvents(evOrders).AddPartitions(keys...)
			}, nil, list(evOrders))

			run := runDagTask(t, b, "d", "t", nil, nil)

			want := `{"dest_asset_key": ` + ordersKey + `, "extra": {}}`
			if keys != nil {
				want = `{"dest_asset_key": ` + ordersKey + `, "extra": {}, "partition_key": "2026-12-24"}`
			}
			run.requireEvents(t, "["+want+"]")
		})
	}
}

func TestPartitionKeyLimits(t *testing.T) {
	const blank = "a partition key must not be empty or only whitespace"
	rn := func(r rune) string { return string(r) }
	for name, tc := range map[string]struct {
		key     string
		problem string
	}{
		"250 characters":                    {strings.Repeat("a", 250), ""},
		"251 characters":                    {strings.Repeat("a", 251), "a partition key must be at most 250 characters, got 251"},
		"250 characters of four bytes each": {strings.Repeat(rn(0x1f600), 250), ""},
		"251 characters of four bytes each": {strings.Repeat(rn(0x1f600), 251), "a partition key must be at most 250 characters, got 251"},
		"empty":                             {"", blank},
		"spaces":                            {"   ", blank},
		"a tab and a newline":               {"\t\n", blank},
		"a no-break space":                  {rn(0xa0), blank},
		"a next line":                       {rn(0x85), blank},
		"an em space":                       {rn(0x2003), blank},
		"a line separator":                  {rn(0x2028), blank},
		"a file separator":                  {"\x1f", blank},
		"bytes that are not UTF-8":          {"a\xff", "a partition key must be valid UTF-8"},
		"white space around text is kept":   {" a ", ""},
		"a zero width space is text":        {rn(0x200b), ""},
	} {
		t.Run(name, func(t *testing.T) {
			var err error
			b := oneTask(func(actx airflow.Context) error {
				err = actx.OutletEvents(evOrders).AddPartitions("kept", tc.key)
				return nil
			}, nil, list(evOrders))

			run := runDagTask(t, b, "d", "t", nil, nil)

			if tc.problem == "" {
				require.NoError(t, err)
				return
			}
			want := "airflow.OutletEvents: " + tc.problem
			if !strings.HasSuffix(tc.problem, "251") {
				want += ", got " + strconv.Quote(tc.key)
			}
			assert.EqualError(t, err, want)
			// No key of the call is recorded when one is refused, "kept" included.
			run.requireEvents(t, `[{"dest_asset_key": `+ordersKey+`, "extra": {}}]`)
		})
	}
}

func TestAnAliasTakesNoPartitionKey(t *testing.T) {
	var err error
	b := oneTask(func(actx airflow.Context) error {
		err = actx.OutletEvents(evExports).AddPartitions("2026")
		return nil
	}, nil, list(evExports))

	run := runDagTask(t, b, "d", "t", nil, nil)

	assert.EqualError(t, err, `airflow.OutletEvents: AddPartitions is not supported on `+
		`airflow.AssetAlias{Name: "exports"}: a partition key belongs to a concrete asset`)
	run.requireEvents(t, `[]`)
}

// normalizing answers NormalizeAssetUris with each URI lower-cased, which is a handler's change a
// test can see.
func normalizing() supervisorReply {
	return func(request map[string]any) (map[string]any, map[string]any, bool) {
		if request["type"] != "NormalizeAssetUris" {
			return nil, nil, false
		}
		uris := map[string]any{}
		for _, uri := range request["uris"].([]any) {
			uris[uri.(string)] = strings.ToLower(uri.(string))
		}
		return map[string]any{"type": "NormalizedAssetUris", "uris": uris}, nil, true
	}
}

func TestAnAliasEventNamesTheAssetItIsAboutAndKeepsTheOrderOfTheCalls(t *testing.T) {
	var errs []error
	b := oneTask(func(actx airflow.Context) error {
		first := actx.OutletEvents(evExports)
		second := actx.OutletEvents(airflow.AssetAlias{Name: "more"})
		errs = append(
			errs,
			first.Add(evOther, airflow.AssetExtra{"rows": 1}),
			second.Add(evReports, nil),
			first.Add(
				airflow.Asset{
					Name:  "ev_orders_copy",
					URI:   "s3://lake/copy",
					Extra: airflow.AssetExtra{"k": "v"},
				},
				nil,
			),
			// An alias has no event of its own: its extra is not reported.
			first.SetExtra(airflow.AssetExtra{"ignored": true}),
		)
		return nil
	}, nil, list(evExports, airflow.AssetAlias{Name: "more"}))

	run := runDagTask(t, b, "d", "t", normalizing(), nil)

	assert.Equal(t, []error{nil, nil, nil, nil}, errs)
	run.requireEvents(t, `[
		{"source_alias_name": "exports", "dest_asset_key": {"name": "other", "uri": "s3://lake/other"},
		 "dest_asset_extra": {}, "extra": {"rows": 1}},
		{"source_alias_name": "exports", "dest_asset_key": {"name": "ev_orders_copy", "uri": "s3://lake/copy"},
		 "dest_asset_extra": {"k": "v"}, "extra": {}},
		{"source_alias_name": "more", "dest_asset_key": `+reportsKey+`, "dest_asset_extra": {}, "extra": {}}]`)
	// Neither alias nor any asset is looked up: the URIs are the ones the task never declared, so the
	// supervisor normalizes each once.
	assert.Equal(t, 3, len(run.requestsOf("NormalizeAssetUris")))
}

func TestEventsComeInTheOrderTheAccessorsWereMade(t *testing.T) {
	b := oneTask(func(actx airflow.Context) error {
		actx.OutletEvents(evExports).Add(evOther, nil)
		actx.OutletEvents(evReports)
		actx.OutletEvents(evOrders).AddPartitions("p")
		actx.OutletEvents(evExports).Add(evOrders, nil)
		return nil
	}, nil, list(evOrders, evReports, evExports))

	run := runDagTask(t, b, "d", "t", normalizing(), nil)

	run.requireEvents(t, `[
		{"source_alias_name": "exports", "dest_asset_key": {"name": "other", "uri": "s3://lake/other"},
		 "dest_asset_extra": {}, "extra": {}},
		{"source_alias_name": "exports", "dest_asset_key": `+ordersKey+`,
		 "dest_asset_extra": {"owner": "sales"}, "extra": {}},
		{"dest_asset_key": `+reportsKey+`, "extra": {}},
		{"dest_asset_key": `+ordersKey+`, "extra": {}, "partition_key": "p"}]`)
}

func TestAnAliasEventForAReferenceLooksTheAssetUpOnce(t *testing.T) {
	var errs []error
	b := oneTask(func(actx airflow.Context) error {
		alias := actx.OutletEvents(evExports)
		errs = append(errs,
			alias.Add(evRefName, airflow.AssetExtra{"n": 1}),
			alias.Add(evRefName, nil),
			// The lookup by name also answers a reference to the asset it found by URI.
			alias.Add(airflow.AssetRef{URI: "s3://lake/found"}, nil),
		)
		return nil
	}, nil, list(evExports))
	reply := answer(
		"GetAssetByName",
		assetResultBody("by_name", "s3://lake/found", map[string]any{"e": 1}),
	)

	run := runDagTask(t, b, "d", "t", reply, nil)

	assert.Equal(t, []error{nil, nil, nil}, errs)
	assert.Equal(t, []string{"ValidateInletsAndOutlets", "GetAssetByName"}, run.types())
	found := `{"name": "by_name", "uri": "s3://lake/found"}`
	run.requireEvents(t, `[
		{"source_alias_name": "exports", "dest_asset_key": `+found+`, "dest_asset_extra": {"e": 1}, "extra": {"n": 1}},
		{"source_alias_name": "exports", "dest_asset_key": `+found+`, "dest_asset_extra": {"e": 1}, "extra": {}},
		{"source_alias_name": "exports", "dest_asset_key": `+found+`, "dest_asset_extra": {"e": 1}, "extra": {}}]`)
}

func TestAddRefusesWhatCannotBeAnAliasEvent(t *testing.T) {
	errs := map[string]error{}
	b := oneTask(func(actx airflow.Context) error {
		alias := actx.OutletEvents(evExports)
		errs["nil"] = alias.Add(nil, nil)
		errs["typed nil"] = alias.Add((*airflow.Asset)(nil), nil)
		errs["an alias"] = alias.Add(evExports, nil)
		errs["a missing reference"] = alias.Add(evRefName, nil)
		errs["bad extra"] = alias.Add(evOther, airflow.AssetExtra{"c": make(chan int)})
		errs["an invalid asset"] = alias.Add(airflow.Asset{}, nil)
		errs["invalid UTF-8"] = alias.Add(airflow.Asset{Name: "a\xff"}, nil)
		errs["a condition"] = alias.Add(foreignCondition{}, nil)
		// The alias is refused on an accessor of an asset too, where an asset would be dropped.
		errs["an alias on an asset accessor"] = actx.OutletEvents(evOrders).Add(evExports, nil)
		return nil
	}, nil, list(evExports, evOrders))

	run := runDagTask(t, b, "d", "t", refuse("GetAssetByName", "ASSET_NOT_FOUND"), nil)

	for name, want := range map[string]string{
		"nil":                 "airflow.OutletEvents: Add: asset cannot be nil",
		"typed nil":           "airflow.OutletEvents: Add: asset cannot be nil",
		"an alias":            `airflow.OutletEvents: Add takes an asset or a reference, not airflow.AssetAlias{Name: "exports"}`,
		"a missing reference": `airflow.OutletEvents: airflow.AssetRef{Name: "by_name"} points at no asset`,
		"bad extra":           `airflow.OutletEvents: extra must be a JSON object: extra["c"] holds chan int`,
		"an invalid asset":    "airflow.Asset: set Name or URI",
		"invalid UTF-8":       "airflow.Asset: Name is not valid UTF-8",
		"a condition":         "airflow.OutletEvents: Add: airflow_test.foreignCondition is a condition (asset_all)",
		"an alias on an asset accessor": `airflow.OutletEvents: Add takes an asset or a reference, not ` +
			`airflow.AssetAlias{Name: "exports"}`,
	} {
		require.Error(t, errs[name], name)
		assert.Contains(t, errs[name].Error(), want, name)
	}
	run.requireEvents(t, `[{"dest_asset_key": `+ordersKey+`, "extra": {}}]`)
}

// foreignCondition is an AssetLike from outside the SDK that returns the form of a condition.
type foreignCondition struct{}

func (foreignCondition) AssetExpressionJSON() map[string]any {
	return map[string]any{"__type": "asset_all", "objects": []any{}}
}
func (foreignCondition) AssetKey() sdk.AssetKey { return sdk.AssetKey{} }

// foreignAssetWithoutExtra is an AssetLike from outside the SDK whose form has no extra, which
// Python's Asset always has as {}.
type foreignAssetWithoutExtra struct{}

func (foreignAssetWithoutExtra) AssetExpressionJSON() map[string]any {
	return map[string]any{"__type": "asset", "name": "foreign", "uri": "s3://lake/foreign"}
}
func (foreignAssetWithoutExtra) AssetKey() sdk.AssetKey { return sdk.AssetKey{Name: "foreign"} }

func TestAnAliasEventForAForeignAssetWithoutAnExtraHasAnEmptyDestinationExtra(t *testing.T) {
	b := oneTask(func(actx airflow.Context) error {
		return actx.OutletEvents(evExports).Add(foreignAssetWithoutExtra{}, nil)
	}, nil, list(evExports))

	run := runDagTask(t, b, "d", "t", normalizing(), nil)

	run.requireEvents(t, `[{"source_alias_name": "exports",
		"dest_asset_key": {"name": "foreign", "uri": "s3://lake/foreign"},
		"dest_asset_extra": {}, "extra": {}}]`)
}

func TestAddOnAnAssetIsLoggedAndDroppedEachTime(t *testing.T) {
	var errs []error
	b := oneTask(func(actx airflow.Context) error {
		accessor := actx.OutletEvents(evOrders)
		errs = append(errs, accessor.Add(evOther, nil), accessor.Add(evReports, nil))
		return nil
	}, nil, list(evOrders))

	run := runDagTask(t, b, "d", "t", nil, nil)

	assert.Equal(t, []error{nil, nil}, errs)
	want := `airflow.OutletEvents: Add is only for an alias outlet, but this outlet is ` +
		`airflow.Asset{Name: "orders", URI: "s3://lake/orders"}; the event is dropped`
	assert.Equal(t, []string{want, want}, run.logs.errors(t))
	run.requireEvents(t, `[{"dest_asset_key": `+ordersKey+`, "extra": {}}]`)
	// Nothing was looked up or normalized for the dropped event.
	assert.Equal(t, []string{"ValidateInletsAndOutlets"}, run.types())
}

func TestAnOutletThatTheTaskDoesNotDeclareIsLoggedOnceAndItsEventsAreDropped(t *testing.T) {
	var errs []error
	b := oneTask(func(actx airflow.Context) error {
		for range 2 {
			accessor := actx.OutletEvents(evOther)
			errs = append(
				errs,
				accessor.SetExtra(airflow.AssetExtra{"a": 1}),
				accessor.AddPartitions("p"),
			)
		}
		alias := actx.OutletEvents(airflow.AssetAlias{Name: "undeclared"})
		errs = append(errs, alias.Add(evOrders, nil))
		actx.OutletEvents(evOrders)
		return nil
	}, nil, list(evOrders))

	run := runDagTask(t, b, "d", "t", normalizing(), nil)

	assert.Equal(t, []error{nil, nil, nil, nil, nil}, errs)
	assert.Equal(t, []string{
		`airflow.OutletEvents: airflow.Asset{Name: "other", URI: "s3://lake/other"} is not an outlet of this ` +
			`task; its events are dropped`,
		`airflow.OutletEvents: airflow.AssetAlias{Name: "undeclared"} is not an outlet of this task; ` +
			`its events are dropped`,
	}, run.logs.errors(t))
	// Only the declared outlet that the task touched is reported, and the task still succeeded.
	run.requireEvents(t, `[{"dest_asset_key": `+ordersKey+`, "extra": {}}]`)
}

func TestAnAssetOfTheSameNameAndAnotherURIIsAnotherAsset(t *testing.T) {
	other := airflow.Asset{Name: "orders", URI: "S3://Lake/Orders-Copy"}
	b := oneTask(func(actx airflow.Context) error {
		actx.OutletEvents(other).SetExtra(airflow.AssetExtra{"copy": true})
		actx.OutletEvents(evExports).Add(other, nil)
		return nil
	}, nil, list(evOrders, evExports))

	run := runDagTask(t, b, "d", "t", normalizing(), nil)

	// The URI is normalized, once, and the asset is not the declared one: its own events are logged
	// and dropped, and the alias event names it with the URI Airflow stores.
	assert.Equal(t, 1, len(run.requestsOf("NormalizeAssetUris")))
	assert.Equal(t, []any{"S3://Lake/Orders-Copy"}, run.requestsOf("NormalizeAssetUris")[0]["uris"])
	assert.Len(t, run.logs.errors(t), 1)
	assert.Contains(t, run.logs.errors(t)[0], "is not an outlet of this task")
	run.requireEvents(t, `[{"source_alias_name": "exports",
		"dest_asset_key": {"name": "orders", "uri": "s3://lake/orders-copy"},
		"dest_asset_extra": {}, "extra": {}}]`)
}

func TestAnAssetWithTheDeclaredNameAndURIIsTheDeclaredOutletWithoutARequest(t *testing.T) {
	b := oneTask(func(actx airflow.Context) error {
		// Another value of the same asset, with no Extra: matched by name and URI.
		actx.OutletEvents(airflow.Asset{Name: "orders", URI: "s3://lake/orders"}).AddPartitions("p")
		actx.OutletEvents(&evReports)
		return nil
	}, nil, list(evOrders, evReports))

	run := runDagTask(t, b, "d", "t", normalizing(), nil)

	assert.Empty(t, run.requestsOf("NormalizeAssetUris"))
	assert.Empty(t, run.logs.errors(t))
	run.requireEvents(t, `[
		{"dest_asset_key": `+ordersKey+`, "extra": {}, "partition_key": "p"},
		{"dest_asset_key": `+reportsKey+`, "extra": {}}]`)
}

func TestAnOutletReferenceIsLookedUpWhenTheTaskUsesItAndTheAssetItPointsAtIsTheOutlet(
	t *testing.T,
) {
	b := oneTask(func(actx airflow.Context) error {
		actx.OutletEvents(evRefName).SetExtra(airflow.AssetExtra{"via": "name"})
		// The same asset by its URI, and as the asset itself, with no further lookup.
		actx.OutletEvents(airflow.AssetRef{URI: "s3://lake/found"}).AddPartitions("p")
		actx.OutletEvents(airflow.Asset{Name: "by_name", URI: "s3://lake/found"})
		return nil
	}, nil, list(evRefName))
	reply := answer("GetAssetByName", assetResultBody("by_name", "s3://lake/found", nil))

	run := runDagTask(t, b, "d", "t", reply, nil)

	assert.Equal(t, []string{"ValidateInletsAndOutlets", "GetAssetByName"}, run.types())
	assert.Empty(t, run.logs.errors(t))
	outlets, _ := run.reported(t)
	// The outlet is reported as the author declared it.
	assert.Equal(t, genmodels.TaskOutlets{{Type: "AssetNameRef", Name: "by_name"}}, outlets)
	found := `{"name": "by_name", "uri": "s3://lake/found"}`
	run.requireEvents(t, `[
		{"dest_asset_key": `+found+`, "extra": {"via": "name"}, "partition_key": "p"}]`)
}

func TestAnAssetThatSharesOnlyTheNameOrTheURIWithAnOutletReferenceTargetIsNotTheOutlet(
	t *testing.T,
) {
	sameURI := airflow.Asset{Name: "another", URI: "s3://lake/found"}
	sameName := airflow.Asset{Name: "by_name", URI: "s3://lake/another"}
	b := oneTask(func(actx airflow.Context) error {
		actx.OutletEvents(sameURI).SetExtra(airflow.AssetExtra{"x": 1})
		actx.OutletEvents(sameName).SetExtra(airflow.AssetExtra{"x": 2})
		return nil
	}, nil, list(evRefName))
	reply := replyAll(
		answer("GetAssetByName", assetResultBody("by_name", "s3://lake/found", nil)),
		normalizing(),
	)

	run := runDagTask(t, b, "d", "t", reply, nil)

	// The reference points at by_name at s3://lake/found, which neither of them is.
	assert.Len(t, run.logs.errors(t), 2)
	run.requireEvents(t, `[]`)
}

func TestAnOutletReferenceThatTheTaskNeverUsesIsNeverLookedUp(t *testing.T) {
	b := oneTask(func(airflow.Context) error { return nil }, nil, list(evRefName, evRefURI))

	run := runDagTask(t, b, "d", "t", nil, nil)

	assert.Equal(t, []string{"ValidateInletsAndOutlets"}, run.types())
	outlets, _ := run.reported(t)
	assert.Equal(t, genmodels.TaskOutlets{
		{Type: "AssetNameRef", Name: "by_name"}, {Type: "AssetUriRef", URI: "s3://lake/by_uri"},
	}, outlets)
}

func TestAnAccessorForAReferenceThatPointsAtNoAssetReturnsTheErrorFromEveryMethod(t *testing.T) {
	var errs []error
	b := oneTask(func(actx airflow.Context) error {
		accessor := actx.OutletEvents(evRefName)
		errs = append(
			errs,
			accessor.SetExtra(nil),
			accessor.AddPartitions("p"),
			accessor.Add(evOther, nil),
			// A lookup that missed is kept too: the second use asks nothing.
			actx.OutletEvents(evRefName).SetExtra(nil),
		)
		return nil
	}, nil, list(evRefName))

	run := runDagTask(t, b, "d", "t", refuse("GetAssetByName", "ASSET_NOT_FOUND"), nil)

	for _, err := range errs {
		assert.EqualError(
			t,
			err,
			`airflow.OutletEvents: airflow.AssetRef{Name: "by_name"} points at no asset`,
		)
	}
	run.requireEvents(t, `[]`)
	assert.Equal(t, 1, len(run.requestsOf("GetAssetByName")))
}

func TestAFailedLookupOfAnOutletReferenceIsTheErrorOfTheAccessor(t *testing.T) {
	var err error
	b := oneTask(func(actx airflow.Context) error {
		err = actx.OutletEvents(evRefName).SetExtra(nil)
		return nil
	}, nil, list(evRefName))

	run := runDagTask(t, b, "d", "t", refuse("GetAssetByName", "GENERIC_ERROR"), nil)

	assert.EqualError(t, err, "GENERIC_ERROR")
	run.requireEvents(t, `[]`)
}

func TestAnAliasOutletIsDeclaredByItsName(t *testing.T) {
	b := oneTask(func(actx airflow.Context) error {
		actx.OutletEvents(airflow.AssetAlias{Name: "exports", Group: "other-group"}).
			Add(evOther, nil)
		return nil
	}, nil, list(evExports))

	run := runDagTask(t, b, "d", "t", normalizing(), nil)

	assert.Empty(t, run.logs.errors(t))
	assert.Len(t, run.requestsOf("NormalizeAssetUris"), 1)
}

func TestARepeatedOutletIsListedAsDeclaredAndHasOneEvent(t *testing.T) {
	b := oneTask(func(actx airflow.Context) error {
		actx.OutletEvents(evOrders)
		actx.OutletEvents(evOrders)
		return nil
	}, nil, list(evOrders, evOrders))

	run := runDagTask(t, b, "d", "t", nil, nil)

	outlets, _ := run.reported(t)
	assert.Len(t, outlets, 2)
	run.requireEvents(t, `[{"dest_asset_key": `+ordersKey+`, "extra": {}}]`)
}

func TestAFailedRetriedOrSkippedTaskReportsNothing(t *testing.T) {
	for name, tc := range map[string]struct {
		retry bool
		err   error
		want  any
	}{
		"failed":  {false, assert.AnError, genmodels.TaskState{State: genmodels.TaskStateStateFailed}},
		"retried": {true, assert.AnError, genmodels.RetryTask{}},
		"skipped": {false, airflow.SkipTask, genmodels.TaskState{State: genmodels.TaskStateStateSkipped}},
	} {
		t.Run(name, func(t *testing.T) {
			b := oneTask(func(actx airflow.Context) error {
				actx.OutletEvents(evOrders).AddPartitions("p")
				return tc.err
			}, nil, list(evOrders))

			run := runDagTask(t, b, "d", "t", nil, func(d *genmodels.StartupDetails) {
				d.TIContext.ShouldRetry = tc.retry
			})

			// The messages of a task that did not succeed have no field for outlets, so none is sent.
			switch want := tc.want.(type) {
			case genmodels.TaskState:
				state, ok := run.result.(genmodels.TaskState)
				require.True(t, ok, "%T", run.result)
				assert.Equal(t, want.State, state.State)
			default:
				assert.IsType(t, want, run.result)
			}
		})
	}
}

func TestAContextTheRuntimeDidNotMakeHasNoTaskAssets(t *testing.T) {
	const want = "airflow.OutletEvents: this context has no task assets; only the context of a task " +
		"that the runtime runs has them"
	actx := airflow.NewContext(
		context.Background(),
		slog.New(slog.DiscardHandler),
		noClient{},
		airflow.TaskInstance{},
		airflow.DagRun{},
	)
	for name, accessor := range map[string]*airflow.OutletEventAccessor{
		"NewContext":   actx.OutletEvents(evOrders),
		"zero Context": airflow.Context{}.OutletEvents(evOrders),
		"zero value":   {},
	} {
		assert.EqualError(t, accessor.SetExtra(nil), want, name)
		assert.EqualError(t, accessor.AddPartitions("p"), want, name)
		assert.EqualError(t, accessor.Add(evOther, nil), want, name)
	}
}

// foreignForm is an AssetLike from outside the SDK, with the form it is given.
type foreignForm map[string]any

func (f foreignForm) AssetExpressionJSON() map[string]any { return f }
func (f foreignForm) AssetKey() sdk.AssetKey              { return sdk.AssetKey{Name: "x"} }

// noClient is a client for a context that no runtime made.
type noClient struct{ sdk.Client }

func TestOutletEventsRefusesWhatIsNotAnAssetAnAliasOrAReference(t *testing.T) {
	accessors := map[string]*airflow.OutletEventAccessor{}
	b := oneTask(func(actx airflow.Context) error {
		accessors["nil"] = actx.OutletEvents(nil)
		accessors["typed nil Asset"] = actx.OutletEvents((*airflow.Asset)(nil))
		accessors["typed nil AssetRef"] = actx.OutletEvents((*airflow.AssetRef)(nil))
		accessors["an empty Asset"] = actx.OutletEvents(airflow.Asset{})
		accessors["invalid UTF-8"] = actx.OutletEvents(airflow.Asset{Name: "a\xff", URI: "u"})
		accessors["a reference with both"] = actx.OutletEvents(
			airflow.AssetRef{Name: "n", URI: "u"},
		)
		accessors["an empty reference"] = actx.OutletEvents(airflow.AssetRef{})
		accessors["an empty alias"] = actx.OutletEvents(airflow.AssetAlias{})
		accessors["a reserved name"] = actx.OutletEvents(airflow.Asset{Name: "self"})
		accessors["a condition"] = actx.OutletEvents(foreignCondition{})
		accessors["a foreign reference with both"] = actx.OutletEvents(
			foreignForm{"__type": "asset_ref", "name": "n", "uri": "u"},
		)
		accessors["a foreign alias with a uri"] = actx.OutletEvents(
			foreignForm{"__type": "asset_alias", "name": "al", "uri": "u"},
		)
		return nil
	}, nil, list(evOrders))

	run := runDagTask(t, b, "d", "t", nil, nil)

	for name, want := range map[string]string{
		"nil":                   "airflow.OutletEvents: asset cannot be nil",
		"typed nil Asset":       "airflow.OutletEvents: asset cannot be nil",
		"typed nil AssetRef":    "airflow.OutletEvents: asset cannot be nil",
		"an empty Asset":        "airflow.Asset: set Name or URI",
		"invalid UTF-8":         "airflow.Asset: Name is not valid UTF-8",
		"a reference with both": "airflow.AssetRef: set Name or URI, not both",
		"an empty reference":    "airflow.AssetRef: set Name or URI",
		"an empty alias":        "airflow.AssetAlias: Name cannot be empty",
		"a reserved name":       "airflow.Asset: prohibited name for asset: self",
		"a condition":           "airflow.OutletEvents: airflow_test.foreignCondition is a condition (asset_all)",
		"a foreign reference with both": "airflow.OutletEvents: airflow_test.foreignForm returned an " +
			"asset_ref form with both a name and a uri; Python's AssetRef takes exactly one",
		"a foreign alias with a uri": "airflow.OutletEvents: airflow_test.foreignForm returned an " +
			"asset_alias form with a uri; Python's AssetAlias has a name and a group only",
	} {
		err := accessors[name].SetExtra(nil)
		require.Error(t, err, name)
		assert.Contains(t, err.Error(), want, name)
		assert.Error(t, accessors[name].AddPartitions("p"), name)
	}
	assert.Empty(t, run.logs.errors(t))
	run.requireEvents(t, `[]`)
}

func TestAMappedInstanceReportsItsOutletEvents(t *testing.T) {
	dag := airflow.Dag("d")
	dag.Task(func(actx airflow.Context) error {
		return actx.OutletEvents(evOrders).SetExtra(airflow.AssetExtra{"n": 1})
	}, airflow.TaskSpec{TaskID: "t", Outlets: list(evOrders)})
	b := airflow.Bundle()
	b.Register(dag)

	run := runDagTask(t, b, "d", "t", nil, func(d *genmodels.StartupDetails) {
		index, count := 3, 5
		d.TI.MapIndex = &index
		d.TIContext.ExpandedTICount = &count
	})

	run.requireEvents(t, `[{"dest_asset_key": `+ordersKey+`, "extra": {"n": 1}}]`)
}

// reentrant is an AssetLike from outside the SDK whose method calls back into the task's context, as
// a value that the author wrote is free to.
type reentrant struct {
	actx airflow.Context
	calm bool
}

func (r reentrant) AssetExpressionJSON() map[string]any {
	if !r.calm {
		// A second accessor and an event, made while the first call is still reading this value.
		_ = r.actx.OutletEvents(evReports).SetExtra(airflow.AssetExtra{"from": "the method"})
	}
	return map[string]any{
		"__type": "asset",
		"name":   "orders",
		"uri":    "s3://lake/orders",
		"extra":  map[string]any{},
	}
}

func (r reentrant) AssetKey() sdk.AssetKey {
	return sdk.AssetKey{Name: "orders", URI: "s3://lake/orders"}
}

func TestTheRuntimeNeverHoldsALockWhileTheAuthorsCodeRuns(t *testing.T) {
	done := make(chan struct{})
	var err error
	b := oneTask(func(actx airflow.Context) error {
		go func() {
			defer close(done)
			err = actx.OutletEvents(reentrant{actx: actx}).AddPartitions("p")
		}()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			return errors.New("the call deadlocked")
		}
		return nil
	}, nil, list(evOrders, evReports))

	run := runDagTask(t, b, "d", "t", nil, nil)

	require.NoError(t, err)
	run.requireEvents(t, `[
		{"dest_asset_key": `+reportsKey+`, "extra": {"from": "the method"}},
		{"dest_asset_key": `+ordersKey+`, "extra": {}, "partition_key": "p"}]`)
}

func TestTheAccessorsOfOneTaskCanBeUsedFromManyGoroutines(t *testing.T) {
	b := oneTask(func(actx airflow.Context) error {
		var wg sync.WaitGroup
		accessor, alias := actx.OutletEvents(evOrders), actx.OutletEvents(evExports)
		for i := range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := range 50 {
					_ = accessor.AddPartitions(strconv.Itoa(i*100 + j))
					_ = accessor.SetExtra(airflow.AssetExtra{"last": i})
					_ = alias.Add(evOrders, airflow.AssetExtra{"i": i})
				}
			}()
		}
		wg.Wait()
		return nil
	}, nil, list(evOrders, evExports))

	run := runDagTask(t, b, "d", "t", nil, nil)

	_, events := run.reported(t)
	var parsed []map[string]any
	require.NoError(t, json.Unmarshal([]byte(events), &parsed))
	// 400 partition keys, and 400 alias events.
	assert.Len(t, parsed, 800)
}

func TestANormalizationThatFailsWhenTheTaskUsesAnAssetIsTheErrorOfTheAccessor(t *testing.T) {
	var accessorErr, addErr error
	b := oneTask(func(actx airflow.Context) error {
		accessorErr = actx.OutletEvents(evOther).SetExtra(nil)
		addErr = actx.OutletEvents(evExports).Add(evOther, nil)
		return nil
	}, nil, list(evExports))

	run := runDagTask(t, b, "d", "t", refuse("NormalizeAssetUris", "GENERIC_ERROR"), nil)

	assert.EqualError(t, accessorErr, "normalizing the asset URIs: GENERIC_ERROR")
	assert.EqualError(t, addErr, "normalizing the asset URIs: GENERIC_ERROR")
	// Nothing was recorded for the asset that could not be normalized.
	run.requireEvents(t, `[]`)
}
