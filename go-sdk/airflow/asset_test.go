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
	"encoding/json"
	"math"
	"math/big"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/internal/timetabledef"
	"github.com/apache/airflow/go-sdk/sdk"
)

// fakeTrigger is a Trigger that python.TriggerRef did not build.
type fakeTrigger map[string]any

func (f fakeTrigger) TriggerJSON() map[string]any { return f }

var fileTrigger = fakeTrigger{
	"classpath": "airflow.providers.standard.triggers.file.FileDeleteTrigger",
	"kwargs":    map[string]any{"filepath": "/tmp/a", "poke_interval": 2.0},
}

// carriedError returns the error that form carries, or "" for a form that carries none.
func carriedError(form map[string]any) string { return timetabledef.FirstError(form) }

func TestAssetFormIsTheFlatFormPythonWrites(t *testing.T) {
	no := false
	for name, tc := range map[string]struct {
		asset airflow.Asset
		want  map[string]any
	}{
		"name only: the URI is left for Airflow to fill": {
			airflow.Asset{Name: "orders"},
			map[string]any{"__type": "asset", "name": "orders", "group": "asset", "extra": map[string]any{}},
		},
		"URI only": {
			airflow.Asset{URI: "s3://lake/orders"},
			map[string]any{
				"__type": "asset", "uri": "s3://lake/orders", "group": "asset", "extra": map[string]any{},
			},
		},
		"a URI is sent as typed, for Airflow to normalize": {
			airflow.Asset{URI: "FILE:///tmp/Customers/"},
			map[string]any{
				"__type": "asset", "uri": "FILE:///tmp/Customers/", "group": "asset", "extra": map[string]any{},
			},
		},
		"every option": {
			airflow.Asset{
				Name: "orders", URI: "s3://lake/orders", Group: "sales",
				Extra:    airflow.AssetExtra{"owner": "team"},
				Watchers: []airflow.AssetWatcher{{Name: "w", Trigger: fileTrigger}},
				AccessControl: &airflow.AssetAccessControl{
					ProducerTeams: []string{"sales"}, ConsumerTeams: []string{}, AllowGlobal: &no,
				},
			},
			map[string]any{
				"__type": "asset", "name": "orders", "uri": "s3://lake/orders", "group": "sales",
				"extra": map[string]any{"owner": "team"},
				"watchers": []any{map[string]any{
					"name": "w",
					"trigger": map[string]any{
						"classpath": "airflow.providers.standard.triggers.file.FileDeleteTrigger",
						"kwargs":    map[string]any{"filepath": "/tmp/a", "poke_interval": 2.0},
					},
				}},
				"access_control": map[string]any{
					"producer_teams": []any{"sales"}, "consumer_teams": []any{}, "allow_global": false,
				},
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.asset.AssetExpressionJSON())
		})
	}
}

func TestAssetKeyFillsWhatIsLeftOut(t *testing.T) {
	assert.Equal(t, sdk.AssetKey{Name: "a", URI: "a"}, airflow.Asset{Name: "a"}.AssetKey())
	assert.Equal(
		t,
		sdk.AssetKey{Name: "u://x", URI: "u://x"},
		airflow.Asset{URI: "u://x"}.AssetKey(),
	)
	assert.Equal(
		t,
		sdk.AssetKey{Name: "a", URI: "u://x"},
		airflow.Asset{Name: "a", URI: "u://x"}.AssetKey(),
	)
	assert.Equal(t, sdk.AssetKey{Name: "n"}, airflow.AssetRef{Name: "n"}.AssetKey())
	assert.Equal(t, sdk.AssetKey{AliasName: "al"}, airflow.AssetAlias{Name: "al"}.AssetKey())
}

func TestAssetAccessControlForms(t *testing.T) {
	yes, no := true, false
	for name, tc := range map[string]struct {
		control *airflow.AssetAccessControl
		want    any
	}{
		"nil is Python's default, which is not written": {nil, nil},
		"empty is the default too":                      {&airflow.AssetAccessControl{}, nil},
		"AllowGlobal true is the default too":           {&airflow.AssetAccessControl{AllowGlobal: &yes}, nil},
		"producers only": {
			&airflow.AssetAccessControl{ProducerTeams: []string{"a"}},
			map[string]any{"producer_teams": []any{"a"}, "allow_global": true},
		},
		"consumers nil is left out, and an empty list is sent": {
			&airflow.AssetAccessControl{ConsumerTeams: []string{}},
			map[string]any{"producer_teams": []any{}, "consumer_teams": []any{}, "allow_global": true},
		},
		"AllowGlobal false": {
			&airflow.AssetAccessControl{AllowGlobal: &no},
			map[string]any{"producer_teams": []any{}, "allow_global": false},
		},
	} {
		t.Run(name, func(t *testing.T) {
			form := airflow.Asset{Name: "a", AccessControl: tc.control}.AssetExpressionJSON()
			assert.Empty(t, carriedError(form))
			assert.Equal(t, tc.want, form["access_control"])
		})
	}
}

func TestAssetAccessControlRefusesABlankTeam(t *testing.T) {
	for _, teams := range [][]string{{""}, {" "}, {"a", "\u00a0"}, {"\x1c"}} {
		for field, control := range map[string]*airflow.AssetAccessControl{
			"ProducerTeams": {ProducerTeams: teams}, "ConsumerTeams": {ConsumerTeams: teams},
		} {
			form := airflow.Asset{Name: "a", AccessControl: control}.AssetExpressionJSON()
			assert.Equal(t,
				"airflow.AssetAccessControl: each entry of "+field+" must be a non-empty string",
				carriedError(form), "%q in %s", teams, field)
		}
	}
}

const reserved = `airflow.Asset: the URI scheme "airflow" is reserved`

func TestAssetValidationMatchesPython(t *testing.T) {
	long := strings.Repeat("a", 1500)
	emoji := strings.Repeat("\U0001F600", 1500)
	for name, tc := range map[string]struct {
		asset airflow.Asset
		err   string // "" is accepted, as Python's Asset(...) does
	}{
		"neither":                       {airflow.Asset{}, "airflow.Asset: set Name or URI"},
		"blank name":                    {airflow.Asset{Name: " ", URI: "x"}, "airflow.Asset: Name cannot be just whitespace"},
		"blank URI":                     {airflow.Asset{Name: "x", URI: "   "}, "airflow.Asset: URI cannot be just whitespace"},
		"blank URI alone":               {airflow.Asset{URI: "   "}, "airflow.Asset: URI cannot be just whitespace"},
		"blank name alone":              {airflow.Asset{Name: "\t"}, "airflow.Asset: Name cannot be just whitespace"},
		"no-break space":                {airflow.Asset{Name: "\u00a0"}, "airflow.Asset: Name cannot be just whitespace"},
		"file separator":                {airflow.Asset{Name: "\x1c"}, "airflow.Asset: Name cannot be just whitespace"},
		"next line":                     {airflow.Asset{Name: "\u0085"}, "airflow.Asset: Name cannot be just whitespace"},
		"zero width space is not":       {airflow.Asset{Name: "\u200b"}, ""},
		"name self":                     {airflow.Asset{Name: "self"}, "airflow.Asset: prohibited name for asset: self"},
		"name context":                  {airflow.Asset{Name: "context", URI: "x"}, "airflow.Asset: prohibited name for asset: context"},
		"URI self alone":                {airflow.Asset{URI: "self"}, "airflow.Asset: prohibited name for asset: self"},
		"URI context alone":             {airflow.Asset{URI: "context"}, "airflow.Asset: prohibited name for asset: context"},
		"URI self with a name":          {airflow.Asset{Name: "a", URI: "self"}, ""},
		"airflow scheme":                {airflow.Asset{Name: "x", URI: "airflow://x"}, reserved},
		"AIRFLOW scheme":                {airflow.Asset{Name: "x", URI: "AIRFLOW://x"}, reserved},
		"name that is an airflow URI":   {airflow.Asset{Name: "airflow://x"}, reserved},
		"leading space before scheme":   {airflow.Asset{Name: "x", URI: " airflow://x"}, reserved},
		"leading control before scheme": {airflow.Asset{Name: "x", URI: "\x01airflow://x"}, reserved},
		"tab inside the scheme":         {airflow.Asset{Name: "x", URI: "air\tflow://x"}, reserved},
		"x- scheme":                     {airflow.Asset{Name: "x", URI: "x-y://z"}, ""},
		"airflow without a colon":       {airflow.Asset{Name: "x", URI: "airflow"}, ""},
		"airflow as a host":             {airflow.Asset{Name: "x", URI: "s3://airflow:1"}, ""},
		"1500 characters":               {airflow.Asset{Name: long}, ""},
		"1501 characters":               {airflow.Asset{Name: long + "a"}, "airflow.Asset: Name cannot exceed 1500 characters"},
		"1500 code points":              {airflow.Asset{Name: emoji}, ""},
		"1501 code points":              {airflow.Asset{Name: emoji + "\U0001F600"}, "airflow.Asset: Name cannot exceed 1500 characters"},
		"URI of 1501 characters":        {airflow.Asset{Name: "x", URI: long + "a"}, "airflow.Asset: URI cannot exceed 1500 characters"},
		"group of whitespace":           {airflow.Asset{Name: "a", Group: " "}, "airflow.Asset: Group cannot be just whitespace"},
		"group of 1501 characters":      {airflow.Asset{Name: "a", Group: long + "a"}, "airflow.Asset: Group cannot exceed 1500 characters"},
		"group set":                     {airflow.Asset{Name: "a", Group: "sales"}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.err, carriedError(tc.asset.AssetExpressionJSON()))
		})
	}
}

func TestAssetExtraIsCopiedAndKeepsTheKindOfEachNumber(t *testing.T) {
	type named string
	type count int8
	two := 2
	var typedNil *int
	extra := airflow.AssetExtra{
		"s":     "text",
		"n":     nil,
		"b":     true,
		"int":   1,
		"int64": int64(math.MaxInt64),
		"u64":   uint64(math.MaxUint64),
		"u8":    uint8(7),
		"f":     2.0,
		"f32":   float32(0.5),
		"named": named("x"),
		"count": count(3),
		"ptr":   &two,
		"nilp":  typedNil,
		"list":  []any{1, "a", nil, []int{1, 2}},
		"array": [2]string{"a", "b"},
		"map":   map[string]any{"k": map[string]int{"z": 1}},
	}
	form := airflow.Asset{Name: "a", Extra: extra}.AssetExpressionJSON()

	assert.Empty(t, carriedError(form))
	assert.Equal(t, map[string]any{
		"s": "text", "n": nil, "b": true, "int": int64(1), "int64": int64(math.MaxInt64),
		"u64": uint64(math.MaxUint64), "u8": int64(7), "f": 2.0, "f32": 0.5, "named": "x",
		"count": int64(3), "ptr": int64(2), "nilp": nil,
		"list":  []any{int64(1), "a", nil, []any{int64(1), int64(2)}},
		"array": []any{"a", "b"},
		"map":   map[string]any{"k": map[string]any{"z": int64(1)}},
	}, form["extra"])

	// The form is a copy: the author changing what the Asset holds changes nothing already taken.
	extra["s"] = "changed"
	extra["map"].(map[string]any)["k"] = nil
	assert.Equal(t, "text", form["extra"].(map[string]any)["s"])
	assert.NotNil(t, form["extra"].(map[string]any)["map"].(map[string]any)["k"])
}

func TestAssetExtraNilAndEmptyAreAnEmptyObject(t *testing.T) {
	for _, extra := range []airflow.AssetExtra{nil, {}} {
		assert.Equal(t, map[string]any{},
			airflow.Asset{Name: "a", Extra: extra}.AssetExpressionJSON()["extra"])
	}
}

const jsonHint = "; use a string, a number, a bool, nil, a slice or a map with string keys"

const exactHint = " exactly; use an int, an int64, a float64 or a string to keep the digits"

func TestAssetExtraRefusesWhatJSONCannotHoldExactly(t *testing.T) {
	cyclic := map[string]any{}
	cyclic["self"] = cyclic
	cyclicList := []any{nil}
	cyclicList[0] = cyclicList
	var selfPointer any
	selfPointer = &selfPointer
	// An array reached through a pointer that it holds itself, which no map or slice stands between.
	var selfArray [1]any
	selfArray[0] = &selfArray
	for name, tc := range map[string]struct {
		extra airflow.AssetExtra
		err   string
	}{
		"NaN": {
			airflow.AssetExtra{"a": math.NaN()},
			`airflow.Asset: Extra["a"] holds NaN, which JSON cannot hold`,
		},
		"+Inf in a list": {
			airflow.AssetExtra{"a": []any{1, math.Inf(1)}},
			`airflow.Asset: Extra["a"][1] holds an infinite number, which JSON cannot hold`,
		},
		"a channel": {
			airflow.AssetExtra{"a": make(chan int)},
			`airflow.Asset: Extra["a"] holds chan int, which JSON cannot hold` + jsonHint,
		},
		"a func": {
			airflow.AssetExtra{"a": func() {}},
			`airflow.Asset: Extra["a"] holds func(), which JSON cannot hold` + jsonHint,
		},
		"big.Float": {
			airflow.AssetExtra{"a": big.NewFloat(1.5)},
			`airflow.Asset: Extra["a"] holds *big.Float, which JSON cannot hold` + exactHint,
		},
		"big.Int": {
			airflow.AssetExtra{"a": big.NewInt(1)},
			`airflow.Asset: Extra["a"] holds *big.Int, which JSON cannot hold` + exactHint,
		},
		"json.Number": {
			airflow.AssetExtra{"a": json.Number("1.50")},
			`airflow.Asset: Extra["a"] holds a json.Number, which JSON cannot hold exactly; ` +
				`use an int, an int64, a float64 or a string to keep the digits`,
		},
		"a struct": {
			airflow.AssetExtra{"a": struct{ X int }{1}},
			`airflow.Asset: Extra["a"] holds struct { X int }, which JSON cannot hold` + jsonHint,
		},
		"bytes": {
			airflow.AssetExtra{"a": []byte("x")},
			`airflow.Asset: Extra["a"] holds []uint8, which JSON cannot hold; use a string, or a slice of ints`,
		},
		"a map with int keys": {
			airflow.AssetExtra{"a": map[int]string{1: "x"}},
			`airflow.Asset: Extra["a"] has a key of type int; keys must be strings`,
		},
		"a map holding itself": {
			airflow.AssetExtra{"a": cyclic},
			`airflow.Asset: Extra["a"]["self"] refers back to itself, so it cannot be sent`,
		},
		"a slice holding itself": {
			airflow.AssetExtra{"a": cyclicList},
			`airflow.Asset: Extra["a"][0] refers back to itself, so it cannot be sent`,
		},
		"a pointer that points at itself": {
			airflow.AssetExtra{"a": selfPointer},
			`airflow.Asset: Extra["a"] refers back to itself, so it cannot be sent`,
		},
		"an array that holds a pointer to itself": {
			airflow.AssetExtra{"a": &selfArray},
			`airflow.Asset: Extra["a"][0] refers back to itself, so it cannot be sent`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			form := airflow.Asset{Name: "a", Extra: tc.extra}.AssetExpressionJSON()
			assert.Equal(t, tc.err, carriedError(form))
		})
	}
	t.Run("one map shared by two keys is encoded twice, not refused", func(t *testing.T) {
		shared := map[string]any{"k": 1}
		form := airflow.Asset{
			Name:  "a",
			Extra: airflow.AssetExtra{"x": shared, "y": shared},
		}.AssetExpressionJSON()
		assert.Empty(t, carriedError(form))
		assert.Equal(t, map[string]any{
			"x": map[string]any{"k": int64(1)}, "y": map[string]any{"k": int64(1)},
		}, form["extra"])
	})
}

const noTrigger = "airflow.AssetWatcher: set Trigger, built with python.TriggerRef"

const badShape = "airflow.AssetWatcher: airflow_test.fakeTrigger returned a form that is not " +
	"{classpath, kwargs, queue}; build it with python.TriggerRef"

func TestAssetWatchersAreChecked(t *testing.T) {
	for name, tc := range map[string]struct {
		watchers []airflow.AssetWatcher
		err      string
	}{
		"fine":              {[]airflow.AssetWatcher{{Name: "w", Trigger: fileTrigger}}, ""},
		"no name":           {[]airflow.AssetWatcher{{Trigger: fileTrigger}}, "airflow.AssetWatcher: set Name"},
		"no trigger":        {[]airflow.AssetWatcher{{Name: "w"}}, noTrigger},
		"typed nil trigger": {[]airflow.AssetWatcher{{Name: "w", Trigger: fakeTrigger(nil)}}, noTrigger},
		"a blank name is Python's, and Airflow decides": {
			[]airflow.AssetWatcher{{Name: " ", Trigger: fileTrigger}}, "",
		},
		"a foreign trigger of the wrong shape": {
			[]airflow.AssetWatcher{{Name: "w", Trigger: fakeTrigger{"classpath": "a.B"}}}, badShape,
		},
		"a foreign trigger with an extra key": {
			[]airflow.AssetWatcher{{Name: "w", Trigger: fakeTrigger{
				"classpath": "a.B", "kwargs": map[string]any{}, "queue": "q", "x": 1,
			}}},
			badShape,
		},
		"a foreign trigger that holds a channel": {
			[]airflow.AssetWatcher{{Name: "w", Trigger: fakeTrigger{
				"classpath": "a.B", "kwargs": map[string]any{"c": make(chan int)},
			}}},
			`airflow.AssetWatcher: airflow_test.fakeTrigger: trigger["kwargs"]["c"] holds chan int, ` +
				"which JSON cannot hold" + jsonHint,
		},
	} {
		t.Run(name, func(t *testing.T) {
			form := airflow.Asset{Name: "a", Watchers: tc.watchers}.AssetExpressionJSON()
			assert.Equal(t, tc.err, carriedError(form))
		})
	}
}

func TestAssetRefAndAliasForms(t *testing.T) {
	assert.Equal(t, map[string]any{"__type": "asset_ref", "name": "n"},
		airflow.AssetRef{Name: "n"}.AssetExpressionJSON())
	assert.Equal(t, map[string]any{"__type": "asset_ref", "uri": "s3://x"},
		airflow.AssetRef{URI: "s3://x"}.AssetExpressionJSON())
	assert.Equal(t, "airflow.AssetRef: set Name or URI, not both",
		carriedError(airflow.AssetRef{Name: "n", URI: "u"}.AssetExpressionJSON()))
	assert.Equal(
		t,
		"airflow.AssetRef: set Name or URI",
		carriedError(airflow.AssetRef{}.AssetExpressionJSON()),
	)
	// Python's Asset.ref(name=" ") is accepted, and Airflow decides what it points at.
	assert.Empty(t, carriedError(airflow.AssetRef{Name: " "}.AssetExpressionJSON()))

	assert.Equal(t, map[string]any{"__type": "asset_alias", "name": "daily", "group": "asset"},
		airflow.AssetAlias{Name: "daily"}.AssetExpressionJSON())
	assert.Equal(t, map[string]any{"__type": "asset_alias", "name": "daily", "group": "sales"},
		airflow.AssetAlias{Name: "daily", Group: "sales"}.AssetExpressionJSON())
	for message, alias := range map[string]airflow.AssetAlias{
		"airflow.AssetAlias: Name cannot be empty":               {},
		"airflow.AssetAlias: Name cannot be just whitespace":     {Name: " "},
		"airflow.AssetAlias: Group cannot be just whitespace":    {Name: "a", Group: "\t"},
		"airflow.AssetAlias: Name cannot exceed 1500 characters": {Name: strings.Repeat("a", 1501)},
	} {
		assert.Equal(t, message, carriedError(alias.AssetExpressionJSON()))
	}
}

func TestConditionsAreSentAsWrittenAndNeverFlattened(t *testing.T) {
	a, b, c := airflow.Asset{Name: "a"}, airflow.Asset{Name: "b"}, airflow.AssetRef{Name: "c"}
	flat := func(name string) map[string]any {
		return map[string]any{
			"__type": "asset",
			"name":   name,
			"group":  "asset",
			"extra":  map[string]any{},
		}
	}
	ref := map[string]any{"__type": "asset_ref", "name": "c"}

	assert.Equal(t, map[string]any{"__type": "asset_all", "objects": []any{}},
		airflow.AllOf().AssetExpressionJSON(), "no item is accepted, as Python's AssetAll is")
	assert.Equal(t, map[string]any{"__type": "asset_any", "objects": []any{}},
		airflow.AnyOf().AssetExpressionJSON())
	assert.Equal(t, map[string]any{"__type": "asset_all", "objects": []any{flat("a")}},
		airflow.AllOf(a).AssetExpressionJSON())
	assert.Equal(t, map[string]any{
		"__type": "asset_any",
		"objects": []any{
			flat("a"),
			map[string]any{"__type": "asset_all", "objects": []any{flat("b"), ref}},
			map[string]any{"__type": "asset_any", "objects": []any{ref}},
		},
	}, airflow.AnyOf(a, airflow.AllOf(b, c), airflow.AnyOf(c)).AssetExpressionJSON())
	// The same operator nested stays nested: Go has no operator that flattens.
	assert.Equal(t, map[string]any{
		"__type": "asset_all",
		"objects": []any{
			map[string]any{"__type": "asset_all", "objects": []any{flat("a"), flat("b")}}, ref,
		},
	}, airflow.AllOf(airflow.AllOf(a, b), c).AssetExpressionJSON())
}

func TestConditionRefusesANilItem(t *testing.T) {
	var typedNil *airflow.Asset
	a := airflow.Asset{Name: "a"}
	for message, form := range map[string]map[string]any{
		"airflow.AllOf: item 2 is nil": airflow.AllOf(a, nil).AssetExpressionJSON(),
		"airflow.AnyOf: item 1 is nil": airflow.AnyOf(typedNil, a).AssetExpressionJSON(),
		// The nil is found in a nested condition.
		"airflow.AllOf: item 3 is nil": airflow.AnyOf(a, airflow.AllOf(a, a, nil)).AssetExpressionJSON(),
	} {
		assert.Equal(t, message, carriedError(form))
	}
}

func TestConditionCarriesTheErrorOfAnInvalidAsset(t *testing.T) {
	form := airflow.AllOf(airflow.Asset{Name: "a"}, airflow.AnyOf(airflow.Asset{})).
		AssetExpressionJSON()
	assert.Equal(t, "airflow.Asset: set Name or URI", carriedError(form))
}

func TestConditionIsACopyOfItsItems(t *testing.T) {
	items := []airflow.AssetExpression{airflow.Asset{Name: "a"}}
	condition := airflow.AllOf(items...)
	items[0] = airflow.Asset{Name: "changed"}

	objects := condition.AssetExpressionJSON()["objects"].([]any)
	require.Len(t, objects, 1)
	assert.Equal(t, "a", objects[0].(map[string]any)["name"])
}

func TestAuthorDataWithAnErrorKeyIsNotAnError(t *testing.T) {
	asset := airflow.Asset{
		Name:  "orders",
		Extra: airflow.AssetExtra{"__error": "mine", "nested": map[string]any{"__error": "deeper"}},
	}
	form := asset.AssetExpressionJSON()

	assert.Empty(t, carriedError(form))
	assert.Equal(
		t,
		map[string]any{"__error": "mine", "nested": map[string]any{"__error": "deeper"}},
		form["extra"],
	)
}

func TestAFormThatSpellsTheErrorKeyWithAStringIsData(t *testing.T) {
	// A form from another package that spells the old carrier is data, not an error.
	assert.Empty(t, carriedError(map[string]any{"__type": "asset", "__error": "mine"}))
	assert.Equal(
		t,
		"airflow.Asset: set Name or URI",
		carriedError(airflow.Asset{}.AssetExpressionJSON()),
	)
}

func TestAccessControlReportsProducerTeamsBeforeConsumerTeams(t *testing.T) {
	asset := airflow.Asset{
		Name: "orders",
		AccessControl: &airflow.AssetAccessControl{
			ProducerTeams: []string{" "}, ConsumerTeams: []string{""},
		},
	}
	for range 50 {
		assert.Equal(
			t,
			"airflow.AssetAccessControl: each entry of ProducerTeams must be a non-empty string",
			carriedError(asset.AssetExpressionJSON()),
		)
	}
}

func TestInvalidUTF8IsRefusedNamingTheField(t *testing.T) {
	bad := "\xff"
	for name, tc := range map[string]struct {
		form map[string]any
		want string
	}{
		"an Asset Name": {
			airflow.Asset{Name: bad}.AssetExpressionJSON(), "airflow.Asset: Name is not valid UTF-8",
		},
		"an Asset URI": {
			airflow.Asset{URI: bad}.AssetExpressionJSON(), "airflow.Asset: URI is not valid UTF-8",
		},
		"an Asset URI next to a Name": {
			airflow.Asset{Name: "a", URI: bad}.AssetExpressionJSON(),
			"airflow.Asset: URI is not valid UTF-8",
		},
		"an Asset Group": {
			airflow.Asset{Name: "a", Group: bad}.AssetExpressionJSON(),
			"airflow.Asset: Group is not valid UTF-8",
		},
		"an Extra value": {
			airflow.Asset{Name: "a", Extra: airflow.AssetExtra{"k": bad}}.AssetExpressionJSON(),
			`airflow.Asset: Extra["k"] holds a string that is not valid UTF-8`,
		},
		"an Extra key": {
			airflow.Asset{Name: "a", Extra: airflow.AssetExtra{bad: 1}}.AssetExpressionJSON(),
			`airflow.Asset: Extra has a key that is not valid UTF-8: "\xff"`,
		},
		"an Extra value in a slice": {
			airflow.Asset{Name: "a", Extra: airflow.AssetExtra{"k": []any{bad}}}.AssetExpressionJSON(),
			`airflow.Asset: Extra["k"][0] holds a string that is not valid UTF-8`,
		},
		"a watcher Name": {
			airflow.Asset{Name: "a", Watchers: []airflow.AssetWatcher{{Name: bad, Trigger: fileTrigger}}}.AssetExpressionJSON(),
			"airflow.AssetWatcher: Name is not valid UTF-8",
		},
		"a watcher trigger queue": {
			airflow.Asset{Name: "a", Watchers: []airflow.AssetWatcher{{
				Name:    "w",
				Trigger: fakeTrigger{"classpath": "a.B", "kwargs": map[string]any{}, "queue": bad},
			}}}.AssetExpressionJSON(),
			`airflow.AssetWatcher: airflow_test.fakeTrigger: trigger["queue"] holds a string that is not valid UTF-8`,
		},
		"a ProducerTeams entry": {
			airflow.Asset{Name: "a", AccessControl: &airflow.AssetAccessControl{
				ProducerTeams: []string{bad},
			}}.AssetExpressionJSON(),
			"airflow.AssetAccessControl: ProducerTeams is not valid UTF-8",
		},
		"a ConsumerTeams entry": {
			airflow.Asset{Name: "a", AccessControl: &airflow.AssetAccessControl{
				ConsumerTeams: []string{bad},
			}}.AssetExpressionJSON(),
			"airflow.AssetAccessControl: ConsumerTeams is not valid UTF-8",
		},
		"an AssetRef Name": {
			airflow.AssetRef{Name: bad}.AssetExpressionJSON(), "airflow.AssetRef: Name is not valid UTF-8",
		},
		"an AssetRef URI": {
			airflow.AssetRef{URI: bad}.AssetExpressionJSON(), "airflow.AssetRef: URI is not valid UTF-8",
		},
		"an AssetAlias Name": {
			airflow.AssetAlias{Name: bad}.AssetExpressionJSON(), "airflow.AssetAlias: Name is not valid UTF-8",
		},
		"an AssetAlias Group": {
			airflow.AssetAlias{Name: "a", Group: bad}.AssetExpressionJSON(),
			"airflow.AssetAlias: Group is not valid UTF-8",
		},
	} {
		t.Run(name, func(t *testing.T) { assert.Equal(t, tc.want, carriedError(tc.form)) })
	}
}

// The expected forms below were copied from what Python writes for the same assets, in Dag
// serialization of airflow.sdk.Asset(..., access_control=AssetAccessControl(...)), AssetNameRef,
// AssetUriRef and AssetAny. A Dag that the SDK sends has to equal them once Airflow has filled in
// what is left out. The test does not run Python.
func TestAssetFormsEqualWhatPythonWrites(t *testing.T) {
	yes, no := true, false
	byName, byURI := airflow.AssetRef{Name: "by_name"}, airflow.AssetRef{URI: "s3://x/by_uri"}
	for name, tc := range map[string]struct {
		expression airflow.AssetExpression
		want       string
	}{
		"producer teams": {
			airflow.Asset{Name: "ac", URI: "ac", AccessControl: &airflow.AssetAccessControl{
				ProducerTeams: []string{"sales", "ops"},
			}},
			`{"__type": "asset", "name": "ac", "uri": "ac", "group": "asset", "extra": {},
			  "access_control": {"allow_global": true, "producer_teams": ["sales", "ops"]}}`,
		},
		"an empty consumer list": {
			airflow.Asset{Name: "ac", URI: "ac", AccessControl: &airflow.AssetAccessControl{
				ConsumerTeams: []string{},
			}},
			`{"__type": "asset", "name": "ac", "uri": "ac", "group": "asset", "extra": {},
			  "access_control": {"allow_global": true, "consumer_teams": [], "producer_teams": []}}`,
		},
		"a consumer team": {
			airflow.Asset{Name: "ac", URI: "ac", AccessControl: &airflow.AssetAccessControl{
				ConsumerTeams: []string{"a"},
			}},
			`{"__type": "asset", "name": "ac", "uri": "ac", "group": "asset", "extra": {},
			  "access_control": {"allow_global": true, "consumer_teams": ["a"], "producer_teams": []}}`,
		},
		"no global access": {
			airflow.Asset{Name: "ac", URI: "ac", AccessControl: &airflow.AssetAccessControl{
				AllowGlobal: &no,
			}},
			`{"__type": "asset", "name": "ac", "uri": "ac", "group": "asset", "extra": {},
			  "access_control": {"allow_global": false, "producer_teams": []}}`,
		},
		"every setting": {
			airflow.Asset{Name: "ac", URI: "ac", AccessControl: &airflow.AssetAccessControl{
				ProducerTeams: []string{"p"}, ConsumerTeams: []string{"c"}, AllowGlobal: &no,
			}},
			`{"__type": "asset", "name": "ac", "uri": "ac", "group": "asset", "extra": {},
			  "access_control": {"allow_global": false, "consumer_teams": ["c"], "producer_teams": ["p"]}}`,
		},
		"the defaults, which Python does not write": {
			airflow.Asset{Name: "ac", URI: "ac", AccessControl: &airflow.AssetAccessControl{
				AllowGlobal: &yes,
			}},
			`{"__type": "asset", "name": "ac", "uri": "ac", "group": "asset", "extra": {}}`,
		},
		"references in a condition": {
			airflow.AnyOf(byName, byURI),
			`{"__type": "asset_any", "objects": [
			  {"__type": "asset_ref", "name": "by_name"}, {"__type": "asset_ref", "uri": "s3://x/by_uri"}]}`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			raw, err := json.Marshal(tc.expression.AssetExpressionJSON())
			require.NoError(t, err)
			assert.JSONEq(t, tc.want, string(raw))
		})
	}
}
