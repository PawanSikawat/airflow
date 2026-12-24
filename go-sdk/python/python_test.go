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

package python_test

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/internal/timetabledef"
	"github.com/apache/airflow/go-sdk/python"
)

func errorOf(form any) string { return timetabledef.FirstError(form) }

const (
	example = "my_plugin.timetables.Workday"
	notPath = `: path %q is not the import path of a Python class, such as `
)

func TestReferencesSendTheClassAndItsArguments(t *testing.T) {
	kwargs := python.Kwargs{"holidays": "us", "n": 3}
	wantKwargs := map[string]any{"holidays": "us", "n": int64(3)}

	assert.Equal(t, map[string]any{"__type": example, "__kwargs": wantKwargs},
		python.TimetableRef(example, kwargs).TimetableJSON())
	assert.Equal(
		t,
		map[string]any{"__type": "my_plugin.mappers.FiscalQuarter", "__kwargs": wantKwargs},
		python.PartitionMapperRef("my_plugin.mappers.FiscalQuarter", kwargs).PartitionMapperJSON(),
	)
	assert.Equal(t, map[string]any{"classpath": "my_plugin.triggers.T", "kwargs": wantKwargs},
		python.TriggerRef("my_plugin.triggers.T", kwargs).TriggerJSON())
}

func TestNoKwargsIsAnEmptyObject(t *testing.T) {
	for _, kwargs := range []python.Kwargs{nil, {}} {
		assert.Equal(t, map[string]any{"__type": example, "__kwargs": map[string]any{}},
			python.TimetableRef(example, kwargs).TimetableJSON())
		assert.Equal(t, map[string]any{"classpath": example, "kwargs": map[string]any{}},
			python.TriggerRef(example, kwargs).TriggerJSON())
	}
}

func TestTriggerQueueIsSentOnlyWhenSet(t *testing.T) {
	assert.Equal(t,
		map[string]any{"classpath": "a.B", "kwargs": map[string]any{}, "queue": "default"},
		python.TriggerRef("a.B", nil, python.TriggerOptions{Queue: "default"}).TriggerJSON())
	assert.Equal(t, map[string]any{"classpath": "a.B", "kwargs": map[string]any{}},
		python.TriggerRef("a.B", nil, python.TriggerOptions{}).TriggerJSON())
	assert.Equal(t, map[string]any{"classpath": "a.B", "kwargs": map[string]any{}},
		python.TriggerRef("a.B", nil).TriggerJSON())
}

func TestPathMustBeTheImportPathOfAClass(t *testing.T) {
	for path, ok := range map[string]bool{
		"":             false,
		"x":            false,
		"a.b":          true,
		"a. b":         false,
		"a b.C":        false,
		".a.B":         false,
		"a.B.":         false,
		"a..B":         false,
		"1a.B":         false,
		"a.1B":         false,
		"a.B-c":        false,
		"_a._B":        true,
		"my_plugin.A1": true,
		"a.b.c.D":      true,
	} {
		for name, form := range map[string]any{
			"TimetableRef":       python.TimetableRef(path, nil).TimetableJSON(),
			"PartitionMapperRef": python.PartitionMapperRef(path, nil).PartitionMapperJSON(),
			"TriggerRef":         python.TriggerRef(path, nil).TriggerJSON(),
		} {
			if ok {
				assert.Empty(t, errorOf(form), "%s(%q)", name, path)
				continue
			}
			want := "python." + name + ": path " + quoted(path) +
				" is not the import path of a Python class, such as "
			assert.Contains(t, errorOf(form), want, "%s(%q)", name, path)
		}
	}
	assert.Equal(
		t,
		`python.TimetableRef: path "x" is not the import path of a Python class, such as "my_plugin.timetables.Workday"`,
		errorOf(python.TimetableRef("x", nil).TimetableJSON()),
	)
}

func quoted(s string) string { return `"` + s + `"` }

type named string

type count int16

func TestKwargsValuesAreEncodedAsTheSidecarReadsThem(t *testing.T) {
	two := 2
	var typedNil *int
	at := time.Date(2026, 12, 24, 10, 30, 0, 500_000_000, time.UTC)
	amsterdam := at.In(time.FixedZone("CET", 3600))
	shared := map[string]any{"k": 1}
	asset := airflow.Asset{Name: "orders", Extra: airflow.AssetExtra{"a": 1}}
	flat := map[string]any{
		"__type": "asset", "name": "orders", "group": "asset", "extra": map[string]any{"a": int64(1)},
	}
	kwargs := python.Kwargs{
		"s": "x", "b": false, "nil": nil, "typed_nil": typedNil, "int": 1, "int64": int64(math.MaxInt64),
		"uint64": uint64(
			math.MaxUint64,
		), "float": 2.0, "float32": float32(0.5), "named": named("n"),
		"count": count(4), "ptr": &two,
		"list": []any{1, "a", nil}, "array": [2]bool{true, false}, "strings": []string{"a", "b"},
		"nested":    map[string]any{"a": map[string]any{"b": []any{map[string]any{"c": []any{1}}}}},
		"typed_map": map[string]int{"z": 1},
		"shared_a":  shared, "shared_b": shared,
		"time": at, "time_cet": amsterdam, "time_ptr": &at, "zero_time": time.Time{},
		"duration": 90 * time.Second, "zero_duration": time.Duration(0), "negative": -time.Minute,
		"asset": asset, "condition": airflow.AllOf(asset, airflow.AssetRef{Name: "r"}),
	}
	want := map[string]any{
		"s": "x", "b": false, "nil": nil, "typed_nil": nil, "int": int64(1), "int64": int64(math.MaxInt64),
		"uint64": uint64(math.MaxUint64), "float": 2.0, "float32": 0.5, "named": "n",
		"count": int64(4), "ptr": int64(2),
		"list": []any{int64(1), "a", nil}, "array": []any{true, false}, "strings": []any{"a", "b"},
		"nested": map[string]any{"__type": "dict", "__var": map[string]any{"a": map[string]any{
			"__type": "dict", "__var": map[string]any{"b": []any{map[string]any{
				"__type": "dict", "__var": map[string]any{"c": []any{int64(1)}},
			}}},
		}}},
		"typed_map":     map[string]any{"__type": "dict", "__var": map[string]any{"z": int64(1)}},
		"shared_a":      map[string]any{"__type": "dict", "__var": map[string]any{"k": int64(1)}},
		"shared_b":      map[string]any{"__type": "dict", "__var": map[string]any{"k": int64(1)}},
		"time":          map[string]any{"__type": "datetime", "__var": 1798108200.5},
		"time_cet":      map[string]any{"__type": "datetime", "__var": 1798108200.5},
		"time_ptr":      map[string]any{"__type": "datetime", "__var": 1798108200.5},
		"zero_time":     map[string]any{"__type": "datetime", "__var": -62135596800.0},
		"duration":      map[string]any{"__type": "timedelta", "__var": 90.0},
		"zero_duration": map[string]any{"__type": "timedelta", "__var": 0.0},
		"negative":      map[string]any{"__type": "timedelta", "__var": -60.0},
		"asset":         flat,
		"condition": map[string]any{
			"__type": "asset_all", "objects": []any{flat, map[string]any{"__type": "asset_ref", "name": "r"}},
		},
	}
	got := python.TimetableRef(example, kwargs).TimetableJSON()

	assert.Equal(t, map[string]any{"__type": example, "__kwargs": want}, got)
}

// foreignExpression is an AssetExpression that package airflow did not define.
type foreignExpression map[string]any

func (f foreignExpression) AssetExpressionJSON() map[string]any { return f }

func TestKwargsRefuseWhatAPythonReferenceCannotTake(t *testing.T) {
	cyclic := map[string]any{}
	cyclic["self"] = cyclic
	cyclicList := []any{nil}
	cyclicList[0] = cyclicList
	hinted := "; pass a string, a number, a bool, nil, a slice, a map[string]any, " +
		"a time.Time, a time.Duration or an airflow.AssetExpression"
	watched := airflow.Asset{Name: "a", Watchers: []airflow.AssetWatcher{{
		Name: "w", Trigger: python.TriggerRef("a.B", nil),
	}}}
	for name, tc := range map[string]struct {
		kwargs python.Kwargs
		err    string
	}{
		"channel": {python.Kwargs{"a": make(chan int)}, `kwargs["a"] holds chan int, which a Python reference cannot take` + hinted},
		"func":    {python.Kwargs{"a": func() {}}, `kwargs["a"] holds func(), which a Python reference cannot take` + hinted},
		"struct":  {python.Kwargs{"a": struct{}{}}, `kwargs["a"] holds struct {}, which a Python reference cannot take` + hinted},
		"complex": {python.Kwargs{"a": 1i}, `kwargs["a"] holds complex128, which a Python reference cannot take` + hinted},
		"NaN":     {python.Kwargs{"a": math.NaN()}, `kwargs["a"] is NaN; Python references take finite numbers`},
		"+Inf":    {python.Kwargs{"a": math.Inf(1)}, `kwargs["a"] is an infinite number; Python references take finite numbers`},
		"-Inf in a list": {
			python.Kwargs{"a": []any{1, math.Inf(-1)}},
			`kwargs["a"][1] is an infinite number; Python references take finite numbers`,
		},
		"NaN in a nested map": {
			python.Kwargs{"a": map[string]any{"b": math.NaN()}},
			`kwargs["a"]["b"] is NaN; Python references take finite numbers`,
		},
		"time before year 1": {
			python.Kwargs{"a": time.Date(0, 6, 1, 0, 0, 0, 0, time.UTC)},
			`kwargs["a"] holds a time in the year 0, but Python takes the years 1 to 9999`,
		},
		"time after year 9999": {
			python.Kwargs{"a": time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)},
			`kwargs["a"] holds a time in the year 10000, but Python takes the years 1 to 9999`,
		},
		"time that is year 10000 in UTC": {
			python.Kwargs{"a": time.Date(9999, 12, 31, 23, 0, 0, 0, time.FixedZone("x", -2*3600))},
			`kwargs["a"] holds a time in the year 10000, but Python takes the years 1 to 9999`,
		},
		"bytes": {
			python.Kwargs{"a": []byte("x")},
			`kwargs["a"] holds []uint8, which a Python reference cannot take; pass a string, or a slice of ints`,
		},
		"a map with int keys": {
			python.Kwargs{"a": map[int]string{1: "x"}},
			`kwargs["a"] has a key of type int; keys must be strings`,
		},
		"a map holding itself": {
			python.Kwargs{"a": cyclic}, `kwargs["a"]["self"] refers back to itself, so it cannot be sent`,
		},
		"a slice holding itself": {
			python.Kwargs{"a": cyclicList}, `kwargs["a"][0] refers back to itself, so it cannot be sent`,
		},
		"an asset with a watcher": {
			python.Kwargs{"a": watched},
			`kwargs["a"] is an asset with watchers; declare watchers on the asset a Dag uses`,
		},
		"a foreign reference with a name and a uri": {
			python.Kwargs{"a": foreignExpression{"__type": "asset_ref", "name": "n", "uri": "u://n"}},
			`kwargs["a"] is python_test.foreignExpression, which returned an asset_ref form with both ` +
				`a name and a uri; Python's AssetRef takes exactly one`,
		},
		"a condition holding a foreign alias with a uri": {
			python.Kwargs{"a": airflow.AllOf(airflow.Asset{Name: "b"}, foreignExpression{
				"__type": "asset_any", "objects": []any{
					map[string]any{"__type": "asset_alias", "name": "al", "uri": "u://a"},
				},
			})},
			`kwargs["a"] is airflow.assetCondition, which returned a condition whose objects[1].objects[0] ` +
				`is an asset_alias form with a uri; Python's AssetAlias has a name and a group only`,
		},
		"a condition holding an asset with a watcher": {
			python.Kwargs{"a": airflow.AnyOf(airflow.Asset{Name: "b"}, watched)},
			`kwargs["a"] is an asset with watchers; declare watchers on the asset a Dag uses`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(
				t,
				"python.TimetableRef: "+tc.err,
				errorOf(python.TimetableRef(example, tc.kwargs).TimetableJSON()),
			)
			assert.Equal(t, "python.PartitionMapperRef: "+tc.err,
				errorOf(python.PartitionMapperRef(example, tc.kwargs).PartitionMapperJSON()))
			assert.Equal(
				t,
				"python.TriggerRef: "+tc.err,
				errorOf(python.TriggerRef(example, tc.kwargs).TriggerJSON()),
			)
		})
	}
}

func TestKwargsKeepEveryBadValueOutOfTheForm(t *testing.T) {
	// The first error is the one a sorted walk finds, so two bad values report the same one each time.
	kwargs := python.Kwargs{"b": math.NaN(), "a": make(chan int)}
	for range 20 {
		assert.Contains(
			t,
			errorOf(python.TimetableRef(example, kwargs).TimetableJSON()),
			`kwargs["a"] holds chan int`,
		)
	}
}

func TestKwargsAreCopiedWhenTheReferenceIsBuilt(t *testing.T) {
	list := []any{"a"}
	kwargs := python.Kwargs{"list": list, "map": map[string]any{"k": "v"}}
	ref := python.TimetableRef(example, kwargs)
	list[0] = "changed"
	kwargs["map"].(map[string]any)["k"] = "changed"
	kwargs["extra"] = true

	assert.Equal(t, map[string]any{"__type": example, "__kwargs": map[string]any{
		"list": []any{
			"a",
		}, "map": map[string]any{"__type": "dict", "__var": map[string]any{"k": "v"}},
	}}, ref.TimetableJSON())
}

func TestAWatcherTakesATriggerRef(t *testing.T) {
	watch := func(trigger airflow.Trigger) map[string]any {
		return airflow.Asset{
			Name: "a", Watchers: []airflow.AssetWatcher{{Name: "w", Trigger: trigger}},
		}.AssetExpressionJSON()
	}

	form := watch(
		python.TriggerRef(
			"a.B",
			python.Kwargs{"q": "orders"},
			python.TriggerOptions{Queue: "default"},
		),
	)
	assert.Empty(t, errorOf(form))
	assert.Equal(t, []any{map[string]any{"name": "w", "trigger": map[string]any{
		"classpath": "a.B", "kwargs": map[string]any{"q": "orders"}, "queue": "default",
	}}}, form["watchers"])

	assert.Equal(
		t,
		`airflow.AssetWatcher: python.TriggerRef: path "x" is not the import path of a Python class, `+
			`such as "my_plugin.triggers.OrdersQueueTrigger"`,
		errorOf(watch(python.TriggerRef("x", nil))),
	)
	assert.Equal(
		t,
		`airflow.AssetWatcher: python.TriggerRef: kwargs["c"] is NaN; Python references take finite numbers`,
		errorOf(watch(python.TriggerRef("a.B", python.Kwargs{"c": math.NaN()}))),
	)
}

func TestKwargsWithAnErrorKeyAreArguments(t *testing.T) {
	kwargs := python.Kwargs{"__error": "mine", "nested": map[string]any{"__error": "deeper"}}
	want := map[string]any{
		"__error": "mine",
		"nested":  map[string]any{"__type": "dict", "__var": map[string]any{"__error": "deeper"}},
	}

	trigger := python.TriggerRef("my_plugin.triggers.T", kwargs)
	assert.Empty(t, errorOf(trigger.TriggerJSON()))
	assert.Equal(t, want, trigger.TriggerJSON()["kwargs"])
	assert.Empty(t, errorOf(python.TimetableRef(example, kwargs).TimetableJSON()))
	assert.Empty(
		t,
		errorOf(python.PartitionMapperRef("my_plugin.mappers.M", kwargs).PartitionMapperJSON()),
	)
	watched := airflow.Asset{
		Name:     "w",
		Watchers: []airflow.AssetWatcher{{Name: "w", Trigger: trigger}},
	}
	assert.Empty(t, errorOf(watched.AssetExpressionJSON()))
}

func TestInvalidUTF8InKwargsIsRefused(t *testing.T) {
	bad := "\xff"
	for name, tc := range map[string]struct {
		kwargs python.Kwargs
		want   string
	}{
		"a value": {
			python.Kwargs{"a": bad},
			`python.TriggerRef: kwargs["a"] holds a string that is not valid UTF-8`,
		},
		"a nested value": {
			python.Kwargs{"a": []any{map[string]any{"b": bad}}},
			`python.TriggerRef: kwargs["a"][0]["b"] holds a string that is not valid UTF-8`,
		},
		"a name": {
			python.Kwargs{bad: 1},
			`python.TriggerRef: kwargs has a name that is not valid UTF-8: "\xff"`,
		},
		"a key of a nested map": {
			python.Kwargs{"a": map[string]any{bad: 1}},
			`python.TriggerRef: kwargs["a"] has a key that is not valid UTF-8: "\xff"`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, errorOf(python.TriggerRef("a.B", tc.kwargs).TriggerJSON()))
		})
	}
	assert.Equal(
		t,
		`python.TriggerRef: path "a.\xff" is not the import path of a Python class, such as "my_plugin.triggers.OrdersQueueTrigger"`,
		errorOf(python.TriggerRef("a.\xff", nil).TriggerJSON()),
	)
}
