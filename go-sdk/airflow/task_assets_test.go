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

package airflow

import (
	"encoding/json"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/sdk"
)

func assetProduceRows(Context) ([]string, error) { return nil, nil }
func assetReadRows(Context, string) error        { return nil }
func assetDecide(Context) (bool, error)          { return true, nil }
func assetPickOne(Context) (*TaskRef, error)     { return nil, nil }
func assetPokeFile(Context) (bool, error)        { return true, nil }
func assetCleanUp(Context) error                 { return nil }
func assetSetUp(Context) error                   { return nil }
func assetFirstTask(Context) error               { return nil }
func assetSecondTask(Context) error              { return nil }
func assetGate(Context) (bool, error)            { return true, nil }
func assetInLoop(Context) error                  { return nil }

var (
	orders = Asset{
		Name:  "orders",
		URI:   "s3://lake/orders",
		Group: "sales",
		Extra: AssetExtra{"n": 1},
	}
	customers = AssetRef{URI: "s3://lake/customers"}
	exports   = AssetAlias{Name: "daily_exports", Group: "sales"}

	ordersVar = map[string]any{
		"name": "orders", "uri": "s3://lake/orders", "group": "sales", "extra": map[string]any{"n": float64(1)},
	}
	wantInlets = []any{
		map[string]any{"__type": "asset", "__var": ordersVar},
		map[string]any{
			"__type": "asset_ref",
			"__var":  map[string]any{"uri": "s3://lake/customers"},
		},
	}
	wantOutlets = []any{
		map[string]any{
			"__type": "asset_alias",
			"__var":  map[string]any{"name": "daily_exports", "group": "sales"},
		},
	}
	assetSpec = TaskSpec{Inlets: []AssetLike{orders, customers}, Outlets: []AssetLike{exports}}
)

func TestTaskWritesItsInletsAndOutletsAsTheStoredForms(t *testing.T) {
	dag := Dag("d")
	dag.Task(
		assetFirstTask,
		TaskSpec{TaskID: "with_assets", Inlets: assetSpec.Inlets, Outlets: assetSpec.Outlets},
	)
	dag.Task(assetSecondTask, TaskSpec{TaskID: "outlets_only", Outlets: assetSpec.Outlets})
	dag.Task(assetCleanUp, TaskSpec{TaskID: "none"})
	dag.Task(assetSetUp, TaskSpec{TaskID: "empty", Inlets: []AssetLike{}, Outlets: []AssetLike{}})
	serialized := serializedDag(t, dag)

	with := serializedTask(t, serialized, "with_assets")
	assert.Equal(t, wantInlets, with["inlets"])
	assert.Equal(t, wantOutlets, with["outlets"])
	only := serializedTask(t, serialized, "outlets_only")
	assert.NotContains(t, only, "inlets")
	assert.Equal(t, wantOutlets, only["outlets"])
	// Python writes a list that is empty, and Airflow reads a missing one as empty, so a task with no
	// asset writes neither.
	for _, id := range []string{"none", "empty"} {
		assert.NotContains(t, serializedTask(t, serialized, id), "inlets", id)
		assert.NotContains(t, serializedTask(t, serialized, id), "outlets", id)
	}
}

func TestInletsAndOutletsKeepTheirOrderAndRepeats(t *testing.T) {
	dag := Dag("d")
	a, b := Asset{Name: "a"}, Asset{Name: "b"}
	dag.Task(assetFirstTask, TaskSpec{TaskID: "t", Inlets: []AssetLike{b, a, b}})
	names := []string{}
	for _, item := range serializedTask(t, serializedDag(t, dag), "t")["inlets"].([]any) {
		names = append(names, item.(map[string]any)["__var"].(map[string]any)["name"].(string))
	}
	assert.Equal(t, []string{"b", "a", "b"}, names)
}

// Every handle that adds a task takes the same TaskSpec, so one field serves all of them.
func TestEveryHandleThatAddsATaskTakesInletsAndOutlets(t *testing.T) {
	dag := Dag("d")
	spec := func(id string) TaskSpec {
		return TaskSpec{TaskID: id, Inlets: assetSpec.Inlets, Outlets: assetSpec.Outlets}
	}
	root := assetProduceRows
	producer := dag.Task(root, TaskSpec{TaskID: "producer"})
	dag.Task(assetFirstTask, spec("task"))
	dag.Setup(assetSetUp, spec("setup"))
	dag.Teardown(assetCleanUp, TaskSpec{TaskID: "teardown", Outlets: assetSpec.Outlets})
	dag.Sensor(assetPokeFile, spec("sensor"))
	yes := dag.If(assetDecide, spec("if"))
	yes.Then(dag.Task(assetSecondTask, spec("then")))
	choose := dag.Switch(assetPickOne, spec("switch"))
	choose.Case(dag.Task(assetInLoop, spec("case")))
	group := dag.TaskGroup("g", TaskGroupSpec{})
	group.Task(assetFirstTask, spec("in_group"))
	group.Sensor(assetPokeFile, spec("sensor_in_group"))
	dag.MappedTask(assetReadRows, Inputs(Expand(producer)), spec("mapped"))
	serialized := serializedDag(t, dag)

	for _, id := range []string{
		"task", "setup", "sensor", "if", "then", "switch", "case", "g.in_group", "g.sensor_in_group",
	} {
		task := serializedTask(t, serialized, id)
		assert.Equal(t, wantInlets, task["inlets"], id)
		assert.Equal(t, wantOutlets, task["outlets"], id)
	}
	assert.Equal(t, wantOutlets, serializedTask(t, serialized, "teardown")["outlets"])

	// A mapped task keeps every setting under partial_kwargs, which is where Airflow reads them.
	mapped := serializedTask(t, serialized, "mapped")
	assert.NotContains(t, mapped, "inlets")
	partial := mapped["partial_kwargs"].(map[string]any)
	assert.Equal(t, wantInlets, partial["inlets"])
	assert.Equal(t, wantOutlets, partial["outlets"])
}

func TestAnAssetRefAndAnAliasAreAcceptedWhereverAnAssetIs(t *testing.T) {
	dag := Dag("d")
	dag.Task(assetFirstTask, TaskSpec{
		TaskID:  "t",
		Inlets:  []AssetLike{AssetRef{Name: "n"}, &Asset{Name: "p"}, &AssetAlias{Name: "al"}},
		Outlets: []AssetLike{AssetRef{URI: "u://x"}},
	})
	task := serializedTask(t, serializedDag(t, dag), "t")

	assert.Equal(t, []any{
		map[string]any{"__type": "asset_ref", "__var": map[string]any{"name": "n"}},
		map[string]any{"__type": "asset", "__var": map[string]any{
			"name": "p", "group": "asset", "extra": map[string]any{},
		}},
		map[string]any{
			"__type": "asset_alias",
			"__var":  map[string]any{"name": "al", "group": "asset"},
		},
	}, task["inlets"])
	assert.Equal(t, []any{
		map[string]any{"__type": "asset_ref", "__var": map[string]any{"uri": "u://x"}},
	}, task["outlets"])
}

// foreignAsset is an AssetLike that package airflow did not define.
type foreignAsset map[string]any

func (f foreignAsset) AssetExpressionJSON() map[string]any { return f }
func (f foreignAsset) AssetKey() sdk.AssetKey              { return sdk.AssetKey{Name: "x"} }

func TestATaskRefusesWhatAnAssetCannotBe(t *testing.T) {
	var nilAsset *Asset
	for name, tc := range map[string]struct {
		spec TaskSpec
		err  string
	}{
		"a nil inlet": {
			TaskSpec{Inlets: []AssetLike{orders, nil}},
			"airflow.TaskSpec.Inlets: item 2 is nil",
		},
		"a typed nil outlet": {
			TaskSpec{Outlets: []AssetLike{nilAsset}},
			"airflow.TaskSpec.Outlets: item 1 is nil",
		},
		"an asset with neither name nor URI": {
			TaskSpec{Outlets: []AssetLike{Asset{}}}, "airflow.Asset: set Name or URI",
		},
		"a ref that sets both": {
			TaskSpec{Inlets: []AssetLike{AssetRef{Name: "a", URI: "b"}}},
			"airflow.AssetRef: set Name or URI, not both",
		},
		"an Extra JSON cannot hold": {
			TaskSpec{Inlets: []AssetLike{Asset{Name: "a", Extra: AssetExtra{"x": math.NaN()}}}},
			`airflow.Asset: Extra["x"] holds NaN, which JSON cannot hold`,
		},
		"a foreign form that is not JSON": {
			TaskSpec{Inlets: []AssetLike{foreignAsset{"__type": "asset", "x": make(chan int)}}},
			`airflow.TaskSpec.Inlets: item 1: airflow.foreignAsset: form["x"] holds chan int, ` +
				"which JSON cannot hold; use a string, a number, a bool, nil, a slice or a map with string keys",
		},
		"a foreign form of an unknown type": {
			TaskSpec{Outlets: []AssetLike{foreignAsset{"__type": "table"}}},
			`airflow.TaskSpec.Outlets: item 1: airflow.foreignAsset returned a form with __type "table", ` +
				"which is none of asset, asset_alias, asset_all, asset_any, asset_ref",
		},
		"a foreign form with no type": {
			TaskSpec{Outlets: []AssetLike{foreignAsset{"name": "x"}}},
			"airflow.TaskSpec.Outlets: item 1: airflow.foreignAsset returned a form without a __type " +
				"string; __type has to be one of asset, asset_alias, asset_all, asset_any, asset_ref",
		},
		"a foreign form whose type is a number": {
			TaskSpec{Outlets: []AssetLike{foreignAsset{"__type": 5}}},
			"airflow.TaskSpec.Outlets: item 1: airflow.foreignAsset returned a form without a __type " +
				"string; __type has to be one of asset, asset_alias, asset_all, asset_any, asset_ref",
		},
		"a foreign reference with a name and a uri": {
			TaskSpec{Inlets: []AssetLike{
				foreignAsset{"__type": "asset_ref", "name": "a", "uri": "u://a"},
			}},
			"airflow.TaskSpec.Inlets: item 1: airflow.foreignAsset returned an asset_ref form with " +
				"both a name and a uri; Python's AssetRef takes exactly one",
		},
		"a foreign alias with a uri": {
			TaskSpec{Outlets: []AssetLike{
				foreignAsset{"__type": "asset_alias", "name": "al", "uri": "u://a"},
			}},
			"airflow.TaskSpec.Outlets: item 1: airflow.foreignAsset returned an asset_alias form " +
				"with a uri; Python's AssetAlias has a name and a group only",
		},
		"a foreign form that is a condition": {
			TaskSpec{Inlets: []AssetLike{foreignAsset{"__type": "asset_all", "objects": []any{}}}},
			"airflow.TaskSpec.Inlets: item 1 is a condition (asset_all); a task lists assets, " +
				"references and aliases, and a condition can only schedule a Dag",
		},
	} {
		t.Run(name, func(t *testing.T) {
			tc.spec.TaskID = "t"
			assert.PanicsWithValue(t,
				`airflow.DagRef.Task: task "t" of Dag "d": `+tc.err,
				func() { Dag("d").Task(assetFirstTask, tc.spec) })
		})
	}
}

func TestAForeignAssetWithAKnownFormIsAccepted(t *testing.T) {
	dag := Dag("d")
	dag.Task(
		assetFirstTask,
		TaskSpec{
			TaskID: "t",
			Inlets: []AssetLike{
				foreignAsset{"__type": "asset", "name": "x", "extra": map[string]any{}},
			},
		},
	)

	assert.Equal(t, []any{map[string]any{
		"__type": "asset", "__var": map[string]any{"name": "x", "extra": map[string]any{}},
	}}, serializedTask(t, serializedDag(t, dag), "t")["inlets"])
}

func TestChangingWhatTheCallerHoldsLeavesTheDagAsItWas(t *testing.T) {
	extra := AssetExtra{"k": "v", "nested": map[string]any{"a": 1}}
	watchers := []AssetWatcher{{Name: "w", Trigger: pythonlessTrigger{
		"classpath": "a.B", "kwargs": map[string]any{"x": 1},
	}}}
	asset := Asset{Name: "orders", Extra: extra, Watchers: watchers}
	inlets := []AssetLike{asset}
	dag := Dag("d")
	task := dag.Task(assetFirstTask, TaskSpec{TaskID: "t", Inlets: inlets})
	before, err := json.Marshal(serializedDag(t, dag))
	require.NoError(t, err)

	extra["k"] = "changed"
	extra["nested"].(map[string]any)["a"] = 2
	watchers[0].Name = "changed"
	watchers[0].Trigger.(pythonlessTrigger)["kwargs"].(map[string]any)["x"] = 2
	inlets[0] = Asset{Name: "other"}

	after, err := json.Marshal(dag.serialize("/bundles/app/etl", "etl"))
	require.NoError(t, err)
	var payload map[string]any
	require.NoError(t, json.Unmarshal(after, &payload))
	again, err := json.Marshal(payload["dag"])
	require.NoError(t, err)
	assert.JSONEq(t, string(before), string(again))

	// The spec the Dag keeps is a copy too, not only the frozen form.
	kept := task.spec.Inlets[0].(Asset)
	assert.Equal(t, "v", kept.Extra["k"])
	assert.Equal(t, 1, kept.Extra["nested"].(map[string]any)["a"])
	assert.Equal(t, "w", kept.Watchers[0].Name)
}

type pythonlessTrigger map[string]any

func (p pythonlessTrigger) TriggerJSON() map[string]any { return p }

func TestTwoDagsBuiltFromTheSameAssetsSerializeToTheSameBytes(t *testing.T) {
	extra := AssetExtra{}
	for i := range 60 {
		extra[string(rune('a'+i%26))+string(rune('A'+i/26))] = i
	}
	build := func() []byte {
		dag := Dag("d")
		dag.Task(
			assetFirstTask,
			TaskSpec{TaskID: "t", Inlets: []AssetLike{Asset{Name: "a", Extra: extra}}},
		)
		Bundle().Register(dag)
		serialized := dag.serialize("/f", "f")
		out, err := json.Marshal(serialized)
		require.NoError(t, err)
		return out
	}
	first := build()
	for range 5 {
		assert.Equal(t, string(first), string(build()))
	}
}

func TestAuthorDataWithAnErrorKeyIsAcceptedOnATask(t *testing.T) {
	asset := Asset{Name: "orders", Extra: AssetExtra{"__error": "mine"}}

	assert.NotPanics(t, func() {
		Dag("d").Task(assetFirstTask, TaskSpec{TaskID: "t", Outlets: []AssetLike{asset}})
	})
}

// callsTheDagAsset is an AssetLike from another package whose methods add a task to the Dag, which
// deadlocks if they run while the Dag is locked.
type callsTheDagAsset struct{ dag *DagRef }

func (c callsTheDagAsset) AssetExpressionJSON() map[string]any {
	c.dag.Task(assetFirstTask, TaskSpec{TaskID: "added_by_asset"})
	return map[string]any{
		"__type": "asset",
		"name":   "x",
		"uri":    "x",
		"group":  "asset",
		"extra":  map[string]any{},
	}
}
func (callsTheDagAsset) AssetKey() sdk.AssetKey { return sdk.AssetKey{Name: "x", URI: "x"} }

// callsTheDagTrigger is a Trigger whose TriggerJSON adds a task to the Dag.
type callsTheDagTrigger struct{ dag *DagRef }

func (c callsTheDagTrigger) TriggerJSON() map[string]any {
	c.dag.Task(assetSecondTask, TaskSpec{TaskID: "added_by_trigger"})
	return map[string]any{"classpath": "a.B", "kwargs": map[string]any{}}
}

func TestAuthorAssetCodeRunsWithoutTheDagLock(t *testing.T) {
	tests := map[string]struct {
		spec func(d *DagRef) TaskSpec
		task string
	}{
		"an inlet": {
			func(d *DagRef) TaskSpec { return TaskSpec{Inlets: []AssetLike{callsTheDagAsset{d}}} },
			"added_by_asset",
		},
		"an outlet": {
			func(d *DagRef) TaskSpec { return TaskSpec{Outlets: []AssetLike{callsTheDagAsset{d}}} },
			"added_by_asset",
		},
		"the trigger of a watcher on an outlet": {
			func(d *DagRef) TaskSpec {
				watched := Asset{
					Name:     "w",
					Watchers: []AssetWatcher{{Name: "w", Trigger: callsTheDagTrigger{d}}},
				}
				return TaskSpec{Outlets: []AssetLike{watched}}
			},
			"added_by_trigger",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			d := Dag("d")
			spec := tc.spec(d)
			spec.TaskID = "main"
			finishes(t, func() { d.Task(assetPokeFile, spec) })
			assert.Contains(t, d.tasksByID, tc.task)
			assert.Contains(t, d.tasksByID, "main")
		})
	}
}

// The expected forms were copied from what Python writes for the same inlets and outlets, of a task
// or a mapped task of a Dag in Dag serialization. The test does not run Python.
func TestTaskAssetFormsEqualWhatPythonWrites(t *testing.T) {
	read := Asset{Name: "m_in", URI: "s3://m/in", Group: "g", Extra: AssetExtra{"k": 1}}
	written := Asset{Name: "m_out", URI: "m_out"}
	byName, byURI := AssetRef{Name: "by_name"}, AssetRef{URI: "s3://x/by_uri"}
	alias := AssetAlias{Name: "al", Group: "g"}

	dag := Dag("d")
	producer := dag.Task(assetProduceRows, TaskSpec{TaskID: "producer"})
	dag.Task(assetFirstTask, TaskSpec{
		TaskID: "refs", Inlets: []AssetLike{byName, byURI}, Outlets: []AssetLike{alias},
	})
	dag.MappedTask(assetReadRows, Inputs(Expand(producer)), TaskSpec{
		TaskID: "mapped", Inlets: []AssetLike{read, byName}, Outlets: []AssetLike{written},
	})
	serialized := serializedDag(t, dag)

	jsonOf := func(v any) string {
		raw, err := json.Marshal(v)
		require.NoError(t, err)
		return string(raw)
	}
	refs := serializedTask(t, serialized, "refs")
	assert.JSONEq(t, `[{"__type": "asset_ref", "__var": {"name": "by_name"}},
		{"__type": "asset_ref", "__var": {"uri": "s3://x/by_uri"}}]`, jsonOf(refs["inlets"]))
	assert.JSONEq(t, `[{"__type": "asset_alias", "__var": {"group": "g", "name": "al"}}]`,
		jsonOf(refs["outlets"]))

	partial := serializedTask(t, serialized, "mapped")["partial_kwargs"].(map[string]any)
	assert.JSONEq(t, `[
		{"__type": "asset", "__var": {"name": "m_in", "uri": "s3://m/in", "group": "g", "extra": {"k": 1}}},
		{"__type": "asset_ref", "__var": {"name": "by_name"}}]`, jsonOf(partial["inlets"]))
	assert.JSONEq(t, `[{"__type": "asset",
		"__var": {"name": "m_out", "uri": "m_out", "group": "asset", "extra": {}}}]`,
		jsonOf(partial["outlets"]))
}
