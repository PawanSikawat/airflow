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

package schedule_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/internal/timetabledef/snapshottest"
	"github.com/apache/airflow/go-sdk/mapper"
	"github.com/apache/airflow/go-sdk/python"
	"github.com/apache/airflow/go-sdk/schedule"
	"github.com/apache/airflow/go-sdk/sdk"
)

// foreignAssetLike is an AssetLike that package airflow did not define.
type foreignAssetLike struct{ foreignCondition }

func (foreignAssetLike) AssetKey() sdk.AssetKey { return sdk.AssetKey{Name: "x"} }

const partitioned = simple + "PartitionedAssetTimetable"

func kwargsOf(timetable airflow.Timetable) map[string]any {
	return form(timetable).(map[string]any)["__kwargs"].(map[string]any)
}

func TestPartitionedAssetSendsTheConditionTheMappersAndTheOptions(t *testing.T) {
	both := airflow.AllOf(a, b)
	day, hour := mapper.StartOfDay(), mapper.StartOfHour()

	assert.Equal(
		t,
		typed(partitioned, map[string]any{"assets": aForm}),
		form(schedule.PartitionedAsset(a)),
	)
	assert.Equal(t, typed(partitioned, map[string]any{
		"assets":         both.AssetExpressionJSON(),
		"default_mapper": day.PartitionMapperJSON(),
		"mappers": []any{
			[]any{aForm, hour.PartitionMapperJSON()},
			[]any{b.AssetExpressionJSON(), day.PartitionMapperJSON()},
		},
		"batch_asset_events": true,
	}), form(schedule.PartitionedAsset(both, schedule.PartitionedAssetOptions{
		DefaultMapper:    day,
		Mappers:          []schedule.AssetMapper{{Asset: a, Mapper: hour}, {Asset: b, Mapper: day}},
		BatchAssetEvents: &yes,
	})))
}

func TestAPartitionedAssetTakesAReferenceAnAliasAndAPluginMapper(t *testing.T) {
	ref, alias := airflow.AssetRef{URI: "s3://x"}, airflow.AssetAlias{Name: "al", Group: "g"}
	plugin := python.PartitionMapperRef(
		"my_plugin.mappers.FiscalQuarter",
		python.Kwargs{"start_month": 4},
	)
	got := kwargsOf(
		schedule.PartitionedAsset(airflow.AnyOf(a, ref, alias), schedule.PartitionedAssetOptions{
			DefaultMapper: plugin,
			Mappers: []schedule.AssetMapper{
				{Asset: ref, Mapper: mapper.Identity()},
				{Asset: alias, Mapper: plugin},
			},
		}),
	)

	assert.Equal(t, plugin.PartitionMapperJSON(), got["default_mapper"])
	assert.Equal(t, []any{
		[]any{ref.AssetExpressionJSON(), mapper.Identity().PartitionMapperJSON()},
		[]any{alias.AssetExpressionJSON(), plugin.PartitionMapperJSON()},
	}, got["mappers"])
}

// An asset listed twice keeps one pair, where it first stood, with the last mapper: a Python dict
// keyed by assets does the same, and two assets are equal by Python's ==.
func TestAnAssetThatIsListedTwiceKeepsItsPlaceAndTheLastMapper(t *testing.T) {
	first, last, other := mapper.StartOfHour(), mapper.StartOfDay(), mapper.StartOfWeek()
	pairs := func(assets ...airflow.AssetLike) []any {
		mappers := []schedule.AssetMapper{}
		for i, asset := range assets {
			mappers = append(mappers, schedule.AssetMapper{
				Asset: asset, Mapper: []airflow.PartitionMapper{first, other, last}[i%3],
			})
		}
		return kwargsOf(schedule.PartitionedAsset(a, schedule.PartitionedAssetOptions{Mappers: mappers}))["mappers"].([]any)
	}
	pairOf := func(asset airflow.AssetLike, m airflow.PartitionMapper) []any {
		return []any{asset.AssetExpressionJSON(), m.PartitionMapperJSON()}
	}

	assert.Equal(
		t,
		[]any{pairOf(a, last), pairOf(b, other)},
		pairs(a, b, a),
		"the same asset twice",
	)
	for name, same := range map[string]airflow.AssetLike{
		"a name and its URI": airflow.Asset{Name: "a", URI: "a"},
		"the same extra":     airflow.Asset{Name: "a", Extra: airflow.AssetExtra{}},
		"an access control":  airflow.Asset{Name: "a", AccessControl: &airflow.AssetAccessControl{ProducerTeams: []string{"x"}}},
	} {
		assert.Len(t, pairs(a, b, same), 2, name)
	}
	for name, different := range map[string]airflow.AssetLike{
		"another group": airflow.Asset{Name: "a", Group: "g"},
		"another extra": airflow.Asset{Name: "a", Extra: airflow.AssetExtra{"k": 1}},
		"a reference":   airflow.AssetRef{Name: "a"},
		"an alias":      airflow.AssetAlias{Name: "a"},
	} {
		assert.Len(t, pairs(a, b, different), 3, name)
	}
	// Only the names of the watchers count, as in Python: one watcher is not no watcher, and two
	// assets with a watcher of the same name are one asset.
	watched := func(name string) airflow.Asset {
		return airflow.Asset{Name: "a", Watchers: []airflow.AssetWatcher{{
			Name: name, Trigger: python.TriggerRef("a.B", nil),
		}}}
	}
	assert.Len(t, pairs(a, b, watched("w")), 3, "a watcher makes another asset")
	assert.Len(
		t,
		pairs(watched("w"), b, watched("w")),
		2,
		"the same watcher name is the same asset",
	)
	assert.Len(t, pairs(watched("w"), b, watched("v")), 3, "another watcher name is another asset")
	oneAndFloat := airflow.Asset{Name: "n", Extra: airflow.AssetExtra{"k": 1, "l": []any{true}}}
	oneAndFloatToo := airflow.Asset{Name: "n", Extra: airflow.AssetExtra{"l": []any{1.0}, "k": 1.0}}
	assert.Len(t, pairs(oneAndFloat, oneAndFloatToo), 1, "1, 1.0 and true are one value to Python")
}

func TestPartitionedAssetRefusesFalseBatchingForARollupAndAConditionThatNeedsIt(t *testing.T) {
	rollup := mapper.Rollup(
		mapper.RollupSpec{Upstream: mapper.StartOfHour(), Window: mapper.DayWindow()},
	)
	const rollups = "schedule.PartitionedAsset: BatchAssetEvents cannot be false: Partition rollups require batching"
	const ands = "schedule.PartitionedAsset: BatchAssetEvents cannot be false: Asset AND conditions require batching"
	for name, tc := range map[string]struct {
		condition airflow.AssetExpression
		options   schedule.PartitionedAssetOptions
		err       string
	}{
		"a rollup as the default": {a, schedule.PartitionedAssetOptions{DefaultMapper: rollup}, rollups},
		"a rollup for one asset":  {a, schedule.PartitionedAssetOptions{Mappers: []schedule.AssetMapper{{Asset: a, Mapper: rollup}}}, rollups},
		"a rollup and an AND":     {airflow.AllOf(a, b), schedule.PartitionedAssetOptions{DefaultMapper: rollup}, rollups},
		"an AND with no rollup":   {airflow.AllOf(a, b), schedule.PartitionedAssetOptions{DefaultMapper: mapper.Identity()}, ands},
		"no rollup, and no AND":   {a, schedule.PartitionedAssetOptions{DefaultMapper: mapper.Identity()}, ""},
	} {
		for option, batch := range map[string]*bool{"unset": nil, "true": &yes, "false": &no} {
			tc.options.BatchAssetEvents = batch
			message := errorOf(schedule.PartitionedAsset(tc.condition, tc.options))
			if batch == &no && tc.err != "" {
				assert.Equal(t, tc.err, message, "%s, %s", name, option)
			} else {
				assert.Empty(t, message, "%s, %s", name, option)
			}
		}
	}
}

func TestPartitionedAssetRefusesWhatItCannotUse(t *testing.T) {
	var noCondition airflow.AssetExpression
	for name, tc := range map[string]struct {
		timetable airflow.Timetable
		err       string
	}{
		"no condition": {schedule.PartitionedAsset(noCondition), "schedule.PartitionedAsset: the condition is nil"},
		"no asset for a mapper": {
			schedule.PartitionedAsset(a, schedule.PartitionedAssetOptions{
				Mappers: []schedule.AssetMapper{{Mapper: mapper.Identity()}},
			}),
			"schedule.PartitionedAsset: Mappers[0] has no Asset",
		},
		"no mapper for an asset": {
			schedule.PartitionedAsset(a, schedule.PartitionedAssetOptions{
				Mappers: []schedule.AssetMapper{{Asset: a}, {Asset: b, Mapper: mapper.Identity()}},
			}),
			"schedule.PartitionedAsset: Mappers[0].Mapper: the partition mapper is nil",
		},
		"a default that failed": {
			schedule.PartitionedAsset(a, schedule.PartitionedAssetOptions{DefaultMapper: mapper.FixedKey("")}),
			"mapper.FixedKey: downstreamKey cannot be empty",
		},
		"a foreign reference with both a name and a uri in the condition": {
			schedule.PartitionedAsset(airflow.AllOf(
				a, foreignCondition{"__type": "asset_ref", "name": "n", "uri": "u://n"},
			)),
			"schedule.PartitionedAsset: airflow.assetCondition returned a condition whose objects[1] is " +
				"an asset_ref form with both a name and a uri; Python's AssetRef takes exactly one",
		},
		"a foreign alias with a uri as the asset of a mapper": {
			schedule.PartitionedAsset(a, schedule.PartitionedAssetOptions{
				Mappers: []schedule.AssetMapper{{
					Asset:  foreignAssetLike{foreignCondition{"__type": "asset_alias", "name": "al", "uri": "u://al"}},
					Mapper: mapper.Identity(),
				}},
			}),
			"schedule.PartitionedAsset: Mappers[0].Asset: schedule_test.foreignAssetLike returned an " +
				"asset_alias form with a uri; Python's AssetAlias has a name and a group only",
		},
		"an invalid asset for a mapper": {
			schedule.PartitionedAsset(a, schedule.PartitionedAssetOptions{
				Mappers: []schedule.AssetMapper{{Asset: airflow.Asset{}, Mapper: mapper.Identity()}},
			}),
			"airflow.Asset: set Name or URI",
		},
	} {
		t.Run(name, func(t *testing.T) { assert.Equal(t, tc.err, errorOf(tc.timetable)) })
	}
}

// partitionedTimetable uses every option of schedule.PartitionedAsset.
var partitionedTimetable = schedule.PartitionedAsset(
	airflow.AllOf(a, b), schedule.PartitionedAssetOptions{
		DefaultMapper: mapper.StartOfDay(), BatchAssetEvents: &yes,
		Mappers: []schedule.AssetMapper{{Asset: a, Mapper: mapper.Identity()}},
	})

func init() { otherTimetables = append(otherTimetables, partitionedTimetable) }

func TestPartitionedAssetOnlyUsesParametersThatAirflowReads(t *testing.T) {
	snapshottest.RequireKnownParameters(t, snapshottest.Load(t), form(partitionedTimetable))
}
