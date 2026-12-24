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

package schedule

import (
	"fmt"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/internal/timetabledef"
)

// AssetMapper gives one asset its own partition mapper.
type AssetMapper struct {
	Asset  airflow.AssetLike
	Mapper airflow.PartitionMapper
}

// PartitionedAssetOptions are the optional arguments of [PartitionedAsset].
type PartitionedAssetOptions struct {
	// DefaultMapper maps the partition key of every asset that has no mapper of its own. nil is
	// mapper.Identity().
	DefaultMapper airflow.PartitionMapper
	// Mappers give single assets a mapper of their own. An asset listed twice keeps the last mapper, as
	// a Python dict does. An asset that is not in the condition is Airflow's error.
	Mappers []AssetMapper
	// BatchAssetEvents is as in [AssetOptions]. A rollup mapper needs it too, so false is refused when
	// any mapper is a rollup.
	BatchAssetEvents *bool
}

// PartitionedAsset runs the Dag for each partition key that the events of the assets in the condition
// agree on, with Python's PartitionedAssetTimetable.
func PartitionedAsset(
	condition airflow.AssetExpression, opts ...PartitionedAssetOptions,
) airflow.Timetable {
	const method = "schedule.PartitionedAsset"
	name := method + "(...)"
	form, err := timetabledef.ConditionForm(method, condition)
	if err != nil {
		return failed(name, err)
	}
	kwargs := map[string]any{"assets": form}
	rollup := false
	var batch []AssetOptions
	for _, opt := range opts {
		batch = append(batch, AssetOptions{BatchAssetEvents: opt.BatchAssetEvents})
		if opt.DefaultMapper != nil {
			def, err := timetabledef.MapperFrom(opt.DefaultMapper)
			if err != nil {
				return failed(name, fmt.Errorf("%s: DefaultMapper: %w", method, err))
			}
			kwargs["default_mapper"] = def.Wire
			rollup = rollup || def.IsRollup
		}
		pairs, anyRollup, err := mapperPairs(method, opt.Mappers)
		if err != nil {
			return failed(name, err)
		}
		if len(pairs) > 0 {
			kwargs["mappers"] = pairs
		}
		rollup = rollup || anyRollup
	}
	if err := partitionedBatching(method, kwargs, form, rollup, batch); err != nil {
		return failed(name, err)
	}
	timetable := built(simple+"PartitionedAssetTimetable", kwargs, name)
	timetable.TakesAssets = true
	return timetable
}

// mapperPairs returns the pairs of [asset form, mapper form] that Airflow reads, in the order the
// assets first appear. An asset that appears again, by Python's ==, replaces the mapper where it stood.
func mapperPairs(method string, mappers []AssetMapper) ([]any, bool, error) {
	var pairs []any
	position := map[string]int{}
	rollup := false
	for i, entry := range mappers {
		label := fmt.Sprintf("%s: Mappers[%d]", method, i)
		if entry.Asset == nil {
			return nil, false, fmt.Errorf("%s has no Asset", label)
		}
		asset, err := timetabledef.ConditionForm(label+".Asset", entry.Asset)
		if err != nil {
			return nil, false, err
		}
		mapper, err := timetabledef.MapperFrom(entry.Mapper)
		if err != nil {
			return nil, false, fmt.Errorf("%s.Mapper: %w", label, err)
		}
		rollup = rollup || mapper.IsRollup
		pair := []any{asset, mapper.Wire}
		key := timetabledef.AssetIdentity(asset)
		if at, seen := position[key]; seen {
			pairs[at] = pair
			continue
		}
		position[key] = len(pairs)
		pairs = append(pairs, pair)
	}
	return pairs, rollup, nil
}

// partitionedBatching is batching with the reason that a rollup gives, which takes priority.
func partitionedBatching(
	method string, kwargs, form map[string]any, rollup bool, opts []AssetOptions,
) error {
	if rollup {
		for _, opt := range opts {
			if opt.BatchAssetEvents != nil && !*opt.BatchAssetEvents {
				return fmt.Errorf(
					"%s: BatchAssetEvents cannot be false: Partition rollups require batching",
					method,
				)
			}
		}
	}
	return batching(method, kwargs, form, opts)
}
