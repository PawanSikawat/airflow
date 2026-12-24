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

const assets = "airflow.timetables.assets."

// AssetOptions are the optional arguments of [Asset] and [AssetOrTime].
type AssetOptions struct {
	// BatchAssetEvents says whether to consume the queued asset events together in one Dag run. nil
	// takes Airflow's default, which is [scheduler] batch_asset_events, true when the condition
	// needs batching. false is refused for a condition that needs batching: one that has an
	// [airflow.AllOf] of two items or more.
	BatchAssetEvents *bool
}

// Asset runs the Dag when the events of the assets in the condition satisfy it, with Python's
// AssetTriggeredTimetable. A Dag scheduled this way has no time of its own.
func Asset(condition airflow.AssetExpression, opts ...AssetOptions) airflow.Timetable {
	const method = "schedule.Asset"
	name := method + "(...)"
	form, err := timetabledef.ConditionForm(method, condition)
	if err != nil {
		return failed(name, err)
	}
	kwargs := map[string]any{"assets": form}
	if err := batching(method, kwargs, form, opts); err != nil {
		return failed(name, err)
	}
	timetable := built(simple+"AssetTriggeredTimetable", kwargs, name)
	timetable.TakesAssets = true
	return timetable
}

// AssetOrTime runs the Dag when the assets in the condition are ready or when the timetable says,
// with Python's AssetOrTimeSchedule. The timetable is one that schedule or python built, other than
// [Literal], [None] and a timetable that takes assets, and the Dag keeps its limit on active runs
// and whether it creates runs. Airflow reads the timetable as an object, so a [Literal], which is a
// schedule string, is refused here: build the schedule with a builder such as [CronDataInterval].
// Airflow refuses [None] and a timetable that takes assets when it parses a Lang SDK Dag, though a
// Python Dag may hold them.
func AssetOrTime(
	condition airflow.AssetExpression, timetable airflow.Timetable, opts ...AssetOptions,
) airflow.Timetable {
	return assetAndTime("schedule.AssetOrTime", "AssetOrTimeSchedule", condition, timetable, opts)
}

// AssetAndTime runs the Dag when the assets in the condition are ready and the timetable says, with
// Python's AssetAndTimeSchedule. The timetable has the same limits as in [AssetOrTime].
func AssetAndTime(
	condition airflow.AssetExpression, timetable airflow.Timetable,
) airflow.Timetable {
	return assetAndTime("schedule.AssetAndTime", "AssetAndTimeSchedule", condition, timetable, nil)
}

func assetAndTime(
	method, class string,
	condition airflow.AssetExpression,
	timetable airflow.Timetable,
	opts []AssetOptions,
) airflow.Timetable {
	form, err := timetabledef.ConditionForm(method, condition)
	if err != nil {
		return failed(method+"(...)", err)
	}
	inner, err := innerTimetable(method, timetable)
	if err != nil {
		return failed(method+"(...)", err)
	}
	kwargs := map[string]any{"assets": form, "timetable": inner.Wire}
	if err := batching(method, kwargs, form, opts); err != nil {
		return failed(method+"(...)", err)
	}
	outer := built(assets+class, kwargs, fmt.Sprintf("%s(..., %s)", method, inner.Name))
	outer.CanBeScheduled = inner.CanBeScheduled
	outer.ActiveRunsLimit = inner.ActiveRunsLimit
	outer.TakesAssets = true
	return outer
}

// innerTimetable returns the timetable that an asset timetable wraps, or the reason it cannot.
func innerTimetable(method string, timetable airflow.Timetable) (*timetabledef.Timetable, error) {
	if timetable == nil {
		return nil, fmt.Errorf("%s: the timetable is nil", method)
	}
	inner, ok := timetable.(*timetabledef.Timetable)
	if !ok {
		copied, err := timetabledef.CopyJSON("form", timetable.TimetableJSON())
		if err != nil {
			return nil, fmt.Errorf("%s: %T: %w", method, timetable, err)
		}
		form, _ := copied.(map[string]any)
		if !timetabledef.IsTypeAndKwargs(form) && timetabledef.FirstError(form) == "" {
			return nil, fmt.Errorf(
				"%s: %T returned a form that is not {\"__type\", \"__kwargs\"}; the timetable has to come "+
					"from the schedule or python package",
				method,
				timetable,
			)
		}
		return &timetabledef.Timetable{
			Wire: form, Name: fmt.Sprintf("%T", timetable), CanBeScheduled: true,
		}, nil
	}
	switch {
	case inner.IsLiteral:
		return nil, fmt.Errorf("%s: the timetable cannot be %s", method, inner.Name)
	case inner.IsNone:
		return nil, fmt.Errorf("%s: the timetable cannot be schedule.None()", method)
	case inner.TakesAssets:
		return nil, fmt.Errorf("%s: the timetable cannot be a timetable that takes assets", method)
	}
	return inner, nil
}

// batching adds batch_asset_events to kwargs when the options set it, and refuses false for a
// condition that needs batching, as Python's validate does.
func batching(method string, kwargs, form map[string]any, opts []AssetOptions) error {
	for _, opt := range opts {
		if opt.BatchAssetEvents == nil {
			continue
		}
		if !*opt.BatchAssetEvents && timetabledef.RequiresBatching(form) {
			return fmt.Errorf(
				"%s: BatchAssetEvents cannot be false: Asset AND conditions require batching",
				method,
			)
		}
		kwargs["batch_asset_events"] = *opt.BatchAssetEvents
	}
	return nil
}
