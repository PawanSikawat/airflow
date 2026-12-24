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
	"context"
	"errors"
	"fmt"

	"github.com/apache/airflow/go-sdk/internal/assetkey"
	"github.com/apache/airflow/go-sdk/internal/timetabledef"
	"github.com/apache/airflow/go-sdk/pkg/sdkcontext"
	"github.com/apache/airflow/go-sdk/sdk"
)

// assetRefOf reads an asset, a reference or an alias that the author passed to a method of the
// runtime, from the form it sends to Airflow, so that it is checked as it is when a Dag lists it and
// the runtime runs none of the author's code. prefix names the method in an error.
func assetRefOf(prefix string, item AssetLike) (sdkcontext.AssetRef, error) {
	if isNil(item) {
		return sdkcontext.AssetRef{}, fmt.Errorf("%s: asset cannot be nil", prefix)
	}
	form, err := expressionForm(item)
	if err != nil {
		return sdkcontext.AssetRef{}, fmt.Errorf("%s: %w", prefix, err)
	}
	if message := timetabledef.FirstError(form); message != "" {
		return sdkcontext.AssetRef{}, errors.New(message)
	}
	kind, _ := form["__type"].(string)
	if !taskAssetTypes[kind] {
		return sdkcontext.AssetRef{}, fmt.Errorf(
			"%s: %T is a condition (%s); pass an asset, a reference or an alias",
			prefix,
			item,
			kind,
		)
	}
	if err := checkFormShape(item, kind, form); err != nil {
		return sdkcontext.AssetRef{}, fmt.Errorf("%s: %w", prefix, err)
	}
	key, ok := formKey(kind, form)
	if !ok {
		return sdkcontext.AssetRef{}, fmt.Errorf("%s: %T has no name or URI", prefix, item)
	}
	extra, _ := form["extra"].(map[string]any)
	return sdkcontext.AssetRef{Key: key, Label: assetkey.Label(key), Extra: extra}, nil
}

// OutletEventAccessor records what a task says about one of its outlets: the extra of the event that
// Airflow records when the task succeeds, its partition keys, and for an [AssetAlias] the assets the
// event is about. Get one with [Context.OutletEvents]. Nothing is sent before the task succeeds, and a
// task that fails, retries or skips reports no event.
//
// Every method returns the error that made the accessor, such as a reference that points at no
// asset. The zero value, which no context made, returns the error of a context that has no task
// assets.
//
// The accessors of a task can be used from several goroutines. They share one lock, which a
// request to the supervisor holds: the lookup of a reference, or the normalization of a URI that
// the task does not declare, so another call waits until it is answered.
type OutletEventAccessor struct {
	recorder sdkcontext.OutletRecorder
	err      error
}

// errNoTaskAssets is what an accessor returns when no runtime made its context.
var errNoTaskAssets = errors.New(
	"airflow.OutletEvents: this context has no task assets; only the context of a task that " +
		"the runtime runs has them",
)

// failure returns why the accessor cannot record, or nil when it can.
func (a *OutletEventAccessor) failure() error {
	if a.err != nil {
		return a.err
	}
	if a.recorder == nil {
		return errNoTaskAssets
	}
	return nil
}

// OutletEvents returns the accessor for the events that this task records about asset, an outlet of
// the task. Airflow records an event for each outlet of a task that succeeds, whether or not the task
// calls this, so the accessor is for the extra, the partition keys and the alias events. Getting the
// accessor of an outlet records its event with an empty extra, as in Python. It is the same accessor
// for the same outlet.
//
// An asset or an alias that is not an outlet of the task gets an accessor too, as in Python, and
// its events are dropped after one error in the task log. An asset is matched by its name and its URI
// as Airflow stores it, so the value need not be the one that declares the outlet, and a different URI
// of the same name is another asset. Airflow normalizes the URI with the handler of its scheme, which
// the runtime asks the supervisor to do for a URI the task does not declare, once. A reference is
// looked up on first use and kept for the task instance. A nil asset, an invalid one, a reference
// that points at no asset and a context that the runtime did not make give an accessor whose methods
// return the error.
func (c Context) OutletEvents(asset AssetLike) *OutletEventAccessor {
	ref, err := assetRefOf("airflow.OutletEvents", asset)
	if err != nil {
		return &OutletEventAccessor{err: err}
	}
	var assets sdkcontext.TaskAssets
	if c.Context != nil {
		assets, _ = c.Value(sdkcontext.TaskAssetsKey).(sdkcontext.TaskAssets)
	}
	if assets == nil {
		return &OutletEventAccessor{err: errNoTaskAssets}
	}
	recorder, err := assets.OutletEvents(c, ref)
	if err != nil {
		return &OutletEventAccessor{err: err}
	}
	return &OutletEventAccessor{recorder: recorder}
}

// SetExtra sets the extra of the event, replacing what an earlier call set. An alias outlet has no
// event of its own, so for one this has no effect. extra is copied, and nil is an empty one. It takes
// the values that an asset's Extra takes, and returns an error for any other, or for a string that is
// not valid UTF-8.
func (a *OutletEventAccessor) SetExtra(extra AssetExtra) error {
	if err := a.failure(); err != nil {
		return err
	}
	return a.recorder.SetExtra(extra)
}

// AddPartitions records one event for each of keys, each with the extra of [OutletEventAccessor.SetExtra]
// and that partition key. A key given twice, here or in an earlier call, is one event, and the events
// are sent in code point order of the keys. A key is not empty, not only white space, valid UTF-8 and
// at most 250 characters, as Airflow's column is wide. No key is recorded when one is refused.
//
// It returns an error on the accessor of an [AssetAlias], which has no partition: a partition key
// belongs to a concrete asset.
func (a *OutletEventAccessor) AddPartitions(keys ...string) error {
	if err := a.failure(); err != nil {
		return err
	}
	return a.recorder.AddPartitions(keys...)
}

// Add records an event on the alias that this accessor is for, saying that the task made an event
// for asset, with extra as the extra of the alias event. Airflow creates the asset if it does not
// exist. asset is an [Asset], whose URI Airflow normalizes when it is not one of the task's own, or
// an [AssetRef], which is looked up on first use. The destination's extra is the Asset's Extra, or
// the extra of the asset the reference points at.
//
// A reference is looked up with the context that made the accessor, since Add takes none, so once
// that context is done, an Add that needs the lookup returns its error.
//
// Only the accessor of an alias outlet takes it. On another accessor the call logs an error and
// records nothing, where Python returns silently. It returns an error for a nil asset, an
// [AssetAlias], a reference that points at no asset, and an extra that is not a JSON object.
func (a *OutletEventAccessor) Add(asset AssetLike, extra AssetExtra) error {
	if err := a.failure(); err != nil {
		return err
	}
	ref, err := assetRefOf("airflow.OutletEvents: Add", asset)
	if err != nil {
		return err
	}
	if assetkey.KindOf(ref.Key) == assetkey.Alias {
		return fmt.Errorf(
			"airflow.OutletEvents: Add takes an asset or a reference, not %s",
			ref.Label,
		)
	}
	return a.recorder.Add(ref, extra)
}

// TriggeringAssetEvents returns the events that caused the Dag run of the task, for an asset or an
// alias, as Python's triggering_asset_events does. An [Asset] is matched by its name and its URI as
// Airflow stores it, an [AssetAlias] by the aliases the events came through, and an [AssetRef] by the
// asset it points at, which the runtime looks up once. An asset or an alias with no events, a run that
// no asset event caused and a context that no runtime made return nil, as Python returns an empty
// list. The events are the task's own copies, at every depth.
//
// The method has no error to return, and Python raises for what it cannot answer, so it panics, which
// ends the task as failed, for a nil or invalid asset, for a reference that points at no asset and
// when Airflow cannot be asked.
func (c Context) TriggeringAssetEvents(asset AssetLike) []sdk.TriggeringAssetEvent {
	ref, err := assetRefOf("airflow.TriggeringAssetEvents", asset)
	if err != nil {
		panic(err.Error())
	}
	var assets sdkcontext.TaskAssets
	if c.Context != nil {
		assets, _ = c.Value(sdkcontext.TaskAssetsKey).(sdkcontext.TaskAssets)
	}
	if assets == nil {
		return nil
	}
	events, err := assets.TriggeringEvents(c, ref)
	if err != nil {
		panic("airflow.TriggeringAssetEvents: " + err.Error())
	}
	return events
}

type (
	// InletEventQueryParams are the filters of an inlet event query. See [sdk.InletEventQueryParams].
	InletEventQueryParams = sdk.InletEventQueryParams

	// InletEventAccessor reads the events of one inlet. See [sdk.InletEventAccessor].
	InletEventAccessor = sdk.InletEventAccessor

	// AssetEvent is an event of an asset that an inlet query returns. See [sdk.AssetEvent].
	AssetEvent = sdk.AssetEvent

	// TriggeringAssetEvent is an event that caused the Dag run. See [sdk.TriggeringAssetEvent].
	TriggeringAssetEvent = sdk.TriggeringAssetEvent
)

// The orders of an inlet event query, by time.
const (
	// Ascending is oldest first, which is also what an unset order means.
	Ascending = sdk.Ascending
	// Descending is newest first.
	Descending = sdk.Descending
)

// InletEvents returns the accessor of the events of asset, an inlet of the task, as Python's
// inlet_events does:
//
//	recent, err := airflow.InletEvents(actx, orders).Query(actx, airflow.InletEventQueryParams{
//		Order: airflow.Descending, Limit: 10, PartitionKeyRegexpPattern: "^2026-12-",
//	})
//
// An asset is matched by its name and its URI as Airflow stores it, so a value need not be the one
// that declares the inlet, and a URI of the same name that differs is another asset. A reference
// matches an inlet asset by its name, or by its URI, and an inlet that is a reference is the asset it
// points at. An alias matches an inlet alias by its name. Every method of the accessor asks Airflow and
// returns an error when the asset is not an inlet.
//
// A client that cannot read inlet events, such as a test double, gets an accessor whose methods return
// an error, and not one that claims there are no events. So does a nil or invalid asset.
func InletEvents(actx Context, asset AssetLike) InletEventAccessor {
	ref, err := assetRefOf("airflow.InletEvents", asset)
	if err != nil {
		return inletEventsError{err}
	}
	reader, ok := actx.Client().(sdk.AssetClient)
	if !ok {
		return inletEventsError{errors.New(
			"airflow.InletEvents: this client cannot read inlet events, such as a test double")}
	}
	return reader.InletEvents(ref.Key)
}

// inletEventsError is the accessor that returns the error from every method.
type inletEventsError struct{ err error }

func (e inletEventsError) Query(
	context.Context,
	...InletEventQueryParams,
) ([]sdk.AssetEvent, error) {
	return nil, e.err
}

func (e inletEventsError) First(
	context.Context,
	...InletEventQueryParams,
) (*sdk.AssetEvent, error) {
	return nil, e.err
}

func (e inletEventsError) Last(context.Context, ...InletEventQueryParams) (*sdk.AssetEvent, error) {
	return nil, e.err
}

// AssetStateStore returns the state store of asset, an inlet or an outlet of the task, as Python's
// asset_state_store does:
//
//	store := airflow.AssetStateStore(actx, orders)
//	err := store.Set(actx, "watermark", "2026-12-24")
//
// The state belongs to the asset, not to the task, so every task that reads or writes the asset shares
// it, and Airflow keeps it across Dag runs. An [Asset] and an [AssetRef] by name address it by name,
// whatever the URI of the asset, since Python's accessor does not key on the URI, and an [AssetRef] by
// URI addresses it by the URI it was declared with. An alias is not expanded: the store takes an asset
// or a reference. Every method of the store returns an error when the asset is not an inlet or an outlet
// of the task, for an alias, and for a nil or invalid asset.
//
// A client that cannot reach the store, such as a test double, gets a store whose methods return an
// error.
func AssetStateStore(actx Context, asset AssetLike) sdk.AssetStateStore {
	ref, err := assetRefOf("airflow.AssetStateStore", asset)
	if err != nil {
		return assetStateStoreError{err}
	}
	reader, ok := actx.Client().(sdk.AssetClient)
	if !ok {
		return assetStateStoreError{
			errors.New("airflow.AssetStateStore: this client cannot reach " +
				"the asset state store, such as a test double"),
		}
	}
	return reader.AssetStateStore(ref.Key)
}

// assetStateStoreError is the store that returns the error from every method.
type assetStateStoreError struct{ err error }

func (e assetStateStoreError) Get(
	context.Context,
	string,
) (any, error) {
	return nil, e.err
}

func (e assetStateStoreError) UnmarshalJSONValue(
	context.Context,
	string,
	any,
) error {
	return e.err
}

func (e assetStateStoreError) Set(
	context.Context,
	string,
	any,
) error {
	return e.err
}

func (e assetStateStoreError) Delete(
	context.Context,
	string,
) error {
	return e.err
}

func (e assetStateStoreError) Clear(
	context.Context,
) error {
	return e.err
}
