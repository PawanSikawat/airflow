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

package execution

import (
	"context"
	"fmt"
	"slices"
	"unicode/utf8"

	"github.com/apache/airflow/go-sdk/internal/assetkey"
	"github.com/apache/airflow/go-sdk/internal/timetabledef"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/pkg/sdkcontext"
	"github.com/apache/airflow/go-sdk/sdk"
)

// maxPartitionKeyLength is the longest partition key Airflow takes, which is the width of its StringID
// column. Python counts characters, as len does, and so does the SDK.
const maxPartitionKeyLength = 250

// outletKey says where the events of an outlet are recorded: an asset by its name and its URI, or an
// alias by its name.
type outletKey struct{ alias, name, uri string }

var _ sdkcontext.TaskAssets = (*runAssets)(nil)

// OutletEvents returns the recorder of the events of asset, which is the same for the same outlet. An
// asset or an alias that is not an outlet gets a recorder that works and drops what it records, after
// one error in the task log, where Python sends the events and Airflow drops them.
//
// It returns an error for a reference that points at no asset.
func (a *runAssets) OutletEvents(
	ctx context.Context,
	asset sdkcontext.AssetRef,
) (sdkcontext.OutletRecorder, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var key outletKey
	var declared bool
	switch assetkey.KindOf(asset.Key) {
	case assetkey.Alias:
		key = outletKey{alias: asset.Key.AliasName}
		declared = slices.ContainsFunc(a.outlets, func(outlet profile) bool {
			return outlet.AliasName == asset.Key.AliasName
		})
	case assetkey.Concrete:
		name, uri, err := a.keyOf(ctx, asset.Key)
		if err != nil {
			return nil, err
		}
		key = outletKey{name: name, uri: uri}
		if declared, err = a.isOutlet(ctx, name, uri); err != nil {
			return nil, err
		}
	case assetkey.NameRef, assetkey.URIRef:
		found, err := a.lookUp(ctx, asset.Key)
		if err != nil {
			return nil, err
		}
		if found == nil {
			return nil, fmt.Errorf("airflow.OutletEvents: %s points at no asset", asset.Label)
		}
		key = outletKey{name: found.name, uri: found.uri}
		if declared, err = a.isOutlet(ctx, found.name, found.uri); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf(
			"airflow.OutletEvents: %s is not an asset, a reference or an alias", asset.Label)
	}
	recorder, ok := a.recorders[key]
	if !ok {
		if !declared {
			a.logger.ErrorContext(ctx, "airflow.OutletEvents: "+asset.Label+
				" is not an outlet of this task; its events are dropped")
		}
		recorder = &outletRecorder{
			assets: a, ctx: ctx, key: key, declared: declared, label: asset.Label,
			extra: map[string]any{}, partitions: map[string]bool{},
		}
		a.recorders[key] = recorder
		a.order = append(a.order, key)
	}
	return recorder, nil
}

// keyOf returns the name and the URI that Airflow stores for the asset key, which are the key that
// Python's AssetUniqueKey.from_asset makes: the asset's name, and its URI as the handler of its scheme
// normalizes it. Two assets of one name and two URIs are two assets. A URI that the task already has in
// the form Airflow stores, in its own definitions or an earlier lookup, is not sent to the
// supervisor, and any other is sent once per task instance. The caller holds the lock.
func (a *runAssets) keyOf(ctx context.Context, key sdk.AssetKey) (name, uri string, err error) {
	if err := a.normalizeDeclared(ctx); err != nil {
		return "", "", err
	}
	if a.holds(key.Name, key.URI) {
		return key.Name, key.URI, nil
	}
	stored, ok := a.normalizedURIs[key.URI]
	if !ok {
		normalized, err := a.normalize(ctx, []string{key.URI})
		if err != nil {
			return "", "", err
		}
		stored = normalized[key.URI]
		a.normalizedURIs[key.URI] = stored
	}
	return key.Name, stored, nil
}

// holds reports whether the task has the asset with that name and that URI in the form Airflow stores
// it: among its own inlets, outlets and schedule assets, or in an earlier lookup of a reference.
func (a *runAssets) holds(name, uri string) bool {
	for _, list := range [][]profile{a.outlets, a.inlets, a.scheduled} {
		for _, p := range list {
			if assetkey.KindOf(p) == assetkey.Concrete && p.Name == name && p.URI == uri {
				return true
			}
		}
	}
	for _, found := range a.lookups {
		if found != nil && found.name == name && found.uri == uri {
			return true
		}
	}
	return false
}

// isOutlet reports whether the asset with that name and that URI is an outlet of the task: an asset
// outlet, or the asset that an outlet reference points at. The caller holds the lock.
func (a *runAssets) isOutlet(ctx context.Context, name, uri string) (bool, error) {
	for _, outlet := range a.outlets {
		if assetkey.KindOf(outlet) == assetkey.Concrete && outlet.Name == name &&
			outlet.URI == uri {
			return true, nil
		}
	}
	for _, outlet := range a.outlets {
		if !assetkey.IsRef(outlet) {
			continue
		}
		found, err := a.lookUp(ctx, outlet)
		if err != nil {
			return false, err
		}
		if found != nil && found.name == name && found.uri == uri {
			return true, nil
		}
	}
	return false, nil
}

// apply puts the outlets and the events of the task on its final message, which only a task that
// succeeded sends. A failed, retried or skipped task reports none: their messages have no such field.
func (a *runAssets) apply(succeeded *genmodels.SucceedTask) {
	a.mu.Lock()
	defer a.mu.Unlock()
	outlets := make(genmodels.TaskOutlets, len(a.outlets))
	for i, outlet := range a.outlets {
		outlets[i] = wireProfile(outlet)
	}
	events := genmodels.OutletEvents{}
	for _, key := range a.order {
		if recorder := a.recorders[key]; recorder.declared {
			events = append(events, recorder.events()...)
		}
	}
	succeeded.TaskOutlets = &outlets
	succeeded.OutletEvents = &events
}

// outletRecorder records the events of one outlet. Every method takes the lock of its runAssets,
// which is never held while the author's code runs.
type outletRecorder struct {
	assets *runAssets
	// ctx is the context of the call that made the recorder, which an alias event's lookup of a
	// reference uses, because Add takes none. Once that context is done, an Add that has to look
	// something up fails with its error.
	ctx      context.Context
	key      outletKey
	declared bool
	label    string

	extra       map[string]any
	partitions  map[string]bool
	aliasEvents []map[string]any
}

var _ sdkcontext.OutletRecorder = (*outletRecorder)(nil)

// jsonObject returns the extra as a JSON object the SDK owns, with nil as an empty one.
func jsonObject(extra map[string]any) (map[string]any, error) {
	copied, err := timetabledef.CopyJSON("extra", extra)
	if err != nil {
		return nil, fmt.Errorf("airflow.OutletEvents: extra must be a JSON object: %w", err)
	}
	object, _ := copied.(map[string]any)
	if object == nil {
		object = map[string]any{}
	}
	return object, nil
}

func (r *outletRecorder) SetExtra(extra map[string]any) error {
	copied, err := jsonObject(extra)
	if err != nil {
		return err
	}
	r.assets.mu.Lock()
	defer r.assets.mu.Unlock()
	r.extra = copied
	return nil
}

func (r *outletRecorder) AddPartitions(keys ...string) error {
	if r.key.alias != "" {
		return fmt.Errorf("airflow.OutletEvents: AddPartitions is not supported on %s: "+
			"a partition key belongs to a concrete asset", r.label)
	}
	for _, key := range keys {
		var problem string
		switch length := utf8.RuneCountInString(key); {
		case timetabledef.IsBlank(key):
			problem = "must not be empty or only whitespace"
		case !utf8.ValidString(key):
			problem = "must be valid UTF-8"
		case length > maxPartitionKeyLength:
			return fmt.Errorf(
				"airflow.OutletEvents: a partition key must be at most %d characters, "+
					"got %d",
				maxPartitionKeyLength,
				length,
			)
		}
		if problem != "" {
			return fmt.Errorf("airflow.OutletEvents: a partition key %s, got %q", problem, key)
		}
	}
	r.assets.mu.Lock()
	defer r.assets.mu.Unlock()
	for _, key := range keys {
		r.partitions[key] = true
	}
	return nil
}

func (r *outletRecorder) Add(asset sdkcontext.AssetRef, extra map[string]any) error {
	if r.key.alias == "" {
		r.assets.logger.ErrorContext(
			r.ctx,
			"airflow.OutletEvents: Add is only for an alias outlet, "+
				"but this outlet is "+r.label+"; the event is dropped",
		)
		return nil
	}
	own, err := jsonObject(extra)
	if err != nil {
		return err
	}
	r.assets.mu.Lock()
	defer r.assets.mu.Unlock()
	var name, uri string
	var destinationExtra map[string]any
	switch assetkey.KindOf(asset.Key) {
	case assetkey.Concrete:
		if name, uri, err = r.assets.keyOf(r.ctx, asset.Key); err != nil {
			return err
		}
		destinationExtra = asset.Extra
	case assetkey.NameRef, assetkey.URIRef:
		found, err := r.assets.lookUp(r.ctx, asset.Key)
		if err != nil {
			return err
		}
		if found == nil {
			return fmt.Errorf("airflow.OutletEvents: %s points at no asset", asset.Label)
		}
		name, uri, destinationExtra = found.name, found.uri, found.extra
	default:
		return fmt.Errorf(
			"airflow.OutletEvents: Add takes an asset or a reference, not %s",
			asset.Label,
		)
	}
	// A form from another package may have no extra, which Python's Asset has as {}.
	if destinationExtra == nil {
		destinationExtra = map[string]any{}
	}
	r.aliasEvents = append(r.aliasEvents, map[string]any{
		"source_alias_name": r.key.alias,
		"dest_asset_key":    map[string]any{"name": name, "uri": uri},
		"dest_asset_extra":  destinationExtra,
		"extra":             own,
	})
	return nil
}

// events returns the events of the recorder as Python's _serialize_outlet_events builds them. An asset
// has one, or one for each partition key in code point order. An alias has the events of its Add calls,
// in order. The caller holds the lock.
func (r *outletRecorder) events() []map[string]any {
	if r.key.alias != "" {
		return r.aliasEvents
	}
	destination := map[string]any{"name": r.key.name, "uri": r.key.uri}
	if len(r.partitions) == 0 {
		return []map[string]any{{"dest_asset_key": destination, "extra": r.extra}}
	}
	var events []map[string]any
	for _, key := range timetabledef.SortedKeys(r.partitions) {
		events = append(events, map[string]any{
			"dest_asset_key": destination, "extra": r.extra, "partition_key": key,
		})
	}
	return events
}
