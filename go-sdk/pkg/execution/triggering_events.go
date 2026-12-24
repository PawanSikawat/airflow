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
	"time"

	"github.com/apache/airflow/go-sdk/internal/assetkey"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/pkg/sdkcontext"
	"github.com/apache/airflow/go-sdk/sdk"
)

// consumedEvents reads the events that caused the Dag run from the run context, once.
func consumedEvents(wire []genmodels.AssetEventDagRunReference) []sdk.TriggeringAssetEvent {
	events := make([]sdk.TriggeringAssetEvent, len(wire))
	for i, event := range wire {
		aliases := make([]string, len(event.SourceAliases))
		for j, alias := range event.SourceAliases {
			aliases[j] = alias.Name
		}
		events[i] = sdk.TriggeringAssetEvent{
			Timestamp: time.Time(event.Timestamp),
			Extra:     extraMap(event.Extra),
			Asset: sdk.AssetInfo{
				Name:  event.Asset.Name,
				URI:   event.Asset.URI,
				Extra: extraMap(event.Asset.Extra),
			},
			SourceDagID:    ifaceString(event.SourceDagID),
			SourceTaskID:   ifaceString(event.SourceTaskID),
			SourceRunID:    ifaceString(event.SourceRunID),
			SourceMapIndex: ifaceIntPtr(event.SourceMapIndex),
			SourceAliases:  aliases,
			PartitionKey:   ifaceString(event.PartitionKey),
		}
	}
	return events
}

// extraMap returns the extra of an event as a plain map, empty when there is none.
func extraMap(extra genmodels.Extra) map[string]any {
	out := make(map[string]any, len(extra))
	for key, value := range extra {
		out[key] = value
	}
	return out
}

// ifaceIntPtr returns a pointer to the integer in a nullable number field, or nil.
func ifaceIntPtr(v any) *int {
	n, ok := ifaceNumber[int](v)
	if !ok {
		return nil
	}
	return &n
}

// cloneEvent returns a copy of event that shares nothing with it, at any depth, so that a task that
// changes what it was given changes nothing for a later call.
func cloneEvent(event sdk.TriggeringAssetEvent) sdk.TriggeringAssetEvent {
	event.Extra = cloneValue(event.Extra).(map[string]any)
	event.Asset.Extra = cloneValue(event.Asset.Extra).(map[string]any)
	event.SourceAliases = slices.Clone(event.SourceAliases)
	if event.SourceMapIndex != nil {
		index := *event.SourceMapIndex
		event.SourceMapIndex = &index
	}
	return event
}

// cloneValue copies the maps and slices of a decoded JSON value.
func cloneValue(value any) any {
	switch value := value.(type) {
	case map[string]any:
		copied := make(map[string]any, len(value))
		for key, item := range value {
			copied[key] = cloneValue(item)
		}
		return copied
	case []any:
		copied := make([]any, len(value))
		for i, item := range value {
			copied[i] = cloneValue(item)
		}
		return copied
	}
	return value
}

// TriggeringEvents returns the events that caused the Dag run for asset. A reference is looked up once
// and matched with the name and URI of the asset it points at. No event is nil.
func (a *runAssets) TriggeringEvents(
	ctx context.Context,
	asset sdkcontext.AssetRef,
) ([]sdk.TriggeringAssetEvent, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var matches func(event sdk.TriggeringAssetEvent) bool
	switch assetkey.KindOf(asset.Key) {
	case assetkey.Alias:
		matches = func(event sdk.TriggeringAssetEvent) bool {
			return slices.Contains(event.SourceAliases, asset.Key.AliasName)
		}
	case assetkey.Concrete:
		name, uri, err := a.keyOf(ctx, asset.Key)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", asset.Label, err)
		}
		matches = func(event sdk.TriggeringAssetEvent) bool {
			return event.Asset.Name == name && event.Asset.URI == uri
		}
	case assetkey.NameRef, assetkey.URIRef:
		found, err := a.lookUp(ctx, asset.Key)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", asset.Label, err)
		}
		if found == nil {
			return nil, fmt.Errorf("%s points at no asset", asset.Label)
		}
		matches = func(event sdk.TriggeringAssetEvent) bool {
			return event.Asset.Name == found.name && event.Asset.URI == found.uri
		}
	default:
		return nil, fmt.Errorf("%s is not an asset, a reference or an alias", asset.Label)
	}
	var events []sdk.TriggeringAssetEvent
	for _, event := range a.consumed {
		if matches(event) {
			events = append(events, cloneEvent(event))
		}
	}
	return events, nil
}
