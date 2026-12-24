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
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/apache/airflow/go-sdk/internal/assetkey"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

var _ sdk.AssetClient = (*CoordinatorClient)(nil)

// InletEvents returns the accessor of the events of an inlet of the task. Its methods return an error
// when the asset is not an inlet.
func (c *CoordinatorClient) InletEvents(asset sdk.AssetKeyer) sdk.InletEventAccessor {
	if c.assets == nil {
		return inletEventsError{errors.New("airflow.InletEvents: this client has no task assets")}
	}
	if isNilKeyer(asset) {
		return inletEventsError{errors.New("airflow.InletEvents: asset cannot be nil")}
	}
	key := asset.AssetKey()
	if assetkey.KindOf(key) == assetkey.Invalid {
		return inletEventsError{fmt.Errorf("airflow.InletEvents: %s", assetkey.Label(key))}
	}
	if !validKey(key) {
		return inletEventsError{
			errors.New("airflow.InletEvents: the asset's name or URI is not valid UTF-8"),
		}
	}
	return &inletEvents{assets: c.assets, key: key}
}

// isNilKeyer reports whether asset is nil or holds a nil pointer, which a method call would panic on.
func isNilKeyer(asset sdk.AssetKeyer) bool {
	if asset == nil {
		return true
	}
	value := reflect.ValueOf(asset)
	return value.Kind() == reflect.Pointer && value.IsNil()
}

// validKey reports whether every string of key is valid UTF-8, which the supervisor needs to decode it.
func validKey(key sdk.AssetKey) bool {
	return utf8.ValidString(key.Name) && utf8.ValidString(key.URI) &&
		utf8.ValidString(key.AliasName)
}

// inletEventsError is the accessor of an inlet that cannot be read: every method returns err.
type inletEventsError struct{ err error }

func (e inletEventsError) Query(
	context.Context,
	...sdk.InletEventQueryParams,
) ([]sdk.AssetEvent, error) {
	return nil, e.err
}

func (e inletEventsError) First(
	context.Context,
	...sdk.InletEventQueryParams,
) (*sdk.AssetEvent, error) {
	return nil, e.err
}

func (e inletEventsError) Last(
	context.Context,
	...sdk.InletEventQueryParams,
) (*sdk.AssetEvent, error) {
	return nil, e.err
}

// inletTarget says what an inlet event query asks Airflow about: an asset by its name and URI, or one
// of them, or an alias.
type inletTarget struct{ alias, name, uri string }

// inletTarget finds what a query for the events of key asks about, as Python's InletEventsAccessors
// finds it: an asset among the inlets, which is also the asset an inlet reference points at, is asked
// for by its name and URI, and a reference by the one it holds; an alias among the inlets by its name.
// An asset is matched by its name and its stored URI, and a reference by its name or its URI.
func (a *runAssets) inletTarget(ctx context.Context, key sdk.AssetKey) (inletTarget, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.normalizeDeclared(ctx); err != nil {
		return inletTarget{}, err
	}
	notInlet := fmt.Errorf(
		"airflow.InletEvents: %s is not an inlet of this task",
		assetkey.Label(key),
	)
	if assetkey.KindOf(key) == assetkey.Alias {
		if !slices.ContainsFunc(
			a.inlets,
			func(inlet profile) bool { return inlet.AliasName == key.AliasName },
		) {
			return inletTarget{}, notInlet
		}
		return inletTarget{alias: key.AliasName}, nil
	}
	var assets []foundAsset
	for _, inlet := range a.inlets {
		switch assetkey.KindOf(inlet) {
		case assetkey.Concrete:
			assets = append(assets, foundAsset{name: inlet.Name, uri: inlet.URI})
		case assetkey.NameRef, assetkey.URIRef:
			found, err := a.lookUp(ctx, inlet)
			if err != nil {
				return inletTarget{}, err
			}
			if found != nil {
				assets = append(assets, *found)
			}
		}
	}
	switch assetkey.KindOf(key) {
	case assetkey.Concrete:
		name, uri, err := a.keyOf(ctx, key)
		if err != nil {
			return inletTarget{}, err
		}
		if slices.ContainsFunc(
			assets,
			func(asset foundAsset) bool { return asset.name == name && asset.uri == uri },
		) {
			return inletTarget{name: name, uri: uri}, nil
		}
	case assetkey.NameRef:
		if i := slices.IndexFunc(assets, func(asset foundAsset) bool { return asset.name == key.Name }); i >= 0 {
			return inletTarget{name: assets[i].name}, nil
		}
	case assetkey.URIRef:
		if i := slices.IndexFunc(assets, func(asset foundAsset) bool { return asset.uri == key.URI }); i >= 0 {
			return inletTarget{uri: assets[i].uri}, nil
		}
	}
	return inletTarget{}, notInlet
}

// inletEvents is the accessor of the events of one inlet.
type inletEvents struct {
	assets *runAssets
	key    sdk.AssetKey
}

func (i *inletEvents) Query(
	ctx context.Context,
	params ...sdk.InletEventQueryParams,
) ([]sdk.AssetEvent, error) {
	filters, err := oneParams("Query", params)
	if err != nil {
		return nil, err
	}
	return i.fetch(ctx, filters)
}

func (i *inletEvents) First(
	ctx context.Context,
	params ...sdk.InletEventQueryParams,
) (*sdk.AssetEvent, error) {
	return i.one(ctx, "First", params, sdk.Ascending)
}

func (i *inletEvents) Last(
	ctx context.Context,
	params ...sdk.InletEventQueryParams,
) (*sdk.AssetEvent, error) {
	return i.one(ctx, "Last", params, sdk.Descending)
}

// one returns the event at one end of the order: the query takes the first of the oldest or the newest.
func (i *inletEvents) one(
	ctx context.Context,
	method string,
	params []sdk.InletEventQueryParams,
	order sdk.SortOrder,
) (*sdk.AssetEvent, error) {
	filters, err := oneParams(method, params)
	if err != nil {
		return nil, err
	}
	if filters.Limit != 0 || filters.Order != 0 {
		return nil, fmt.Errorf(
			"airflow.InletEvents: %s: params cannot set Limit or Order, "+
				"which %s sets itself",
			method,
			method,
		)
	}
	filters.Order, filters.Limit = order, 1
	events, err := i.fetch(ctx, filters)
	if err != nil || len(events) == 0 {
		return nil, err
	}
	return &events[0], nil
}

// oneParams returns the one params of a call, or the zero one when there is none.
func oneParams(
	method string,
	params []sdk.InletEventQueryParams,
) (sdk.InletEventQueryParams, error) {
	switch len(params) {
	case 0:
		return sdk.InletEventQueryParams{}, nil
	case 1:
		return params[0], checkParams(method, params[0])
	}
	return sdk.InletEventQueryParams{}, fmt.Errorf(
		"airflow.InletEvents: %s takes at most one InletEventQueryParams, got %d",
		method,
		len(params),
	)
}

// checkParams refuses a filter that Airflow cannot read: a string that is not valid UTF-8, an order
// that is none of unset, Ascending and Descending, a negative limit, and an Extra key that holds an
// "=", where Airflow ends the key.
func checkParams(method string, params sdk.InletEventQueryParams) error {
	if params.Order != 0 && params.Order != sdk.Ascending && params.Order != sdk.Descending {
		return fmt.Errorf("airflow.InletEvents: %s: Order %d is neither Ascending nor Descending",
			method, params.Order)
	}
	if params.Limit < 0 {
		return fmt.Errorf(
			"airflow.InletEvents: %s: Limit %d is negative; use 0 for no limit",
			method,
			params.Limit,
		)
	}
	for key := range params.Extra {
		if strings.Contains(key, "=") {
			return fmt.Errorf(
				"airflow.InletEvents: %s: the Extra key %q contains \"=\", which Airflow reads as the end "+
					"of the key",
				method,
				key,
			)
		}
	}
	texts := []struct{ name, value string }{
		{"PartitionKey", params.PartitionKey},
		{"PartitionKeyRegexpPattern", params.PartitionKeyRegexpPattern},
	}
	for key, value := range params.Extra {
		texts = append(texts, struct{ name, value string }{"an Extra key", key},
			struct{ name, value string }{"an Extra value", value})
	}
	for _, text := range texts {
		if !utf8.ValidString(text.value) {
			return fmt.Errorf("airflow.InletEvents: %s: %s is not valid UTF-8", method, text.name)
		}
	}
	return nil
}

// fetch asks Airflow for the events that filters selects.
func (i *inletEvents) fetch(
	ctx context.Context,
	filters sdk.InletEventQueryParams,
) ([]sdk.AssetEvent, error) {
	target, err := i.assets.inletTarget(ctx, i.key)
	if err != nil {
		return nil, err
	}
	var request any
	ascending := filters.Order != sdk.Descending
	after, before := timePtr(filters.After), timePtr(filters.Before)
	// An unset filter is a zero value, which the message leaves out.
	var limit, partitionKey, pattern any = filters.Limit, filters.PartitionKey, filters.PartitionKeyRegexpPattern
	var extra *genmodels.Extra
	if len(filters.Extra) > 0 {
		pairs := genmodels.Extra{}
		for key, value := range filters.Extra {
			pairs[key] = value
		}
		extra = &pairs
	}
	call := "GetAssetEventByAsset"
	if target.alias != "" {
		call = "GetAssetEventByAssetAlias"
		request = genmodels.GetAssetEventByAssetAlias{
			AliasName: target.alias, After: after, Before: before, Ascending: &ascending, Limit: limit,
			PartitionKey: partitionKey, PartitionKeyRegexpPattern: pattern, Extra: extra,
		}
	} else {
		var name, uri any
		if target.name != "" {
			name = target.name
		}
		if target.uri != "" {
			uri = target.uri
		}
		request = genmodels.GetAssetEventByAsset{
			Name: name, URI: uri, After: after, Before: before, Ascending: &ascending, Limit: limit,
			PartitionKey: partitionKey, PartitionKeyRegexpPattern: pattern, Extra: extra,
		}
	}
	var result genmodels.AssetEventsResult
	if err := i.assets.client.assetCall(ctx, call, genmodels.TypeAssetEventsResult, request, &result); err != nil {
		return nil, err
	}
	events := make([]sdk.AssetEvent, len(result.AssetEvents))
	for n, event := range result.AssetEvents {
		var extra genmodels.Extra
		if event.Extra != nil {
			extra = *event.Extra
		}
		var assetExtra genmodels.Extra
		if event.Asset.Extra != nil {
			assetExtra = *event.Asset.Extra
		}
		events[n] = sdk.AssetEvent{
			ID:        event.ID,
			Timestamp: time.Time(event.Timestamp),
			Extra:     extraMap(extra),
			Asset: sdk.AssetInfo{
				Name: event.Asset.Name, URI: event.Asset.URI, Group: event.Asset.Group,
				Extra: extraMap(assetExtra),
			},
			SourceDagID:    ifaceString(event.SourceDagID),
			SourceTaskID:   ifaceString(event.SourceTaskID),
			SourceRunID:    ifaceString(event.SourceRunID),
			SourceMapIndex: ifaceIntPtr(event.SourceMapIndex),
			PartitionKey:   ifaceString(event.PartitionKey),
		}
	}
	return events, nil
}

// timePtr returns the instant as the wire time. The zero time, which is an unset filter, is left out
// of the message.
func timePtr(t time.Time) *genmodels.Time { return genmodels.TimePtr(t.UTC()) }
