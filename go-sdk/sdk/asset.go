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

package sdk

import (
	"context"
	"time"
)

// AssetExtra is the extra of an asset or of an asset event: a JSON object. It is an alias of
// map[string]any, so a plain map literal fits.
type AssetExtra = map[string]any

// AssetKey names an asset, or an asset alias, without the types that [airflow.Asset],
// [airflow.AssetRef] and [airflow.AssetAlias] carry. Name and URI are set for an asset, one of them
// for a reference, and AliasName for an alias.
type AssetKey struct{ Name, URI, AliasName string }

// AssetKeyer is implemented by every asset type of package airflow, and by [AssetKey] itself. It exists
// because package sdk cannot import package airflow.
type AssetKeyer interface{ AssetKey() AssetKey }

// AssetKey returns the key itself, so that a key can be passed where an [AssetKeyer] is taken.
func (k AssetKey) AssetKey() AssetKey { return k }

// AssetInfo is an asset as an event names it. Group is empty for an event that triggered a Dag run,
// which carries no group.
type AssetInfo struct {
	Name, URI, Group string
	Extra            AssetExtra
}

// TriggeringAssetEvent is an event that caused the Dag run of the running task, as Airflow lists it
// in the run context. Its maps and slices are the task's own copies.
type TriggeringAssetEvent struct {
	Timestamp time.Time
	// Extra is the extra of the event, empty when it has none.
	Extra AssetExtra
	Asset AssetInfo
	// SourceDagID, SourceTaskID and SourceRunID name the task instance that made the event, and are
	// empty for an event no task made.
	SourceDagID, SourceTaskID, SourceRunID string
	// SourceMapIndex is the map index of that task instance, which is -1 for a task that is not mapped,
	// and nil for an event no task made.
	SourceMapIndex *int
	// SourceAliases are the names of the aliases the event came through.
	SourceAliases []string
	// PartitionKey is the partition key of the event, empty when it has none.
	PartitionKey string
}

// SortOrder is the order of the events a query returns, by time. Its zero value is unset, which is
// oldest first as Python's InletEventsAccessor does by default.
type SortOrder int

const (
	// Ascending is oldest first, which is also what an unset order means.
	Ascending SortOrder = iota + 1
	// Descending is newest first.
	Descending
)

// InletEventQueryParams are the filters of an inlet event query, as Python's InletEventsAccessor
// methods are. A filter that is not set is not sent.
type InletEventQueryParams struct {
	// After and Before keep the events at or after, and at or before, an instant. The zero time is unset.
	After, Before time.Time
	// Order is the order of the events, oldest first when it is unset. First and Last refuse any
	// Order, even Ascending, because each sets its own.
	Order SortOrder
	// Limit is the most events to return. 0 is no limit, and a negative Limit is refused.
	Limit int
	// PartitionKey keeps the events with exactly this partition key. "" is unset.
	PartitionKey string
	// PartitionKeyRegexpPattern keeps the events whose partition key matches a regular expression, which
	// Airflow's database evaluates. "" is unset.
	PartitionKeyRegexpPattern string
	// Extra keeps the events whose extra holds each of these strings under these keys. A key cannot
	// contain "=", which Airflow reads as the end of the key, so a key that does is refused.
	Extra map[string]string
}

// AssetEvent is an event of an asset, as an inlet of a task reads it with [InletEventAccessor].
type AssetEvent struct {
	ID        int
	Timestamp time.Time
	// Extra is the extra of the event, empty when it has none.
	Extra AssetExtra
	Asset AssetInfo
	// SourceDagID, SourceTaskID and SourceRunID name the task instance that made the event, and are
	// empty for an event no task made.
	SourceDagID, SourceTaskID, SourceRunID string
	// SourceMapIndex is the map index of that task instance, which is -1 for a task that is not mapped,
	// and nil for an event no task made.
	SourceMapIndex *int
	// PartitionKey is the partition key of the event, empty when it has none.
	PartitionKey string
}

// InletEventAccessor reads the events of one inlet of the task. Get one with airflow.InletEvents. Each
// call asks Airflow, and nothing is kept. A call returns an error when the asset is not an inlet of
// the task.
type InletEventAccessor interface {
	// Query returns the events that params selects, at most one params, oldest first unless Order says
	// otherwise.
	Query(ctx context.Context, params ...InletEventQueryParams) ([]AssetEvent, error)
	// First returns the oldest event that params selects, or nil when there is none. It returns an
	// error when params sets Limit or Order, which it sets itself.
	First(ctx context.Context, params ...InletEventQueryParams) (*AssetEvent, error)
	// Last returns the newest event that params selects, or nil. It returns an error for the same
	// params as First.
	Last(ctx context.Context, params ...InletEventQueryParams) (*AssetEvent, error)
}

// AssetClient reads the events of the inlets of the running task instance. It is not part of [Client],
// so a fake client that implements Client keeps compiling; the client the runtime gives a task
// implements it. See airflow.InletEvents.
type AssetClient interface {
	// InletEvents returns the accessor of the events of an inlet. Its methods return an error when
	// asset is not an inlet of the task.
	InletEvents(asset AssetKeyer) InletEventAccessor
	// AssetStateStore returns the state store of an asset that is an inlet or an outlet of the task.
	// Its methods return an error otherwise, and for an alias.
	AssetStateStore(asset AssetKeyer) AssetStateStore
}

// AssetStateStore reads and writes the key/value state of one asset, shared by every task that reads
// or writes it and kept by Airflow across Dag runs, as Python's asset_state_store. It goes through the
// [workers] state_store_backend that Airflow is configured with. Unlike [TaskStateStore] it has no
// retention: the asset messages carry none. A key has to be valid UTF-8. A request waits at most 150
// seconds for Airflow.
type AssetStateStore interface {
	// Get returns the value stored under key. If the key is not found, the error wraps
	// [AssetStateNotFound].
	Get(ctx context.Context, key string) (any, error)

	// UnmarshalJSONValue fetches a value and unmarshals it into pointer via json.Unmarshal.
	UnmarshalJSONValue(ctx context.Context, key string, pointer any) error

	// Set stores value under key, creating or replacing the entry. value must be non-nil, which
	// Airflow reads as no value, and holds only what JSON holds, as the Extra of an asset does: a
	// string, a number, a bool, nil, a slice and a map with string keys, each of those under any type
	// name. A struct, a byte slice and a json.RawMessage are refused, and so are a value that refers
	// back to itself, NaN, infinity and a string that is not valid UTF-8, with an error that names the
	// element. A map with the key "__airflow_state_ref__", which Airflow reserves, is refused.
	Set(ctx context.Context, key string, value any) error

	// Delete removes the value stored under key. Deleting a key that does not exist is not an error.
	Delete(ctx context.Context, key string) error

	// Clear removes every key stored for the asset.
	Clear(ctx context.Context) error
}
