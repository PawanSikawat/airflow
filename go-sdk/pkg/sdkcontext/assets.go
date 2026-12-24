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

package sdkcontext

import (
	"context"

	"github.com/apache/airflow/go-sdk/sdk"
)

type taskAssetsKey struct{}

// TaskAssetsKey holds the [TaskAssets] of the running task. The coordinator-mode runtime sets it for
// every task, and airflow.Context.OutletEvents reads it. A context that the runtime did not make has
// none.
var TaskAssetsKey = taskAssetsKey{}

// AssetRef is an asset, a reference or an alias that the author passed, as the airflow package read
// it, so that the runtime does not call the author's code.
type AssetRef struct {
	// Key names the asset, as the author wrote it.
	Key sdk.AssetKey
	// Label spells the asset for an error message.
	Label string
	// Extra is the extra of an asset. It is nil for a reference and an alias.
	Extra map[string]any
}

// TaskAssets is what the runtime keeps of the assets of the running task, for the methods of
// airflow.Context.
type TaskAssets interface {
	// OutletEvents returns the recorder of the events of an outlet, which is the same for the same
	// asset. An asset or an alias that is not an outlet gets a recorder that drops what it records,
	// after one error in the task log. It returns an error for a reference that points at no asset.
	OutletEvents(ctx context.Context, asset AssetRef) (OutletRecorder, error)
	// TriggeringEvents returns the events that caused the Dag run, for an asset or an alias, as copies
	// the caller may change. An asset is matched by its name and its normalized URI, an alias by the
	// names of the aliases an event came through, and a reference by the asset it points at, which
	// the runtime looks up once. It returns an error for a reference that points at no asset.
	TriggeringEvents(ctx context.Context, asset AssetRef) ([]sdk.TriggeringAssetEvent, error)
}

// OutletRecorder records what a task says about one of its outlets. Nothing is sent before the task
// succeeds.
type OutletRecorder interface {
	// SetExtra sets the extra of the event, replacing the one an earlier call set. extra is a JSON
	// object, and nil is an empty one.
	SetExtra(extra map[string]any) error
	// AddPartitions records one event for each key, which is not blank, not over 250 characters and
	// valid UTF-8. No key is recorded when one is refused.
	AddPartitions(keys ...string) error
	// Add records an alias event for asset, with extra as the extra of the event. It is for the
	// recorder of an alias; any other drops it after an error in the task log.
	Add(asset AssetRef, extra map[string]any) error
}
