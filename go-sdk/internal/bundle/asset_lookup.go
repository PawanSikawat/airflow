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

package bundle

import "github.com/apache/airflow/go-sdk/sdk"

// DeclaredAssets are the assets that a task of a Dag from airflow.Dag declares, and the assets its
// Dag is scheduled on, as the keys the Dag recorded when the task was added: an asset has its name
// and its URI as the author typed them, a reference one of the two, and an alias its name. The
// runtime reads them when Airflow's run context carries no task_assets, as it has none from an API
// server older than the runtime.
type DeclaredAssets struct {
	Inlets, Outlets []sdk.AssetKey
	// Schedule holds the concrete assets of the Dag's schedule. A reference or an alias in the
	// schedule is left out, as Airflow leaves it out.
	Schedule []sdk.AssetKey
}

// AssetLookup is an optional interface of a [Bundle]. A bundle that holds Dags from airflow.Dag
// implements it, and a task handler of a Python Dag is not one of them.
type AssetLookup interface {
	// DeclaredAssets returns what the task declares, and false for a task that is not of a Dag from
	// airflow.Dag.
	DeclaredAssets(dagID, taskID string) (DeclaredAssets, bool)
}
