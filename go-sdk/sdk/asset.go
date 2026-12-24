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

// AssetExtra is the extra of an asset or of an asset event: a JSON object. It is an alias of
// map[string]any, so a plain map literal fits.
type AssetExtra = map[string]any

// AssetKey names an asset, or an asset alias, without the types that [airflow.Asset],
// [airflow.AssetRef] and [airflow.AssetAlias] carry. Name and URI are set for an asset, one of them
// for a reference, and AliasName for an alias.
type AssetKey struct{ Name, URI, AliasName string }

// AssetKeyer is implemented by every asset type of package airflow. It exists because package sdk
// cannot import package airflow.
type AssetKeyer interface{ AssetKey() AssetKey }
