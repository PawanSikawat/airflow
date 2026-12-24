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

// Package assetkey reads and prints the sdk.AssetKey of an asset, a reference or an alias, which is
// how the runtime and the airflow package pass an asset to each other.
package assetkey

import (
	"fmt"

	"github.com/apache/airflow/go-sdk/sdk"
)

// Kind is what a key stands for.
type Kind int

const (
	// Invalid is a key that is none of the others, such as an empty one.
	Invalid Kind = iota
	// Concrete is an asset: a name and a URI.
	Concrete
	// NameRef is a reference by name.
	NameRef
	// URIRef is a reference by URI.
	URIRef
	// Alias is an asset alias.
	Alias
)

// KindOf returns what key stands for: an alias when only AliasName is set, an asset when Name and URI
// are, and a reference by name or by URI when only that one is.
func KindOf(key sdk.AssetKey) Kind {
	switch {
	case key.AliasName != "" && key.Name == "" && key.URI == "":
		return Alias
	case key.AliasName != "":
		return Invalid
	case key.Name != "" && key.URI != "":
		return Concrete
	case key.Name != "":
		return NameRef
	case key.URI != "":
		return URIRef
	}
	return Invalid
}

// IsRef reports whether key is a reference, by name or by URI.
func IsRef(key sdk.AssetKey) bool {
	kind := KindOf(key)
	return kind == NameRef || kind == URIRef
}

// Label spells key as the author writes it in Go, for an error message. An asset whose name and URI
// are equal, which is what an asset with only one of them has, shows the name alone.
func Label(key sdk.AssetKey) string {
	switch KindOf(key) {
	case Concrete:
		if key.Name == key.URI {
			return fmt.Sprintf("airflow.Asset{Name: %q}", key.Name)
		}
		return fmt.Sprintf("airflow.Asset{Name: %q, URI: %q}", key.Name, key.URI)
	case NameRef:
		return fmt.Sprintf("airflow.AssetRef{Name: %q}", key.Name)
	case URIRef:
		return fmt.Sprintf("airflow.AssetRef{URI: %q}", key.URI)
	case Alias:
		return fmt.Sprintf("airflow.AssetAlias{Name: %q}", key.AliasName)
	}
	return fmt.Sprintf("an asset key with Name %q, URI %q and AliasName %q",
		key.Name, key.URI, key.AliasName)
}
