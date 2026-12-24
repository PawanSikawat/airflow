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

package assetkey

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/apache/airflow/go-sdk/sdk"
)

func TestKindOf(t *testing.T) {
	for name, tc := range map[string]struct {
		key  sdk.AssetKey
		want Kind
		ref  bool
	}{
		"an asset":                   {sdk.AssetKey{Name: "n", URI: "u"}, Concrete, false},
		"a reference by name":        {sdk.AssetKey{Name: "n"}, NameRef, true},
		"a reference by URI":         {sdk.AssetKey{URI: "u"}, URIRef, true},
		"an alias":                   {sdk.AssetKey{AliasName: "a"}, Alias, false},
		"an empty key":               {sdk.AssetKey{}, Invalid, false},
		"an alias with a name":       {sdk.AssetKey{AliasName: "a", Name: "n"}, Invalid, false},
		"an alias with a URI":        {sdk.AssetKey{AliasName: "a", URI: "u"}, Invalid, false},
		"an alias with both":         {sdk.AssetKey{AliasName: "a", Name: "n", URI: "u"}, Invalid, false},
		"an asset whose two are one": {sdk.AssetKey{Name: "x", URI: "x"}, Concrete, false},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, KindOf(tc.key))
			assert.Equal(t, tc.ref, IsRef(tc.key))
		})
	}
}

func TestLabelSpellsTheKeyAsTheAuthorWritesIt(t *testing.T) {
	for name, tc := range map[string]struct {
		key  sdk.AssetKey
		want string
	}{
		"an asset":            {sdk.AssetKey{Name: "orders", URI: "s3://lake/orders"}, `airflow.Asset{Name: "orders", URI: "s3://lake/orders"}`},
		"an asset with one":   {sdk.AssetKey{Name: "x", URI: "x"}, `airflow.Asset{Name: "x"}`},
		"a reference by name": {sdk.AssetKey{Name: "x"}, `airflow.AssetRef{Name: "x"}`},
		"a reference by URI":  {sdk.AssetKey{URI: "s3://x"}, `airflow.AssetRef{URI: "s3://x"}`},
		"an alias":            {sdk.AssetKey{AliasName: "x"}, `airflow.AssetAlias{Name: "x"}`},
		"a quote":             {sdk.AssetKey{Name: `a"b`}, `airflow.AssetRef{Name: "a\"b"}`},
		"an invalid key":      {sdk.AssetKey{}, `an asset key with Name "", URI "" and AliasName ""`},
	} {
		t.Run(name, func(t *testing.T) { assert.Equal(t, tc.want, Label(tc.key)) })
	}
}
