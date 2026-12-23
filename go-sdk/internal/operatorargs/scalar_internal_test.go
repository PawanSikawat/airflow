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

package operatorargs

import (
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// TestOnlyAScalarElementSkipsTheWalk pins which element types the walk skips: those that cannot
// hold a time value. A time.Duration is an int64 and is not one of them.
func TestOnlyAScalarElementSkipsTheWalk(t *testing.T) {
	assert.True(t, isScalar(reflect.TypeFor[int]()))
	assert.True(t, isScalar(reflect.TypeFor[string]()))
	assert.True(t, isScalar(reflect.TypeFor[float64]()))
	assert.True(t, isScalar(reflect.TypeFor[bool]()))
	assert.False(t, isScalar(reflect.TypeFor[time.Duration]()))
	assert.False(t, isScalar(reflect.TypeFor[time.Time]()))
	assert.False(t, isScalar(reflect.TypeFor[any]()))
	assert.False(t, isScalar(reflect.TypeFor[[]int]()))
}
