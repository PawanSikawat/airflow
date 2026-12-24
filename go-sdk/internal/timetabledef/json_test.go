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

package timetabledef

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// pythonSpace is every code point for which Python's str.isspace is true, listed from Python 3.14.
var pythonSpace = []rune{
	0x9, 0xa, 0xb, 0xc, 0xd, 0x1c, 0x1d, 0x1e, 0x1f, 0x20, 0x85, 0xa0, 0x1680,
	0x2000, 0x2001, 0x2002, 0x2003, 0x2004, 0x2005, 0x2006, 0x2007, 0x2008, 0x2009, 0x200a,
	0x2028, 0x2029, 0x202f, 0x205f, 0x3000,
}

func TestIsPythonSpaceIsPythonsIsspaceOnEveryCodePoint(t *testing.T) {
	want := map[rune]bool{}
	for _, r := range pythonSpace {
		want[r] = true
	}
	for r := rune(0); r <= 0x10ffff; r++ {
		if IsPythonSpace(r) != want[r] {
			t.Fatalf("IsPythonSpace(%#x) is %v, and Python's isspace is %v", r, !want[r], want[r])
		}
	}
}

func TestHasReservedSchemeReadsTheSchemeAsUrlsplitDoes(t *testing.T) {
	for uri, want := range map[string]bool{
		"airflow://x":       true,
		"AirFlow:x":         true,
		" airflow://x":      true,
		"\x00\x1fairflow:x": true,
		"air\tfl\now:x":     true,
		"airflow":           false,
		":airflow:":         false,
		"1airflow:x":        false,
		"air flow:x":        false,
		"airflow2:x":        false,
		"x-airflow:x":       false,
		"s3://airflow:1":    false,
		"\u00a0airflow://x": false,
		"\u212aairflow://x": false,
		"a\u0131rflow://x":  false,
		"x://airflow:x":     false,
		"":                  false,
	} {
		assert.Equal(t, want, HasReservedScheme(uri), "%q", uri)
	}
}
