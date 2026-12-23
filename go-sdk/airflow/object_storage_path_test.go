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

package airflow

import (
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// parts is what a path reads back through its accessors.
type parts struct {
	protocol, connID, container, key, name, str string
}

func accessorsOf(p *ObjectStoragePathRef) parts {
	return parts{p.Protocol(), p.ConnID(), p.Container(), p.Key(), p.Name(), p.String()}
}

// Each row is the output of Python's ObjectStoragePath for the same input, run with
// universal-pathlib 0.3.8 and 0.3.11, apart from the rows that the SDK rejects or reads differently.
func TestObjectStoragePathParse(t *testing.T) {
	tests := map[string]struct {
		url  string
		opts []ObjectStoragePathOption
		want parts
	}{
		"connection, container and key": {
			url:  "s3://aws_default@bucket/key",
			want: parts{"s3", "aws_default", "bucket", "key", "key", "s3://aws_default@bucket/key"},
		},
		"container only": {
			url:  "s3://bucket",
			want: parts{"s3", "", "bucket", "", "", "s3://bucket/"},
		},
		"container and slash": {
			url:  "s3://bucket/",
			want: parts{"s3", "", "bucket", "", "", "s3://bucket/"},
		},
		"trailing slash is dropped": {
			url:  "s3://b/a/b/",
			want: parts{"s3", "", "b", "a/b", "b", "s3://b/a/b"},
		},
		"trailing slashes are dropped": {
			url:  "s3://b/a/b//",
			want: parts{"s3", "", "b", "a/b", "b", "s3://b/a/b"},
		},
		"scheme is lower-cased and the container is not": {
			url:  "S3://B/K",
			want: parts{"s3", "", "B", "K", "K", "s3://B/K"},
		},
		"empty connection": {
			url:  "s3://@b/k",
			want: parts{"s3", "", "b", "k", "k", "s3://b/k"},
		},
		"empty connection and a WithConnID option": {
			url:  "s3://@b/k",
			opts: []ObjectStoragePathOption{WithConnID("d")},
			want: parts{"s3", "d", "b", "k", "k", "s3://d@b/k"},
		},
		"WithConnID replaces the connection of the URL": {
			url:  "s3://c@b/k",
			opts: []ObjectStoragePathOption{WithConnID("d")},
			want: parts{"s3", "d", "b", "k", "k", "s3://d@b/k"},
		},
		"WithConnID of nothing removes the connection": {
			url:  "s3://c@b/k",
			opts: []ObjectStoragePathOption{WithConnID("")},
			want: parts{"s3", "", "b", "k", "k", "s3://b/k"},
		},
		"the last @ splits the connection": {
			url:  "s3://c@d@b/k",
			want: parts{"s3", "c@d", "b", "k", "k", "s3://c@d@b/k"},
		},
		"empty segments inside a key stay": {
			url:  "s3://b/a//b",
			want: parts{"s3", "", "b", "a//b", "b", "s3://b/a//b"},
		},
		"leading slashes of the key stay in the text, as in Python": {
			url:  "s3://b//a//b",
			want: parts{"s3", "", "b", "a//b", "b", "s3://b//a//b"},
		},
		"non-ASCII and spaces": {
			url:  "s3://b/a b/ü",
			want: parts{"s3", "", "b", "a b/ü", "ü", "s3://b/a b/ü"},
		},
		"percent escapes are not decoded": {
			url:  "s3://b/a%20b",
			want: parts{"s3", "", "b", "a%20b", "a%20b", "s3://b/a%20b"},
		},
		"plus is not decoded": {
			url:  "s3://b/a+b",
			want: parts{"s3", "", "b", "a+b", "a+b", "s3://b/a+b"},
		},
		"dot segments stay": {
			url:  "s3://b/a/../c",
			want: parts{"s3", "", "b", "a/../c", "c", "s3://b/a/../c"},
		},
		"s3a": {
			url:  "s3a://c@b/k",
			want: parts{"s3a", "c", "b", "k", "k", "s3a://c@b/k"},
		},
		"gs": {
			url:  "gs://c@b/a/b",
			want: parts{"gs", "c", "b", "a/b", "b", "gs://c@b/a/b"},
		},
		"abfs": {
			url:  "abfs://c@acct/k",
			want: parts{"abfs", "c", "acct", "k", "k", "abfs://c@acct/k"},
		},
		"file URL": {
			url:  "file:///tmp/x",
			want: parts{"file", "", "", "tmp/x", "x", "file:///tmp/x"},
		},
		"file root": {
			url:  "file:///",
			want: parts{"file", "", "", "", "", "file:///"},
		},
		"local URL": {
			url:  "local:///tmp/x",
			want: parts{"local", "", "", "tmp/x", "x", "local:///tmp/x"},
		},
		"absolute local path": {
			url:  "/tmp/x",
			want: parts{"", "", "", "tmp/x", "x", "/tmp/x"},
		},
		"absolute local path with a trailing slash": {
			url:  "/tmp/x/",
			want: parts{"", "", "", "tmp/x", "x", "/tmp/x"},
		},
		"local root": {
			url:  "/",
			want: parts{"", "", "", "", "", "/"},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, accessorsOf(ObjectStoragePath(tc.url, tc.opts...)))
		})
	}
}

func TestObjectStoragePathRejectsWhatItCannotRead(t *testing.T) {
	notURL := func(url string) string {
		return `airflow.ObjectStoragePath: "` + url + `" is not an object storage URL; ` +
			`use scheme://[conn_id@]container/key or an absolute path`
	}
	tests := map[string]struct {
		url, want string
	}{
		"empty":               {"", notURL("")},
		"relative":            {"a/b", notURL("a/b")},
		"no scheme separator": {"s3:b/k", notURL("s3:b/k")},
		"one slash":           {"s3:/b/k", notURL("s3:/b/k")},
		"no scheme":           {"://b/k", notURL("://b/k")},
		"scheme starts with a digit": {
			"1s://b/k", notURL("1s://b/k"),
		},
		"question mark": {
			"s3://b/a?x",
			`airflow.ObjectStoragePath: "s3://b/a?x" has a "?" or "#"; ` +
				`an object key cannot hold them`,
		},
		"fragment": {
			"s3://b/a#f",
			`airflow.ObjectStoragePath: "s3://b/a#f" has a "?" or "#"; ` +
				`an object key cannot hold them`,
		},
		"question mark in a gs URL": {
			"gs://b/a?x",
			`airflow.ObjectStoragePath: "gs://b/a?x" has a "?" or "#"; ` +
				`an object key cannot hold them`,
		},
		"a tab": {
			"s3://b/a\tb",
			`airflow.ObjectStoragePath: "s3://b/a\tb" has a tab, a carriage return or a line feed, ` +
				`which Python drops without a word; remove it`,
		},
		"a carriage return in a local path": {
			"/tmp/a\rb",
			`airflow.ObjectStoragePath: "/tmp/a\rb" has a tab, a carriage return or a line feed, ` +
				`which Python drops without a word; remove it`,
		},
		"a line feed in a file URL": {
			"file:///tmp/a\nb",
			`airflow.ObjectStoragePath: "file:///tmp/a\nb" has a tab, a carriage return or a line feed, ` +
				`which Python drops without a word; remove it`,
		},
		"file URL with no path": {
			"file://",
			`airflow.ObjectStoragePath: "file://" has no path; ` +
				`write file:///path for a file on this machine`,
		},
		"local URL with no path": {
			"local://",
			`airflow.ObjectStoragePath: "local://" has no path; ` +
				`write local:///path for a file on this machine`,
		},
		"no container": {
			"s3:///k", `airflow.ObjectStoragePath: "s3:///k" has no container`,
		},
		"scheme alone": {
			"s3://", `airflow.ObjectStoragePath: "s3://" has no container`,
		},
		"connection and no container": {
			"s3://c@/k", `airflow.ObjectStoragePath: "s3://c@/k" has no container`,
		},
		"file host": {
			"file://h/x",
			`airflow.ObjectStoragePath: "file://h/x" names a host; ` +
				`write file:///path for a file on this machine`,
		},
		"local host": {
			"local://h/x",
			`airflow.ObjectStoragePath: "local://h/x" names a host; ` +
				`write local:///path for a file on this machine`,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert.PanicsWithValue(t, tc.want, func() { ObjectStoragePath(tc.url) })
		})
	}
}

func TestObjectStoragePathConnIDWithASlashPanics(t *testing.T) {
	assert.PanicsWithValue(t,
		`airflow.ObjectStoragePath: the connection ID "a/b" has a "/"`,
		func() { ObjectStoragePath("s3://b/k", WithConnID("a/b")) },
	)
}

func TestObjectStoragePathStorageOptions(t *testing.T) {
	cyclic := map[string]any{}
	cyclic["self"] = cyclic

	tests := map[string]struct {
		opts map[string]any
		want map[string]any // nil: the constructor panics
	}{
		"nil":   {nil, map[string]any{}},
		"empty": {map[string]any{}, map[string]any{}},
		"nested": {
			map[string]any{"a": map[string]any{"b": []any{1, "x", nil, true}}},
			map[string]any{"a": map[string]any{"b": []any{int64(1), "x", nil, true}}},
		},
		"a whole float is an integer": {
			map[string]any{"n": 5.0}, map[string]any{"n": int64(5)},
		},
		"a float": {map[string]any{"n": 1.5}, map[string]any{"n": 1.5}},
		"int64 above 2^53": {
			map[string]any{"n": int64(1<<53 + 1)}, map[string]any{"n": int64(1<<53 + 1)},
		},
		"largest uint64": {
			map[string]any{"n": uint64(math.MaxUint64)},
			map[string]any{"n": uint64(math.MaxUint64)},
		},
		"NaN":    {map[string]any{"n": math.NaN()}, nil},
		"a chan": {map[string]any{"c": make(chan int)}, nil},
		"cyclic": {cyclic, nil},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			build := func() *ObjectStoragePathRef {
				return ObjectStoragePath("s3://b/k", WithStorageOptions(tc.opts))
			}
			if tc.want == nil {
				assert.Contains(t, panicMessage(t, func() { build() }),
					"airflow.ObjectStoragePath: storage options must be JSON: ")
				return
			}
			assert.Equal(t, tc.want, build().StorageOptions())
		})
	}
}

func TestObjectStoragePathRefusesStorageOptionsThatAreNotValidUTF8(t *testing.T) {
	cyclic := map[string]any{}
	cyclic["self"] = cyclic
	type holder struct{ Text string }
	bad := "\xff"
	tests := map[string]struct {
		options map[string]any
		option  string
	}{
		"a key":              {map[string]any{"anon": true, "a\xff": 1}, "a\xff"},
		"a string value":     {map[string]any{"b": "x", "a": "x\xffy"}, "a"},
		"a nested key":       {map[string]any{"a": map[string]any{"k\xff": 1}}, "a"},
		"a nested value":     {map[string]any{"a": []any{map[string]any{"k": "\xc3("}}}, "a"},
		"a string pointer":   {map[string]any{"a": &bad}, "a"},
		"a struct field":     {map[string]any{"a": holder{Text: "\xff"}}, "a"},
		"a typed string":     {map[string]any{"a": []string{"ok", "\xff"}}, "a"},
		"a lone surrogate":   {map[string]any{"a": "\xed\xa0\x80"}, "a"},
		"first in key order": {map[string]any{"z": "\xff", "a": "\xff"}, "a"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert.PanicsWithValue(t, fmt.Sprintf(
				"airflow.ObjectStoragePath: the storage option %q is not valid UTF-8; "+
					"its JSON would write other text", tc.option,
			), func() {
				ObjectStoragePath("s3://b/k", WithStorageOptions(tc.options))
			})
		})
	}
	assert.NotPanics(t, func() {
		ObjectStoragePath("s3://b/k", WithStorageOptions(map[string]any{
			"a": "h\u00e9llo \U0001F600", "b": []any{"x"}, "c": holder{Text: "ok"},
		}))
	}, "valid text, multi-byte runes included, is kept")
	assert.PanicsWithValue(
		t,
		`airflow.ObjectStoragePath: storage options must be JSON: json: unsupported value: encountered a cycle `+
			`via map[string]interface {}`,
		func() { ObjectStoragePath("s3://b/k", WithStorageOptions(cyclic)) },
		"a cycle ends the walk and is the error it was",
	)
}

func TestObjectStoragePathStorageOptionsAreCopied(t *testing.T) {
	in := map[string]any{"a": map[string]any{"b": "x"}}
	p := ObjectStoragePath("s3://b/k", WithStorageOptions(in))

	in["a"].(map[string]any)["b"] = "changed"
	in["new"] = true
	assert.Equal(t, map[string]any{"a": map[string]any{"b": "x"}}, p.StorageOptions())

	got := p.StorageOptions()
	got["a"].(map[string]any)["b"] = "changed"
	got["new"] = true
	assert.Equal(t, map[string]any{"a": map[string]any{"b": "x"}}, p.StorageOptions())
}

func TestObjectStoragePathOptionsApplyInOrder(t *testing.T) {
	p := ObjectStoragePath("s3://c@b/k",
		WithConnID("d"),
		WithStorageOptions(map[string]any{"a": 1}),
		WithConnID("e"),
		WithStorageOptions(map[string]any{"b": 2}),
	)
	assert.Equal(t, "e", p.ConnID())
	assert.Equal(t, map[string]any{"b": int64(2)}, p.StorageOptions())
}

// The path that Join and Parent return keeps the connection and the options.
func TestObjectStoragePathJoinAndParentKeepTheConnectionAndOptions(t *testing.T) {
	base := ObjectStoragePath("s3://c@b/dir",
		WithStorageOptions(map[string]any{"a": 1}))
	for name, p := range map[string]*ObjectStoragePathRef{
		"Join":   base.Join("x"),
		"Parent": base.Join("x").Parent(),
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, "c", p.ConnID())
			assert.Equal(t, "b", p.Container())
			assert.Equal(t, map[string]any{"a": int64(1)}, p.StorageOptions())
		})
	}
}

// The expected keys are Python's, from b / part for b = s3://b/dir and for the root s3://b.
func TestObjectStoragePathJoin(t *testing.T) {
	tests := map[string]struct {
		base  string
		parts []string
		want  string
	}{
		"nested part":   {"s3://b/dir", []string{"a/b"}, "s3://b/dir/a/b"},
		"two parts":     {"s3://b/dir", []string{"a", "b"}, "s3://b/dir/a/b"},
		"no part":       {"s3://b/dir", nil, "s3://b/dir"},
		"empty part":    {"s3://b/dir", []string{""}, "s3://b/dir"},
		"empty between": {"s3://b/dir", []string{"a", "", "b"}, "s3://b/dir/a/b"},
		// Python ends the key of these schemes in a slash for an empty part, and drops it for s3.
		"empty part on gs":             {"gs://b/dir", []string{""}, "gs://b/dir/"},
		"empty part on gs with slash":  {"gs://b/dir/", []string{""}, "gs://b/dir/"},
		"empty part on the gs root":    {"gs://b", []string{""}, "gs://b/"},
		"empty part after a part":      {"gs://b/dir", []string{"a", ""}, "gs://b/dir/a/"},
		"empty part before a part":     {"gs://b/dir", []string{"", "a"}, "gs://b/dir/a"},
		"empty part between on gs":     {"gs://b/dir", []string{"a", "", "b"}, "gs://b/dir/a/b"},
		"empty part on gcs":            {"gcs://b/dir", []string{""}, "gcs://b/dir/"},
		"empty part on abfss":          {"abfss://b/dir", []string{""}, "abfss://b/dir/"},
		"empty part on az":             {"az://b/dir", []string{""}, "az://b/dir/"},
		"empty part on http":           {"http://h/a", []string{""}, "http://h/a/"},
		"empty part on the https root": {"https://h", []string{""}, "https://h/"},
		"empty part on the s3 root":    {"s3://b", []string{""}, "s3://b/"},
		"no part on gs":                {"gs://b/dir", nil, "gs://b/dir"},
		"dot dot":                      {"s3://b/dir", []string{".."}, "s3://b/dir/.."},
		"dot dot and name":             {"s3://b/dir", []string{"../x"}, "s3://b/dir/../x"},
		"leading slash":                {"s3://b/dir", []string{"/x"}, "s3://b/dir//x"},
		"trailing slash":               {"s3://b/dir", []string{"a/"}, "s3://b/dir/a"},
		"onto the root":                {"s3://b", []string{"a"}, "s3://b/a"},
		"nested onto root":             {"s3://b", []string{"a/b"}, "s3://b/a/b"},
		"onto a local path":            {"/tmp", []string{"x"}, "/tmp/x"},
		// Python's "/" gives /x here. A file path is only appended to, which the guide says, and
		// the empty segment goes as it does from a path that is written with one.
		"leading slash onto a local path": {"/tmp/x", []string{"/x"}, "/tmp/x/x"},
		"onto a file URL":                 {"file:///tmp", []string{"x"}, "file:///tmp/x"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, ObjectStoragePath(tc.base).Join(tc.parts...).String())
		})
	}
}

// With a connection Python writes a path without the slash at the end of its key, for gs as for s3.
func TestObjectStoragePathJoinOfAnEmptyPartWithAConnection(t *testing.T) {
	p := ObjectStoragePath("gs://b/dir", WithConnID("d")).Join("")

	assert.Equal(t, "gs://d@b/dir", p.String())
	assert.Equal(t, "dir/", p.Key())
	assert.Equal(t, "gs://d@b/dir/a", p.Join("a").String())
}

func TestObjectStoragePathJoinLeavesTheBaseAlone(t *testing.T) {
	base := ObjectStoragePath("s3://b/dir")
	_ = base.Join("a")
	assert.Equal(t, "s3://b/dir", base.String())
}

func TestObjectStoragePathParent(t *testing.T) {
	tests := map[string]struct{ url, want string }{
		"root":                {"s3://b", "s3://b/"},
		"root with slash":     {"s3://b/", "s3://b/"},
		"one segment":         {"s3://b/a", "s3://b/"},
		"trailing slash":      {"s3://b/a/b/", "s3://b/a"},
		"empty segment":       {"s3://b/a//b", "s3://b/a"},
		"with a connection":   {"s3://c@b/a/b", "s3://c@b/a"},
		"local":               {"/tmp/x", "/tmp"},
		"local root":          {"/", "/"},
		"local one segment":   {"/tmp", "/"},
		"file URL":            {"file:///tmp/x", "file:///tmp"},
		"file URL one level":  {"file:///tmp", "file:///"},
		"file URL root":       {"file:///", "file:///"},
		"dot dot is a name":   {"s3://b/a/..", "s3://b/a"},
		"dot dot in the path": {"s3://b/a/../c", "s3://b/a/.."},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, ObjectStoragePath(tc.url).Parent().String())
		})
	}
}

func TestObjectStoragePathZeroValue(t *testing.T) {
	var zero ObjectStoragePathRef
	assert.Equal(t, parts{}, accessorsOf(&zero))
	assert.Empty(t, zero.StorageOptions())

	const want = "airflow.ObjectStoragePath: the zero value is not a path; " +
		"build one with airflow.ObjectStoragePath(url)"
	assert.PanicsWithValue(t, want, func() { zero.Join("a") })
	assert.PanicsWithValue(t, want, func() { zero.Parent() })
}

// The accessors of a path hold their value when the author keeps a copy of the struct.
func TestObjectStoragePathValueCopyReadsTheSame(t *testing.T) {
	p := ObjectStoragePath("s3://c@b/k", WithStorageOptions(map[string]any{"a": 1}))
	cp := *p
	require.Equal(t, accessorsOf(p), accessorsOf(&cp))
	assert.Equal(t, p.StorageOptions(), cp.StorageOptions())
}

// The expected values are Python's, from running its ObjectStoragePath with universal-pathlib
// 0.3.11. Python drops the slashes at the end of the key
// for s3, s3a and memory and keeps them for gs, gcs, abfs, abfss and az; it keeps the slashes at
// the start in the text of the path and in .path, and strips them from key. A "?" or a "#" is
// part of a file name, and Python finds the real file.
func TestObjectStoragePathMatchesPythonOnSlashesAndFileNames(t *testing.T) {
	for _, r := range pythonSlashRows {
		t.Run(r.url, func(t *testing.T) {
			p := ObjectStoragePath(r.url)

			assert.Equal(t, r.str, p.String(), "String")
			assert.Equal(t, r.key, p.Key(), "Key")
			assert.Equal(t, r.name, p.Name(), "Name")
			assert.Equal(t, r.parent, p.Parent().String(), "Parent")
		})
	}

	joins := []struct{ url, part, want string }{
		{"gs://b/a/", "c", "gs://b/a/c"},
		{"gs://b/a/", "c/", "gs://b/a/c/"},
		{"gs://b/a", "c/", "gs://b/a/c/"},
		{"gs://b", "c/", "gs://b/c/"},
		{"s3://b/a/", "c/", "s3://b/a/c"},
		{"gs://b/a", "/x", "gs://b/a//x"},
		{"gs://b/a/", "", "gs://b/a/"},
		{"s3://b", "/x", "s3://b//x"},
		{"s3://b/a", "/x", "s3://b/a//x"},
		{"s3://b/a/", "c", "s3://b/a/c"},
		{"gs://b//", "z", "gs://b/z"},
		{"gs://b///", "y/z", "gs://b/y/z"},
		{"gs://b//", "/z", "gs://b//z"},
	}
	for _, j := range joins {
		t.Run("Join "+j.url+" / "+j.part, func(t *testing.T) {
			assert.Equal(t, j.want, ObjectStoragePath(j.url).Join(j.part).String())
		})
	}
}

// slashRow is what Python gives for one URL: its text, key, name, parent and .path.
type slashRow struct{ url, str, key, name, parent, path string }

var pythonSlashRows = []slashRow{
	{"s3://b/a/b/", "s3://b/a/b", "a/b", "b", "s3://b/a", "b/a/b"},
	{"s3a://b/a/b/", "s3a://b/a/b", "a/b", "b", "s3a://b/a", "b/a/b"},
	{"gs://b/a/b/", "gs://b/a/b/", "a/b/", "b", "gs://b/a", "b/a/b"},
	{"gcs://b/a/b/", "gcs://b/a/b/", "a/b/", "b", "gcs://b/a", "b/a/b"},
	{"abfs://b/a/b/", "abfs://b/a/b/", "a/b/", "b", "abfs://b/a", "b/a/b"},
	{"abfss://b/a/b/", "abfss://b/a/b/", "a/b/", "b", "abfss://b/a", "b/a/b"},
	{"az://b/a/b/", "az://b/a/b/", "a/b/", "b", "az://b/a", "b/a/b"},
	{"s3://b/a/b//", "s3://b/a/b", "a/b", "b", "s3://b/a", "b/a/b"},
	{"gs://b/a/b//", "gs://b/a/b//", "a/b//", "b", "gs://b/a", "b/a/b"},
	{"s3://b//x", "s3://b//x", "x", "x", "s3://b/", "b//x"},
	{"gs://b//x", "gs://b//x", "x", "x", "gs://b/", "b//x"},
	{"s3://b//a//b", "s3://b//a//b", "a//b", "b", "s3://b//a", "b//a//b"},
	{"gs://b//a//b", "gs://b//a//b", "a//b", "b", "gs://b//a/", "b//a//b"},
	{"s3://b/a//b//", "s3://b/a//b", "a//b", "b", "s3://b/a", "b/a//b"},
	{"gs://b/a//b//", "gs://b/a//b//", "a//b//", "b", "gs://b/a/", "b/a//b"},
	{"s3://b///x/y", "s3://b///x/y", "x/y", "y", "s3://b///x", "b///x/y"},
	{"gs://b//x/", "gs://b//x/", "x/", "x", "gs://b/", "b//x"},
	{"s3://b//", "s3://b/", "", "", "s3://b/", "b/"},
	{"gs://b//", "gs://b//", "", "", "gs://b/", "b/"},
	{"gs://b", "gs://b/", "", "", "gs://b/", "b/"},
	{"gs://b/", "gs://b/", "", "", "gs://b/", "b/"},
	{"s3://b/a//b", "s3://b/a//b", "a//b", "b", "s3://b/a", "b/a//b"},
	{"s3://b/a///b", "s3://b/a///b", "a///b", "b", "s3://b/a", "b/a///b"},
	{"s3://b//x//y", "s3://b//x//y", "x//y", "y", "s3://b//x", "b//x//y"},
	{"s3://b///x", "s3://b///x", "x", "x", "s3://b/", "b///x"},
	{"s3://b//a/b", "s3://b//a/b", "a/b", "b", "s3://b//a", "b//a/b"},
	{"/tmp/a#b", "/tmp/a#b", "tmp/a#b", "a#b", "/tmp", "/tmp/a#b"},
	{"/tmp/a?b", "/tmp/a?b", "tmp/a?b", "a?b", "/tmp", "/tmp/a?b"},
	{"file:///tmp/a#b", "file:///tmp/a#b", "tmp/a#b", "a#b", "file:///tmp", "/tmp/a#b"},
	{"file:///tmp/a?b", "file:///tmp/a?b", "tmp/a?b", "a?b", "file:///tmp", "/tmp/a?b"},
	{"local:///tmp/a#b", "local:///tmp/a#b", "tmp/a#b", "a#b", "local:///tmp", "/tmp/a#b"},
	{"local:///tmp/a?b", "local:///tmp/a?b", "tmp/a?b", "a?b", "local:///tmp", "/tmp/a?b"},
}

// Python builds a path from conn_id and protocol arguments of its own, so an envelope whose kwargs
// hold either cannot be read back (TypeError, and an incompatible protocol error). A path that
// holds them in its options is refused when it is built.
func TestObjectStoragePathRefusesTheReservedStorageOptions(t *testing.T) {
	tests := map[string]string{
		"conn_id": `airflow.ObjectStoragePath: the storage options have "conn_id"; ` +
			`pass the connection with WithConnID`,
		"protocol": `airflow.ObjectStoragePath: the storage options have "protocol"; ` +
			`the protocol is the scheme of the URL`,
	}
	for key, want := range tests {
		t.Run(key, func(t *testing.T) {
			assert.PanicsWithValue(t, want, func() {
				ObjectStoragePath(
					"s3://b/k",
					WithStorageOptions(map[string]any{"anon": true, key: "x"}),
				)
			})
		})
	}
	assert.NotPanics(t, func() {
		ObjectStoragePath("s3://b/k", WithStorageOptions(map[string]any{"conn": 1, "proto": 2}))
	})
}

// connRow is what Python gives for one URL that has a connection: its text, key, name and parent.
type connRow struct{ url, str, key, name, parent string }

// With a connection Python writes the path from the path of its file system, so the slashes at the
// end are gone for every scheme here, where the text of the same URL without a connection keeps
// them for some, and Key keeps them. The expected values are Python's (universal-pathlib 0.3.11).
// Python's name for the root of memory is the bucket, which the SDK does not copy, so those rows
// are left out.
func TestObjectStoragePathWithAConnectionMatchesPython(t *testing.T) {
	for _, r := range pythonConnRows {
		t.Run(r.url, func(t *testing.T) {
			p := ObjectStoragePath(r.url)

			assert.Equal(t, r.str, p.String(), "String")
			assert.Equal(t, r.key, p.Key(), "Key")
			assert.Equal(t, r.name, p.Name(), "Name")
			assert.Equal(t, r.parent, p.Parent().String(), "Parent")

			// The text of a path reads back as the same path, as Python's does.
			back := ObjectStoragePath(p.String())
			assert.Equal(t, p.String(), back.String(), "String of the path read from String")
			assert.Equal(t, p.ConnID(), back.ConnID(), "ConnID of the path read from String")
			assert.Equal(
				t,
				p.Container(),
				back.Container(),
				"Container of the path read from String",
			)
		})
	}
	for _, j := range pythonConnJoins {
		t.Run("Join "+j.url, func(t *testing.T) {
			p := ObjectStoragePath(j.url)

			assert.Equal(t, j.z, p.Join("z").String(), "Join z")
			assert.Equal(t, j.yz, p.Join("y/z").String(), "Join y/z")
		})
	}
}

// Python writes the text of an http path with a connection as http://c@http://h/a, which it
// cannot read back to the same path. The SDK writes http://c@h/a, which reads back, and keeps the
// slash at the end that Python keeps.
func TestObjectStoragePathWithAConnectionKeepsHTTPReadable(t *testing.T) {
	p := ObjectStoragePath("http://c@h/a/b/")

	assert.Equal(t, "http://c@h/a/b/", p.String())
	assert.Equal(t, "http://c@h/a/b/", ObjectStoragePath(p.String()).String())
}

// The text of a path in memory without a connection has no slash for the root, and one with a
// connection reads back from the form that Python writes, which starts the path with a slash.
func TestObjectStoragePathMemoryReadsTheSlashBeforeTheContainer(t *testing.T) {
	tests := map[string]parts{
		"memory://b":            {"memory", "", "b", "", "b", "memory://b"},
		"memory:///b/a":         {"memory", "", "b", "a", "a", "memory://b/a"},
		"memory://c@/b/a/b":     {"memory", "c", "b", "a/b", "b", "memory://c@/b/a/b"},
		"memory://c@b/a/b":      {"memory", "c", "b", "a/b", "b", "memory://c@/b/a/b"},
		"memory://c@/b//x":      {"memory", "c", "b", "x", "x", "memory://c@/b//x"},
		"memory://c@/b/a/b/":    {"memory", "c", "b", "a/b", "b", "memory://c@/b/a/b"},
		"memory://c@b/a//b//":   {"memory", "c", "b", "a//b", "b", "memory://c@/b/a//b"},
		"memory://c@/b/a/../c/": {"memory", "c", "b", "a/../c", "c", "memory://c@/b/a/../c"},
	}
	for url, want := range tests {
		t.Run(url, func(t *testing.T) {
			assert.Equal(t, want, accessorsOf(ObjectStoragePath(url)))
		})
	}
	assert.PanicsWithValue(t,
		`airflow.ObjectStoragePath: "memory://c@/" has no container`,
		func() { ObjectStoragePath("memory://c@/") })
}

var pythonConnRows = []connRow{
	{"gs://c@b/a/b/", "gs://c@b/a/b", "a/b/", "b", "gs://c@b/a"},
	{"gs://c@b/a//b//", "gs://c@b/a//b", "a//b//", "b", "gs://c@b/a"},
	{"gs://c@b//x", "gs://c@b//x", "x", "x", "gs://c@b/"},
	{"gs://c@b/", "gs://c@b/", "", "", "gs://c@b/"},
	{"gs://c@b", "gs://c@b/", "", "", "gs://c@b/"},
	{"gs://c@b/a/", "gs://c@b/a", "a/", "a", "gs://c@b/"},
	{"gs://c@b//", "gs://c@b/", "", "", "gs://c@b/"},
	{"gs://c@b///x//", "gs://c@b///x", "x//", "x", "gs://c@b/"},
	{"gs://c@b/a/../c", "gs://c@b/a/../c", "a/../c", "c", "gs://c@b/a/.."},
	{"gcs://c@b/a/b/", "gcs://c@b/a/b", "a/b/", "b", "gcs://c@b/a"},
	{"s3://c@b/a/b/", "s3://c@b/a/b", "a/b", "b", "s3://c@b/a"},
	{"s3://c@b/a//b//", "s3://c@b/a//b", "a//b", "b", "s3://c@b/a"},
	{"s3://c@b//x", "s3://c@b//x", "x", "x", "s3://c@b/"},
	{"s3://c@b/", "s3://c@b/", "", "", "s3://c@b/"},
	{"s3://c@b", "s3://c@b/", "", "", "s3://c@b/"},
	{"s3://c@b/a/", "s3://c@b/a", "a", "a", "s3://c@b/"},
	{"s3://c@b//", "s3://c@b/", "", "", "s3://c@b/"},
	{"s3://c@b///x//", "s3://c@b///x", "x", "x", "s3://c@b/"},
	{"s3://c@b/a/../c", "s3://c@b/a/../c", "a/../c", "c", "s3://c@b/a/.."},
	{"s3a://c@b/a/b/", "s3a://c@b/a/b", "a/b", "b", "s3a://c@b/a"},
	{"abfs://c@b/a/b/", "abfs://c@b/a/b", "a/b/", "b", "abfs://c@b/a"},
	{"abfs://c@b/a//b//", "abfs://c@b/a//b", "a//b//", "b", "abfs://c@b/a"},
	{"abfss://c@b/a/b/", "abfss://c@b/a/b", "a/b/", "b", "abfss://c@b/a"},
	{"az://c@b/a/b/", "az://c@b/a/b", "a/b/", "b", "az://c@b/a"},
	{"memory://c@b/a/b/", "memory://c@/b/a/b", "a/b", "b", "memory://c@/b/a"},
	{"memory://c@b/a//b//", "memory://c@/b/a//b", "a//b", "b", "memory://c@/b/a"},
	{"memory://c@b//x", "memory://c@/b//x", "x", "x", "memory://c@/b"},
	{"memory://c@b/a/", "memory://c@/b/a", "a", "a", "memory://c@/b"},
	{"memory://c@b///x//", "memory://c@/b///x", "x", "x", "memory://c@/b"},
	{"memory://c@b/a/../c", "memory://c@/b/a/../c", "a/../c", "c", "memory://c@/b/a/.."},
	{"memory://c@/b/a/b", "memory://c@/b/a/b", "a/b", "b", "memory://c@/b/a"},
	{"memory://c@/b/a/b/", "memory://c@/b/a/b", "a/b", "b", "memory://c@/b/a"},
	{"memory://c@/b//x", "memory://c@/b//x", "x", "x", "memory://c@/b"},
	{"file://c@/tmp/x/", "file://c@/tmp/x", "tmp/x", "x", "file://c@/tmp"},
	{"file://c@/tmp//x", "file://c@/tmp//x", "tmp//x", "x", "file://c@/tmp"},
	{"file://c@/tmp/x", "file://c@/tmp/x", "tmp/x", "x", "file://c@/tmp"},
	{"file://c@/", "file://c@/", "", "", "file://c@/"},
	{"file://c@/tmp/./x/..", "file://c@/tmp/./x/..", "tmp/./x/..", "..", "file://c@/tmp/./x"},
	{"file://c@/tmp/x//", "file://c@/tmp/x", "tmp/x", "x", "file://c@/tmp"},
	{"local://c@/tmp/x/", "local://c@/tmp/x", "tmp/x", "x", "local://c@/tmp"},
	{"local://c@/tmp//x", "local://c@/tmp//x", "tmp//x", "x", "local://c@/tmp"},
	{"local://c@/tmp/x", "local://c@/tmp/x", "tmp/x", "x", "local://c@/tmp"},
	{"local://c@/", "local://c@/", "", "", "local://c@/"},
	{"local://c@/tmp/./x/..", "local://c@/tmp/./x/..", "tmp/./x/..", "..", "local://c@/tmp/./x"},
	{"local://c@/tmp/x//", "local://c@/tmp/x", "tmp/x", "x", "local://c@/tmp"},
}

// connJoin is what Python gives for a URL joined with "z" and with "y/z".
type connJoin struct{ url, z, yz string }

var pythonConnJoins = []connJoin{
	{"gs://c@b/a/b/", "gs://c@b/a/b/z", "gs://c@b/a/b/y/z"},
	{"gs://c@b/a//b//", "gs://c@b/a//b/z", "gs://c@b/a//b/y/z"},
	{"gs://c@b/", "gs://c@b/z", "gs://c@b/y/z"},
	{"gs://c@b//", "gs://c@b/z", "gs://c@b/y/z"},
	{"gs://c@b///x//", "gs://c@b///x/z", "gs://c@b///x/y/z"},
	{"s3://c@b/a/b/", "s3://c@b/a/b/z", "s3://c@b/a/b/y/z"},
	{"memory://c@b/a/b/", "memory://c@/b/a/b/z", "memory://c@/b/a/b/y/z"},
	{"memory://c@/b/a/b/", "memory://c@/b/a/b/z", "memory://c@/b/a/b/y/z"},
	{"file://c@/tmp/x/", "file://c@/tmp/x/z", "file://c@/tmp/x/y/z"},
	{"local://c@/tmp//x", "local://c@/tmp//x/z", "local://c@/tmp//x/y/z"},
}

// bareRow is what Python gives for an absolute path written without a scheme: its text, key, name
// and parent.
type bareRow struct{ path, str, key, name, parent string }

// pathlib drops the empty segments and the "." segments of such a path, keeps "..", and keeps two
// slashes at the start but not one more or fewer (universal-pathlib 0.3.11). Python reads "//" as
// "."; the SDK reads it as the root. A path with two slashes at the start has no parent in the
// SDK but the root, where Python has "//".
func TestObjectStoragePathBarePathsMatchPython(t *testing.T) {
	for _, r := range pythonBareRows {
		t.Run(r.path, func(t *testing.T) {
			p := ObjectStoragePath(r.path)

			assert.Equal(t, r.str, p.String(), "String")
			assert.Equal(t, r.key, p.Key(), "Key")
			assert.Equal(t, r.name, p.Name(), "Name")
			assert.Equal(t, r.parent, p.Parent().String(), "Parent")
			assert.Equal(t, p.String(), ObjectStoragePath(p.String()).String(), "read back")
		})
	}

	assert.Equal(t, "/", ObjectStoragePath("//").String())
	// Join works on the text that is stored, so it drops what the constructor drops.
	assert.Equal(t, "/a/b/c", ObjectStoragePath("/a").Join("./b//c/.").String())
	assert.Equal(t, "//a/b", ObjectStoragePath("//a").Join("b").String())
}

var pythonBareRows = []bareRow{
	{"/a/b/.", "/a/b", "a/b", "b", "/a"},
	{"/a/b/./", "/a/b", "a/b", "b", "/a"},
	{"/a//b", "/a/b", "a/b", "b", "/a"},
	{"/a/./b", "/a/b", "a/b", "b", "/a"},
	{"/a/../b", "/a/../b", "a/../b", "b", "/a/.."},
	{"//a/b", "//a/b", "a/b", "b", "//a"},
	{"///a/b", "/a/b", "a/b", "b", "/a"},
	{"////a", "/a", "a", "a", "/"},
	{"/", "/", "", "", "/"},
	{"///", "/", "", "", "/"},
	{"/.", "/", "", "", "/"},
	{"/..", "/..", "..", "..", "/"},
	{"/a/..", "/a/..", "a/..", "..", "/a"},
	{"/a/b/..", "/a/b/..", "a/b/..", "..", "/a/b"},
	{"/a/b/../", "/a/b/..", "a/b/..", "..", "/a/b"},
	{"/a/./", "/a", "a", "a", "/"},
	{"/a/b//", "/a/b", "a/b", "b", "/a"},
	{"/./a", "/a", "a", "a", "/"},
	{"/a/.b", "/a/.b", "a/.b", ".b", "/a"},
	{"/a/b.", "/a/b.", "a/b.", "b.", "/a"},
	{"//a//b", "//a/b", "a/b", "b", "//a"},
	{"/tmp/x/", "/tmp/x", "tmp/x", "x", "/tmp"},
	{"/tmp//", "/tmp", "tmp", "tmp", "/"},
	{"/a/b/./.", "/a/b", "a/b", "b", "/a"},
	{"/a/./b/./c/.", "/a/b/c", "a/b/c", "c", "/a/b"},
}

type joinRow struct {
	base  string
	parts []string
	want  string
}

func checkJoinRows(t *testing.T, rows []joinRow) {
	t.Helper()
	for _, row := range rows {
		t.Run(fmt.Sprintf("%s + %q", row.base, row.parts), func(t *testing.T) {
			assert.Equal(t, row.want, ObjectStoragePath(row.base).Join(row.parts...).String())
		})
	}
}

// A part that starts with a slash replaces the path on abfss and on memory, where its first segment
// is the bucket, and adds an empty segment elsewhere. Each row is Python's str(base / part...).
func TestObjectStoragePathJoinOfAPartThatStartsWithASlash(t *testing.T) {
	checkJoinRows(t, []joinRow{
		{"abfss://b/dir", []string{"/"}, "abfss://b/"},
		{"abfss://b/dir", []string{"/x"}, "abfss://b/x"},
		{"abfss://b/dir", []string{"//x"}, "abfss://b//x"},
		{"abfss://b/dir", []string{"/x/"}, "abfss://b/x/"},
		{"abfss://b/dir", []string{"/x", "y"}, "abfss://b/x/y"},
		{"abfss://b/dir", []string{"/x/y"}, "abfss://b/x/y"},
		{"abfss://b/dir", []string{"/x//y"}, "abfss://b/x//y"},
		{"abfss://b/dir", []string{"x", "/y"}, "abfss://b/y"},
		{"abfss://b", []string{"/x"}, "abfss://b/x"},
		{"abfss://b", []string{"//x"}, "abfss://b//x"},
		{"abfss://b", []string{"/x/"}, "abfss://b/x/"},
		{"abfss://b", []string{"/x", "y"}, "abfss://b/x/y"},
		{"abfss://b", []string{"/x/y"}, "abfss://b/x/y"},
		{"abfss://b", []string{"/x//y"}, "abfss://b/x//y"},
		{"abfss://b", []string{"x", "/y"}, "abfss://b/y"},
		{"abfss://c@b/dir", []string{"/x"}, "abfss://c@b/x"},
		{"abfss://c@b/dir", []string{"//x"}, "abfss://c@b//x"},
		{"abfss://c@b/dir", []string{"/x/"}, "abfss://c@b/x"},
		{"abfss://c@b/dir", []string{"/x", "y"}, "abfss://c@b/x/y"},
		{"abfss://c@b/dir", []string{"/x/y"}, "abfss://c@b/x/y"},
		{"abfss://c@b/dir", []string{"/x//y"}, "abfss://c@b/x//y"},
		{"abfss://c@b/dir", []string{"x", "/y"}, "abfss://c@b/y"},
		{"memory://b/dir", []string{"/x"}, "memory://x"},
		{"memory://b/dir", []string{"//x"}, "memory://x"},
		{"memory://b/dir", []string{"/x/"}, "memory://x"},
		{"memory://b/dir", []string{"/x", "y"}, "memory://x/y"},
		{"memory://b/dir", []string{"/x/y"}, "memory://x/y"},
		{"memory://b/dir", []string{"/x//y"}, "memory://x//y"},
		{"memory://b/dir", []string{"x", "/y"}, "memory://y"},
		{"memory://b", []string{"/x"}, "memory://x"},
		{"memory://b", []string{"//x"}, "memory://x"},
		{"memory://b", []string{"/x/"}, "memory://x"},
		{"memory://b", []string{"/x", "y"}, "memory://x/y"},
		{"memory://b", []string{"/x/y"}, "memory://x/y"},
		{"memory://b", []string{"/x//y"}, "memory://x//y"},
		{"memory://b", []string{"x", "/y"}, "memory://y"},
		{"memory://c@b/dir", []string{"/x"}, "memory://c@/x"},
		{"memory://c@b/dir", []string{"//x"}, "memory://c@/x"},
		{"memory://c@b/dir", []string{"/x/"}, "memory://c@/x"},
		{"memory://c@b/dir", []string{"/x", "y"}, "memory://c@/x/y"},
		{"memory://c@b/dir", []string{"/x/y"}, "memory://c@/x/y"},
		{"memory://c@b/dir", []string{"/x//y"}, "memory://c@/x//y"},
		{"memory://c@b/dir", []string{"x", "/y"}, "memory://c@/y"},
		{"abfs://b/dir", []string{"/x"}, "abfs://b/dir//x"},
		{"abfs://b/dir", []string{"//x"}, "abfs://b/dir///x"},
		{"abfs://b/dir", []string{"/x/"}, "abfs://b/dir//x/"},
		{"abfs://b/dir", []string{"/x", "y"}, "abfs://b/dir//x/y"},
		{"abfs://b/dir", []string{"/x/y"}, "abfs://b/dir//x/y"},
		{"abfs://b/dir", []string{"/x//y"}, "abfs://b/dir//x//y"},
		{"abfs://b/dir", []string{"x", "/y"}, "abfs://b/dir/x//y"},
		{"az://b/dir", []string{"/x"}, "az://b/dir//x"},
		{"az://b/dir", []string{"//x"}, "az://b/dir///x"},
		{"az://b/dir", []string{"/x/"}, "az://b/dir//x/"},
		{"az://b/dir", []string{"/x", "y"}, "az://b/dir//x/y"},
		{"az://b/dir", []string{"/x/y"}, "az://b/dir//x/y"},
		{"az://b/dir", []string{"/x//y"}, "az://b/dir//x//y"},
		{"az://b/dir", []string{"x", "/y"}, "az://b/dir/x//y"},
		{"gs://b/dir", []string{"/x"}, "gs://b/dir//x"},
		{"gs://b/dir", []string{"//x"}, "gs://b/dir///x"},
		{"gs://b/dir", []string{"/x/"}, "gs://b/dir//x/"},
		{"gs://b/dir", []string{"/x", "y"}, "gs://b/dir//x/y"},
		{"gs://b/dir", []string{"/x/y"}, "gs://b/dir//x/y"},
		{"gs://b/dir", []string{"/x//y"}, "gs://b/dir//x//y"},
		{"gs://b/dir", []string{"x", "/y"}, "gs://b/dir/x//y"},
		{"s3://b/dir", []string{"/x"}, "s3://b/dir//x"},
		{"s3://b/dir", []string{"//x"}, "s3://b/dir///x"},
		{"s3://b/dir", []string{"/x/"}, "s3://b/dir//x"},
		{"s3://b/dir", []string{"/x", "y"}, "s3://b/dir//x/y"},
		{"s3://b/dir", []string{"/x/y"}, "s3://b/dir//x/y"},
		{"s3://b/dir", []string{"/x//y"}, "s3://b/dir//x//y"},
		{"s3://b/dir", []string{"x", "/y"}, "s3://b/dir/x//y"},
		{"http://h/dir", []string{"/x"}, "http://h/dir//x"},
		{"http://h/dir", []string{"//x"}, "http://h/dir///x"},
		{"http://h/dir", []string{"/x/"}, "http://h/dir//x/"},
		{"http://h/dir", []string{"/x", "y"}, "http://h/dir//x/y"},
		{"http://h/dir", []string{"/x/y"}, "http://h/dir//x/y"},
		{"http://h/dir", []string{"/x//y"}, "http://h/dir//x//y"},
		{"http://h/dir", []string{"x", "/y"}, "http://h/dir/x//y"},
		{"gcs://b/dir", []string{"/x"}, "gcs://b/dir//x"},
		{"gcs://b/dir", []string{"//x"}, "gcs://b/dir///x"},
		{"gcs://b/dir", []string{"/x/"}, "gcs://b/dir//x/"},
		{"gcs://b/dir", []string{"/x", "y"}, "gcs://b/dir//x/y"},
		{"gcs://b/dir", []string{"/x/y"}, "gcs://b/dir//x/y"},
		{"gcs://b/dir", []string{"/x//y"}, "gcs://b/dir//x//y"},
		{"gcs://b/dir", []string{"x", "/y"}, "gcs://b/dir/x//y"},
	})
}

// http and https append to the key as it is and keep every slash, where the other schemes collapse
// them. A path with a connection is written http://c@h/..., as Python's http://c@http://h/... does
// not read back.
func TestObjectStoragePathJoinKeepsEverySlashOnHTTP(t *testing.T) {
	checkJoinRows(t, []joinRow{
		{"http://h", []string{""}, "http://h/"},
		{"http://h", []string{"b"}, "http://h/b"},
		{"http://h", []string{"/b"}, "http://h//b"},
		{"http://h", []string{"b/"}, "http://h/b/"},
		{"http://h", []string{"/"}, "http://h//"},
		{"http://h", []string{"//"}, "http://h///"},
		{"http://h", []string{"b//c"}, "http://h/b//c"},
		{"http://h", []string{"b", "", "c"}, "http://h/b/c"},
		{"http://h", []string{"a/..", "c"}, "http://h/a/../c"},
		{"http://h/", []string{""}, "http://h/"},
		{"http://h/", []string{"b"}, "http://h/b"},
		{"http://h/", []string{"/b"}, "http://h//b"},
		{"http://h/", []string{"b/"}, "http://h/b/"},
		{"http://h/", []string{"/"}, "http://h//"},
		{"http://h/", []string{"//"}, "http://h///"},
		{"http://h/", []string{"b//c"}, "http://h/b//c"},
		{"http://h/", []string{"b", "", "c"}, "http://h/b/c"},
		{"http://h/", []string{"a/..", "c"}, "http://h/a/../c"},
		{"http://h/a", []string{""}, "http://h/a/"},
		{"http://h/a", []string{"b"}, "http://h/a/b"},
		{"http://h/a", []string{"/b"}, "http://h/a//b"},
		{"http://h/a", []string{"b/"}, "http://h/a/b/"},
		{"http://h/a", []string{"/"}, "http://h/a//"},
		{"http://h/a", []string{"//"}, "http://h/a///"},
		{"http://h/a", []string{"b//c"}, "http://h/a/b//c"},
		{"http://h/a", []string{"b", "", "c"}, "http://h/a/b/c"},
		{"http://h/a", []string{"a/..", "c"}, "http://h/a/a/../c"},
		{"http://h/a/", []string{""}, "http://h/a/"},
		{"http://h/a/", []string{"b"}, "http://h/a/b"},
		{"http://h/a/", []string{"/b"}, "http://h/a//b"},
		{"http://h/a/", []string{"b/"}, "http://h/a/b/"},
		{"http://h/a/", []string{"/"}, "http://h/a//"},
		{"http://h/a/", []string{"//"}, "http://h/a///"},
		{"http://h/a/", []string{"b//c"}, "http://h/a/b//c"},
		{"http://h/a/", []string{"b", "", "c"}, "http://h/a/b/c"},
		{"http://h/a/", []string{"a/..", "c"}, "http://h/a/a/../c"},
		{"http://h/a//", []string{""}, "http://h/a//"},
		{"http://h/a//", []string{"b"}, "http://h/a//b"},
		{"http://h/a//", []string{"/b"}, "http://h/a///b"},
		{"http://h/a//", []string{"b/"}, "http://h/a//b/"},
		{"http://h/a//", []string{"/"}, "http://h/a///"},
		{"http://h/a//", []string{"//"}, "http://h/a////"},
		{"http://h/a//", []string{"b//c"}, "http://h/a//b//c"},
		{"http://h/a//", []string{"b", "", "c"}, "http://h/a//b/c"},
		{"http://h/a//", []string{"a/..", "c"}, "http://h/a//a/../c"},
		{"https://h/a", []string{""}, "https://h/a/"},
		{"https://h/a", []string{"b"}, "https://h/a/b"},
		{"https://h/a", []string{"/b"}, "https://h/a//b"},
		{"https://h/a", []string{"b/"}, "https://h/a/b/"},
		{"https://h/a", []string{"/"}, "https://h/a//"},
		{"https://h/a", []string{"//"}, "https://h/a///"},
		{"https://h/a", []string{"b//c"}, "https://h/a/b//c"},
		{"https://h/a", []string{"b", "", "c"}, "https://h/a/b/c"},
		{"https://h/a", []string{"a/..", "c"}, "https://h/a/a/../c"},
		{"https://h/a//", []string{""}, "https://h/a//"},
		{"https://h/a//", []string{"b"}, "https://h/a//b"},
		{"https://h/a//", []string{"/b"}, "https://h/a///b"},
		{"https://h/a//", []string{"b/"}, "https://h/a//b/"},
		{"https://h/a//", []string{"/"}, "https://h/a///"},
		{"https://h/a//", []string{"//"}, "https://h/a////"},
		{"https://h/a//", []string{"b//c"}, "https://h/a//b//c"},
		{"https://h/a//", []string{"b", "", "c"}, "https://h/a//b/c"},
		{"https://h/a//", []string{"a/..", "c"}, "https://h/a//a/../c"},
		{"http://c@h/a", []string{""}, "http://c@h/a/"},
		{"http://c@h/a", []string{"b"}, "http://c@h/a/b"},
		{"http://c@h/a", []string{"/b"}, "http://c@h/a//b"},
		{"http://c@h/a", []string{"/"}, "http://c@h/a//"},
		{"http://c@h/a", []string{"b//c"}, "http://c@h/a/b//c"},
		{"https://c@h/a//", []string{""}, "https://c@h/a//"},
		{"https://c@h/a//", []string{"b"}, "https://c@h/a//b"},
		{"https://c@h/a//", []string{"/b"}, "https://c@h/a///b"},
		{"https://c@h/a//", []string{"/"}, "https://c@h/a///"},
		{"https://c@h/a//", []string{"b//c"}, "https://c@h/a//b//c"},
	})
}

// A part that leaves a path in memory with no bucket gives one to the part after it, as in Python.
func TestObjectStoragePathJoinInMemoryTakesTheBucketFromALaterPart(t *testing.T) {
	checkJoinRows(t, []joinRow{
		{"memory://b/dir", []string{"/", "x"}, "memory://x"},
		{"memory://b/dir", []string{"/", "x/y"}, "memory://x/y"},
		{"memory://b/dir", []string{"//", "x/y", "z"}, "memory://x/y/z"},
		{"memory://b/dir", []string{"/", "", "x"}, "memory://x"},
		{"memory://b/dir", []string{"/", "/", "x"}, "memory://x"},
		{"memory://b/dir", []string{"//", "//x", "y"}, "memory://x/y"},
		{"memory://b/dir", []string{"//x"}, "memory://x"},
		{"memory://b/dir", []string{"///x/y"}, "memory://x/y"},
		{"memory://b/dir", []string{"/x", "/y"}, "memory://y"},
		{"memory://b/dir", []string{"/", "x", "/", "y"}, "memory://y"},
		{"memory://b/dir", []string{"x"}, "memory://b/dir/x"},
		{"memory://b/dir", []string{"/x/"}, "memory://x"},
		{"memory://b/dir", []string{"/x//y"}, "memory://x//y"},
		{"memory://c@b/dir", []string{"/", "x"}, "memory://c@/x"},
		{"memory://c@b/dir", []string{"/", "x/y"}, "memory://c@/x/y"},
		{"memory://c@b/dir", []string{"//", "x/y", "z"}, "memory://c@/x/y/z"},
		{"memory://c@b/dir", []string{"/", "", "x"}, "memory://c@/x"},
		{"memory://c@b/dir", []string{"/", "/", "x"}, "memory://c@/x"},
		{"memory://c@b/dir", []string{"//", "//x", "y"}, "memory://c@/x/y"},
		{"memory://c@b/dir", []string{"//x"}, "memory://c@/x"},
		{"memory://c@b/dir", []string{"///x/y"}, "memory://c@/x/y"},
		{"memory://c@b/dir", []string{"/x", "/y"}, "memory://c@/y"},
		{"memory://c@b/dir", []string{"/", "x", "/", "y"}, "memory://c@/y"},
		{"memory://c@b/dir", []string{"x"}, "memory://c@/b/dir/x"},
		{"memory://c@b/dir", []string{"/x/"}, "memory://c@/x"},
		{"memory://c@b/dir", []string{"/x//y"}, "memory://c@/x//y"},
		{"memory://b", []string{"/", "x"}, "memory://x"},
		{"memory://b", []string{"/", "x/y"}, "memory://x/y"},
		{"memory://b", []string{"//", "x/y", "z"}, "memory://x/y/z"},
		{"memory://b", []string{"/", "", "x"}, "memory://x"},
		{"memory://b", []string{"/", "/", "x"}, "memory://x"},
		{"memory://b", []string{"//", "//x", "y"}, "memory://x/y"},
		{"memory://b", []string{"//x"}, "memory://x"},
		{"memory://b", []string{"///x/y"}, "memory://x/y"},
		{"memory://b", []string{"/x", "/y"}, "memory://y"},
		{"memory://b", []string{"/", "x", "/", "y"}, "memory://y"},
		{"memory://b", []string{"x"}, "memory://b/x"},
		{"memory://b", []string{"/x/"}, "memory://x"},
		{"memory://b", []string{"/x//y"}, "memory://x//y"},
		{"memory://c@b", []string{"/", "x"}, "memory://c@/x"},
		{"memory://c@b", []string{"/", "x/y"}, "memory://c@/x/y"},
		{"memory://c@b", []string{"//", "x/y", "z"}, "memory://c@/x/y/z"},
		{"memory://c@b", []string{"/", "", "x"}, "memory://c@/x"},
		{"memory://c@b", []string{"/", "/", "x"}, "memory://c@/x"},
		{"memory://c@b", []string{"//", "//x", "y"}, "memory://c@/x/y"},
		{"memory://c@b", []string{"//x"}, "memory://c@/x"},
		{"memory://c@b", []string{"///x/y"}, "memory://c@/x/y"},
		{"memory://c@b", []string{"/x", "/y"}, "memory://c@/y"},
		{"memory://c@b", []string{"/", "x", "/", "y"}, "memory://c@/y"},
		{"memory://c@b", []string{"x"}, "memory://c@/b/x"},
		{"memory://c@b", []string{"/x/"}, "memory://c@/x"},
		{"memory://c@b", []string{"/x//y"}, "memory://c@/x//y"},
	})
}

// Python gives memory:// for these, a path with no bucket, which this SDK has no value for.
func TestObjectStoragePathJoinInMemoryRefusesAPathThatNeverGetsABucket(t *testing.T) {
	const noBucket = "airflow.ObjectStoragePathRef.Join: %q leaves the path in memory with no bucket, " +
		"which this SDK has no path for"
	tests := map[string]struct {
		base  string
		parts []string
		last  string
	}{
		"slash":               {"memory://b/dir", []string{"/"}, "/"},
		"two slashes":         {"memory://b/dir", []string{"//"}, "//"},
		"slash and empty":     {"memory://b/dir", []string{"/", ""}, "/"},
		"two slash parts":     {"memory://b/dir", []string{"/", "/"}, "/"},
		"later slash part":    {"memory://b/dir", []string{"/", "", "//"}, "//"},
		"with a connection":   {"memory://c@b", []string{"/"}, "/"},
		"after a good bucket": {"memory://b/dir", []string{"/x", "/"}, "/"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert.PanicsWithValue(t, fmt.Sprintf(noBucket, tc.last),
				func() { ObjectStoragePath(tc.base).Join(tc.parts...) })
		})
	}
}

const noKeyHint = `has a "?" or "#"; an object key cannot hold them`

// A "?" or a "#" ends the key of a store URL in Python (s3://b/d/a?b reads as the key d/a), so a part
// that holds one is refused on a store, and is part of the name of a file.
func TestObjectStoragePathJoinRefusesAQueryOrFragmentOnAStore(t *testing.T) {
	for _, base := range []string{
		"s3://b/d", "gs://b/d", "abfss://b/d", "http://h/d", "memory://b/d", "s3://c@b/d", "az://b",
	} {
		for _, part := range []string{"a?b", "a#b", "?", "#", "x/y?z", "x#/y"} {
			t.Run(base+" "+part, func(t *testing.T) {
				assert.PanicsWithValue(t,
					fmt.Sprintf("airflow.ObjectStoragePathRef.Join: %q %s", part, noKeyHint),
					func() { ObjectStoragePath(base).Join(part) })
			})
		}
	}
	// The second part is the one named.
	assert.PanicsWithValue(t,
		fmt.Sprintf("airflow.ObjectStoragePathRef.Join: %q %s", "b?", noKeyHint),
		func() { ObjectStoragePath("s3://b").Join("a", "b?") })
}

func TestObjectStoragePathJoinKeepsAQueryOrFragmentInAFileName(t *testing.T) {
	assert.Equal(t, "/tmp/a?b#c", ObjectStoragePath("/tmp").Join("a?b#c").String())
	assert.Equal(t, "file:///tmp/a?b", ObjectStoragePath("file:///tmp").Join("a?b").String())
	assert.Equal(t, "local:///tmp/a#b", ObjectStoragePath("local:///tmp").Join("a#b").String())
}

// Python drops a tab, a carriage return and a line feed from a path, so a path that holds one would
// read back as another file, whatever its scheme.
func TestObjectStoragePathJoinRefusesATabOrALineBreak(t *testing.T) {
	for _, base := range []string{"s3://b/d", "/tmp", "file:///tmp", "local:///tmp", "memory://b"} {
		for _, part := range []string{"a\tb", "a\rb", "a\nb", "\t", "x/y\n"} {
			t.Run(base+" "+part, func(t *testing.T) {
				assert.PanicsWithValue(
					t,
					fmt.Sprintf(
						"airflow.ObjectStoragePathRef.Join: %q has a tab, a carriage return or a line feed, "+
							"which Python drops without a word; remove it",
						part,
					),
					func() { ObjectStoragePath(base).Join(part) },
				)
			})
		}
	}
}

// Whatever Join returns, its text reads back as the same path.
func TestObjectStoragePathJoinReadsBackFromItsText(t *testing.T) {
	bases := []string{
		"s3://b", "s3://c@b/d", "gs://b/d/", "abfss://b/d", "abfs://c@b", "http://h/d", "https://c@h/a//",
		"memory://b/d", "memory://c@b", "file:///tmp", "local:///tmp/d", "/tmp", "//tmp/x", "/", "file:///",
	}
	partsToJoin := []string{
		"", "a", "a/b", "/", "//", "/x", "//x", "x/", "x//y", ".", "..", "./a", "a/..", "a b", "é",
		"a%20b", "a?b", "a#b", "a\tb", "a\nb", "a\rb", "?", "@", "c@d", "://",
	}
	read := 0
	for _, base := range bases {
		for _, part := range partsToJoin {
			joined, refused := joinOrRefuse(base, part)
			if refused {
				continue
			}
			read++
			back := ObjectStoragePath(joined.String())
			assert.Equal(t, joined.String(), back.String(), "%q + %q", base, part)
			assert.Equal(t, joined.Container(), back.Container(), "%q + %q", base, part)
			// The text of a path with a connection has no slash at the end of the key, which Key keeps.
			wantKey := joined.Key()
			if joined.ConnID() != "" && joined.Protocol() != "http" &&
				joined.Protocol() != "https" {
				wantKey = strings.TrimRight(wantKey, "/")
			}
			assert.Equal(t, wantKey, back.Key(), "%q + %q", base, part)
			assert.Equal(t, joined.Protocol(), back.Protocol(), "%q + %q", base, part)
			assert.Equal(t, joined.ConnID(), back.ConnID(), "%q + %q", base, part)
		}
	}
	assert.Greater(t, read, 250)
}

func joinOrRefuse(
	base, part string,
	opts ...ObjectStoragePathOption,
) (joined *ObjectStoragePathRef, refused bool) {
	defer func() {
		if recover() != nil {
			refused = true
		}
	}()
	return ObjectStoragePath(base, opts...).Join(part), false
}

// The connection goes into the URL, so it is held to what a URL holds. A file path has no URL
// there, and takes a "?" or a "#".
func TestObjectStoragePathWithConnIDRefusesWhatAURLCannotHold(t *testing.T) {
	for _, id := range []string{"a\tb", "a\rb", "a\nb"} {
		assert.PanicsWithValue(
			t,
			fmt.Sprintf(
				"airflow.ObjectStoragePath: %q has a tab, a carriage return or a line feed, "+
					"which Python drops without a word; remove it",
				id,
			),
			func() { ObjectStoragePath("s3://b/k", WithConnID(id)) },
		)
		assert.Panics(t, func() { ObjectStoragePath("/tmp/x", WithConnID(id)) })
	}
	for _, id := range []string{"a?b", "a#b", "?"} {
		for _, url := range []string{"s3://b/k", "gs://c@b", "memory://b", "http://h"} {
			assert.PanicsWithValue(
				t,
				fmt.Sprintf(
					"airflow.ObjectStoragePath: the connection ID %q has a \"?\" or \"#\", "+
						"which the URL of a store cannot hold",
					id,
				),
				func() { ObjectStoragePath(url, WithConnID(id)) },
			)
		}
		for _, url := range []string{"/tmp/x", "file:///tmp/x", "local:///tmp/x"} {
			assert.Equal(t, id, ObjectStoragePath(url, WithConnID(id)).ConnID())
		}
	}
}

// Rows are Python's name and parent, except that the parent of a root is the root: Python's parent of
// the root of a bucket in memory is memory://, which has no bucket and is no path of this SDK.
func TestObjectStoragePathNameAndParentOfAKeyThatEndsInASlash(t *testing.T) {
	tests := []struct{ url, name, parent string }{
		{"http://h/a/", "", "http://h/a"},
		{"http://h/a//", "", "http://h/a/"},
		{"http://h/a/b", "b", "http://h/a"},
		{"http://h/a/b/", "", "http://h/a/b"},
		{"http://h/a", "a", "http://h/"},
		{"http://h", "", "http://h/"},
		{"http://h/", "", "http://h/"},
		{"https://h/a/", "", "https://h/a"},
		{"http://c@h/a/", "", "http://c@h/a"},
		{"memory://b", "b", "memory://b"},
		{"memory://b/", "b", "memory://b"},
		{"memory://b/a", "a", "memory://b"},
		{"memory://b/a/b", "b", "memory://b/a"},
		{"memory://c@/b", "b", "memory://c@/b"},
		{"gs://b/a/", "a", "gs://b/"},
		{"s3://b/a/", "a", "s3://b/"},
		{"s3://b", "", "s3://b/"},
		{"abfs://b/a/", "a", "abfs://b/"},
		{"abfss://b/a/b", "b", "abfss://b/a"},
		{"az://b/", "", "az://b/"},
		{"gs://b", "", "gs://b/"},
	}
	for _, tc := range tests {
		t.Run(tc.url, func(t *testing.T) {
			p := ObjectStoragePath(tc.url)
			assert.Equal(t, tc.name, p.Name())
			assert.Equal(t, tc.parent, p.Parent().String())
		})
	}
}

// The text of a path is UTF-8, and JSON writes bytes that are not as U+FFFD, so a path that holds
// them would read back as another one. Java refuses a lone surrogate, which is the same text.
func TestObjectStoragePathRefusesTextThatIsNotUTF8(t *testing.T) {
	const bad = "\xff"
	invalid := func(text string) string {
		return fmt.Sprintf(
			"airflow.ObjectStoragePath: %q is not valid UTF-8; the text of a path is UTF-8",
			text,
		)
	}
	for _, url := range []string{"/tmp/a" + bad + "b", "s3://b/k" + bad, "file:///tmp/" + bad, "s3://c" + bad + "@b/k"} {
		assert.PanicsWithValue(t, invalid(url), func() { ObjectStoragePath(url) }, url)
	}
	assert.PanicsWithValue(
		t,
		invalid("a"+bad),
		func() { ObjectStoragePath("s3://b/k", WithConnID("a"+bad)) },
	)
	for _, base := range []string{"s3://b", "/tmp", "file:///tmp", "memory://b", "http://h"} {
		assert.PanicsWithValue(
			t,
			"airflow.ObjectStoragePathRef.Join: "+strings.TrimPrefix(
				invalid("x"+bad),
				"airflow.ObjectStoragePath: ",
			),
			func() { ObjectStoragePath(base).Join("x" + bad) },
			base,
		)
	}
}
