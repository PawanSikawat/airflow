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
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// envelope is the JSON that Python's serde writes for an ObjectStoragePath, from
// json.dumps(serialize(path), separators=(",", ":")).
func envelope(data string) string {
	return `{"__classname__":"airflow.sdk.io.path.ObjectStoragePath","__version__":1,` +
		`"__data__":` + data + `}`
}

// Each row is byte for byte the output of Python's serialize for the same path.
func TestObjectStoragePathWritesPythonsEnvelope(t *testing.T) {
	tests := map[string]struct {
		path *ObjectStoragePathRef
		want string
	}{
		"connection": {
			ObjectStoragePath("s3://c@b/k"),
			envelope(`{"path":"s3://c@b/k","conn_id":"c","kwargs":{}}`),
		},
		"container root": {
			ObjectStoragePath("s3://b"),
			envelope(`{"path":"s3://b/","conn_id":null,"kwargs":{}}`),
		},
		"local path": {
			ObjectStoragePath("/tmp/x"),
			envelope(`{"path":"/tmp/x","conn_id":null,"kwargs":{}}`),
		},
		"file URL": {
			ObjectStoragePath("file:///tmp/x"),
			envelope(`{"path":"file:///tmp/x","conn_id":null,"kwargs":{}}`),
		},
		"options": {
			ObjectStoragePath("s3://b/k", WithStorageOptions(map[string]any{
				"z": "x", "b": map[string]any{"c": []any{1, 2.5, nil, true}}, "a": 1,
			})),
			envelope(
				`{"path":"s3://b/k","conn_id":null,` +
					`"kwargs":{"a":1,"b":{"c":[1,2.5,null,true]},"z":"x"}}`),
		},
		"options and a connection": {
			ObjectStoragePath("s3://c@b/k", WithStorageOptions(map[string]any{"anon": true})),
			envelope(`{"path":"s3://c@b/k","conn_id":"c","kwargs":{"anon":true}}`),
		},
		// Python writes the text of a path that has a connection from the path of its file system.
		"connection and a slash at the end of a gs key": {
			ObjectStoragePath("gs://c@b/a/b/"),
			envelope(`{"path":"gs://c@b/a/b","conn_id":"c","kwargs":{}}`),
		},
		"connection and a path in memory": {
			ObjectStoragePath("memory://c@b/a/b/"),
			envelope(`{"path":"memory://c@/b/a/b","conn_id":"c","kwargs":{}}`),
		},
		"connection and the root of gs": {
			ObjectStoragePath("gs://c@b//"),
			envelope(`{"path":"gs://c@b/","conn_id":"c","kwargs":{}}`),
		},
		"a whole float option is written as an integer": {
			ObjectStoragePath("s3://b/k", WithStorageOptions(map[string]any{"n": 5.0})),
			envelope(`{"path":"s3://b/k","conn_id":null,"kwargs":{"n":5}}`),
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := json.Marshal(tc.path)
			require.NoError(t, err)
			assert.Equal(t, tc.want, string(got))

			// What was written reads back as the same path, as Python's deserialize reads it.
			var back ObjectStoragePathRef
			require.NoError(t, json.Unmarshal(got, &back))
			assert.Equal(t, tc.path.String(), back.String())
			assert.Equal(t, tc.path.ConnID(), back.ConnID())
		})
	}
}

func TestObjectStoragePathWritesTheSameBytesEachTime(t *testing.T) {
	opts := map[string]any{}
	for _, k := range strings.Split("qwertyuiopasdfghjklzxcvbnm", "") {
		opts[k] = k
	}
	first, err := json.Marshal(ObjectStoragePath("s3://b/k", WithStorageOptions(opts)))
	require.NoError(t, err)
	for range 20 {
		again, err := json.Marshal(ObjectStoragePath("s3://b/k", WithStorageOptions(opts)))
		require.NoError(t, err)
		require.Equal(t, string(first), string(again))
	}
}

type withPaths struct {
	Pointer *ObjectStoragePathRef `json:"pointer"`
	Nil     *ObjectStoragePathRef `json:"nil"`
	Plain   string                `json:"plain"`
}

// Python writes a path at any depth of a value, and so does encoding/json for a pointer.
func TestObjectStoragePathIsWrittenAtAnyDepthThroughAPointer(t *testing.T) {
	a, b := ObjectStoragePath("s3://b/a"), ObjectStoragePath("s3://c@b/b")
	envA := envelope(`{"path":"s3://b/a","conn_id":null,"kwargs":{}}`)
	envB := envelope(`{"path":"s3://c@b/b","conn_id":"c","kwargs":{}}`)

	tests := map[string]struct {
		value any
		want  string
	}{
		"the path": {a, envA},
		"nil":      {(*ObjectStoragePathRef)(nil), `null`},
		"slice":    {[]any{a, b}, `[` + envA + `,` + envB + `]`},
		"typed slice": {
			[]*ObjectStoragePathRef{a, nil}, `[` + envA + `,null]`,
		},
		"map": {map[string]any{"k": map[string]any{"p": b}}, `{"k":{"p":` + envB + `}}`},
		"struct": {
			withPaths{Pointer: a, Plain: "x"},
			`{"pointer":` + envA + `,"nil":null,"plain":"x"}`,
		},
		"struct by pointer": {
			&withPaths{Pointer: b},
			`{"pointer":` + envB + `,"nil":null,"plain":""}`,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := json.Marshal(tc.value)
			require.NoError(t, err)
			assert.Equal(t, tc.want, string(got))
		})
	}
}

// MarshalJSON has a pointer receiver, so encoding/json calls it only for a value it can take the
// address of. A path held by value in a field, a map or an any slice is written as {} and no error says
// so. ObjectStoragePath returns a pointer, and the guide tells the author to keep it one.
func TestObjectStoragePathHeldByValueIsWrittenAsAnEmptyObject(t *testing.T) {
	byValue := *ObjectStoragePath("s3://b/a")

	type holder struct{ P ObjectStoragePathRef }
	tests := map[string]any{
		"struct field": holder{P: byValue},
		"map":          map[string]ObjectStoragePathRef{"k": byValue},
		"any slice":    []any{byValue},
	}
	for name, value := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := json.Marshal(value)
			require.NoError(t, err)
			assert.NotContains(t, string(got), "__classname__")
			assert.Contains(t, string(got), `{}`)
		})
	}

	got, err := json.Marshal(&byValue)
	require.NoError(t, err)
	assert.Equal(t, envelope(`{"path":"s3://b/a","conn_id":null,"kwargs":{}}`), string(got))
}

func TestObjectStoragePathZeroValueIsNotWritten(t *testing.T) {
	const want = "airflow.ObjectStoragePath: the zero value is not a path; " +
		"build one with airflow.ObjectStoragePath(url)"
	var zero ObjectStoragePathRef

	_, err := zero.MarshalJSON()
	assert.EqualError(t, err, want)

	_, err = json.Marshal(&zero)
	assert.ErrorContains(t, err, want)
	_, err = json.Marshal([]any{&zero})
	assert.ErrorContains(t, err, want)
}

// What a pushed value becomes on the wire: the value as encoding/json writes it, with a Go float
// kept a float. A path written from a float option arrives in Python as an integer.
func TestObjectStoragePathIsPushedAsTheEnvelope(t *testing.T) {
	p := ObjectStoragePath("s3://c@b/k", WithStorageOptions(map[string]any{"n": 5.0, "f": 1.5}))
	got, isNull, err := encoded(p)
	require.NoError(t, err)
	assert.False(t, isNull)
	assert.Equal(t, map[string]any{
		"__classname__": "airflow.sdk.io.path.ObjectStoragePath",
		"__version__":   int64(1),
		"__data__": map[string]any{
			"path":    "s3://c@b/k",
			"conn_id": "c",
			"kwargs":  map[string]any{"n": int64(5), "f": 1.5},
		},
	}, got)

	got, isNull, err = encoded((*ObjectStoragePathRef)(nil))
	require.NoError(t, err)
	assert.True(t, isNull)
	assert.Nil(t, got)
}

const (
	notEnvelope = "ObjectStoragePath: not an envelope of airflow.sdk.io.path.ObjectStoragePath"
	classname   = `"__classname__":"airflow.sdk.io.path.ObjectStoragePath"`
)

// The rows that decode are what Python's deserialize reads into a path (run). The rows that
// fail are what a typed value cannot hold, or what Python refuses.
func TestObjectStoragePathReadsTheEnvelope(t *testing.T) {
	data := func(d string) string { return `{` + classname + `,"__version__":1,"__data__":` + d + `}` }
	version := func(v string) string {
		return `{` + classname + `,"__version__":` + v + `,"__data__":{"path":"s3://b/k"}}`
	}

	tests := map[string]struct {
		json    string
		want    parts // the accessors, when it reads
		options map[string]any
		err     string // set when it does not read
	}{
		"path, null connection and kwargs": {
			json: data(`{"path":"s3://b/k","conn_id":null,"kwargs":{}}`),
			want: parts{"s3", "", "b", "k", "k", "s3://b/k"},
		},
		"connection in the URL": {
			json: data(`{"path":"s3://c@b/k","conn_id":"c","kwargs":{}}`),
			want: parts{"s3", "c", "b", "k", "k", "s3://c@b/k"},
		},
		"connection only in the field": {
			json: data(`{"path":"s3://b/k","conn_id":"x","kwargs":{}}`),
			want: parts{"s3", "x", "b", "k", "k", "s3://x@b/k"},
		},
		"the URL connection wins over a different field": {
			json: data(`{"path":"s3://c@b/k","conn_id":"x","kwargs":{}}`),
			want: parts{"s3", "c", "b", "k", "k", "s3://c@b/k"},
		},
		"a connection of its own that is empty": {
			json: data(`{"path":"s3://b/k","conn_id":"","kwargs":{}}`),
			want: parts{"s3", "", "b", "k", "k", "s3://b/k"},
		},
		"a connection in the field of a file path with a ? and a #": {
			json: data(`{"path":"/tmp/x","conn_id":"a?#b","kwargs":{}}`),
			want: parts{"", "a?#b", "", "tmp/x", "x", "/tmp/x"},
		},
		"an empty @ in the URL drops the field": {
			json: data(`{"path":"s3://@b/k","conn_id":"x","kwargs":{}}`),
			want: parts{"s3", "", "b", "k", "k", "s3://b/k"},
		},
		"local path from Python": {
			json: data(`{"path":"/tmp/x","conn_id":null,"kwargs":{}}`),
			want: parts{"", "", "", "tmp/x", "x", "/tmp/x"},
		},
		"container root": {
			json: data(`{"path":"s3://b/","conn_id":null,"kwargs":{}}`),
			want: parts{"s3", "", "b", "", "", "s3://b/"},
		},
		"no kwargs": {
			json: data(`{"path":"s3://b/k"}`),
			want: parts{"s3", "", "b", "k", "k", "s3://b/k"},
		},
		"null kwargs": {
			json: data(`{"path":"s3://b/k","kwargs":null}`),
			want: parts{"s3", "", "b", "k", "k", "s3://b/k"},
		},
		"no connection field": {
			json: data(`{"path":"s3://b/k","kwargs":{}}`),
			want: parts{"s3", "", "b", "k", "k", "s3://b/k"},
		},
		"kwargs with nested values and large integers": {
			json: data(`{"path":"s3://b/k","kwargs":{"a":[1,[2,{"b":null}]],"n":9007199254740993,` +
				`"u":18446744073709551615,"f":2.5}}`),
			want: parts{"s3", "", "b", "k", "k", "s3://b/k"},
			options: map[string]any{
				"a": []any{int64(1), []any{int64(2), map[string]any{"b": nil}}},
				"n": int64(9007199254740993),
				"u": uint64(18446744073709551615),
				"f": 2.5,
			},
		},
		"a leading // stays, as Python's text of the path": {
			json: data(`{"path":"s3://b//x","conn_id":null,"kwargs":{}}`),
			want: parts{"s3", "", "b", "x", "x", "s3://b//x"},
		},
		"a trailing slash of gs stays": {
			json: data(`{"path":"gs://b/a/","conn_id":null,"kwargs":{}}`),
			want: parts{"gs", "", "b", "a/", "a", "gs://b/a/"},
		},
		"a # in a file path": {
			json: data(`{"path":"/tmp/a#b","conn_id":null,"kwargs":{}}`),
			want: parts{"", "", "", "tmp/a#b", "a#b", "/tmp/a#b"},
		},
		"extra keys are ignored": {
			json: `{` + classname + `,"__version__":1,"extra":1,` +
				`"__data__":{"path":"s3://b/k","other":true}}`,
			want: parts{"s3", "", "b", "k", "k", "s3://b/k"},
		},
		"kwargs with a conn_id": {
			json: data(`{"path":"s3://b/k","kwargs":{"conn_id":"x"}}`),
			err: `ObjectStoragePath: the envelope "kwargs" has "conn_id", ` +
				`which Python's ObjectStoragePath refuses`,
		},
		"kwargs with a protocol": {
			json: data(`{"path":"s3://b/k","kwargs":{"protocol":"s3"}}`),
			err: `ObjectStoragePath: the envelope "kwargs" has "protocol", ` +
				`which Python's ObjectStoragePath refuses`,
		},
		"version 0":  {json: version("0"), want: parts{"s3", "", "b", "k", "k", "s3://b/k"}},
		"version -1": {json: version("-1"), want: parts{"s3", "", "b", "k", "k", "s3://b/k"}},

		"version 2": {
			json: version("2"),
			err:  "ObjectStoragePath: cannot deserialize version 2 with version 1",
		},
		"version 1000": {
			json: version("1000"),
			err:  "ObjectStoragePath: cannot deserialize version 1000 with version 1",
		},
		"version true": {
			json: version(
				"true",
			), err: `ObjectStoragePath: the envelope has no integer "__version__"`,
		},
		"version as a string": {
			json: version(
				`"1"`,
			), err: `ObjectStoragePath: the envelope has no integer "__version__"`,
		},
		"version 1.5": {
			json: version(
				"1.5",
			), err: `ObjectStoragePath: the envelope has no integer "__version__"`,
		},
		"no version": {
			json: `{` + classname + `,"__data__":{"path":"s3://b/k"}}`,
			err:  `ObjectStoragePath: the envelope has no integer "__version__"`,
		},
		"another class": {
			json: `{"__classname__":"airflow.sdk.io.path.Other","__version__":1,` +
				`"__data__":{"path":"s3://b/k"}}`,
			err: notEnvelope,
		},
		"classname not a string": {
			json: `{"__classname__":1,"__version__":1,"__data__":{"path":"s3://b/k"}}`,
			err:  notEnvelope,
		},
		"no classname": {
			json: `{"__version__":1,"__data__":{"path":"s3://b/k"}}`,
			err:  notEnvelope,
		},
		"a bare string": {json: `"s3://b/k"`, err: notEnvelope},
		"a number":      {json: `5`, err: notEnvelope},
		"a list":        {json: `[]`, err: notEnvelope},
		"an empty object": {
			json: `{}`, err: notEnvelope,
		},
		"data is a string": {
			json: data(
				`"s3://b/k"`,
			), err: `ObjectStoragePath: the envelope has no object "__data__"`,
		},
		"data is null": {
			json: data(`null`), err: `ObjectStoragePath: the envelope has no object "__data__"`,
		},
		"no data": {
			json: `{` + classname + `,"__version__":1}`,
			err:  `ObjectStoragePath: the envelope has no object "__data__"`,
		},
		"no path": {
			json: data(`{"conn_id":null,"kwargs":{}}`),
			err:  `ObjectStoragePath: the envelope has no string "path"`,
		},
		"path is a number": {
			json: data(`{"path":5}`), err: `ObjectStoragePath: the envelope has no string "path"`,
		},
		"path is null": {
			json: data(
				`{"path":null}`,
			), err: `ObjectStoragePath: the envelope has no string "path"`,
		},
		"path is not a path": {
			json: data(`{"path":"a/b"}`),
			err: `ObjectStoragePath: the envelope "path" is not a path: ` +
				`airflow.ObjectStoragePath: "a/b" is not an object storage URL; ` +
				`use scheme://[conn_id@]container/key or an absolute path`,
		},
		"connection is a number": {
			json: data(`{"path":"s3://b/k","conn_id":5}`),
			err:  `ObjectStoragePath: the envelope "conn_id" is not a string or null`,
		},
		"connection has a slash": {
			json: data(`{"path":"s3://b/k","conn_id":"a/b"}`),
			err:  `ObjectStoragePath: the envelope "conn_id" has a "/"`,
		},
		"connection has a tab": {
			json: data(`{"path":"s3://b/k","conn_id":"a\tb"}`),
			err: `ObjectStoragePath: "a\tb" has a tab, a carriage return or a line feed, ` +
				`which Python drops without a word; remove it`,
		},
		"connection has a line feed": {
			json: data(`{"path":"/tmp/x","conn_id":"a\nb"}`),
			err: `ObjectStoragePath: "a\nb" has a tab, a carriage return or a line feed, ` +
				`which Python drops without a word; remove it`,
		},
		"connection of a store has a question mark": {
			json: data(`{"path":"s3://b/k","conn_id":"a?b"}`),
			err: `ObjectStoragePath: the connection ID "a?b" has a "?" or "#", ` +
				`which the URL of a store cannot hold`,
		},
		"connection of a store has a hash": {
			json: data(`{"path":"memory://b/k","conn_id":"a#b"}`),
			err: `ObjectStoragePath: the connection ID "a#b" has a "?" or "#", ` +
				`which the URL of a store cannot hold`,
		},
		"kwargs is a list": {
			json: data(`{"path":"s3://b/k","kwargs":[]}`),
			err:  `ObjectStoragePath: the envelope "kwargs" is not an object or null`,
		},
		"kwargs is a string": {
			json: data(`{"path":"s3://b/k","kwargs":"x"}`),
			err:  `ObjectStoragePath: the envelope "kwargs" is not an object or null`,
		},
		"kwargs holds a value that is not valid UTF-8": {
			json: data("{\"path\":\"s3://b/k\",\"kwargs\":{\"a\":1,\"b\":\"x\xffy\"}}"),
			err:  `ObjectStoragePath: the envelope "kwargs" option "b" is not valid UTF-8`,
		},
		"kwargs holds a nested value that is not valid UTF-8": {
			json: data("{\"path\":\"s3://b/k\",\"kwargs\":{\"n\":{\"l\":[\"\xff\"]}}}"),
			err:  `ObjectStoragePath: the envelope "kwargs" option "n" is not valid UTF-8`,
		},
		"kwargs has an option name that is not valid UTF-8": {
			json: data("{\"path\":\"s3://b/k\",\"kwargs\":{\"a\xff\":1}}"),
			err:  `ObjectStoragePath: the envelope "kwargs" has an option name that is not valid UTF-8`,
		},
		"kwargs holds an integer past 64 bits": {
			json: data(`{"path":"s3://b/k","kwargs":{"n":123456789012345678901234567890}}`),
			err: `ObjectStoragePath: the envelope "kwargs": storage options must be JSON: ` +
				`the integer at value["n"] is 123456789012345678901234567890, which does not fit in 64 bits`,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			var p ObjectStoragePathRef
			err := json.Unmarshal([]byte(tc.json), &p)
			if tc.err != "" {
				assert.EqualError(t, err, tc.err)
				assert.Equal(
					t,
					ObjectStoragePathRef{},
					p,
					"a failed read leaves the value as it was",
				)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, accessorsOf(&p))
			wantOptions := tc.options
			if wantOptions == nil {
				wantOptions = map[string]any{}
			}
			assert.Equal(t, wantOptions, p.StorageOptions())
		})
	}
}

func TestObjectStoragePathReadsIntoAValueThatHoldsAPath(t *testing.T) {
	p := ObjectStoragePath("s3://old@b/old", WithStorageOptions(map[string]any{"a": 1}))
	require.NoError(t, json.Unmarshal([]byte(
		envelope(`{"path":"s3://b/new","conn_id":null,"kwargs":{"b":2}}`)), p))
	assert.Equal(t, "s3://b/new", p.String())
	assert.Equal(t, map[string]any{"b": int64(2)}, p.StorageOptions())

	// A failed read leaves the value as it was.
	err := json.Unmarshal([]byte(`{`+classname+`,"__version__":2,"__data__":{}}`), p)
	require.Error(t, err)
	assert.Equal(t, "s3://b/new", p.String())
}

// null leaves a value as it is and is no error, as encoding/json does for any type.
func TestObjectStoragePathReadsNull(t *testing.T) {
	p := ObjectStoragePath("s3://b/k")
	require.NoError(t, p.UnmarshalJSON([]byte(`null`)))
	assert.Equal(t, "s3://b/k", p.String())

	var holder withPaths
	require.NoError(t, json.Unmarshal([]byte(`{"pointer":null,"nil":null}`), &holder))
	assert.Nil(t, holder.Pointer)

	var zero ObjectStoragePathRef
	require.NoError(t, zero.UnmarshalJSON([]byte(`null`)))
	assert.Equal(t, ObjectStoragePathRef{}, zero)
}

func TestObjectStoragePathReadErrorForInvalidJSON(t *testing.T) {
	var p ObjectStoragePathRef
	assert.EqualError(t, p.UnmarshalJSON([]byte(`{`)), "ObjectStoragePath: unexpected EOF")
}

func TestObjectStoragePathReadsWhatItWrites(t *testing.T) {
	for _, url := range []string{
		"s3://c@b/a/b", "s3://b", "gs://b/a%20b", "/tmp/x", "file:///tmp/x", "local:///",
	} {
		t.Run(url, func(t *testing.T) {
			in := ObjectStoragePath(url, WithStorageOptions(map[string]any{
				"a": []any{1, "x"}, "n": 1 << 60,
			}))
			blob, err := json.Marshal(in)
			require.NoError(t, err)

			var out ObjectStoragePathRef
			require.NoError(t, json.Unmarshal(blob, &out))
			assert.Equal(t, accessorsOf(in), accessorsOf(&out))
			assert.Equal(t, in.StorageOptions(), out.StorageOptions())
		})
	}
}

// What the runtime hands UnmarshalAt and UnmarshalJSONValue is a value decoded from msgpack. They
// marshal it again and fill the pointer with encoding/json, as unmarshalDecoded of the client does.
func TestObjectStoragePathIsFilledFromADecodedValue(t *testing.T) {
	decoded := map[string]any{
		"__classname__": "airflow.sdk.io.path.ObjectStoragePath",
		"__version__":   int64(1),
		"__data__": map[string]any{
			"path": "s3://c@b/k", "conn_id": "c", "kwargs": map[string]any{"n": int64(5)},
		},
	}
	blob, err := json.Marshal([]any{decoded, decoded})
	require.NoError(t, err)

	var one *ObjectStoragePathRef
	require.NoError(t, json.Unmarshal(mustMarshal(t, decoded), &one))
	assert.Equal(t, "s3://c@b/k", one.String())

	var many []*ObjectStoragePathRef
	require.NoError(t, json.Unmarshal(blob, &many))
	require.Len(t, many, 2)
	assert.Equal(t, "s3://c@b/k", many[1].String())
	assert.Equal(t, map[string]any{"n": int64(5)}, many[1].StorageOptions())
}

func mustMarshal(t *testing.T, v any) []byte {
	t.Helper()
	blob, err := json.Marshal(v)
	require.NoError(t, err)
	return blob
}

// A path whose text has a leading // or a gs trailing slash, or a # in a file name, goes out and
// comes back as the same text, so the object that Python finds is the one that Go reads.
func TestObjectStoragePathRoundTripKeepsWhatPythonKeeps(t *testing.T) {
	for _, url := range []string{"s3://b//x", "gs://b/a/b/", "gs://b//x/", "/tmp/a#b", "file:///tmp/a?b"} {
		t.Run(url, func(t *testing.T) {
			out, err := json.Marshal(ObjectStoragePath(url))
			require.NoError(t, err)
			var back ObjectStoragePathRef

			require.NoError(t, json.Unmarshal(out, &back))

			assert.Equal(t, url, back.String())
		})
	}
}

// What a task returns, or a Dag holds as a literal, is written by encoding/json, which writes a
// path held by value as {} with no error. The mistake is refused when the Dag is built.
func TestObjectStoragePathHeldByValueIsRefusedInAResultAndALiteral(t *testing.T) {
	type holder struct{ P ObjectStoragePathRef }
	type deep struct {
		Inner struct{ Paths map[string][]holder }
	}
	type viaPointer struct{ Next *holder }
	type fine struct {
		P     *ObjectStoragePathRef
		Many  []*ObjectStoragePathRef
		ByKey map[string]*ObjectStoragePathRef
		Any   any
		Next  *fine
	}
	byValue := *ObjectStoragePath("s3://b/a")
	hint := "which encoding/json writes as {} where it cannot take its address, and no error says so; " +
		"hold it as a *airflow.ObjectStoragePathRef"

	results := map[string]struct {
		fn    any
		type_ string
	}{
		"the path itself": {
			func(Context) (ObjectStoragePathRef, error) { return byValue, nil },
			"airflow.ObjectStoragePathRef",
		},
		"a struct field": {
			func(Context) (holder, error) { return holder{}, nil },
			"airflow.holder",
		},
		"a slice": {
			func(Context) ([]ObjectStoragePathRef, error) { return nil, nil },
			"[]airflow.ObjectStoragePathRef",
		},
		"an array": {
			func(Context) ([1]ObjectStoragePathRef, error) { return [1]ObjectStoragePathRef{}, nil },
			"[1]airflow.ObjectStoragePathRef",
		},
		"a map": {
			func(Context) (map[string]ObjectStoragePathRef, error) { return nil, nil },
			"map[string]airflow.ObjectStoragePathRef",
		},
		"deep inside a struct, a map and a slice": {
			func(Context) (deep, error) { return deep{}, nil }, "airflow.deep",
		},
		"behind a pointer to a struct": {
			func(Context) (*viaPointer, error) { return nil, nil }, "*airflow.viaPointer",
		},
	}
	for name, tc := range results {
		t.Run("Task "+name, func(t *testing.T) {
			want := "airflow.DagRef.Task: task \"up\" of Dag \"etl\" returns " + tc.type_ +
				", which is or holds an airflow.ObjectStoragePathRef by value, " + hint
			assert.PanicsWithValue(t, want, func() {
				Dag("etl").Task(tc.fn, TaskSpec{TaskID: "up"})
			})
		})
		t.Run("TaskHandler "+name, func(t *testing.T) {
			want := "airflow.TaskHandler(\"etl\", \"up\"): fn returns " + tc.type_ +
				", which is or holds an airflow.ObjectStoragePathRef by value, " + hint
			assert.PanicsWithValue(t, want, func() { TaskHandler("etl", "up", tc.fn) })
		})
	}

	t.Run("a pointer, a slice, a map and an any are fine", func(t *testing.T) {
		assert.NotPanics(t, func() {
			Dag("etl").Task(
				func(Context) (*fine, error) { return nil, nil }, TaskSpec{TaskID: "up"})
			TaskHandler("etl", "up2", func(Context) (fine, error) { return fine{}, nil })
			TaskHandler(
				"etl",
				"up3",
				func(Context) (*ObjectStoragePathRef, error) { return nil, nil },
			)
		})
	})
	t.Run("a path by value as a parameter is fine, it only decodes", func(t *testing.T) {
		assert.NotPanics(t, func() {
			TaskHandler("etl", "up", func(Context, ObjectStoragePathRef) error { return nil })
		})
	})

	literals := map[string]struct {
		value any
		place string
	}{
		"the path itself":  {byValue, "value"},
		"a struct field":   {holder{P: byValue}, "value.P"},
		"a map value":      {map[string]ObjectStoragePathRef{"k": byValue}, "value[k]"},
		"a slice element":  {[]ObjectStoragePathRef{byValue}, "value[0]"},
		"inside an any":    {[]any{"x", byValue}, "value[1]"},
		"behind a pointer": {&holder{P: byValue}, "value.P"},
		"deep":             {map[string][]holder{"a": {{P: byValue}}}, "value[a][0].P"},
	}
	for name, tc := range literals {
		t.Run("Literal "+name, func(t *testing.T) {
			lit := Literal(tc.value).(literal)

			require.EqualError(t, lit.err,
				tc.place+" is an airflow.ObjectStoragePathRef held by value, "+hint)
			assert.PanicsWithValue(t,
				"airflow.DagRef.Task: task \"use\" of Dag \"etl\": "+
					"the airflow.Literal for parameter 1 is not valid: "+lit.err.Error(),
				func() {
					Dag("etl").Task(func(Context, any) error { return nil },
						Inputs(Literal(tc.value)), TaskSpec{TaskID: "use"})
				})
		})
	}
	t.Run("Literal of pointers is fine", func(t *testing.T) {
		lit := Literal(fine{P: ObjectStoragePath("s3://b/a"), Many: []*ObjectStoragePathRef{nil}}).(literal)
		require.NoError(t, lit.err)
		assert.Equal(t, "s3://b/a",
			lit.value.(map[string]any)["P"].(map[string]any)["__data__"].(map[string]any)["path"])
	})
}

type hiddenHolder struct{ P ObjectStoragePathRef }

// promotesHidden embeds an unexported struct, whose exported fields encoding/json promotes.
type promotesHidden struct{ hiddenHolder }

type promotesHiddenPointer struct{ *hiddenHolder }

type skippedByTag struct {
	P ObjectStoragePathRef `json:"-"`
	N int
}

// ownsItsJSON writes itself, so encoding/json never looks at the path it holds.
type ownsItsJSON struct{ P ObjectStoragePathRef }

func (ownsItsJSON) MarshalJSON() ([]byte, error) { return []byte(`"mine"`), nil }

type ownsItsJSONByPointer struct{ P ObjectStoragePathRef }

func (*ownsItsJSONByPointer) MarshalJSON() ([]byte, error) { return []byte(`"mine"`), nil }

type ownsItsText struct{ P ObjectStoragePathRef }

// embedsPath gets MarshalJSON from the path it embeds, which has a pointer receiver, so only a
// pointer to it has the method.
type embedsPath struct{ ObjectStoragePathRef }

func (ownsItsText) MarshalText() ([]byte, error) { return []byte("mine"), nil }

// The check for a path held by value follows encoding/json: it looks inside the exported fields and
// the unexported structs that are embedded, which json promotes, and not inside a field that
// json skips or a type that writes itself.
func TestObjectStoragePathHeldByValueFollowsWhatEncodingJSONWrites(t *testing.T) {
	byValue := *ObjectStoragePath("s3://b/a")
	hint := "which encoding/json writes as {} where it cannot take its address, and no error says so; " +
		"hold it as a *airflow.ObjectStoragePathRef"

	refused := map[string]struct {
		value any
		place string
		json  string
	}{
		"an embedded unexported struct": {
			promotesHidden{hiddenHolder{byValue}}, "value.hiddenHolder.P", `{"P":{}}`,
		},
		// MarshalJSON of these has a pointer receiver, so a value that json cannot address is
		// written by its fields: as {} for the path, which the author never sees.
		"an embedded path": {
			embedsPath{byValue}, "value.ObjectStoragePathRef", `{}`,
		},
		"a type with MarshalJSON by pointer, held by value": {
			ownsItsJSONByPointer{byValue}, "value.P", `{"P":{}}`,
		},
		"a type with MarshalJSON by pointer, in a map": {
			map[string]ownsItsJSONByPointer{"k": {byValue}}, "value[k].P", `{"k":{"P":{}}}`,
		},
		// Through a pointer the struct can be addressed and json does call MarshalJSON, but a path
		// by value behind a pointer is refused too, as for a named field.
		"an embedded pointer to an unexported struct": {
			promotesHiddenPointer{&hiddenHolder{byValue}}, "value.hiddenHolder.P", "",
		},
	}
	for name, tc := range refused {
		t.Run("refused "+name, func(t *testing.T) {
			if tc.json != "" {
				written, err := json.Marshal(tc.value)
				require.NoError(t, err)
				require.Equal(t, tc.json, string(written), "encoding/json writes the path as {}")
			}

			typ := reflect.TypeOf(tc.value)
			assert.True(t, holdsPathByValue(typ, false, map[pathVisit]bool{}), "type")
			assert.PanicsWithValue(t,
				"airflow.TaskHandler(\"etl\", \"up\"): fn returns "+typ.String()+
					", which is or holds an airflow.ObjectStoragePathRef by value, "+hint,
				func() { TaskHandler("etl", "up", returning(typ)) })
			lit := Literal(tc.value).(literal)
			require.EqualError(t, lit.err,
				tc.place+" is an airflow.ObjectStoragePathRef held by value, "+hint)
		})
	}

	fine := map[string]struct {
		value any
		json  string
	}{
		"a field that json skips":            {skippedByTag{P: byValue, N: 1}, `{"N":1}`},
		"a type with MarshalJSON":            {ownsItsJSON{byValue}, `"mine"`},
		"a type with MarshalJSON by pointer": {&ownsItsJSONByPointer{byValue}, `"mine"`},
		"a type with MarshalText":            {ownsItsText{byValue}, `"mine"`},
		// json addresses what a pointer points at and the element of a slice, so it calls the
		// pointer method there, though not for the value itself.
		"an embedded path behind a pointer": {
			&embedsPath{byValue},
			envelope(`{"path":"s3://b/a","conn_id":null,"kwargs":{}}`),
		},
		"a slice of types with MarshalJSON by pointer": {
			[]ownsItsJSONByPointer{{byValue}}, `["mine"]`,
		},
		"a slice of embedded paths": {
			[]embedsPath{{byValue}},
			"[" + envelope(`{"path":"s3://b/a","conn_id":null,"kwargs":{}}`) + "]",
		},
		"a slice of types with MarshalJSON": {[]ownsItsJSON{{byValue}}, `["mine"]`},
		"a map of types with MarshalText inside": {
			map[string]ownsItsText{"k": {byValue}},
			`{"k":"mine"}`,
		},
	}
	for name, tc := range fine {
		t.Run("fine "+name, func(t *testing.T) {
			written, err := json.Marshal(tc.value)
			require.NoError(t, err)
			require.Equal(t, tc.json, string(written), "encoding/json does not write the path")

			typ := reflect.TypeOf(tc.value)
			assert.False(t, holdsPathByValue(typ, false, map[pathVisit]bool{}), "type")
			require.NoError(t, Literal(tc.value).(literal).err, "literal")
			assert.NotPanics(t, func() { TaskHandler("etl", "up", returning(typ)) })
		})
	}
}

// A sensor made for TaskHandler is refused as DagRef.Sensor refuses it, for a value it pushes.
func TestObjectStoragePathHeldByValueIsRefusedInTheResultOfASensor(t *testing.T) {
	hint := "which encoding/json writes as {} where it cannot take its address, and no error says so; " +
		"hold it as a *airflow.ObjectStoragePathRef"

	assert.PanicsWithValue(t,
		"airflow.Sensor: poke returns airflow.ObjectStoragePathRef, which is or holds an "+
			"airflow.ObjectStoragePathRef by value, "+hint,
		func() {
			Sensor(func(Context) (ObjectStoragePathRef, bool, error) {
				return ObjectStoragePathRef{}, true, nil
			}, SensorSpec{})
		})
	assert.PanicsWithValue(
		t,
		"airflow.DagRef.Sensor: task \"wait\" of Dag \"etl\" returns airflow.ObjectStoragePathRef, "+
			"which is or holds an airflow.ObjectStoragePathRef by value, "+hint,
		func() {
			Dag("etl").Sensor(func(Context) (ObjectStoragePathRef, bool, error) {
				return ObjectStoragePathRef{}, true, nil
			}, TaskSpec{TaskID: "wait"})
		},
	)
	assert.NotPanics(t, func() {
		TaskHandler("etl", "wait", Sensor(
			func(Context) (*ObjectStoragePathRef, bool, error) { return nil, true, nil },
			SensorSpec{}))
		TaskHandler("etl", "wait2", Sensor(
			func(Context) (bool, error) { return true, nil }, SensorSpec{}))
	})
}

// returning is a task function that returns the zero value of typ.
func returning(typ reflect.Type) any {
	return reflect.MakeFunc(
		reflect.FuncOf(
			[]reflect.Type{reflect.TypeFor[Context]()},
			[]reflect.Type{typ, reflect.TypeFor[error]()}, false),
		func([]reflect.Value) []reflect.Value {
			return []reflect.Value{reflect.Zero(typ), reflect.Zero(reflect.TypeFor[error]())}
		}).Interface()
}

// Python keeps the connection "" apart from none, and writes it as "" in the envelope. The text of
// the path has no "@" for it, so only the envelope says so.
func TestObjectStoragePathAnEmptyConnIDIsInTheEnvelope(t *testing.T) {
	empty := ObjectStoragePath("s3://b/k", WithConnID(""))
	none := ObjectStoragePath("s3://b/k")
	fromURL := ObjectStoragePath("s3://@b/k")
	removed := ObjectStoragePath("s3://c@b/k", WithConnID(""))

	assert.JSONEq(
		t,
		envelope(`{"path":"s3://b/k","conn_id":"","kwargs":{}}`),
		string(mustMarshal(t, empty)),
	)
	assert.JSONEq(
		t,
		envelope(`{"path":"s3://b/k","conn_id":"","kwargs":{}}`),
		string(mustMarshal(t, removed)),
	)
	assert.JSONEq(
		t,
		envelope(`{"path":"s3://b/k","conn_id":null,"kwargs":{}}`),
		string(mustMarshal(t, none)),
	)
	assert.JSONEq(
		t,
		envelope(`{"path":"s3://b/k","conn_id":null,"kwargs":{}}`),
		string(mustMarshal(t, fromURL)),
	)
	assert.Equal(t, `{"path":"/tmp/x","conn_id":"","kwargs":{}}`,
		envelopeData(t, ObjectStoragePath("/tmp/x", WithConnID(""))))
	assert.Equal(t, `{"path":"/tmp/x","conn_id":"c","kwargs":{}}`,
		envelopeData(t, ObjectStoragePath("/tmp/x", WithConnID("c"))))
	assert.Equal(t, "s3://b/k", empty.Join("").String(), "the empty connection survives Join")
	assert.JSONEq(t, envelope(`{"path":"s3://b/k","conn_id":"","kwargs":{}}`),
		string(mustMarshal(t, empty.Join("").Parent().Join("k"))))
}

// An envelope with conn_id "" reads back as a path with the empty connection, and one whose URL has
// an "@" takes the connection of the URL, an empty one too, whatever the field says.
func TestObjectStoragePathReadsAnEmptyConnIDFromTheEnvelope(t *testing.T) {
	data := func(path, conn string) []byte {
		return []byte(
			`{` + classname + `,"__version__":1,"__data__":{"path":"` + path + `","conn_id":` + conn + `}}`,
		)
	}
	tests := map[string]struct{ path, conn, wantConn string }{
		"empty field":                  {"s3://b/k", `""`, `""`},
		"null field":                   {"s3://b/k", `null`, `null`},
		"empty @ beats an empty field": {"s3://@b/k", `""`, `null`},
		"empty @ beats a field":        {"s3://@b/k", `"x"`, `null`},
		"a URL connection beats it":    {"s3://c@b/k", `""`, `"c"`},
		"a file path":                  {"/tmp/x", `""`, `""`},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			var p ObjectStoragePathRef
			require.NoError(t, json.Unmarshal(data(tc.path, tc.conn), &p))

			assert.Contains(t, string(mustMarshal(t, &p)), `"conn_id":`+tc.wantConn+`,`)
		})
	}
}

func envelopeData(t *testing.T, p *ObjectStoragePathRef) string {
	t.Helper()
	var wrapper struct {
		Data json.RawMessage `json:"__data__"`
	}
	require.NoError(t, json.Unmarshal(mustMarshal(t, p), &wrapper))
	return string(wrapper.Data)
}

// A path that Join returns comes back from its envelope as the same path, and writes the same bytes.
func TestObjectStoragePathJoinReadsBackFromItsEnvelope(t *testing.T) {
	bases := []string{
		"s3://b", "s3://c@b/d", "gs://b/d/", "abfss://b/d", "abfs://c@b", "http://h/d", "https://c@h/a//",
		"memory://b/d", "memory://c@b", "file:///tmp", "local:///tmp/d", "/tmp", "//tmp/x", "/", "file:///",
	}
	partsToJoin := []string{
		"", "a", "a/b", "/", "//", "/x", "//x", "x/", "x//y", ".", "..", "./a", "a/..", "a b", "é",
		"a%20b", "a?b", "a#b", "a\tb", "a\nb", "a\rb", "?", "@", "c@d", "://",
	}
	checked := 0
	for _, base := range bases {
		for _, conn := range [][]ObjectStoragePathOption{nil, {WithConnID("")}, {WithConnID("c")}} {
			for _, part := range partsToJoin {
				joined, refused := joinOrRefuse(base, part, conn...)
				if refused {
					continue
				}
				checked++
				var back ObjectStoragePathRef
				require.NoError(
					t,
					json.Unmarshal(mustMarshal(t, joined), &back),
					"%q + %q",
					base,
					part,
				)
				// The text of a path with a connection has no slash at the end of its key, which Key keeps.
				assert.Equal(t, joined.String(), back.String(), "%q + %q", base, part)
				assert.Equal(t, joined.Container(), back.Container(), "%q + %q", base, part)
				assert.Equal(t, joined.ConnID(), back.ConnID(), "%q + %q", base, part)
				assert.Equal(
					t,
					string(mustMarshal(t, joined)),
					string(mustMarshal(t, &back)),
					"%q + %q",
					base,
					part,
				)
			}
		}
	}
	assert.Greater(t, checked, 600)
}
