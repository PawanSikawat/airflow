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
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testContextOf is the Context of a task that ctx can stop.
func testContextOf(t *testing.T, ctx context.Context) Context {
	t.Helper()
	logger, client, ti, dagRun := testValues()
	return NewContext(ctx, logger, client, ti, dagRun)
}

// What the file system gets, and what the path gets back, for the paths of the contract: the
// container, a slash and the key, and the root of a container as container/.
func TestObjectStoragePathHandsTheFileSystemItsPathString(t *testing.T) {
	actx := testContext(t)
	tests := map[string]string{
		"fake://b/k/x":  "b/k/x",
		"fake://b":      "b/",
		"fake://b/":     "b/",
		"fake://b/a/b/": "b/a/b",
		"fake://c@b/k":  "b/k",
	}
	for url, want := range tests {
		t.Run(url, func(t *testing.T) {
			store := newFakeStore(t, "fake")
			p := ObjectStoragePath(url)

			_, _ = p.Exists(actx)
			_, _ = p.Stat(actx)
			require.NoError(t, p.Mkdir(actx, true))

			assert.Equal(t, []string{
				"exists " + want, "stat " + want, "mkdir(existOK=true) " + want,
			}, store.recorded())
		})
	}
}

func TestObjectStoragePathGivesTheBackendItsConnectionAndOptions(t *testing.T) {
	actx := testContext(t)
	store := newFakeStore(t, "fake")
	options := map[string]any{"x": 1, "nested": map[string]any{"y": "z"}}
	p := ObjectStoragePath("fake://c@b/k", WithStorageOptions(options))

	_, err := p.Exists(actx)
	require.NoError(t, err)
	_, err = ObjectStoragePath("fake://b/k").Exists(actx)
	require.NoError(t, err)

	assert.Equal(t, []string{"c", ""}, store.connIDs)
	assert.Equal(
		t,
		map[string]any{"x": int64(1), "nested": map[string]any{"y": "z"}},
		store.options[0],
	)
	assert.Empty(t, store.options[1])

	// What the backend got is its own copy.
	store.options[0]["x"] = "changed"
	assert.Equal(
		t,
		map[string]any{"x": int64(1), "nested": map[string]any{"y": "z"}},
		p.StorageOptions(),
	)
}

func TestObjectStoragePathExists(t *testing.T) {
	actx := testContext(t)
	store := newFakeStore(t, "fake")
	store.put("b/k", "x")

	got, err := ObjectStoragePath("fake://b/k").Exists(actx)
	require.NoError(t, err)
	assert.True(t, got)

	got, err = ObjectStoragePath("fake://b/missing").Exists(actx)
	require.NoError(t, err, "a missing object is no error")
	assert.False(t, got)

	// A backend that returns the not-found error from Exists gets the same answer.
	store.failOn["exists b/gone"] = errNotFound
	got, err = ObjectStoragePath("fake://b/gone").Exists(actx)
	require.NoError(t, err)
	assert.False(t, got)

	boom := errors.New("access denied")
	store.failOn["exists b/denied"] = boom
	got, err = ObjectStoragePath("fake://b/denied").Exists(actx)
	assert.ErrorIs(t, err, boom)
	assert.False(t, got)
}

func TestObjectStoragePathStat(t *testing.T) {
	actx := testContext(t)
	store := newFakeStore(t, "fake")
	store.put("b/dir/k", "hello")
	store.objects["b/dir/sub"] = nil

	info, err := ObjectStoragePath("fake://b/dir/k").Stat(actx)
	require.NoError(t, err)
	assert.Equal(t, FileInfo{Path: "b/dir/k", Size: 5, ModTime: info.ModTime}, info)
	assert.False(t, info.ModTime.IsZero())

	info, err = ObjectStoragePath("fake://b/dir/sub").Stat(actx)
	require.NoError(t, err)
	assert.Equal(t, FileInfo{Path: "b/dir/sub", IsDir: true, ModTime: info.ModTime}, info)

	root, err := ObjectStoragePath("fake://b").Stat(actx)
	require.NoError(t, err)
	assert.Equal(t, FileInfo{Path: "b/", IsDir: true}, root)

	_, err = ObjectStoragePath("fake://b/missing").Stat(actx)
	assert.ErrorIs(t, err, fs.ErrNotExist)
}

func paths(t *testing.T, p *ObjectStoragePathRef, actx Context) ([]*ObjectStoragePathRef, error) {
	t.Helper()
	var got []*ObjectStoragePathRef
	for child, err := range p.List(actx) {
		if err != nil {
			return got, err
		}
		got = append(got, child)
	}
	return got, nil
}

func TestObjectStoragePathList(t *testing.T) {
	actx := testContext(t)
	store := newFakeStore(t, "fake")
	store.put("b/dir/b.txt", "b")
	store.put("b/dir/a.txt", "a")
	store.objects["b/dir/sub"] = nil // a directory marker
	store.put("b/dir/sub/deep.txt", "deep")
	store.put("b/other/x.txt", "x")
	store.put("b/dir2/x.txt", "x")

	dir := ObjectStoragePath("fake://c@b/dir", WithStorageOptions(map[string]any{"o": 1}))
	got, err := paths(t, dir, actx)

	require.NoError(t, err)
	urls := make([]string, len(got))
	for i, child := range got {
		urls[i] = child.String()
	}
	assert.Equal(t, []string{
		"fake://c@b/dir/a.txt", "fake://c@b/dir/b.txt", "fake://c@b/dir/sub",
	}, urls, "the direct children, a directory marker once, and not the directory or what is below")
	for _, child := range got {
		assert.Equal(t, "c", child.ConnID())
		assert.Equal(t, map[string]any{"o": int64(1)}, child.StorageOptions())
	}

	// A slash at the end of the prefix gives the same list.
	again, err := paths(t, ObjectStoragePath("fake://c@b/dir/"), actx)
	require.NoError(t, err)
	assert.Len(t, again, 3)
	assert.Contains(t, store.recorded(), "list b/dir")
}

// A child whose name a path cannot hold fails the list after the children before it, and the error
// names the child and wraps the error of Join.
func TestObjectStoragePathListFailsNamingAChildThatAPathCannotHold(t *testing.T) {
	actx := testContext(t)
	store := newFakeStore(t, "fake")
	store.put("b/dir/a.txt", "a")
	store.put("b/dir/b\tc", "x")
	store.put("b/dir/c.txt", "c")
	store.put("b/dir/d?e", "x")
	store.put("b/dir/f#g", "x")
	const control = `a tab, a carriage return or a line feed, which Python drops without a word; remove it`

	tests := []struct{ child, cause string }{
		{"b\tc", `airflow.ObjectStoragePathRef.Join: "b\tc" has ` + control},
		{
			"d?e",
			`airflow.ObjectStoragePathRef.Join: "d?e" has a "?" or "#"; an object key cannot hold them`,
		},
		{
			"f#g",
			`airflow.ObjectStoragePathRef.Join: "f#g" has a "?" or "#"; an object key cannot hold them`,
		},
	}
	for _, tc := range tests {
		got, err := paths(t, ObjectStoragePath("fake://b/dir"), actx)

		require.NotEmpty(t, got, "the children before it are yielded")
		assert.Equal(t, "fake://b/dir/a.txt", got[0].String())
		assert.EqualError(t, err, fmt.Sprintf("airflow.ObjectStoragePathRef.List: "+
			`"fake://b/dir" has a child named %q, which a path cannot hold`, tc.child))
		assert.EqualError(t, errors.Unwrap(err), tc.cause)
		delete(store.objects, "b/dir/"+tc.child)
	}
	got, err := paths(t, ObjectStoragePath("fake://b/dir"), actx)
	require.NoError(t, err)
	assert.Len(t, got, 2, "a.txt and c.txt")
}

// A name that is not UTF-8 is a child that a path cannot hold, as a tab is.
func TestObjectStoragePathListFailsNamingAChildThatIsNotUTF8(t *testing.T) {
	actx := testContext(t)
	store := newFakeStore(t, "fake")
	store.put("b/dir/a", "a")
	store.put("b/dir/z\xff", "x")

	got, err := paths(t, ObjectStoragePath("fake://b/dir"), actx)

	require.Len(t, got, 1)
	assert.EqualError(
		t,
		err,
		`airflow.ObjectStoragePathRef.List: "fake://b/dir" has a child named `+
			`"z\xff", which a path cannot hold`,
	)
	assert.EqualError(
		t,
		errors.Unwrap(err),
		`airflow.ObjectStoragePathRef.Join: "z\xff" is not valid UTF-8; the text of a path is UTF-8`,
	)
}

// On the disk a name may hold a tab or a line feed, and a path cannot, because Python would drop it.
// A "?" or a "#" is fine in a file name.
func TestObjectStoragePathListOnTheDiskFailsNamingAChildWithALineBreak(t *testing.T) {
	actx := testContext(t)
	dir := t.TempDir()
	for _, name := range []string{"a", "b?c", "d#e", "f\ng", "z"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), nil, 0o644))
	}

	got, err := paths(t, ObjectStoragePath(dir), actx)

	var names []string
	for _, child := range got {
		names = append(names, child.Name())
	}
	assert.Equal(t, []string{"a", "b?c", "d#e"}, names)
	assert.EqualError(t, err, fmt.Sprintf(
		"airflow.ObjectStoragePathRef.List: %q has a child named %q, which a path cannot hold",
		ObjectStoragePath(dir).String(), "f\ng"))
}

func TestObjectStoragePathListOfNothing(t *testing.T) {
	actx := testContext(t)
	newFakeStore(t, "fake")

	got, err := paths(t, ObjectStoragePath("fake://b/empty"), actx)
	require.NoError(t, err)
	assert.Empty(t, got)

	root, err := paths(t, ObjectStoragePath("fake://b"), actx)
	require.NoError(t, err)
	assert.Empty(t, root)
}

func TestObjectStoragePathListOfTheRootOfAContainer(t *testing.T) {
	actx := testContext(t)
	store := newFakeStore(t, "fake")
	store.put("b/a.txt", "a")
	store.put("b/dir/x.txt", "x")
	store.objects["b/dir"] = nil

	got, err := paths(t, ObjectStoragePath("fake://b"), actx)

	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, "fake://b/a.txt", got[0].String())
	assert.Equal(t, "fake://b/dir", got[1].String())
	assert.Contains(t, store.recorded(), "list b/")
}

func TestObjectStoragePathListYieldsTheErrorOfTheBackend(t *testing.T) {
	actx := testContext(t)
	store := newFakeStore(t, "fake")
	boom := errors.New("access denied")
	store.failOn["list b/dir"] = boom

	got, err := paths(t, ObjectStoragePath("fake://b/dir"), actx)

	assert.ErrorIs(t, err, boom)
	assert.Empty(t, got)
}

func TestObjectStoragePathListStopsWhenTheCallerStops(t *testing.T) {
	actx := testContext(t)
	store := newFakeStore(t, "fake")
	store.put("b/d/a", "")
	store.put("b/d/b", "")

	n := 0
	for range ObjectStoragePath("fake://b/d").List(actx) {
		n++
		break
	}
	assert.Equal(t, 1, n)
}

func TestObjectStoragePathListStopsWhenTheTaskStops(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	actx := testContextOf(t, ctx)
	store := newFakeStore(t, "fake")
	store.put("b/d/a", "")
	store.put("b/d/b", "")
	store.put("b/d/c", "")

	var seen []string
	var last error
	for child, err := range ObjectStoragePath("fake://b/d").List(actx) {
		if err != nil {
			last = err
			break
		}
		seen = append(seen, child.Name())
		cancel()
	}

	assert.Equal(t, []string{"a"}, seen)
	assert.ErrorIs(t, last, context.Canceled)
}

func TestObjectStoragePathReadBytes(t *testing.T) {
	actx := testContext(t)
	store := newFakeStore(t, "fake")
	store.put("b/k", "hello")
	store.put("b/empty", "")

	got, err := ObjectStoragePath("fake://b/k").ReadBytes(actx)
	require.NoError(t, err)
	assert.Equal(t, []byte("hello"), got)

	empty, err := ObjectStoragePath("fake://b/empty").ReadBytes(actx)
	require.NoError(t, err)
	assert.Equal(t, []byte{}, empty, "an empty object is an empty slice, not nil")

	_, err = ObjectStoragePath("fake://b/missing").ReadBytes(actx)
	assert.ErrorIs(t, err, fs.ErrNotExist)
}

func TestObjectStoragePathWriteBytes(t *testing.T) {
	actx := testContext(t)
	store := newFakeStore(t, "fake")
	p := ObjectStoragePath("fake://b/k")

	require.NoError(t, p.WriteBytes(actx, []byte("first")))
	got, _ := store.get("b/k")
	assert.Equal(t, "first", got)

	require.NoError(t, p.WriteBytes(actx, []byte("second")), "a write replaces the object")
	got, _ = store.get("b/k")
	assert.Equal(t, "second", got)

	require.NoError(t, p.WriteBytes(actx, nil))
	got, found := store.get("b/k")
	assert.True(t, found)
	assert.Equal(t, "", got)
}

// A write is committed by Close, so a write that fails is not committed, whether the failure is
// the store's or the task's.
func TestObjectStoragePathWriteBytesThatFailsCommitsNothing(t *testing.T) {
	actx := testContext(t)
	store := newFakeStore(t, "fake")
	store.put("b/k", "old")
	boom := errors.New("disk full")
	store.beforeWrite = func([]byte) error { return boom }

	err := ObjectStoragePath("fake://b/k").WriteBytes(actx, []byte("new"))

	assert.ErrorIs(t, err, boom)
	got, _ := store.get("b/k")
	assert.Equal(t, "old", got)
	assert.Contains(t, store.recorded(), "abort-write b/k")
	assert.NotContains(t, store.recorded(), "close-write b/k")
}

func TestObjectStoragePathWriteBytesFailsWhenCloseFails(t *testing.T) {
	actx := testContext(t)
	store := newFakeStore(t, "fake")
	boom := errors.New("commit failed")
	store.failOn["close-write b/k"] = boom

	err := ObjectStoragePath("fake://b/k").WriteBytes(actx, []byte("x"))

	assert.ErrorIs(t, err, boom)
}

func TestObjectStoragePathWriteBytesStoppedByTheTaskCommitsNothing(t *testing.T) {
	store := newFakeStore(t, "fake")
	store.put("b/k", "old")
	big := make([]byte, 3<<20+5)

	t.Run("before the call", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		err := ObjectStoragePath("fake://b/k").WriteBytes(testContextOf(t, ctx), big)

		assert.ErrorIs(t, err, context.Canceled)
		got, _ := store.get("b/k")
		assert.Equal(t, "old", got)
		assert.Empty(t, store.recorded(), "the store was not asked for anything")
	})

	t.Run("between two chunks", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var chunks []int
		store.beforeWrite = func(chunk []byte) error {
			chunks = append(chunks, len(chunk))
			if len(chunks) == 2 {
				cancel()
			}
			return nil
		}

		err := ObjectStoragePath("fake://b/k").WriteBytes(testContextOf(t, ctx), big)

		assert.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, []int{1 << 20, 1 << 20}, chunks, "the stream is written in 1 MiB chunks")
		got, _ := store.get("b/k")
		assert.Equal(t, "old", got, "nothing was committed")
		assert.Contains(t, store.recorded(), "abort-write b/k")
	})
}

func TestObjectStoragePathWriterIsAbortedWhenTheTaskStopsBeforeClose(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	actx := testContextOf(t, ctx)
	store := newFakeStore(t, "fake")
	store.put("b/k", "old")

	w, err := ObjectStoragePath("fake://b/k").OpenWrite(actx)
	require.NoError(t, err)
	_, err = io.WriteString(w, "partial")
	require.NoError(t, err)
	cancel()

	assert.ErrorIs(t, w.Close(), context.Canceled)
	got, _ := store.get("b/k")
	assert.Equal(t, "old", got)
	assert.NoError(t, w.Close(), "a second Close is no error")
}

func TestLastSegment(t *testing.T) {
	tests := map[string]string{
		"b/dir/k": "k", "b/dir/": "dir", "b/dir//": "dir", "b/k": "k", "/tmp/x": "x", "k": "k",
	}
	for path, want := range tests {
		assert.Equal(t, want, lastSegment(path), path)
	}
}

// A writer that failed keeps failing: no later write reaches the store.
func TestObjectStoragePathWriterFailsEveryWriteAfterAFailure(t *testing.T) {
	actx := testContext(t)
	store := newFakeStore(t, "fake")
	boom := errors.New("disk full")
	writes := 0
	store.beforeWrite = func([]byte) error { writes++; return boom }

	w, err := ObjectStoragePath("fake://b/k").OpenWrite(actx)
	require.NoError(t, err)
	_, err = w.Write([]byte("a"))
	require.ErrorIs(t, err, boom)
	_, err = w.Write([]byte("b"))

	assert.ErrorIs(t, err, boom)
	assert.Equal(t, 1, writes)
	assert.ErrorIs(t, w.Close(), boom)
}

// A caller that drops the error of a write still sees it from Close, which discards the write, so a
// task cannot succeed with nothing committed just because it ignored an error. A bufio.Writer whose
// Flush error is dropped is the same.
func TestObjectStoragePathCloseReturnsTheErrorOfAWriteThatTheCallerDropped(t *testing.T) {
	actx := testContext(t)
	store := newFakeStore(t, "fake")
	store.put("b/k", "old")
	boom := errors.New("disk full")
	store.beforeWrite = func([]byte) error { return boom }

	t.Run("a dropped write error", func(t *testing.T) {
		w, err := ObjectStoragePath("fake://b/k").OpenWrite(actx)
		require.NoError(t, err)
		_, _ = w.Write([]byte("a"))

		assert.ErrorIs(t, w.Close(), boom)
		got, _ := store.get("b/k")
		assert.Equal(t, "old", got)
	})

	t.Run("a dropped flush error", func(t *testing.T) {
		w, err := ObjectStoragePath("fake://b/k").OpenWrite(actx)
		require.NoError(t, err)
		buffered := bufio.NewWriter(w)
		_, _ = buffered.WriteString("hello")
		_ = buffered.Flush()

		assert.ErrorIs(t, w.Close(), boom)
		got, _ := store.get("b/k")
		assert.Equal(t, "old", got)
	})

	t.Run("a stop after the last write", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		store.beforeWrite = nil
		w, err := ObjectStoragePath("fake://b/k").OpenWrite(testContextOf(t, ctx))
		require.NoError(t, err)
		_, err = w.Write([]byte("a"))
		require.NoError(t, err)
		cancel()

		assert.ErrorIs(t, w.Close(), context.Canceled)
		got, _ := store.get("b/k")
		assert.Equal(t, "old", got)
	})
}

func TestObjectStoragePathWriterCommitsOnClose(t *testing.T) {
	actx := testContext(t)
	store := newFakeStore(t, "fake")

	w, err := ObjectStoragePath("fake://b/k").OpenWrite(actx)
	require.NoError(t, err)
	_, err = io.WriteString(w, "he")
	require.NoError(t, err)
	_, err = io.WriteString(w, "llo")
	require.NoError(t, err)
	_, found := store.get("b/k")
	assert.False(t, found, "nothing is committed before Close")

	require.NoError(t, w.Close())
	got, _ := store.get("b/k")
	assert.Equal(t, "hello", got)
}

func TestObjectStoragePathReaderStopsWhenTheTaskStops(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	actx := testContextOf(t, ctx)
	store := newFakeStore(t, "fake")
	store.put("b/k", strings.Repeat("x", 10))

	r, err := ObjectStoragePath("fake://b/k").OpenRead(actx)
	require.NoError(t, err)
	defer r.Close()
	buf := make([]byte, 4)
	n, err := r.Read(buf)
	require.NoError(t, err)
	assert.Equal(t, 4, n)

	cancel()
	n, err = r.Read(buf)
	assert.Equal(t, 0, n)
	assert.ErrorIs(t, err, context.Canceled)
}

func TestObjectStoragePathReadBytesStopsWhenTheTaskStops(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	store := newFakeStore(t, "fake")
	store.put("b/k", "x")

	_, err := ObjectStoragePath("fake://b/k").ReadBytes(testContextOf(t, ctx))

	assert.ErrorIs(t, err, context.Canceled)
	assert.Empty(t, store.recorded())
}

func TestObjectStoragePathMkdirAndRemove(t *testing.T) {
	actx := testContext(t)
	store := newFakeStore(t, "fake")
	store.put("b/d/f", "x")
	store.objects["b/d"] = nil

	require.NoError(t, ObjectStoragePath("fake://b/new").Mkdir(actx, false))
	assert.ErrorIs(t, ObjectStoragePath("fake://b/new").Mkdir(actx, false), fs.ErrExist)
	assert.NoError(t, ObjectStoragePath("fake://b/new").Mkdir(actx, true))
	assert.NoError(t, ObjectStoragePath("fake://b").Mkdir(actx, true), "the root of a container")
	assert.NoError(t, ObjectStoragePath("fake://b").Mkdir(actx, false), "the root of a container")

	require.NoError(t, ObjectStoragePath("fake://b/d").Remove(actx, true))
	_, found := store.get("b/d/f")
	assert.False(t, found, "recursive removes what is below")
	assert.ErrorIs(t, ObjectStoragePath("fake://b/d").Remove(actx, false), fs.ErrNotExist)
	assert.Contains(t, store.recorded(), "delete(recursive=true) b/d")
	assert.Contains(t, store.recorded(), "delete(recursive=false) b/d")
}

// Every method fails the same way for a scheme that no backend serves, on its first use.
func TestObjectStoragePathWithoutABackendFailsEveryMethod(t *testing.T) {
	actx := testContext(t)
	p := ObjectStoragePath("s3://aws_default@bucket/k")
	other := ObjectStoragePath("s3://bucket/o")
	const want = `airflow: no storage backend for scheme "s3": this SDK build serves only the file and local schemes`

	calls := map[string]func() error{
		"Exists":     func() error { _, err := p.Exists(actx); return err },
		"Stat":       func() error { _, err := p.Stat(actx); return err },
		"OpenRead":   func() error { _, err := p.OpenRead(actx); return err },
		"OpenWrite":  func() error { _, err := p.OpenWrite(actx); return err },
		"ReadBytes":  func() error { _, err := p.ReadBytes(actx); return err },
		"WriteBytes": func() error { return p.WriteBytes(actx, []byte("x")) },
		"Mkdir":      func() error { return p.Mkdir(actx, true) },
		"Remove":     func() error { return p.Remove(actx, false) },
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			err := call()
			require.ErrorIs(t, err, ErrNoStorageBackend)
			assert.EqualError(t, err, want)
		})
	}
	t.Run("List", func(t *testing.T) {
		got, err := paths(t, p, actx)
		require.ErrorIs(t, err, ErrNoStorageBackend)
		assert.EqualError(t, err, want)
		assert.Empty(t, got)
	})
	_ = other
}

func TestObjectStoragePathZeroValueFailsEveryMethod(t *testing.T) {
	actx := testContext(t)
	var zero ObjectStoragePathRef
	const want = "airflow.ObjectStoragePath: the zero value is not a path; " +
		"build one with airflow.ObjectStoragePath(url)"

	_, err := zero.Exists(actx)
	assert.EqualError(t, err, want)
	_, err = zero.ReadBytes(actx)
	assert.EqualError(t, err, want)
	assert.EqualError(t, zero.WriteBytes(actx, nil), want)
	_, err = paths(t, &zero, actx)
	assert.EqualError(t, err, want)
}

// The file backend through the methods of a path, on a real directory.
func TestObjectStoragePathOnTheFileBackend(t *testing.T) {
	actx := testContext(t)
	dir := t.TempDir()

	for name, base := range map[string]string{
		"file URL": "file://" + dir, "local URL": "local://" + dir, "absolute path": dir,
	} {
		t.Run(name, func(t *testing.T) {
			root := ObjectStoragePath(base).Join(strings.ReplaceAll(name, " ", "-"))
			require.NoError(t, root.Mkdir(actx, false))
			file := root.Join("data.txt")

			ok, err := file.Exists(actx)
			require.NoError(t, err)
			assert.False(t, ok)
			_, err = file.ReadBytes(actx)
			assert.ErrorIs(t, err, fs.ErrNotExist)
			_, err = file.Stat(actx)
			assert.ErrorIs(t, err, fs.ErrNotExist)

			require.NoError(t, file.WriteBytes(actx, []byte("hello")))
			require.NoError(t, file.WriteBytes(actx, []byte("hello again")), "a retry rewrites it")

			got, err := file.ReadBytes(actx)
			require.NoError(t, err)
			assert.Equal(t, "hello again", string(got))
			info, err := file.Stat(actx)
			require.NoError(t, err)
			assert.Equal(t, int64(11), info.Size)
			assert.Equal(t, file.fsPath(), info.Path)

			require.NoError(t, root.Join("sub").Mkdir(actx, false))
			children, err := paths(t, root, actx)
			require.NoError(t, err)
			require.Len(t, children, 2)
			assert.Equal(t, file.String(), children[0].String())
			assert.Equal(t, root.Join("sub").String(), children[1].String())

			require.NoError(t, file.Remove(actx, false))
			assert.ErrorIs(t, file.Remove(actx, false), fs.ErrNotExist)
			require.NoError(t, root.Remove(actx, true))
			assert.NoDirExists(t, root.fsPath())
		})
	}
}

func TestObjectStoragePathOnTheFileBackendWithOptionsOrAConnection(t *testing.T) {
	actx := testContext(t)
	dir := t.TempDir()

	withConnection := ObjectStoragePath("file://"+dir, WithConnID("ignored")).Join("f")
	require.NoError(t, withConnection.WriteBytes(actx, []byte("x")))

	withOptions := ObjectStoragePath(
		"file://"+dir,
		WithStorageOptions(map[string]any{"a": 1}),
	).Join("g")
	err := withOptions.WriteBytes(actx, []byte("x"))
	assert.EqualError(t, err,
		`airflow: the file storage backend takes no storage options, but the path has "a"`)
	assert.NoFileExists(t, dir+"/g")
}

// A ".." in a key is handed to the disk as written: it walks up, whatever the author meant.
func TestObjectStoragePathDotDotOnTheFileBackendWalksUp(t *testing.T) {
	actx := testContext(t)
	dir := t.TempDir()
	require.NoError(t, os.Mkdir(dir+"/sub", 0o755))

	p := ObjectStoragePath("file://"+dir).Join("sub", "..", "escaped.txt")
	require.NoError(t, p.WriteBytes(actx, []byte("x")))

	assert.FileExists(t, dir+"/escaped.txt")
}

// The callback of a Dag runs with a client that has no connection, and the file backend needs none.
func TestObjectStoragePathOnTheFileBackendNeedsNoClient(t *testing.T) {
	logger, _, ti, dagRun := testValues()
	actx := NewContext(t.Context(), logger, &fakeClient{}, ti, dagRun)
	file := ObjectStoragePath(t.TempDir()).Join("f")

	require.NoError(t, file.WriteBytes(actx, []byte("x")))
	got, err := file.ReadBytes(actx)
	require.NoError(t, err)
	assert.Equal(t, "x", string(got))
}

// A path below a file is answered with ENOTDIR by the disk, and the error is not ErrNotExist.
// Python raises NotADirectoryError for stat, read and unlink, and exists() is False, as running
// it shows.
func TestObjectStoragePathBelowAFileIsENOTDIRAndNotErrNotExist(t *testing.T) {
	actx := testContext(t)
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(dir+"/f", []byte("x"), 0o644))
	below := ObjectStoragePath(dir + "/f/x")

	exists, existsErr := below.Exists(actx)
	_, statErr := below.Stat(actx)
	_, readErr := below.ReadBytes(actx)
	removeErr := below.Remove(actx, false)

	assert.NoError(t, existsErr)
	assert.False(t, exists)
	for name, err := range map[string]error{"Stat": statErr, "ReadBytes": readErr, "Remove": removeErr} {
		require.ErrorIs(t, err, syscall.ENOTDIR, name)
		assert.NotErrorIs(t, err, fs.ErrNotExist, name)
	}
}
