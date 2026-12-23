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
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// transfers is the copy and the move, which the tests run alike.
var transfers = map[string]struct {
	do    func(actx Context, src, dst *ObjectStoragePathRef) error
	moves bool
}{
	"CopyTo": {func(a Context, s, d *ObjectStoragePathRef) error { return s.CopyTo(a, d) }, false},
	"MoveTo": {func(a Context, s, d *ObjectStoragePathRef) error { return s.MoveTo(a, d) }, true},
}

// Both ends have the same backend and the same connection: the backend copies or moves itself.
func TestObjectStoragePathTransferWithinOneBackendIsNative(t *testing.T) {
	actx := testContext(t)
	for name, tr := range transfers {
		t.Run(name, func(t *testing.T) {
			store := newFakeStore(t, "fake", "fakea")
			store.put("b/k", "payload")

			// fakea is another scheme of the same backend, so it is the same store.
			err := tr.do(
				actx,
				ObjectStoragePath("fake://c@b/k"),
				ObjectStoragePath("fakea://c@b2/k2"),
			)

			require.NoError(t, err)
			op := map[bool]string{false: "copy", true: "move"}[tr.moves]
			assert.Equal(t, []string{op + " b/k b2/k2"}, store.recorded(),
				"one native call, and no stream")
			got, _ := store.get("b2/k2")
			assert.Equal(t, "payload", got)
			_, kept := store.get("b/k")
			assert.Equal(t, !tr.moves, kept)
		})
	}
}

// The connection decides which credentials read and which write, so two connections are two
// stores even when the backend is one: the bytes go through the task.
func TestObjectStoragePathTransferBetweenConnectionsStreams(t *testing.T) {
	actx := testContext(t)
	for name, tr := range transfers {
		t.Run(name, func(t *testing.T) {
			store := newFakeStore(t, "fake")
			store.put("b/k", "payload")

			err := tr.do(
				actx,
				ObjectStoragePath("fake://one@b/k"),
				ObjectStoragePath("fake://two@b/k2"),
			)

			require.NoError(t, err)
			calls := store.recorded()
			assert.Contains(t, calls, "open-read b/k")
			assert.Contains(t, calls, "open-write b/k2")
			assert.Contains(t, calls, "close-write b/k2")
			assert.NotContains(t, calls, "copy b/k b/k2")
			assert.NotContains(t, calls, "move b/k b/k2")
			assert.Equal(t, []string{"one", "two"}, store.connIDs)
			got, _ := store.get("b/k2")
			assert.Equal(t, "payload", got)
			_, kept := store.get("b/k")
			assert.Equal(t, !tr.moves, kept)
			assert.Equal(t, store.readers, store.closedReaders, "the reader is closed")
		})
	}
}

func TestObjectStoragePathTransferBetweenOneConnectionAndNoneStreams(t *testing.T) {
	actx := testContext(t)
	store := newFakeStore(t, "fake")
	store.put("b/k", "payload")

	require.NoError(
		t,
		ObjectStoragePath("fake://one@b/k").CopyTo(actx, ObjectStoragePath("fake://b/k2")),
	)

	assert.NotContains(t, store.recorded(), "copy b/k b/k2")
	got, _ := store.get("b/k2")
	assert.Equal(t, "payload", got)
}

// No connection and a connection of "" are one connection for the backend, which is given "" for
// both, so a transfer between them is the backend's own, as between two paths with no connection.
// The paths stay different for the envelope, which the connection "" is in.
func TestObjectStoragePathTransferBetweenNoConnectionAndAnEmptyOneIsNative(t *testing.T) {
	actx := testContext(t)
	for name, tr := range transfers {
		t.Run(name, func(t *testing.T) {
			store := newFakeStore(t, "fake")
			store.put("b/k", "payload")
			op := map[bool]string{false: "copy", true: "move"}[tr.moves]

			err := tr.do(actx, ObjectStoragePath("fake://b/k"),
				ObjectStoragePath("fake://b/k2", WithConnID("")))

			require.NoError(t, err)
			assert.Equal(
				t,
				[]string{op + " b/k b/k2"},
				store.recorded(),
				"one native call, and no stream",
			)
		})
	}
}

// A move between a path with no connection and one with an empty connection renames the file: the
// inode stays, and a hard link to it follows. A move that streamed and deleted would lose both.
func TestObjectStoragePathMoveBetweenNoConnectionAndAnEmptyOneKeepsTheInode(t *testing.T) {
	actx := testContext(t)
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(dir+"/a", []byte("payload"), 0o644))
	require.NoError(t, os.Link(dir+"/a", dir+"/link"))

	require.NoError(t, ObjectStoragePath(dir+"/a").
		MoveTo(actx, ObjectStoragePath(dir+"/b", WithConnID(""))))

	moved, err := os.Stat(dir + "/b")
	require.NoError(t, err)
	linked, err := os.Stat(dir + "/link")
	require.NoError(t, err)
	assert.True(t, os.SameFile(moved, linked), "the moved file is the one that the link names")
}

// A copy or a move of a path that is not there is not found, also onto itself: Python raises
// FileNotFoundError for the missing file before it looks at whether the two are one.
func TestObjectStoragePathTransferOfAMissingSourceOntoItselfIsNotFound(t *testing.T) {
	actx := testContext(t)
	for name, tr := range transfers {
		for _, conns := range []struct{ from, to string }{{"", ""}, {"c", ""}, {"c", "d"}} {
			t.Run(name+" "+conns.from+">"+conns.to, func(t *testing.T) {
				path := "file://" + t.TempDir() + "/missing"

				err := tr.do(actx, ObjectStoragePath(path, WithConnID(conns.from)),
					ObjectStoragePath(path, WithConnID(conns.to)))

				assert.ErrorIs(t, err, fs.ErrNotExist)
				assert.NotContains(t, err.Error(), "same object")
			})
		}
	}
}

func TestObjectStoragePathTransferBetweenTwoBackendsStreams(t *testing.T) {
	actx := testContext(t)
	for name, tr := range transfers {
		t.Run(name, func(t *testing.T) {
			from, to := newFakeStore(t, "fromfake"), newFakeStore(t, "tofake")
			from.put("b/k", strings.Repeat("0123456789", 300_000)) // 3 MB: more than one chunk

			err := tr.do(
				actx,
				ObjectStoragePath("fromfake://b/k"),
				ObjectStoragePath("tofake://b2/k2"),
			)

			require.NoError(t, err)
			got, _ := to.get("b2/k2")
			assert.Equal(t, strings.Repeat("0123456789", 300_000), got)
			_, kept := from.get("b/k")
			assert.Equal(t, !tr.moves, kept)
			if tr.moves {
				assert.Contains(t, from.recorded(), "delete(recursive=false) b/k")
			} else {
				assert.NotContains(t, from.recorded(), "delete(recursive=false) b/k")
			}
		})
	}
}

// A move deletes the source only once the destination is committed.
func TestObjectStoragePathMoveDeletesTheSourceAfterTheDestinationCloses(t *testing.T) {
	actx := testContext(t)
	from, _ := newFakeStore(t, "fromfake"), newFakeStore(t, "tofake")
	from.put("b/k", "payload")

	require.NoError(
		t,
		ObjectStoragePath("fromfake://b/k").MoveTo(actx, ObjectStoragePath("tofake://b2/k2")),
	)

	calls := fakeOrdered()
	closed := slices.Index(calls, "tofake: close-write b2/k2")
	deleted := slices.Index(calls, "fromfake: delete(recursive=false) b/k")
	require.NotEqual(t, -1, closed, calls)
	require.NotEqual(t, -1, deleted, calls)
	assert.Less(t, closed, deleted)
}

func TestObjectStoragePathTransferOfAMissingSourceFails(t *testing.T) {
	actx := testContext(t)
	for name, tr := range transfers {
		t.Run(name+" streamed", func(t *testing.T) {
			from, to := newFakeStore(t, "fromfake"), newFakeStore(t, "tofake")

			err := tr.do(
				actx,
				ObjectStoragePath("fromfake://b/missing"),
				ObjectStoragePath("tofake://b/k"),
			)

			assert.ErrorIs(t, err, fs.ErrNotExist)
			assert.Empty(t, to.objects, "nothing is written")
			assert.Empty(t, to.recorded(), "the destination was not opened")
			assert.Empty(t, from.objects)
		})
		t.Run(name+" native", func(t *testing.T) {
			newFakeStore(t, "fake")

			err := tr.do(
				actx,
				ObjectStoragePath("fake://b/missing"),
				ObjectStoragePath("fake://b/k"),
			)

			assert.ErrorIs(t, err, fs.ErrNotExist)
		})
	}
}

func TestObjectStoragePathTransferKeepsTheSourceWhenTheDestinationFails(t *testing.T) {
	actx := testContext(t)
	boom := errors.New("disk full")

	tests := map[string]func(to *fakeStore){
		"a write fails":         func(to *fakeStore) { to.beforeWrite = func([]byte) error { return boom } },
		"the commit fails":      func(to *fakeStore) { to.failOn["close-write b2/k2"] = boom },
		"the destination fails": func(to *fakeStore) { to.failOn["open-write b2/k2"] = boom },
	}
	for name, fail := range tests {
		for op, tr := range transfers {
			t.Run(name+" "+op, func(t *testing.T) {
				from, to := newFakeStore(t, "fromfake"), newFakeStore(t, "tofake")
				from.put("b/k", "payload")
				to.put("b2/k2", "old")
				fail(to)

				err := tr.do(
					actx,
					ObjectStoragePath("fromfake://b/k"),
					ObjectStoragePath("tofake://b2/k2"),
				)

				assert.ErrorIs(t, err, boom)
				got, kept := from.get("b/k")
				assert.True(t, kept, "the source is kept")
				assert.Equal(t, "payload", got)
				written, _ := to.get("b2/k2")
				if name != "the commit fails" {
					assert.Equal(t, "old", written, "the destination is as it was")
				}
				assert.Equal(t, from.readers, from.closedReaders, "the reader is closed")
			})
		}
	}
}

// A source that breaks in the middle of a stream commits nothing: the destination is as it was
// and a move keeps the source.
func TestObjectStoragePathTransferKeepsEverythingWhenTheSourceBreaks(t *testing.T) {
	actx := testContext(t)
	boom := errors.New("connection reset")
	for name, tr := range transfers {
		t.Run(name, func(t *testing.T) {
			from, to := newFakeStore(t, "fromfake"), newFakeStore(t, "tofake")
			from.put("b/k", "payload")
			from.readErr = boom
			to.put("b2/k2", "old")

			err := tr.do(
				actx,
				ObjectStoragePath("fromfake://b/k"),
				ObjectStoragePath("tofake://b2/k2"),
			)

			assert.ErrorIs(t, err, boom)
			written, _ := to.get("b2/k2")
			assert.Equal(t, "old", written)
			assert.Contains(t, to.recorded(), "abort-write b2/k2")
			assert.NotContains(t, to.recorded(), "close-write b2/k2")
			_, kept := from.get("b/k")
			assert.True(t, kept)
		})
	}
}

func TestObjectStoragePathTransferOfAStoppedTaskDoesNothing(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	store := newFakeStore(t, "fake")
	store.put("b/k", "x")

	for name, tr := range transfers {
		t.Run(name, func(t *testing.T) {
			err := tr.do(testContextOf(t, ctx),
				ObjectStoragePath("fake://b/k"), ObjectStoragePath("fake://b/k2"))

			assert.ErrorIs(t, err, context.Canceled)
			assert.Empty(t, store.recorded())
		})
	}
}

func TestObjectStoragePathMoveFailsWhenTheSourceCannotBeDeleted(t *testing.T) {
	actx := testContext(t)
	from, to := newFakeStore(t, "fromfake"), newFakeStore(t, "tofake")
	from.put("b/k", "payload")
	boom := errors.New("access denied")
	from.failOn["delete(recursive=false) b/k"] = boom

	err := ObjectStoragePath("fromfake://b/k").MoveTo(actx, ObjectStoragePath("tofake://b2/k2"))

	assert.ErrorIs(t, err, boom)
	got, _ := to.get("b2/k2")
	assert.Equal(t, "payload", got, "the copy is made, and the source is still there")
}

func TestObjectStoragePathNativeTransferErrorsPassThrough(t *testing.T) {
	actx := testContext(t)
	for name, tr := range transfers {
		t.Run(name, func(t *testing.T) {
			store := newFakeStore(t, "fake")
			store.put("b/k", "x")
			boom := errors.New("access denied")
			op := map[bool]string{false: "copy", true: "move"}[tr.moves]
			store.failOn[op+" b/k b/k2"] = boom

			err := tr.do(actx, ObjectStoragePath("fake://b/k"), ObjectStoragePath("fake://b/k2"))

			assert.ErrorIs(t, err, boom)
		})
	}
}

func TestObjectStoragePathTransferStoppedByTheTaskCommitsNothing(t *testing.T) {
	for name, tr := range transfers {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			from, to := newFakeStore(t, "fromfake"), newFakeStore(t, "tofake")
			from.put("b/k", strings.Repeat("x", 5<<20))
			to.put("b2/k2", "old")
			to.beforeWrite = func([]byte) error { cancel(); return nil }

			err := tr.do(testContextOf(t, ctx),
				ObjectStoragePath("fromfake://b/k"), ObjectStoragePath("tofake://b2/k2"))

			assert.ErrorIs(t, err, context.Canceled)
			written, _ := to.get("b2/k2")
			assert.Equal(t, "old", written, "nothing was committed")
			_, kept := from.get("b/k")
			assert.True(t, kept)
			assert.Contains(t, to.recorded(), "abort-write b2/k2")
			assert.Equal(t, from.readers, from.closedReaders)
		})
	}
}

func TestObjectStoragePathTransferNeedsABackendForBothEnds(t *testing.T) {
	actx := testContext(t)
	store := newFakeStore(t, "fake")
	store.put("b/k", "x")

	for name, tr := range transfers {
		t.Run(name, func(t *testing.T) {
			err := tr.do(actx, ObjectStoragePath("fake://b/k"), ObjectStoragePath("s3://b/k"))
			assert.ErrorIs(t, err, ErrNoStorageBackend)
			err = tr.do(actx, ObjectStoragePath("s3://b/k"), ObjectStoragePath("fake://b/k"))
			assert.ErrorIs(t, err, ErrNoStorageBackend)
		})
	}
	assert.Empty(t, store.recorded())
	assert.Empty(t, store.connIDs, "no file system was asked for before both ends were checked")
	got, _ := store.get("b/k")
	assert.Equal(t, "x", got)
}

func TestObjectStoragePathTransferToANilPathPanics(t *testing.T) {
	actx := testContext(t)
	src := ObjectStoragePath("/tmp/x")

	assert.PanicsWithValue(t,
		"airflow.ObjectStoragePathRef.CopyTo: the destination is nil",
		func() { _ = src.CopyTo(actx, nil) })
	assert.PanicsWithValue(t,
		"airflow.ObjectStoragePathRef.MoveTo: the destination is nil",
		func() { _ = src.MoveTo(actx, nil) })
}

func TestObjectStoragePathTransferOfAZeroValueFails(t *testing.T) {
	actx := testContext(t)
	var zero ObjectStoragePathRef
	const want = "airflow.ObjectStoragePath: the zero value is not a path; " +
		"build one with airflow.ObjectStoragePath(url)"

	for name, tr := range transfers {
		t.Run(name, func(t *testing.T) {
			assert.EqualError(t, tr.do(actx, &zero, ObjectStoragePath("/tmp/x")), want)
			assert.EqualError(t, tr.do(actx, ObjectStoragePath("/tmp/x"), &zero), want)
		})
	}
}

func TestObjectStoragePathTransferOnTheFileBackend(t *testing.T) {
	actx := testContext(t)
	for name, tr := range transfers {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.WriteFile(dir+"/src.txt", []byte("payload"), 0o644))
			src := ObjectStoragePath(dir).Join("src.txt")

			// The same backend and connection: the file backend renames or copies.
			require.NoError(t, tr.do(actx, src, ObjectStoragePath("file://"+dir).Join("dst.txt")))
			got, err := os.ReadFile(dir + "/dst.txt")
			require.NoError(t, err)
			assert.Equal(t, "payload", string(got))
			_, statErr := os.Stat(dir + "/src.txt")
			assert.Equal(t, tr.moves, errors.Is(statErr, fs.ErrNotExist))

			// Another connection id is another store, so the bytes are streamed.
			other := ObjectStoragePath("file://" + dir).Join("dst.txt")
			streamed := ObjectStoragePath("file://"+dir, WithConnID("other")).Join("streamed.txt")
			require.NoError(t, tr.do(actx, other, streamed))
			got, err = os.ReadFile(dir + "/streamed.txt")
			require.NoError(t, err)
			assert.Equal(t, "payload", string(got))
			_, statErr = os.Stat(dir + "/dst.txt")
			assert.Equal(t, tr.moves, errors.Is(statErr, fs.ErrNotExist))
		})
	}
}

// A file and an object store: the two backends differ, so the bytes are streamed.
func TestObjectStoragePathTransferBetweenAFileAndAStore(t *testing.T) {
	actx := testContext(t)
	dir := t.TempDir()
	store := newFakeStore(t, "fake")
	require.NoError(t, os.WriteFile(dir+"/up.txt", []byte("up"), 0o644))
	store.put("b/down", "down")

	require.NoError(
		t,
		ObjectStoragePath(dir).Join("up.txt").MoveTo(actx, ObjectStoragePath("fake://b/up")),
	)
	require.NoError(
		t,
		ObjectStoragePath("fake://b/down").CopyTo(actx, ObjectStoragePath(dir).Join("down.txt")),
	)

	uploaded, _ := store.get("b/up")
	assert.Equal(t, "up", uploaded)
	assert.NoFileExists(t, dir+"/up.txt")
	downloaded, err := os.ReadFile(dir + "/down.txt")
	require.NoError(t, err)
	assert.Equal(t, "down", string(downloaded))
	_, kept := store.get("b/down")
	assert.True(t, kept)
}

// A directory is not copied: the file backend says so, and a store's own error comes through.
func TestObjectStoragePathTransferOfADirectoryOnTheFileBackend(t *testing.T) {
	actx := testContext(t)
	dir := t.TempDir()
	require.NoError(t, os.Mkdir(dir+"/d", 0o755))

	err := ObjectStoragePath(dir).Join("d").CopyTo(actx, ObjectStoragePath(dir).Join("e"))

	assert.EqualError(t, err, "airflow: cannot copy "+dir+"/d: it is a directory, "+
		"and the file storage backend takes files only")
}

// A copy or a move of a file onto itself is refused whatever the connection of either path, and
// the file is kept, where Python's move between two bare paths with different connections deletes
// it.
func TestObjectStoragePathTransferOntoItselfKeepsTheFile(t *testing.T) {
	actx := testContext(t)
	connections := []struct{ from, to string }{
		{"", ""}, {"", "c"}, {"c", ""}, {"c", "c"}, {"c", "d"},
	}
	for name, tr := range transfers {
		for _, conns := range connections {
			t.Run(name+" "+conns.from+">"+conns.to, func(t *testing.T) {
				dir := t.TempDir()
				path := dir + "/s"
				require.NoError(t, os.WriteFile(path, []byte("payload"), 0o644))
				src := ObjectStoragePath("file://"+path, WithConnID(conns.from))
				dst := ObjectStoragePath("file://"+path, WithConnID(conns.to))
				verb := map[bool]string{false: "copy", true: "move"}[tr.moves]

				err := tr.do(actx, src, dst)

				assert.EqualError(t, err, "airflow: cannot "+verb+" "+src.String()+" to "+
					dst.String()+": the source and the destination are the same object")
				got, readErr := os.ReadFile(path)
				require.NoError(t, readErr)
				assert.Equal(t, "payload", string(got))
				names, _ := os.ReadDir(dir)
				assert.Len(t, names, 1, "no temporary file is left")
			})
		}
	}
}

// Two names of one file are one object, as shutil.copyfile finds with os.path.samefile.
func TestObjectStoragePathTransferOntoALinkOfItselfKeepsTheFile(t *testing.T) {
	actx := testContext(t)
	for name, tr := range transfers {
		for _, link := range []string{"symlink", "hard link"} {
			t.Run(name+" "+link, func(t *testing.T) {
				dir := t.TempDir()
				require.NoError(t, os.WriteFile(dir+"/s", []byte("payload"), 0o644))
				if link == "symlink" {
					require.NoError(t, os.Symlink(dir+"/s", dir+"/l"))
				} else {
					require.NoError(t, os.Link(dir+"/s", dir+"/l"))
				}

				err := tr.do(actx, ObjectStoragePath(dir+"/s"), ObjectStoragePath(dir+"/l"))

				require.ErrorContains(t, err, "the source and the destination are the same object")
				got, readErr := os.ReadFile(dir + "/s")
				require.NoError(t, readErr)
				assert.Equal(t, "payload", string(got))
			})
		}
	}
}

// The same path under two connections is one store only for a backend that gives every connection
// the same objects. Otherwise it is two objects, and the bytes are streamed from one to the other.
func TestObjectStoragePathTransferOntoTheSamePathUnderAnotherConnection(t *testing.T) {
	actx := testContext(t)
	for name, tr := range transfers {
		t.Run(name+" same connection", func(t *testing.T) {
			store := newFakeStore(t, "fake")
			store.put("b/k", "payload")

			err := tr.do(actx, ObjectStoragePath("fake://c@b/k"), ObjectStoragePath("fake://c@b/k"))

			require.ErrorContains(t, err, "the source and the destination are the same object")
			got, kept := store.get("b/k")
			assert.Equal(t, "payload", got)
			assert.True(t, kept)
			assert.Equal(t, []string{"stat b/k"}, store.recorded(),
				"the source was looked up, and nothing was read, written or deleted")
		})
		t.Run(name+" another connection", func(t *testing.T) {
			store := newFakeStore(t, "fake")
			store.put("b/k", "payload")

			err := tr.do(
				actx,
				ObjectStoragePath("fake://one@b/k"),
				ObjectStoragePath("fake://two@b/k"),
			)

			require.NoError(t, err)
			assert.Contains(t, store.recorded(), "open-read b/k")
			assert.Contains(t, store.recorded(), "open-write b/k")
		})
		t.Run(name+" a backend that ignores the connection", func(t *testing.T) {
			store := newFakeStore(t, "fake")
			store.sameConnection = true
			store.put("b/k", "payload")

			err := tr.do(
				actx,
				ObjectStoragePath("fake://one@b/k"),
				ObjectStoragePath("fake://two@b/k"),
			)

			require.ErrorContains(t, err, "the source and the destination are the same object")
			got, _ := store.get("b/k")
			assert.Equal(t, "payload", got)
		})
	}
}

// A storage option of the destination that its backend refuses fails the copy that the backend
// would make itself, as it fails a stream, and nothing is copied.
func TestObjectStoragePathTransferChecksTheDestinationFileSystemOnTheNativeBranch(t *testing.T) {
	actx := testContext(t)
	for name, tr := range transfers {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.WriteFile(dir+"/src.txt", []byte("payload"), 0o644))
			dst := ObjectStoragePath("file://"+dir+"/dst.txt",
				WithStorageOptions(map[string]any{"auto_mkdir": true}))

			err := tr.do(actx, ObjectStoragePath(dir+"/src.txt"), dst)

			assert.EqualError(
				t,
				err,
				"airflow: the file storage backend takes no storage options, "+
					`but the path has "auto_mkdir"`,
			)
			assert.NoFileExists(t, dir+"/dst.txt")
			assert.FileExists(t, dir+"/src.txt")
		})
	}
}

// A copy through the task moves 1 MiB at a time, which is the chunk of the documented stop check.
func TestObjectStoragePathStreamedTransferMovesOneMebibyteChunks(t *testing.T) {
	actx := testContext(t)
	from, to := newFakeStore(t, "fromfake"), newFakeStore(t, "tofake")
	from.put("b/k", strings.Repeat("x", 3*transferChunk+5))
	var chunks []int
	to.beforeWrite = func(chunk []byte) error { chunks = append(chunks, len(chunk)); return nil }

	require.NoError(t,
		ObjectStoragePath("fromfake://b/k").CopyTo(actx, ObjectStoragePath("tofake://b2/k2")))

	assert.Equal(t, []int{transferChunk, transferChunk, transferChunk, 5}, chunks)
}

// A transfer whose destination backend cannot build its file system fails with that error, and
// has read and written nothing.
func TestObjectStoragePathTransferPassesOnTheDestinationFileSystemError(t *testing.T) {
	actx := testContext(t)
	for name, tr := range transfers {
		t.Run(name, func(t *testing.T) {
			from := newFakeStore(t, "fromfake")
			from.put("b/k", "payload")
			storageBackends.register(failingBackend{})
			t.Cleanup(func() { storageBackends.remove("failing") })

			err := tr.do(
				actx,
				ObjectStoragePath("fromfake://b/k"),
				ObjectStoragePath("failing://b/k2"),
			)

			assert.EqualError(t, err, "failing backend: no credentials")
			assert.NotContains(t, from.recorded(), "open-read b/k")
			_, kept := from.get("b/k")
			assert.True(t, kept)
		})
	}
}

type failingBackend struct{}

func (failingBackend) Schemes() []string { return []string{"failing"} }

func (failingBackend) FileSystem(Context, string, map[string]any) (fileSystem, error) {
	return nil, errors.New("failing backend: no credentials")
}

// A backend that is a struct is the same backend under each of its schemes. The two ends of a copy
// are compared by the registration, and not by comparing the backends as interface values, which
// would call two struct values with equal fields one backend and a struct with a map a panic.
func TestObjectStoragePathTransferComparesTheRegistrationAndNotTheBackendValue(t *testing.T) {
	actx := testContext(t)
	storageBackends.register(structBackend{schemes: []string{"sa", "sb"}})
	storageBackends.register(structBackend{schemes: []string{"sc"}})
	t.Cleanup(func() { storageBackends.remove("sa", "sb", "sc") })
	structCalls = nil

	require.NoError(t, ObjectStoragePath("sa://b/k").CopyTo(actx, ObjectStoragePath("sb://b/k2")))
	assert.Equal(t, []string{"copy b/k b/k2"}, structCalls, "one backend under two schemes")

	structCalls = nil
	require.NoError(t, ObjectStoragePath("sa://b/k").CopyTo(actx, ObjectStoragePath("sc://b/k2")))
	assert.NotContains(
		t,
		structCalls,
		"copy b/k b/k2",
		"two backends, though their values are equal",
	)
}

var structCalls []string

type structBackend struct{ schemes []string }

func (b structBackend) Schemes() []string { return b.schemes }

func (structBackend) FileSystem(Context, string, map[string]any) (fileSystem, error) {
	return structFileSystem{}, nil
}

type structFileSystem struct{ fileSystem }

func (structFileSystem) Copy(_ context.Context, src, dst string) error {
	structCalls = append(structCalls, "copy "+src+" "+dst)
	return nil
}

func (structFileSystem) OpenRead(context.Context, string) (io.ReadCloser, error) {
	structCalls = append(structCalls, "stream")
	return io.NopCloser(strings.NewReader("")), nil
}

func (structFileSystem) OpenWrite(context.Context, string) (storageWriter, error) {
	return nopWriter{}, nil
}

type nopWriter struct{}

func (nopWriter) Write(b []byte) (int, error) { return len(b), nil }
func (nopWriter) Close() error                { return nil }
func (nopWriter) Abort() error                { return nil }

// Closing the reader of a path closes the reader of the backend under it, once.
func TestObjectStoragePathReaderCloseClosesTheBackendReader(t *testing.T) {
	store := newFakeStore(t, "fake")
	store.put("b/k", "x")

	r, err := ObjectStoragePath("fake://b/k").OpenRead(testContext(t))
	require.NoError(t, err)
	assert.Equal(t, 0, store.closedReaders)
	require.NoError(t, r.Close())

	assert.Equal(t, 1, store.closedReaders)
}
