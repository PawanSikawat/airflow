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
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// localFS is the file system of the file backend, and dir a directory to work in.
func localFS(t *testing.T) (fileSystem, string) {
	t.Helper()
	fsys, err := fileBackend{}.FileSystem(testContext(t), "", nil)
	require.NoError(t, err)
	return fsys, t.TempDir()
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	require.NoError(t, err)
	return string(b)
}

func TestFileBackendStat(t *testing.T) {
	fsys, dir := localFS(t)
	writeFile(t, dir+"/f.txt", "hello")
	require.NoError(t, os.Mkdir(dir+"/d", 0o755))

	file, err := fsys.Stat(t.Context(), dir+"/f.txt")
	require.NoError(t, err)
	assert.Equal(t, FileInfo{Path: dir + "/f.txt", Size: 5, ModTime: file.ModTime}, file)
	assert.False(t, file.ModTime.IsZero())

	directory, err := fsys.Stat(t.Context(), dir+"/d")
	require.NoError(t, err)
	assert.Equal(t, FileInfo{Path: dir + "/d", IsDir: true, ModTime: directory.ModTime}, directory)

	trailing, err := fsys.Stat(t.Context(), dir+"/d/")
	require.NoError(t, err)
	assert.Equal(t, dir+"/d", trailing.Path, "a directory has no slash at the end")

	root, err := fsys.Stat(t.Context(), "/")
	require.NoError(t, err)
	assert.Equal(t, FileInfo{Path: "/", IsDir: true, ModTime: root.ModTime}, root)

	_, err = fsys.Stat(t.Context(), dir+"/missing")
	assert.ErrorIs(t, err, fs.ErrNotExist)
}

func TestFileBackendExists(t *testing.T) {
	fsys, dir := localFS(t)
	writeFile(t, dir+"/f.txt", "x")

	tests := map[string]bool{
		dir:                      true,
		dir + "/f.txt":           true,
		dir + "/missing":         false,
		dir + "/missing/deeper":  false,
		dir + "/f.txt/below":     false, // below a file: ENOTDIR, which is not an error
		dir + "/f.txt/below/two": false,
	}
	for path, want := range tests {
		got, err := fsys.Exists(t.Context(), path)
		require.NoError(t, err, path)
		assert.Equal(t, want, got, path)
	}
}

// Python's exists is false for every OSError, so a path that the disk cannot look up for any reason
// is not there, while Stat says why.
func TestFileBackendExistsIsFalseWhenTheDiskCannotLookTheNameUp(t *testing.T) {
	fsys, dir := localFS(t)
	require.NoError(t, os.Symlink(dir+"/b", dir+"/a"))
	require.NoError(t, os.Symlink(dir+"/a", dir+"/b"))
	require.NoError(t, os.MkdirAll(dir+"/locked", 0o755))
	writeFile(t, dir+"/locked/f", "x")
	require.NoError(t, os.Chmod(dir+"/locked", 0o000))
	t.Cleanup(func() { _ = os.Chmod(dir+"/locked", 0o755) })
	long := strings.Repeat("n", 300)

	tests := map[string]struct {
		path string
		want error
	}{
		"a name of 300 bytes":     {dir + "/" + long, syscall.ENAMETOOLONG},
		"below a name too long":   {dir + "/" + long + "/x", syscall.ENAMETOOLONG},
		"a link that loops":       {dir + "/a", syscall.ELOOP},
		"below a link that loops": {dir + "/a/x", syscall.ELOOP},
		"a NUL in the name":       {dir + "/a\x00b", syscall.EINVAL},
	}
	if os.Geteuid() != 0 {
		tests["a directory the task may not search"] = struct {
			path string
			want error
		}{dir + "/locked/f", fs.ErrPermission}
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			_, statErr := fsys.Stat(t.Context(), tc.path)
			assert.ErrorIs(t, statErr, tc.want, "Stat says why")

			got, err := fsys.Exists(t.Context(), tc.path)

			require.NoError(t, err)
			assert.False(t, got)
		})
	}
}

func list(t *testing.T, fsys fileSystem, path string) ([]FileInfo, error) {
	t.Helper()
	var infos []FileInfo
	for info, err := range fsys.List(t.Context(), path) {
		if err != nil {
			return infos, err
		}
		infos = append(infos, info)
	}
	return infos, nil
}

func TestFileBackendList(t *testing.T) {
	fsys, dir := localFS(t)
	writeFile(t, dir+"/b.txt", "bb")
	writeFile(t, dir+"/a.txt", "a")
	require.NoError(t, os.MkdirAll(dir+"/sub/inner", 0o755))
	writeFile(t, dir+"/sub/inner/deep.txt", "deep")
	require.NoError(t, os.Mkdir(dir+"/empty", 0o755))

	infos, err := list(t, fsys, dir)
	require.NoError(t, err)
	names := make([]string, len(infos))
	for i, info := range infos {
		names[i] = info.Path
	}
	assert.Equal(t,
		[]string{dir + "/a.txt", dir + "/b.txt", dir + "/empty", dir + "/sub"}, names,
		"the direct children in order, and not the directory itself or what is below them")
	assert.Equal(t, int64(1), infos[0].Size)
	assert.True(t, infos[2].IsDir)

	withSlash, err := list(t, fsys, dir+"/")
	require.NoError(t, err)
	assert.Equal(t, infos, withSlash, "a slash at the end of the directory changes nothing")

	none, err := list(t, fsys, dir+"/empty")
	require.NoError(t, err)
	assert.Empty(t, none)
}

func TestFileBackendListFailures(t *testing.T) {
	fsys, dir := localFS(t)
	writeFile(t, dir+"/f.txt", "x")

	_, err := list(t, fsys, dir+"/missing")
	assert.ErrorIs(t, err, fs.ErrNotExist)

	_, err = list(t, fsys, dir+"/f.txt")
	assert.ErrorIs(t, err, syscall.ENOTDIR)
}

func TestFileBackendListReadsALinkAsWhatItPointsAt(t *testing.T) {
	fsys, dir := localFS(t)
	require.NoError(t, os.Mkdir(dir+"/real", 0o755))
	require.NoError(t, os.Symlink(dir+"/real", dir+"/link"))
	require.NoError(t, os.Symlink(dir+"/nothing", dir+"/broken"))

	infos, err := list(t, fsys, dir)

	require.NoError(t, err)
	byPath := map[string]FileInfo{}
	for _, info := range infos {
		byPath[info.Path] = info
	}
	assert.True(t, byPath[dir+"/link"].IsDir)
	assert.False(t, byPath[dir+"/broken"].IsDir, "a link to nothing is listed, as a file")
	assert.Len(t, infos, 3)
}

func TestFileBackendListStopsWhenTheCallerStops(t *testing.T) {
	fsys, dir := localFS(t)
	for _, name := range []string{"a", "b", "c"} {
		writeFile(t, dir+"/"+name, name)
	}

	seen := 0
	for range fsys.List(t.Context(), dir) {
		seen++
		break
	}

	assert.Equal(t, 1, seen)
}

func TestFileBackendReadsWhatItWrites(t *testing.T) {
	fsys, dir := localFS(t)

	w, err := fsys.OpenWrite(t.Context(), dir+"/f.txt")
	require.NoError(t, err)
	_, err = io.WriteString(w, "hello ")
	require.NoError(t, err)
	_, err = io.WriteString(w, "world")
	require.NoError(t, err)
	require.NoError(t, w.Close())
	require.NoError(t, w.Close(), "a second Close is no error")

	r, err := fsys.OpenRead(t.Context(), dir+"/f.txt")
	require.NoError(t, err)
	defer r.Close()
	got, err := io.ReadAll(r)
	require.NoError(t, err)
	assert.Equal(t, "hello world", string(got))
}

func TestFileBackendWritesAnEmptyObject(t *testing.T) {
	fsys, dir := localFS(t)
	w, err := fsys.OpenWrite(t.Context(), dir+"/empty")
	require.NoError(t, err)
	require.NoError(t, w.Close())

	info, err := fsys.Stat(t.Context(), dir+"/empty")
	require.NoError(t, err)
	assert.Equal(t, int64(0), info.Size)
}

func TestFileBackendOpenReadFailures(t *testing.T) {
	fsys, dir := localFS(t)

	_, err := fsys.OpenRead(t.Context(), dir+"/missing")
	assert.ErrorIs(t, err, fs.ErrNotExist)

	_, err = fsys.OpenRead(t.Context(), dir)
	assert.ErrorIs(t, err, syscall.EISDIR)
}

func TestFileBackendOpenWriteFailures(t *testing.T) {
	fsys, dir := localFS(t)

	_, err := fsys.OpenWrite(t.Context(), dir+"/missing/f.txt")
	assert.ErrorIs(t, err, fs.ErrNotExist, "the parent directory must exist, as for fsspec")

	_, err = fsys.OpenWrite(t.Context(), dir)
	assert.ErrorIs(t, err, syscall.EISDIR)
}

// A reader sees the old content until Close, and then the new, never a part of it.
func TestFileBackendWriteIsAtomic(t *testing.T) {
	fsys, dir := localFS(t)
	target := dir + "/f.txt"
	writeFile(t, target, "old")

	w, err := fsys.OpenWrite(t.Context(), target)
	require.NoError(t, err)
	_, err = io.WriteString(w, "new content")
	require.NoError(t, err)
	assert.Equal(t, "old", readFile(t, target), "nothing is committed before Close")

	require.NoError(t, w.Close())
	assert.Equal(t, "new content", readFile(t, target))
	assertNoTemporaryFile(t, dir)
}

func TestFileBackendAbortedWriteCommitsNothing(t *testing.T) {
	fsys, dir := localFS(t)
	existing, fresh := dir+"/existing.txt", dir+"/fresh.txt"
	writeFile(t, existing, "old")

	for _, target := range []string{existing, fresh} {
		w, err := fsys.OpenWrite(t.Context(), target)
		require.NoError(t, err)
		_, err = io.WriteString(w, "partial")
		require.NoError(t, err)
		require.NoError(t, w.(interface{ Abort() error }).Abort())
		require.NoError(t, w.Close(), "Close after Abort is no error and commits nothing")
	}

	assert.Equal(t, "old", readFile(t, existing))
	assert.NoFileExists(t, fresh)
	assertNoTemporaryFile(t, dir)
}

func TestFileBackendFailedWriteIsNotCommitted(t *testing.T) {
	fsys, dir := localFS(t)
	target := dir + "/f.txt"
	writeFile(t, target, "old")

	w, err := fsys.OpenWrite(t.Context(), target)
	require.NoError(t, err)
	// A write fails once the file under it is closed, as a write to a full disk does.
	require.NoError(t, w.(*atomicFile).file.Close())
	_, writeErr := io.WriteString(w, "new")
	require.Error(t, writeErr)

	assert.ErrorIs(t, w.Close(), writeErr, "Close returns the error of the failed write")
	assert.Equal(t, "old", readFile(t, target))
	assertNoTemporaryFile(t, dir)
}

func assertNoTemporaryFile(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	for _, entry := range entries {
		assert.NotContains(t, entry.Name(), ".tmp", "a temporary file was left")
	}
}

func TestFileBackendWriteModes(t *testing.T) {
	fsys, dir := localFS(t)
	umask := syscall.Umask(0)
	syscall.Umask(umask)

	w, err := fsys.OpenWrite(t.Context(), dir+"/new")
	require.NoError(t, err)
	require.NoError(t, w.Close())
	info, err := os.Stat(dir + "/new")
	require.NoError(t, err)
	assert.Equal(t, fs.FileMode(0o666&^umask), info.Mode().Perm(),
		"a new file gets the mode that a plain write would give it")

	writeFile(t, dir+"/old", "x")
	require.NoError(t, os.Chmod(dir+"/old", 0o640))
	w, err = fsys.OpenWrite(t.Context(), dir+"/old")
	require.NoError(t, err)
	require.NoError(t, w.Close())
	info, err = os.Stat(dir + "/old")
	require.NoError(t, err)
	assert.Equal(t, fs.FileMode(0o640), info.Mode().Perm(), "a file that exists keeps its mode")
}

func TestFileBackendDelete(t *testing.T) {
	fsys, dir := localFS(t)
	writeFile(t, dir+"/f.txt", "x")
	require.NoError(t, os.Mkdir(dir+"/empty", 0o755))
	require.NoError(t, os.MkdirAll(dir+"/tree/sub", 0o755))
	writeFile(t, dir+"/tree/sub/f.txt", "x")

	require.NoError(t, fsys.Delete(t.Context(), dir+"/f.txt", false))
	assert.NoFileExists(t, dir+"/f.txt")

	require.NoError(t, fsys.Delete(t.Context(), dir+"/empty", false))
	assert.NoDirExists(t, dir+"/empty")

	err := fsys.Delete(t.Context(), dir+"/tree", false)
	require.Error(t, err)
	assert.ErrorIs(t, err, syscall.ENOTEMPTY)
	assert.DirExists(t, dir+"/tree", "a directory with files is kept without recursive")

	require.NoError(t, fsys.Delete(t.Context(), dir+"/tree", true))
	assert.NoDirExists(t, dir+"/tree")

	for _, recursive := range []bool{false, true} {
		err = fsys.Delete(t.Context(), dir+"/missing", recursive)
		assert.ErrorIs(t, err, fs.ErrNotExist, "recursive %v", recursive)
	}
}

func TestFileBackendMkdir(t *testing.T) {
	fsys, dir := localFS(t)
	writeFile(t, dir+"/f.txt", "x")

	require.NoError(t, fsys.Mkdir(t.Context(), dir+"/a/b/c", false), "parents are made")
	assert.DirExists(t, dir+"/a/b/c")

	assert.NoError(t, fsys.Mkdir(t.Context(), dir+"/a", true))
	assert.ErrorIs(t, fsys.Mkdir(t.Context(), dir+"/a", false), fs.ErrExist)

	for _, existOK := range []bool{false, true} {
		err := fsys.Mkdir(t.Context(), dir+"/f.txt", existOK)
		assert.ErrorIs(t, err, fs.ErrExist, "a file is not a directory, existOK %v", existOK)
	}
}

// The root of the file system is the one directory that always exists, as the root of a container
// is for an object store.
func TestFileBackendMkdirOnTheRoot(t *testing.T) {
	fsys, _ := localFS(t)

	assert.NoError(t, fsys.Mkdir(t.Context(), "/", true))
	assert.ErrorIs(t, fsys.Mkdir(t.Context(), "/", false), fs.ErrExist)

	info, err := fsys.Stat(t.Context(), "/")
	require.NoError(t, err)
	assert.True(t, info.IsDir)
}

func TestFileBackendCopy(t *testing.T) {
	fsys, dir := localFS(t)
	big := strings.Repeat("0123456789abcdef", 1<<18) // 4 MiB
	writeFile(t, dir+"/src.txt", big)
	writeFile(t, dir+"/old.txt", "old")

	require.NoError(t, fsys.Copy(t.Context(), dir+"/src.txt", dir+"/dst.txt"))
	assert.Equal(t, big, readFile(t, dir+"/dst.txt"))
	assert.Equal(t, big, readFile(t, dir+"/src.txt"), "the source stays")

	require.NoError(t, fsys.Copy(t.Context(), dir+"/src.txt", dir+"/old.txt"))
	assert.Equal(t, big, readFile(t, dir+"/old.txt"), "an existing file is replaced")

	require.NoError(t, fsys.Copy(t.Context(), dir+"/src.txt", dir+"/src.txt"))
	assert.Equal(t, big, readFile(t, dir+"/src.txt"), "a file copied onto itself is intact")
	assertNoTemporaryFile(t, dir)
}

func TestFileBackendCopyFailures(t *testing.T) {
	fsys, dir := localFS(t)
	writeFile(t, dir+"/src.txt", "x")
	require.NoError(t, os.Mkdir(dir+"/d", 0o755))

	err := fsys.Copy(t.Context(), dir+"/missing", dir+"/dst")
	assert.ErrorIs(t, err, fs.ErrNotExist)
	assert.NoFileExists(t, dir+"/dst")

	err = fsys.Copy(t.Context(), dir+"/d", dir+"/dst")
	assert.EqualError(t, err, "airflow: cannot copy "+dir+"/d: it is a directory, "+
		"and the file storage backend takes files only")

	err = fsys.Copy(t.Context(), dir+"/src.txt", dir+"/no/dst")
	assert.ErrorIs(t, err, fs.ErrNotExist, "the parent of the destination must exist")

	err = fsys.Copy(t.Context(), dir+"/src.txt", dir+"/d")
	assert.ErrorIs(t, err, syscall.EISDIR, "the destination is a directory")
	assertNoTemporaryFile(t, dir)
}

// A copy that the task context stops commits nothing: the destination is as it was.
func TestFileBackendCopyStoppedByTheContextCommitsNothing(t *testing.T) {
	fsys, dir := localFS(t)
	writeFile(t, dir+"/src.txt", strings.Repeat("x", 1<<20))
	writeFile(t, dir+"/dst.txt", "old")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := fsys.Copy(ctx, dir+"/src.txt", dir+"/dst.txt")
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, "old", readFile(t, dir+"/dst.txt"))

	err = fsys.Copy(ctx, dir+"/src.txt", dir+"/fresh.txt")
	require.ErrorIs(t, err, context.Canceled)
	assert.NoFileExists(t, dir+"/fresh.txt")
	assertNoTemporaryFile(t, dir)
}

func TestFileBackendMove(t *testing.T) {
	fsys, dir := localFS(t)
	writeFile(t, dir+"/src.txt", "payload")
	writeFile(t, dir+"/old.txt", "old")

	require.NoError(t, fsys.Move(t.Context(), dir+"/src.txt", dir+"/dst.txt"))
	assert.Equal(t, "payload", readFile(t, dir+"/dst.txt"))
	assert.NoFileExists(t, dir+"/src.txt")

	require.NoError(t, fsys.Move(t.Context(), dir+"/dst.txt", dir+"/old.txt"))
	assert.Equal(t, "payload", readFile(t, dir+"/old.txt"), "an existing file is replaced")
}

func TestFileBackendMoveFailures(t *testing.T) {
	fsys, dir := localFS(t)
	require.NoError(t, os.Mkdir(dir+"/d", 0o755))

	err := fsys.Move(t.Context(), dir+"/missing", dir+"/dst")
	assert.ErrorIs(t, err, fs.ErrNotExist)

	err = fsys.Move(t.Context(), dir+"/d", dir+"/dst")
	assert.EqualError(t, err, "airflow: cannot move "+dir+"/d: it is a directory, "+
		"and the file storage backend takes files only")
	assert.DirExists(t, dir+"/d")
}

// A move between two disks cannot be renamed, so the file is copied and the original removed.
func TestFileBackendMoveAcrossDisks(t *testing.T) {
	fsys, dir := localFS(t)
	writeFile(t, dir+"/src.txt", "payload")
	renames := 0
	renameFile = func(string, string) error {
		renames++
		return &os.LinkError{Op: "rename", Err: syscall.EXDEV}
	}
	t.Cleanup(func() { renameFile = os.Rename })

	require.NoError(t, fsys.Move(t.Context(), dir+"/src.txt", dir+"/dst.txt"))

	assert.Equal(t, 1, renames)
	assert.Equal(t, "payload", readFile(t, dir+"/dst.txt"))
	assert.NoFileExists(t, dir+"/src.txt")
}

// The source stays when the copy of a move across disks fails.
func TestFileBackendMoveAcrossDisksKeepsTheSourceWhenTheCopyFails(t *testing.T) {
	fsys, dir := localFS(t)
	writeFile(t, dir+"/src.txt", "payload")
	renameFile = func(string, string) error {
		return &os.LinkError{Op: "rename", Err: syscall.EXDEV}
	}
	t.Cleanup(func() { renameFile = os.Rename })

	err := fsys.Move(t.Context(), dir+"/src.txt", dir+"/no/dst.txt")

	assert.ErrorIs(t, err, fs.ErrNotExist)
	assert.Equal(t, "payload", readFile(t, dir+"/src.txt"))
}

// The key of a path is handed to the disk as written, so a ".." walks up as it would for any file.
func TestFileBackendHandsDotDotToTheDisk(t *testing.T) {
	fsys, dir := localFS(t)
	require.NoError(t, os.Mkdir(dir+"/sub", 0o755))
	path := ObjectStoragePath("file://"+dir).Join("sub", "..", "f.txt")

	w, err := fsys.OpenWrite(t.Context(), path.fsPath())
	require.NoError(t, err)
	require.NoError(t, w.Close())

	assert.FileExists(t, filepath.Join(dir, "f.txt"))
	assert.True(t, bytes.HasSuffix([]byte(path.String()), []byte("/sub/../f.txt")))
}

// A write to a link reaches the file that the link points at, and the link stays. Python opens the
// path for writing, which follows links, so the target is written and no regular file replaces the
// link, and a dangling link creates its target.
func TestFileBackendWritesThroughALink(t *testing.T) {
	fsys, dir := localFS(t)
	writeFile(t, dir+"/real", "old")
	require.NoError(t, os.Symlink(dir+"/real", dir+"/link"))
	require.NoError(t, os.Symlink("real", dir+"/relative"))
	require.NoError(t, os.Symlink(dir+"/link", dir+"/chain"))
	require.NoError(t, os.Symlink(dir+"/nowhere", dir+"/dangling"))

	for _, name := range []string{"link", "relative", "chain"} {
		w, err := fsys.OpenWrite(t.Context(), dir+"/"+name)
		require.NoError(t, err, name)
		_, err = io.WriteString(w, "new via "+name)
		require.NoError(t, err)
		require.NoError(t, w.Close(), name)

		assert.Equal(t, "new via "+name, readFile(t, dir+"/real"), name)
		info, err := os.Lstat(dir + "/" + name)
		require.NoError(t, err)
		assert.NotZero(t, info.Mode()&fs.ModeSymlink, "%s is still a link", name)
	}

	// A link to nothing is written through too: the file that it names is created.
	require.NoError(t, fsys.(localFileSystem).writeAll(t, dir+"/dangling", "created"))
	assert.Equal(t, "created", readFile(t, dir+"/nowhere"))
	info, err := os.Lstat(dir + "/dangling")
	require.NoError(t, err)
	assert.NotZero(t, info.Mode()&fs.ModeSymlink)
	assertNoTemporaryFile(t, dir)
}

func (l localFileSystem) writeAll(t *testing.T, path, content string) error {
	t.Helper()
	w, err := l.OpenWrite(t.Context(), path)
	if err != nil {
		return err
	}
	if _, err := io.WriteString(w, content); err != nil {
		return err
	}
	return w.Close()
}

// A link that loops cannot be written, as the kernel's ELOOP says for open.
func TestFileBackendWriteThroughALoopingLinkFails(t *testing.T) {
	fsys, dir := localFS(t)
	require.NoError(t, os.Symlink(dir+"/b", dir+"/a"))
	require.NoError(t, os.Symlink(dir+"/a", dir+"/b"))

	_, err := fsys.OpenWrite(t.Context(), dir+"/a")

	assert.ErrorIs(t, err, syscall.ELOOP)
	assertNoTemporaryFile(t, dir)
}

// The error of a loop names the path that the author wrote, and not the last link that was met.
func TestFileBackendWriteThroughALoopingLinkNamesThePathOfTheAuthor(t *testing.T) {
	fsys, dir := localFS(t)
	require.NoError(t, os.Symlink(dir+"/b", dir+"/a"))
	require.NoError(t, os.Symlink(dir+"/a", dir+"/b"))

	_, err := fsys.OpenWrite(t.Context(), dir+"/a")

	var pathErr *fs.PathError
	require.ErrorAs(t, err, &pathErr)
	assert.Equal(t, dir+"/a", pathErr.Path)
}

// The error of a write through a link that the task may not write names the path of the author, and
// not the file that the link points at, as it does for a link that loops.
func TestFileBackendWriteThroughALinkNamesThePathOfTheAuthorWhenTheFileCannotBeWritten(
	t *testing.T,
) {
	if os.Geteuid() == 0 {
		t.Skip("root may write any file")
	}
	fsys, dir := localFS(t)
	require.NoError(t, os.WriteFile(dir+"/readonly.txt", []byte("x"), 0o444))
	require.NoError(t, syscall.Mkfifo(dir+"/readonly.pipe", 0o444))
	for name, target := range map[string]string{
		"a regular file": dir + "/readonly.txt",
		"a named pipe":   dir + "/readonly.pipe",
	} {
		t.Run(name, func(t *testing.T) {
			link := dir + "/link " + name
			require.NoError(t, os.Symlink(target, link))

			_, err := fsys.OpenWrite(t.Context(), link)

			var pathErr *fs.PathError
			require.ErrorAs(t, err, &pathErr)
			assert.Equal(t, link, pathErr.Path)
			assert.ErrorIs(t, err, fs.ErrPermission)
		})
	}
}

// The disk resolves ".." after a link to a directory as the parent of the directory that the link
// points at, so a relative link and the directory of a new file are found as the disk finds them,
// and not by cleaning the text of the path.
func TestFileBackendWriteResolvesDotDotAfterALinkToADirectoryAsTheDiskDoes(t *testing.T) {
	fsys, dir := localFS(t)
	require.NoError(t, os.MkdirAll(dir+"/real/inner", 0o755))
	require.NoError(t, os.Symlink(dir+"/real/inner", dir+"/sub"))
	writeFile(t, dir+"/real/target", "old")
	writeFile(t, dir+"/target", "not this one")
	require.NoError(t, os.Symlink("target", dir+"/real/link"))

	// sub/.. is real, not dir, so real/link is the link and it points at real/target.
	require.NoError(t, fsys.(localFileSystem).writeAll(t, dir+"/sub/../link", "new"))

	assert.Equal(t, "new", readFile(t, dir+"/real/target"))
	assert.Equal(t, "not this one", readFile(t, dir+"/target"))
	info, err := os.Lstat(dir + "/real/link")
	require.NoError(t, err)
	assert.NotZero(t, info.Mode()&fs.ModeSymlink, "the link is still a link")
	assertNoTemporaryFile(t, dir)
	assertNoTemporaryFile(t, dir+"/real")

	// A new file there is made in real, so the directory that holds it, the one that dir/sub/..
	// names, is the one that has to be writable; dir itself is not.
	if os.Geteuid() == 0 {
		return
	}
	require.NoError(t, os.Chmod(dir, 0o555))
	defer func() { require.NoError(t, os.Chmod(dir, 0o755)) }()

	require.NoError(t, fsys.(localFileSystem).writeAll(t, dir+"/sub/../fresh", "made"))

	assert.Equal(t, "made", readFile(t, dir+"/real/fresh"))
	assertNoTemporaryFile(t, dir+"/real")
}

// A file that the task may not write is refused, with the error that opening it for writing gives,
// and the file keeps its content and mode. Python raises PermissionError there ("== readonly write").
func TestFileBackendWriteRefusesAFileThatIsNotWritable(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root may write a read-only file, as in Python")
	}
	fsys, dir := localFS(t)
	writeFile(t, dir+"/ro", "old")
	require.NoError(t, os.Chmod(dir+"/ro", 0o444))
	require.NoError(t, os.Symlink(dir+"/ro", dir+"/link"))

	for _, name := range []string{"ro", "link"} {
		_, err := fsys.OpenWrite(t.Context(), dir+"/"+name)

		require.ErrorIs(t, err, fs.ErrPermission, name)
		assert.Equal(t, "old", readFile(t, dir+"/ro"), name)
	}
	info, err := os.Stat(dir + "/ro")
	require.NoError(t, err)
	assert.Equal(t, fs.FileMode(0o444), info.Mode().Perm())
	assertNoTemporaryFile(t, dir)
}

// The temporary name keeps a part of the name of the target, so that a long name does not make the
// temporary one too long for the disk, and the error of a directory that cannot be written names
// the target.
func TestFileBackendWriteOfAVeryLongNameAndOfADirectoryThatCannotBeWritten(t *testing.T) {
	fsys, dir := localFS(t)
	for _, name := range []string{
		strings.Repeat("a", 250),
		strings.Repeat("é", 120), // 240 bytes, cut inside no character
	} {
		w, err := fsys.OpenWrite(t.Context(), dir+"/"+name)
		require.NoError(t, err, "%d bytes", len(name))
		_, err = io.WriteString(w, "x")
		require.NoError(t, err)
		require.NoError(t, w.Close())
		assert.Equal(t, "x", readFile(t, dir+"/"+name))
	}
	assertNoTemporaryFile(t, dir)

	if os.Geteuid() == 0 {
		return
	}
	require.NoError(t, os.Mkdir(dir+"/locked", 0o555))
	_, err := fsys.OpenWrite(t.Context(), dir+"/locked/target.txt")
	var pathErr *fs.PathError
	require.ErrorAs(t, err, &pathErr)
	assert.Equal(t, dir+"/locked/target.txt", pathErr.Path, "the error names the target")
	assert.ErrorIs(t, err, fs.ErrPermission)
	require.NoError(t, os.Chmod(dir+"/locked", 0o755))
}

// readPipe reads what is in a pipe that was opened without blocking. Nothing is in it, and the read
// returns at once, when the write did not reach the pipe.
func readPipe(t *testing.T, reader *os.File) string {
	t.Helper()
	buf := make([]byte, 64)
	n, _ := reader.Read(buf)
	return string(buf[:n])
}

// A path that exists and is not a regular file, such as a named pipe or a device, is written in
// place, as Python opens it, and not replaced by a regular file. Such a write is not atomic: what was
// written stays when the task stops. The pipe has a reader, so the write cannot block, and a
// failure cannot hang the test.
func TestFileBackendWritesInPlaceToAFileThatIsNotRegular(t *testing.T) {
	fsys, dir := localFS(t)

	t.Run("a named pipe", func(t *testing.T) {
		pipe := dir + "/pipe"
		require.NoError(t, syscall.Mkfifo(pipe, 0o644))
		reader, err := os.OpenFile(pipe, os.O_RDONLY|syscall.O_NONBLOCK, 0)
		require.NoError(t, err)
		defer reader.Close()
		done := make(chan error, 1)

		go func() { done <- fsys.(localFileSystem).writeAll(t, pipe, "through the pipe") }()

		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(10 * time.Second):
			t.Fatal("the write to the pipe did not return")
		}
		assert.Equal(t, "through the pipe", readPipe(t, reader))
		info, err := os.Lstat(pipe)
		require.NoError(t, err)
		assert.NotZero(t, info.Mode()&fs.ModeNamedPipe, "the pipe was not replaced")
		assertNoTemporaryFile(t, dir)
	})

	t.Run("a device", func(t *testing.T) {
		require.NoError(t, fsys.(localFileSystem).writeAll(t, "/dev/null", "discarded"))

		info, err := os.Stat("/dev/null")
		require.NoError(t, err)
		assert.NotZero(t, info.Mode()&fs.ModeDevice, "the device was not replaced")
	})

	t.Run("a link to a device", func(t *testing.T) {
		require.NoError(t, os.Symlink("/dev/null", dir+"/null"))

		require.NoError(t, fsys.(localFileSystem).writeAll(t, dir+"/null", "discarded"))

		info, err := os.Lstat(dir + "/null")
		require.NoError(t, err)
		assert.NotZero(t, info.Mode()&fs.ModeSymlink)
		assertNoTemporaryFile(t, dir)
	})

	t.Run("an abort leaves what was written", func(t *testing.T) {
		pipe := dir + "/abortpipe"
		require.NoError(t, syscall.Mkfifo(pipe, 0o644))
		reader, err := os.OpenFile(pipe, os.O_RDONLY|syscall.O_NONBLOCK, 0)
		require.NoError(t, err)
		defer reader.Close()
		w, err := fsys.OpenWrite(t.Context(), pipe)
		require.NoError(t, err)
		_, err = io.WriteString(w, "partial")
		require.NoError(t, err)

		require.NoError(t, w.Abort())

		assert.Equal(t, "partial", readPipe(t, reader))
		assert.NoError(t, w.Abort(), "a second abort does nothing")
	})
}

// A list that meets a link that loops, or one that cannot be followed, lists it as the link that it
// is, and goes on with the entries after it.
func TestFileBackendListGoesOnAfterALinkThatCannotBeFollowed(t *testing.T) {
	fsys, dir := localFS(t)
	require.NoError(t, os.Symlink(dir+"/loop2", dir+"/a_loop1"))
	require.NoError(t, os.Symlink(dir+"/a_loop1", dir+"/loop2"))
	require.NoError(t, os.Symlink("a_loop1/x", dir+"/b_through_the_loop"))
	writeFile(t, dir+"/c_after.txt", "x")

	infos, err := list(t, fsys, dir)

	require.NoError(t, err)
	var names []string
	for _, info := range infos {
		names = append(names, filepath.Base(info.Path))
	}
	assert.Equal(t, []string{"a_loop1", "b_through_the_loop", "c_after.txt", "loop2"}, names)
}

// An entry that goes away while the list runs is left out, and the others are listed.
func TestFileBackendListLeavesOutAnEntryThatWentAway(t *testing.T) {
	fsys, dir := localFS(t)
	writeFile(t, dir+"/a", "x")
	writeFile(t, dir+"/b", "x")
	writeFile(t, dir+"/c", "x")

	var names []string
	for info, err := range fsys.List(t.Context(), dir) {
		require.NoError(t, err)
		names = append(names, filepath.Base(info.Path))
		if len(names) == 1 {
			require.NoError(t, os.Remove(dir+"/b"))
		}
	}

	assert.Equal(t, []string{"a", "c"}, names)
}

// A close that fails removes the temporary file and returns the error, whichever step failed.
func TestFileBackendCloseThatFailsRemovesTheTemporaryFile(t *testing.T) {
	steps := map[string]func(t *testing.T, dir string, w *atomicFile){
		"chmod": func(t *testing.T, _ string, w *atomicFile) { require.NoError(t, w.file.Close()) },
		"close": func(t *testing.T, _ string, w *atomicFile) { require.NoError(t, w.file.Close()) },
		"rename": func(t *testing.T, dir string, w *atomicFile) {
			// A directory now stands where the file is to go.
			require.NoError(t, os.MkdirAll(dir+"/target/full", 0o755))
		},
	}
	for name, sabotage := range steps {
		t.Run(name, func(t *testing.T) {
			fsys, dir := localFS(t)
			if name == "chmod" {
				writeFile(t, dir+"/target", "old") // a target that exists is given its mode back
			}
			w, err := fsys.OpenWrite(t.Context(), dir+"/target")
			require.NoError(t, err)
			sabotage(t, dir, w.(*atomicFile))

			err = w.Close()

			require.Error(t, err)
			// The error names the file that the author wrote, once, and not the temporary file.
			var linkErr *os.LinkError
			assert.False(t, errors.As(err, &linkErr), "a link error names two files")
			assert.Contains(t, err.Error(), dir+"/target")
			assert.NotContains(t, err.Error(), ".tmp")
			assert.Equal(t, 1, strings.Count(err.Error(), dir+"/target"), err.Error())
			assert.NoFileExists(t, w.(*atomicFile).file.Name(), "the temporary file is removed")
			assertNoTemporaryFile(t, dir)
			if name != "rename" {
				assert.ErrorIs(t, err, os.ErrClosed)
			}
			assert.NoError(t, w.Close(), "a second Close does nothing")
		})
	}
}

// Abort twice is no error. It returns the error of removing the temporary file, which says that
// the discard did not happen as it should.
func TestFileBackendAbortIsIdempotentAndReturnsItsError(t *testing.T) {
	fsys, dir := localFS(t)
	w, err := fsys.OpenWrite(t.Context(), dir+"/f")
	require.NoError(t, err)
	require.NoError(t, w.Abort())
	require.NoError(t, w.Abort(), "a second Abort does nothing")
	assertNoTemporaryFile(t, dir)

	w, err = fsys.OpenWrite(t.Context(), dir+"/g")
	require.NoError(t, err)
	require.NoError(t, os.Remove(w.(*atomicFile).file.Name()))

	assert.ErrorIs(t, w.Abort(), fs.ErrNotExist)
	assert.NoError(t, w.Abort())
}

// The context of a copy ends after the last byte was read and before the commit: nothing is
// committed, though every read succeeded.
func TestFileBackendCopyStoppedBeforeTheCommitCommitsNothing(t *testing.T) {
	fsys, dir := localFS(t)
	writeFile(t, dir+"/src.txt", "payload")
	writeFile(t, dir+"/dst.txt", "old")
	// Err is asked once before each of the two reads, the data and the end, and then before the commit.
	ctx := &stopsAfterErrCalls{Context: t.Context(), calls: 2}

	err := fsys.Copy(ctx, dir+"/src.txt", dir+"/dst.txt")

	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, "old", readFile(t, dir+"/dst.txt"))
	assertNoTemporaryFile(t, dir)
}

// stopsAfterErrCalls is a context whose Err is nil for the first calls and context.Canceled after.
type stopsAfterErrCalls struct {
	context.Context
	calls int
}

func (c *stopsAfterErrCalls) Err() error {
	if c.calls > 0 {
		c.calls--
		return nil
	}
	return context.Canceled
}

// A write that fails names the file that the author wrote, as the commit does, and not the
// temporary file.
func TestFileBackendFailedWriteNamesThePathOfTheAuthor(t *testing.T) {
	fsys, dir := localFS(t)
	w, err := fsys.OpenWrite(t.Context(), dir+"/target")
	require.NoError(t, err)
	require.NoError(t, w.(*atomicFile).file.Close())

	_, err = w.Write([]byte("x"))

	require.ErrorIs(t, err, os.ErrClosed)
	assert.Contains(t, err.Error(), dir+"/target")
	assert.NotContains(t, err.Error(), ".tmp")
	assert.Equal(t, err, w.Close(), "Close returns the error of the write")
}
