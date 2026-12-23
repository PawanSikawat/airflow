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
	"fmt"
	"io"
	"io/fs"
	"iter"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"unicode/utf8"
)

// fileBackend serves the file and local schemes from the disk of the machine that runs the task,
// as the file and local file systems of Python's ObjectStoragePath do. It is built in and needs
// no connection.
type fileBackend struct{}

func (fileBackend) Schemes() []string { return []string{"file", "local"} }

// IgnoresConnID is true: the disk is the same whatever the connection of the path.
func (fileBackend) IgnoresConnID() bool { return true }

// FileSystem ignores the connection, as Python's does. It refuses a storage option, because
// Python forwards them to fsspec's LocalFileSystem and this backend cannot honour them.
func (fileBackend) FileSystem(
	_ Context,
	_ string,
	storageOptions map[string]any,
) (fileSystem, error) {
	if len(storageOptions) > 0 {
		names := slices.Sorted(maps.Keys(storageOptions))
		return nil, fmt.Errorf(
			"airflow: the file storage backend takes no storage options, but the path has %q",
			names[0])
	}
	return localFileSystem{}, nil
}

// localFileSystem is the fileSystem of the disk. A path is the absolute path of the file.
type localFileSystem struct{}

// renameFile is os.Rename, which a test replaces to model a move between two disks.
var renameFile = os.Rename

// newFileMode is the mode of a file that a write creates, before the umask. A write to a file
// that exists keeps the permission bits of that file, and not its setuid, setgid and sticky bits.
const newFileMode = 0o666

func (localFileSystem) Stat(_ context.Context, path string) (FileInfo, error) {
	info, err := os.Stat(path)
	if err != nil {
		return FileInfo{}, err
	}
	return fileInfoOf(path, info), nil
}

func fileInfoOf(path string, info fs.FileInfo) FileInfo {
	out := FileInfo{Path: path, IsDir: info.IsDir(), ModTime: info.ModTime()}
	if !out.IsDir {
		out.Size = info.Size()
	}
	if path != "/" {
		out.Path = strings.TrimRight(path, "/")
	}
	return out
}

// SameObject reports whether two paths are one file, which a link or a hard link makes of two names.
func (localFileSystem) SameObject(src, dst string) bool {
	srcInfo, srcErr := os.Stat(src)
	dstInfo, dstErr := os.Stat(dst)
	return srcErr == nil && dstErr == nil && os.SameFile(srcInfo, dstInfo)
}

// Exists is false for a path that is not there, and for any other failure of the disk to look the
// path up, as Python's exists is for every OSError: one below a file, one that the task may not look
// up, one that loops through links, a name that is too long, an I/O error. Stat says why.
func (l localFileSystem) Exists(ctx context.Context, path string) (bool, error) {
	_, err := l.Stat(ctx, path)
	return err == nil, nil
}

func (localFileSystem) List(_ context.Context, path string) iter.Seq2[FileInfo, error] {
	return func(yield func(FileInfo, error) bool) {
		entries, err := os.ReadDir(path)
		if err != nil {
			yield(FileInfo{}, err)
			return
		}
		for _, entry := range entries {
			child := strings.TrimRight(path, "/") + "/" + entry.Name()
			// A link reads as what it points at, as fsspec's info does.
			info, err := os.Stat(child)
			isLink := entry.Type()&fs.ModeSymlink != 0
			if isLink && err != nil || errors.Is(err, fs.ErrNotExist) {
				// A link to nothing, or one that loops or cannot be followed, is listed as the link
				// that it is, so that it does not hide the entries after it. An entry that went
				// away is left out.
				if info, err = entry.Info(); errors.Is(err, fs.ErrNotExist) {
					continue
				}
			}
			if err != nil {
				if !yield(FileInfo{}, err) {
					return
				}
				continue
			}
			if !yield(fileInfoOf(child, info), nil) {
				return
			}
		}
	}
}

func (localFileSystem) OpenRead(_ context.Context, path string) (io.ReadCloser, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	if info, err := file.Stat(); err == nil && info.IsDir() {
		_ = file.Close()
		return nil, &fs.PathError{Op: "open", Path: path, Err: syscall.EISDIR}
	}
	return file, nil
}

// maxLinks is how many symbolic links a write follows before it gives up, as the kernel does.
const maxLinks = 255

// maxTempBase is how much of the name of the target a temporary name keeps, in bytes. A name of
// more than 255 bytes is refused by the disk, and the temporary name adds a dot, a number and a
// suffix to the name of the target.
const maxTempBase = 64

// OpenWrite writes through a symbolic link, as opening a file for writing does, and refuses a file
// that the task may not write, with the error that opening it gives. The new content replaces the
// file when the writer is closed. A file that exists and is not a regular file, such as a named
// pipe or a device, is written in place, as Python opens it, and that write is not atomic. Because the
// new content replaces the file, another hard link to the target keeps the old content, where Python
// writes in place and every name sees the new content.
func (localFileSystem) OpenWrite(_ context.Context, path string) (storageWriter, error) {
	target, err := followLinks(path)
	if err != nil {
		return nil, err
	}
	// mode is nil for a file that is new, which keeps the mode that creating a file gives it.
	var mode *fs.FileMode
	if info, err := os.Stat(target); err == nil {
		if info.IsDir() {
			return nil, &fs.PathError{Op: "open", Path: path, Err: syscall.EISDIR}
		}
		if !info.Mode().IsRegular() {
			// Replacing a pipe or a device with a regular file would not write to it.
			file, err := os.OpenFile(target, os.O_WRONLY, 0)
			if err != nil {
				return nil, namedAs(err, path)
			}
			return &inPlaceFile{file}, nil
		}
		// Opening for writing, without truncating, refuses what the task may not write and leaves the
		// file as it is. The rename below would replace such a file, which a write must not do.
		probe, err := os.OpenFile(target, os.O_WRONLY, 0)
		if err != nil {
			return nil, namedAs(err, path)
		}
		_ = probe.Close()
		perm := info.Mode().Perm()
		mode = &perm
	}
	dir, base := splitPath(target)
	temp, err := createTemp(dir, base)
	if err != nil {
		// The error names the file that the task writes, and not the temporary file.
		return nil, namedAs(err, path)
	}
	return &atomicFile{file: temp, target: target, written: path, mode: mode}, nil
}

// namedAs returns err with the path that the author wrote, when it names another file: the one that
// a link points at, or the temporary file.
func namedAs(err error, path string) error {
	var pathErr *fs.PathError
	if errors.As(err, &pathErr) {
		return &fs.PathError{Op: "open", Path: path, Err: pathErr.Err}
	}
	return err
}

// namedForTheAuthor returns err as a failure of the operation on the path that the author wrote, in
// place of the temporary file, which the author never named, and in place of the two files of a
// rename. The operation stays, and so does the error under it.
func namedForTheAuthor(err error, path string) error {
	var pathErr *fs.PathError
	var linkErr *os.LinkError
	switch {
	case errors.As(err, &linkErr):
		return &fs.PathError{Op: linkErr.Op, Path: path, Err: linkErr.Err}
	case errors.As(err, &pathErr):
		return &fs.PathError{Op: pathErr.Op, Path: path, Err: pathErr.Err}
	}
	return err
}

// splitPath splits path at its last slash, by its text. The disk resolves ".." after a link to a
// directory as the parent of the directory that the link points at, so the text of the path is
// never cleaned: dir/link/../x has to be handed to the disk as it is.
func splitPath(path string) (dir, base string) {
	slash := strings.LastIndex(path, "/")
	switch {
	case slash < 0:
		return ".", path
	case slash == 0:
		return "/", path[1:]
	}
	return path[:slash], path[slash+1:]
}

// followLinks returns the file that a write to path reaches: path itself, or what a chain of
// symbolic links at its end points to, which may not exist. A link that loops fails with the path
// that the author wrote.
func followLinks(path string) (string, error) {
	written := path
	for range maxLinks {
		info, err := os.Lstat(path)
		if err != nil || info.Mode()&fs.ModeSymlink == 0 {
			return path, nil
		}
		to, err := os.Readlink(path)
		if err != nil {
			return "", err
		}
		if !filepath.IsAbs(to) {
			dir, _ := splitPath(path)
			to = strings.TrimRight(dir, "/") + "/" + to
		}
		path = to
	}
	return "", &fs.PathError{Op: "open", Path: written, Err: syscall.ELOOP}
}

// createTemp creates a file next to the one it will replace, in the mode that creating a file
// gives it, which the umask limits. The name keeps the start of the name of the target, cut at a
// character, so that it is never too long.
func createTemp(dir, base string) (*os.File, error) {
	if len(base) > maxTempBase {
		cut := maxTempBase
		for cut > 0 && !utf8.RuneStart(base[cut]) {
			cut--
		}
		base = base[:cut]
	}
	for {
		name := strings.TrimRight(dir, "/") + fmt.Sprintf("/.%s.%d.tmp", base, rand.Uint64())
		file, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, newFileMode)
		if !errors.Is(err, fs.ErrExist) {
			return file, err
		}
	}
}

// inPlaceFile writes to a file that is not a regular file, such as a named pipe or a device, which
// a temporary file cannot stand in for. What was written stays, whether it is closed or aborted.
type inPlaceFile struct{ file *os.File }

func (f *inPlaceFile) Write(b []byte) (int, error) { return f.file.Write(b) }

func (f *inPlaceFile) Close() error { return f.file.Close() }

// Abort closes the file, and cannot take back what was written.
func (f *inPlaceFile) Abort() error {
	if err := f.file.Close(); !errors.Is(err, os.ErrClosed) {
		return err
	}
	return nil
}

// atomicFile writes to a temporary file next to its target and renames it over the target when it
// is closed, so a reader sees the old content or the new, and a write that fails or is aborted
// leaves the target as it was.
type atomicFile struct {
	file   *os.File
	target string
	// written is the path that the author wrote, which the errors of a write name.
	written string
	// mode is the mode of the file that is replaced, or nil when there is none.
	mode *fs.FileMode
	// failed is the first error of a write, which stops Close from committing.
	failed error
	closed bool
}

func (a *atomicFile) Write(b []byte) (int, error) {
	n, err := a.file.Write(b)
	if err != nil {
		err = namedForTheAuthor(err, a.written)
		if a.failed == nil {
			a.failed = err
		}
	}
	return n, err
}

// Close commits the file, unless a write failed or the file was aborted. The error of a failed
// write is the one that Close returns.
func (a *atomicFile) Close() error {
	if a.closed {
		return nil
	}
	if a.failed != nil {
		_ = a.Abort()
		return a.failed
	}
	a.closed = true
	var err error
	if a.mode != nil {
		err = a.file.Chmod(*a.mode)
	}
	if closeErr := a.file.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(a.file.Name(), a.target)
	}
	if err != nil {
		_ = os.Remove(a.file.Name())
		err = namedForTheAuthor(err, a.written)
	}
	return err
}

// Abort discards what was written and leaves the target as it was.
func (a *atomicFile) Abort() error {
	if a.closed {
		return nil
	}
	a.closed = true
	err := a.file.Close()
	if removeErr := os.Remove(a.file.Name()); err == nil {
		err = removeErr
	}
	return err
}

func (localFileSystem) Delete(_ context.Context, path string, recursive bool) error {
	if _, err := os.Lstat(path); err != nil {
		return err
	}
	if recursive {
		return os.RemoveAll(path)
	}
	return os.Remove(path)
}

func (l localFileSystem) Mkdir(ctx context.Context, path string, existOK bool) error {
	info, err := l.Stat(ctx, path)
	switch {
	case err == nil && info.IsDir && existOK:
		return nil
	case err == nil:
		return &fs.PathError{Op: "mkdir", Path: path, Err: fs.ErrExist}
	case !errors.Is(err, fs.ErrNotExist):
		return err
	}
	return os.MkdirAll(path, 0o777)
}

func (l localFileSystem) Copy(ctx context.Context, src, dst string) error {
	if err := l.mustBeAFile(ctx, "copy", src); err != nil {
		return err
	}
	in, err := l.OpenRead(ctx, src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := l.OpenWrite(ctx, dst)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, ctxReader{ctx: ctx, r: in}); err != nil {
		_ = out.Abort()
		return err
	}
	// The task may have been stopped after the last read, and then nothing is committed.
	if err := ctx.Err(); err != nil {
		_ = out.Abort()
		return err
	}
	return out.Close()
}

// Move renames the file, and copies it and removes the original when the two are on different
// disks.
func (l localFileSystem) Move(ctx context.Context, src, dst string) error {
	if err := l.mustBeAFile(ctx, "move", src); err != nil {
		return err
	}
	err := renameFile(src, dst)
	if !errors.Is(err, syscall.EXDEV) {
		return err
	}
	if err := l.Copy(ctx, src, dst); err != nil {
		return err
	}
	return os.Remove(src)
}

// mustBeAFile refuses a missing path with the error that Stat gives, and a directory, which the
// file backend does not copy or move.
func (l localFileSystem) mustBeAFile(ctx context.Context, verb, path string) error {
	info, err := l.Stat(ctx, path)
	if err != nil {
		return err
	}
	if info.IsDir {
		return fmt.Errorf(
			"airflow: cannot %s %s: it is a directory, and the file storage backend takes files only",
			verb,
			path,
		)
	}
	return nil
}
