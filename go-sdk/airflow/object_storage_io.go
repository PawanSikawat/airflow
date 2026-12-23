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
	"strings"
)

// transferChunk is how much of a stream moves between two checks for a stopped task.
const transferChunk = 1 << 20

// Every method below takes the Context of the task: it is the context of each call to the
// storage, and a transfer stops with its error once the task is stopped, so that a killed task
// does not keep writing. A failure of the storage comes back as the backend gave it, and the
// errors of a missing object, an object that exists and a denied access wrap [fs.ErrNotExist],
// [fs.ErrExist] and [fs.ErrPermission].

// open returns the file system of p, unless the task was stopped.
func (p *ObjectStoragePathRef) open(actx Context) (fileSystem, error) {
	if err := actx.Err(); err != nil {
		return nil, err
	}
	return p.fileSystem(actx)
}

// Exists reports whether an object or a directory is at the path. A path that is not there is
// false and no error. On the file backend so is a path that the disk cannot look up for any other
// reason, as in Python, whose exists is false for every OSError: a name that is too long, one below
// a file, one that loops through links, a directory that the task may not search, an I/O error.
// [ObjectStoragePathRef.Stat] and the reads say why.
func (p *ObjectStoragePathRef) Exists(actx Context) (bool, error) {
	fsys, err := p.open(actx)
	if err != nil {
		return false, err
	}
	ok, err := fsys.Exists(actx, p.fsPath())
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return ok, err
}

// Stat describes the object or the directory at the path. A path that is not there is an error
// that wraps [fs.ErrNotExist]. A path below a file, such as /tmp/file/x, is not there either, but
// the disk answers it with ENOTDIR, as Python's NotADirectoryError says, and that error does not
// wrap [fs.ErrNotExist]. [ObjectStoragePathRef.Exists] is false for it, and OpenRead and Remove
// give the same error as Stat.
func (p *ObjectStoragePathRef) Stat(actx Context) (FileInfo, error) {
	fsys, err := p.open(actx)
	if err != nil {
		return FileInfo{}, err
	}
	return fsys.Stat(actx, p.fsPath())
}

// List yields the direct children of the directory at the path, as paths on the same connection
// with the same storage options. It never yields the directory itself, and a directory marker is
// one child. A failure is yielded as an error with a nil path, and ends the list, as does a task
// that is stopped. A child whose name a path cannot hold, which is a tab, a carriage return or a
// line feed, and on a store a "?" or a "#", fails the list after the children before it. The error
// names the child, and wraps the error that [ObjectStoragePathRef.Join] gives for it.
func (p *ObjectStoragePathRef) List(actx Context) iter.Seq2[*ObjectStoragePathRef, error] {
	return func(yield func(*ObjectStoragePathRef, error) bool) {
		fsys, err := p.open(actx)
		if err != nil {
			yield(nil, err)
			return
		}
		for info, err := range fsys.List(actx, p.fsPath()) {
			if err == nil {
				err = actx.Err()
			}
			if err != nil {
				yield(nil, err)
				return
			}
			child, err := p.child(lastSegment(info.Path))
			if err != nil {
				yield(nil, err)
				return
			}
			if !yield(child, nil) {
				return
			}
		}
	}
}

// childNameError is the error of a child whose name a path cannot hold. Unwrap gives the error of
// Join, which says why.
type childNameError struct {
	message string
	cause   error
}

func (e *childNameError) Error() string { return e.message }

func (e *childNameError) Unwrap() error { return e.cause }

// child returns the path of the child of p with this name, or an error that names the child.
func (p *ObjectStoragePathRef) child(name string) (*ObjectStoragePathRef, error) {
	child, err := p.join([]string{name})
	if err != nil {
		return nil, &childNameError{
			message: fmt.Sprintf("airflow.ObjectStoragePathRef.List: %q has a child named %q, "+
				"which a path cannot hold", p.String(), name),
			cause: err,
		}
	}
	return child, nil
}

// lastSegment is the part of a path after its last slash, ignoring a slash at the end.
func lastSegment(path string) string {
	path = strings.TrimRight(path, "/")
	return path[strings.LastIndex(path, "/")+1:]
}

// OpenRead returns a reader of the object at the path. The caller closes it. A read fails with
// the error of actx once the task is stopped.
func (p *ObjectStoragePathRef) OpenRead(actx Context) (io.ReadCloser, error) {
	fsys, err := p.open(actx)
	if err != nil {
		return nil, err
	}
	r, err := fsys.OpenRead(actx, p.fsPath())
	if err != nil {
		return nil, err
	}
	return guardedReader{Reader: ctxReader{ctx: actx, r: r}, closer: r}, nil
}

// guardedReader reads through a ctxReader and closes the reader under it.
type guardedReader struct {
	io.Reader
	closer io.Closer
}

func (g guardedReader) Close() error { return g.closer.Close() }

// OpenWrite returns a writer for the object at the path. The object is committed when the writer
// is closed, and a write of the same path replaces it. The caller closes it.
//
// A write that fails, and a task that is stopped before Close, commit nothing: Close then returns
// the error, and the object is as it was. The one exception is a file path whose target exists and
// is not a regular file, such as a named pipe, which is written in place and keeps what was
// written. A write moves in chunks of 1 MiB, with a check for a stopped task before each.
//
// The writer is not buffered: wrap it in a bufio.Writer for many small writes, and check the error
// of its Flush, because a bufio.Writer that holds data back, or whose error the caller drops, can let
// a task succeed with a partial object. A writer that failed keeps returning the error of the write,
// and Close discards the write and returns that error too, so a body that dropped the error of a
// write still sees it from Close. A second Close does nothing.
func (p *ObjectStoragePathRef) OpenWrite(actx Context) (io.WriteCloser, error) {
	fsys, err := p.open(actx)
	if err != nil {
		return nil, err
	}
	w, err := fsys.OpenWrite(actx, p.fsPath())
	if err != nil {
		return nil, err
	}
	return &guardedWriter{ctx: actx, w: w}, nil
}

// guardedWriter writes in chunks, and commits only if no write failed and the task was not
// stopped.
type guardedWriter struct {
	ctx    context.Context
	w      storageWriter
	failed error
	closed bool
}

func (g *guardedWriter) Write(b []byte) (int, error) {
	if g.failed != nil {
		return 0, g.failed
	}
	written := 0
	for len(b) > 0 {
		if err := g.ctx.Err(); err != nil {
			g.failed = err
			return written, err
		}
		n, err := g.w.Write(b[:min(len(b), transferChunk)])
		written += n
		if err != nil {
			g.failed = err
			return written, err
		}
		b = b[n:]
	}
	return written, nil
}

func (g *guardedWriter) Close() error {
	if g.closed {
		return nil
	}
	g.closed = true
	if g.failed == nil {
		g.failed = g.ctx.Err()
	}
	if g.failed == nil {
		return g.w.Close()
	}
	_ = g.w.Abort()
	return g.failed
}

// ReadBytes returns the whole object at the path. An empty object is an empty slice.
func (p *ObjectStoragePathRef) ReadBytes(actx Context) ([]byte, error) {
	r, err := p.OpenRead(actx)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	return io.ReadAll(r)
}

// WriteBytes writes b as the whole object at the path, replacing one that is there. Nothing is
// committed when it fails, with the exception that OpenWrite names.
func (p *ObjectStoragePathRef) WriteBytes(actx Context, b []byte) error {
	w, err := p.OpenWrite(actx)
	if err != nil {
		return err
	}
	if _, err := w.Write(b); err != nil {
		_ = w.Close()
		return err
	}
	return w.Close()
}

// Mkdir makes the directory at the path, and the directories above it. The root of a container
// exists, so it is made with existOK and refused without. With existOK false an existing path
// is an error that wraps [fs.ErrExist].
func (p *ObjectStoragePathRef) Mkdir(actx Context, existOK bool) error {
	fsys, err := p.open(actx)
	if err != nil {
		return err
	}
	return fsys.Mkdir(actx, p.fsPath(), existOK)
}

// Remove deletes the object or the directory at the path. A directory with children is deleted
// only with recursive, and a path that is not there is an error that wraps [fs.ErrNotExist].
func (p *ObjectStoragePathRef) Remove(actx Context, recursive bool) error {
	fsys, err := p.open(actx)
	if err != nil {
		return err
	}
	return fsys.Delete(actx, p.fsPath(), recursive)
}
