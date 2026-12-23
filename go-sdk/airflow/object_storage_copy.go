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
	"io"
)

// CopyTo copies the object at the path to dst, which is the exact path of the copy: a path with a
// slash at the end names no directory to copy into. It replaces an object that is at dst, and
// leaves the source as it is. Only an object is copied, and what a store does with a directory is
// its own error.
//
// When both paths have the same storage backend and the same connection, the backend copies the
// object itself, as the file backend does between a file and local path. Otherwise the bytes are
// streamed through the task, in 1 MiB chunks with a check for a stopped task before each, and a
// copy that fails or is stopped commits nothing, except onto a target that OpenWrite writes in
// place.
//
// A copy or a move of an object onto itself is refused and changes nothing, unless the source is
// not there, which is the error of a missing object, as in Python. Python's copy raises
// SameFileError there, except between two paths with no scheme under different connections, which
// it copies onto themselves. Its move on the disk goes through shutil.move, which does nothing for
// the same path or for a hard link, replaces a symbolic link with the moved file, raises
// SameFileError between a bare path and a file URL and between two file URLs with different
// connections, and between two bare paths with different connections succeeds and deletes the file.
// This SDK refuses the copy and the move in all of these, because a move that streamed the file
// onto itself and then deleted the source would lose it. The two paths are one object when they are
// the same path under one connection, when they are two names of one file, such as a link, and, for
// a backend that gives every connection the same objects, as the file backend does, when they are
// the same path under any two connections. No connection and an empty connection ID are one
// connection. A backend that gives each connection its own storage has two objects there, and the
// bytes are streamed from one to the other. Storage options are not compared, as in Python's
// samestore: two paths that differ only in their options are one object.
//
// It panics if dst is nil.
func (p *ObjectStoragePathRef) CopyTo(actx Context, dst *ObjectStoragePathRef) error {
	if dst == nil {
		panic("airflow.ObjectStoragePathRef.CopyTo: the destination is nil")
	}
	return p.transfer(actx, dst, false)
}

// MoveTo moves the object at the path to dst, as [ObjectStoragePathRef.CopyTo] copies it, and
// refuses a move onto the same object as it refuses a copy, where Python's move on the disk does
// nothing, replaces a link, raises SameFileError, or between two bare paths with different
// connections deletes the file. A move between two stores deletes the source only after the
// destination is committed, so a failure leaves the source. If the delete itself fails, the object
// is at both paths and the error says why. It panics if dst is nil.
func (p *ObjectStoragePathRef) MoveTo(actx Context, dst *ObjectStoragePathRef) error {
	if dst == nil {
		panic("airflow.ObjectStoragePathRef.MoveTo: the destination is nil")
	}
	return p.transfer(actx, dst, true)
}

func (p *ObjectStoragePathRef) transfer(actx Context, dst *ObjectStoragePathRef, move bool) error {
	if err := actx.Err(); err != nil {
		return err
	}
	srcBackend, err := p.registration()
	if err != nil {
		return err
	}
	dstBackend, err := dst.registration()
	if err != nil {
		return err
	}
	srcFS, err := p.fileSystem(actx)
	if err != nil {
		return err
	}
	// The destination file system is built before the branch is chosen, so that a storage option
	// that its backend refuses fails a copy by the backend as it fails a stream.
	dstFS, err := dst.fileSystem(actx)
	if err != nil {
		return err
	}
	sameConnection := p.connID == dst.connID || srcBackend.ignoresConnID()
	if srcBackend == dstBackend && sameConnection && sameObject(srcFS, p.fsPath(), dst.fsPath()) {
		// A source that is not there is not found, as in Python, where the missing file comes
		// before the same one.
		if _, err := srcFS.Stat(actx, p.fsPath()); err != nil {
			return err
		}
		verb := map[bool]string{false: "copy", true: "move"}[move]
		return fmt.Errorf(
			"airflow: cannot %s %s to %s: the source and the destination are the same object",
			verb, p, dst)
	}
	if srcBackend == dstBackend && p.connID == dst.connID {
		if move {
			return srcFS.Move(actx, p.fsPath(), dst.fsPath())
		}
		return srcFS.Copy(actx, p.fsPath(), dst.fsPath())
	}
	if err := streamObject(actx, srcFS, p.fsPath(), dstFS, dst.fsPath()); err != nil {
		return err
	}
	if move {
		return srcFS.Delete(actx, p.fsPath(), false)
	}
	return nil
}

// sameObject reports whether two paths of one file system name one object. Equal paths do, and a
// file system that can tell that two names reach one object, as links do, says so.
func sameObject(fsys fileSystem, src, dst string) bool {
	if src == dst {
		return true
	}
	if same, ok := fsys.(interface{ SameObject(src, dst string) bool }); ok {
		return same.SameObject(src, dst)
	}
	return false
}

// streamObject copies an object between two file systems through the task. Both streams are
// closed on every path, and the destination is committed only if every byte arrived. The writer
// checks for a stopped task before each chunk.
func streamObject(actx Context, srcFS fileSystem, src string, dstFS fileSystem, dst string) error {
	r, err := srcFS.OpenRead(actx, src)
	if err != nil {
		return err
	}
	defer r.Close()
	w, err := dstFS.OpenWrite(actx, dst)
	if err != nil {
		return err
	}
	guarded := &guardedWriter{ctx: actx, w: w}
	// The reader is wrapped so that the copy uses its buffer, of one chunk, and not the faster path
	// of a reader that writes itself, which moves 32 KiB at a time.
	buf := make([]byte, transferChunk)
	if _, err := io.CopyBuffer(guarded, ctxReader{ctx: actx, r: r}, buf); err != nil {
		guarded.failed = err
		_ = guarded.Close()
		return err
	}
	return guarded.Close()
}
