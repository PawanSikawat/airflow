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
	"iter"
	"slices"
	"strings"
	"sync"
	"time"
)

// ErrNoStorageBackend is wrapped by the error that a read or a write of an [ObjectStoragePathRef]
// returns when no storage backend serves the scheme of the path. Test for it with errors.Is.
var ErrNoStorageBackend = errors.New("airflow: no storage backend for scheme")

// FileInfo describes one object or directory.
type FileInfo struct {
	// Path is the path as the storage names it: container/key, with no scheme and no connection,
	// and with no slash at the end of a directory. The root of a container is container/.
	Path string
	// Size is the length of an object in bytes. It is 0 for a directory.
	Size int64
	// IsDir is true for a directory, which an object store may keep as a marker object.
	IsDir bool
	// ModTime is the last time the object changed, or the zero time when the storage has none.
	ModTime time.Time
}

// fileSystem is what a storageBackend returns for one connection. Every path is container/key, as
// in fsspec, built by [ObjectStoragePathRef.fsPath].
type fileSystem interface {
	Stat(ctx context.Context, path string) (FileInfo, error)
	Exists(ctx context.Context, path string) (bool, error)
	// List returns the direct children of the directory at path, and never the directory itself.
	List(ctx context.Context, path string) iter.Seq2[FileInfo, error]
	OpenRead(ctx context.Context, path string) (io.ReadCloser, error)
	// OpenWrite returns a writer that commits the object when it is closed. A failed or stopped
	// transfer calls Abort in place of Close, so that nothing is committed.
	OpenWrite(ctx context.Context, path string) (storageWriter, error)
	Delete(ctx context.Context, path string, recursive bool) error
	Mkdir(ctx context.Context, path string, existOK bool) error
	Copy(ctx context.Context, src, dst string) error
	Move(ctx context.Context, src, dst string) error
}

// storageWriter is what a fileSystem writes an object through. Close commits the object, and Abort
// discards what was written and commits nothing. A backend whose store cannot discard a write
// leaves the object as the failed write left it, and says so in its own documentation.
type storageWriter interface {
	io.WriteCloser
	Abort() error
}

// storageBackend serves one storage service. Schemes lists its aliases, such as s3, s3a and s3n.
type storageBackend interface {
	Schemes() []string
	FileSystem(actx Context, connID string, storageOptions map[string]any) (fileSystem, error)
}

// registeredBackend is a backend as the registry holds it. The schemes of one backend share one
// registeredBackend, which is how a copy tells that the two ends of it have the same backend: s3
// and s3a do, and s3 and gs do not.
type registeredBackend struct{ storageBackend }

// connectionless is implemented by a backend that gives every connection the same storage, as the
// file backend does. A copy then treats two paths with different connections as one store.
type connectionless interface{ IgnoresConnID() bool }

// ignoresConnID reports whether the backend serves the same objects whatever the connection.
func (r *registeredBackend) ignoresConnID() bool {
	c, ok := r.storageBackend.(connectionless)
	return ok && c.IgnoresConnID()
}

// storageRegistry maps a scheme to the backend that serves it.
type storageRegistry struct {
	mu       sync.RWMutex
	backends map[string]*registeredBackend
}

// storageBackends holds the backends of this build. Only the file backend is in it, because a
// backend outside this package cannot register.
var storageBackends = newStorageRegistry(fileBackend{})

func newStorageRegistry(backends ...storageBackend) *storageRegistry {
	r := &storageRegistry{backends: map[string]*registeredBackend{}}
	for _, backend := range backends {
		r.register(backend)
	}
	return r
}

// register adds backend under each of its schemes. It panics on a backend with no scheme and on a
// scheme that another backend serves, because which one wins would depend on the order of
// registration.
func (r *storageRegistry) register(backend storageBackend) {
	schemes := slices.Clone(backend.Schemes())
	if len(schemes) == 0 {
		panic(fmt.Sprintf("airflow: the storage backend %T serves no scheme", backend))
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, scheme := range schemes {
		schemes[i] = strings.ToLower(scheme)
		if existing, taken := r.backends[schemes[i]]; taken {
			panic(fmt.Sprintf(
				"airflow: the storage scheme %q of %T is already served by %T",
				schemes[i], backend, existing.storageBackend))
		}
	}
	registered := &registeredBackend{backend}
	for _, scheme := range schemes {
		r.backends[scheme] = registered
	}
}

// lookup returns the backend that serves scheme, or an error that wraps [ErrNoStorageBackend].
func (r *storageRegistry) lookup(scheme string) (*registeredBackend, error) {
	r.mu.RLock()
	backend, found := r.backends[scheme]
	r.mu.RUnlock()
	if !found {
		return nil, fmt.Errorf(
			"%w %q: this SDK build serves only the file and local schemes",
			ErrNoStorageBackend,
			scheme,
		)
	}
	return backend, nil
}

// fsPath is the string that the file system of p takes: the container, a slash and the key, with
// the slashes at its start as they are and none at its end. It is how Python builds a path's
// .path, so the root of a container is "bucket/", the key of s3://bucket//x is "bucket//x", and a
// file path /tmp/x is "/tmp/x".
func (p *ObjectStoragePathRef) fsPath() string {
	return p.container + "/" + strings.TrimRight(p.key, "/")
}

// registration returns the backend that serves p. A path written without a scheme is a file.
func (p *ObjectStoragePathRef) registration() (*registeredBackend, error) {
	if !p.valid {
		return nil, errors.New(zeroObjectStoragePath)
	}
	scheme := p.protocol
	if scheme == "" {
		scheme = "file"
	}
	return storageBackends.lookup(scheme)
}

// fileSystem returns the file system that serves p, for its connection and its storage options.
func (p *ObjectStoragePathRef) fileSystem(actx Context) (fileSystem, error) {
	backend, err := p.registration()
	if err != nil {
		return nil, err
	}
	return backend.FileSystem(actx, p.connID, p.StorageOptions())
}

// ctxReader reads from r until ctx is done, and then returns the error of ctx. It is how a
// transfer stops when the task is stopped: the stream is checked before each read.
type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c ctxReader) Read(b []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(b)
}
