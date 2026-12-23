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
	"fmt"
	"io"
	"io/fs"
	"iter"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// remove takes the schemes of a test backend out of r again.
func (r *storageRegistry) remove(schemes ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, scheme := range schemes {
		delete(r.backends, scheme)
	}
}

// fakeOrder is the calls of every fake store, in the order they were made.
var (
	fakeOrderMu sync.Mutex
	fakeOrder   []string
)

func fakeOrdered() []string {
	fakeOrderMu.Lock()
	defer fakeOrderMu.Unlock()
	return slices.Clone(fakeOrder)
}

// fakeStore is an object store in memory: a backend for a scheme that no real one serves, so the
// tests of the path methods and of copy and move across stores run the code of production.
type fakeStore struct {
	schemes []string

	mu sync.Mutex
	// objects maps a path, as the file system takes it, to its content. A directory is a key with
	// a nil value, as an object store keeps a directory marker.
	objects map[string][]byte
	calls   []string
	// connIDs and options are what each FileSystem call got.
	connIDs []string
	options []map[string]any
	// failOn maps a call, as "op path", to the error that it returns.
	failOn map[string]error
	// readers and closedReaders count the readers that were opened and closed.
	readers, closedReaders int
	// readErr ends every reader after its first byte with this error, as a broken connection does.
	readErr error
	// beforeWrite runs for every Write of a writer, with the chunk written, and its error fails it.
	beforeWrite func(chunk []byte) error
	// sameConnection makes the store give every connection the same objects, as the file backend does.
	sameConnection bool
}

// newFakeStore registers a fake object store for scheme in the registry of the build, and takes it
// out when the test ends.
func newFakeStore(t *testing.T, schemes ...string) *fakeStore {
	t.Helper()
	store := &fakeStore{schemes: schemes, objects: map[string][]byte{}, failOn: map[string]error{}}
	storageBackends.register(store)
	fakeOrderMu.Lock()
	fakeOrder = nil
	fakeOrderMu.Unlock()
	t.Cleanup(func() { storageBackends.remove(schemes...) })
	return store
}

func (s *fakeStore) Schemes() []string { return s.schemes }

func (s *fakeStore) IgnoresConnID() bool { return s.sameConnection }

func (s *fakeStore) FileSystem(
	_ Context,
	connID string,
	storageOptions map[string]any,
) (fileSystem, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.connIDs = append(s.connIDs, connID)
	s.options = append(s.options, storageOptions)
	return &fakeFileSystem{store: s, connID: connID}, nil
}

func (s *fakeStore) put(path, content string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[path] = []byte(content)
}

func (s *fakeStore) get(path string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	content, found := s.objects[path]
	return string(content), found
}

func (s *fakeStore) recorded() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.calls)
}

// fakeFileSystem is the fileSystem of one connection of a fakeStore.
type fakeFileSystem struct {
	store  *fakeStore
	connID string
}

// begin records a call, and returns the error that the test set for it.
func (f *fakeFileSystem) begin(op, path string) error {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	call := op + " " + path
	f.store.calls = append(f.store.calls, call)
	fakeOrderMu.Lock()
	fakeOrder = append(fakeOrder, f.store.schemes[0]+": "+call)
	fakeOrderMu.Unlock()
	return f.store.failOn[call]
}

var errNotFound = fmt.Errorf("fake store: %w", fs.ErrNotExist)

func (f *fakeFileSystem) Stat(_ context.Context, path string) (FileInfo, error) {
	if err := f.begin("stat", path); err != nil {
		return FileInfo{}, err
	}
	return f.info(path)
}

func (f *fakeFileSystem) info(path string) (FileInfo, error) {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	if strings.HasSuffix(path, "/") && strings.Count(strings.TrimSuffix(path, "/"), "/") == 0 {
		// The root of a container always exists.
		return FileInfo{Path: path, IsDir: true}, nil
	}
	content, found := f.store.objects[path]
	if !found {
		return FileInfo{}, errNotFound
	}
	return FileInfo{
		Path: path, Size: int64(len(content)), IsDir: content == nil,
		ModTime: time.Unix(1_800_000_000, 0),
	}, nil
}

func (f *fakeFileSystem) Exists(ctx context.Context, path string) (bool, error) {
	if err := f.begin("exists", path); err != nil {
		return false, err
	}
	_, err := f.info(path)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

func (f *fakeFileSystem) List(_ context.Context, path string) iter.Seq2[FileInfo, error] {
	return func(yield func(FileInfo, error) bool) {
		if err := f.begin("list", path); err != nil {
			yield(FileInfo{}, err)
			return
		}
		prefix := strings.TrimSuffix(path, "/") + "/"
		f.store.mu.Lock()
		var children []FileInfo
		for name, content := range f.store.objects {
			rest, below := strings.CutPrefix(name, prefix)
			if !below || rest == "" || strings.Contains(rest, "/") {
				continue
			}
			children = append(children, FileInfo{
				Path: name, Size: int64(len(content)), IsDir: content == nil,
			})
		}
		f.store.mu.Unlock()
		slices.SortFunc(
			children,
			func(a, b FileInfo) int { return strings.Compare(a.Path, b.Path) },
		)
		for _, child := range children {
			if !yield(child, nil) {
				return
			}
		}
	}
}

func (f *fakeFileSystem) OpenRead(_ context.Context, path string) (io.ReadCloser, error) {
	if err := f.begin("open-read", path); err != nil {
		return nil, err
	}
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	content, found := f.store.objects[path]
	if !found {
		return nil, errNotFound
	}
	f.store.readers++
	var reader io.Reader = bytes.NewReader(content)
	if f.store.readErr != nil {
		reader = io.MultiReader(
			bytes.NewReader(content[:min(1, len(content))]),
			errReader{f.store.readErr},
		)
	}
	return &countedReader{Reader: reader, store: f.store}, nil
}

type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) { return 0, e.err }

// countedReader counts its Close in the store.
type countedReader struct {
	io.Reader
	store *fakeStore
}

func (c *countedReader) Close() error {
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	c.store.closedReaders++
	return nil
}

func (f *fakeFileSystem) OpenWrite(_ context.Context, path string) (storageWriter, error) {
	if err := f.begin("open-write", path); err != nil {
		return nil, err
	}
	return &fakeWriter{fs: f, path: path}, nil
}

// fakeWriter commits its content when it is closed, and nothing when it is aborted.
type fakeWriter struct {
	fs      *fakeFileSystem
	path    string
	buf     bytes.Buffer
	done    bool
	aborted bool
}

func (w *fakeWriter) Write(b []byte) (int, error) {
	if w.fs.store.beforeWrite != nil {
		if err := w.fs.store.beforeWrite(b); err != nil {
			return 0, err
		}
	}
	return w.buf.Write(b)
}

func (w *fakeWriter) Close() error {
	if w.done {
		return nil
	}
	w.done = true
	if err := w.fs.begin("close-write", w.path); err != nil {
		return err
	}
	w.fs.store.mu.Lock()
	defer w.fs.store.mu.Unlock()
	w.fs.store.objects[w.path] = bytes.Clone(w.buf.Bytes())
	if w.buf.Len() == 0 {
		w.fs.store.objects[w.path] = []byte{}
	}
	return nil
}

func (w *fakeWriter) Abort() error {
	w.aborted = true
	w.done = true
	_ = w.fs.begin("abort-write", w.path)
	return nil
}

func (f *fakeFileSystem) Delete(_ context.Context, path string, recursive bool) error {
	if err := f.begin(fmt.Sprintf("delete(recursive=%v)", recursive), path); err != nil {
		return err
	}
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	if _, found := f.store.objects[path]; !found {
		return errNotFound
	}
	delete(f.store.objects, path)
	if recursive {
		for name := range f.store.objects {
			if strings.HasPrefix(name, path+"/") {
				delete(f.store.objects, name)
			}
		}
	}
	return nil
}

func (f *fakeFileSystem) Mkdir(_ context.Context, path string, existOK bool) error {
	if err := f.begin(fmt.Sprintf("mkdir(existOK=%v)", existOK), path); err != nil {
		return err
	}
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	if _, found := f.store.objects[path]; found && !existOK {
		return fmt.Errorf("fake store: %w", fs.ErrExist)
	}
	if _, found := f.store.objects[path]; !found && !strings.HasSuffix(path, "/") {
		f.store.objects[path] = nil
	}
	return nil
}

func (f *fakeFileSystem) Copy(_ context.Context, src, dst string) error {
	if err := f.begin("copy", src+" "+dst); err != nil {
		return err
	}
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	content, found := f.store.objects[src]
	if !found {
		return errNotFound
	}
	f.store.objects[dst] = bytes.Clone(content)
	return nil
}

func (f *fakeFileSystem) Move(_ context.Context, src, dst string) error {
	if err := f.begin("move", src+" "+dst); err != nil {
		return err
	}
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	content, found := f.store.objects[src]
	if !found {
		return errNotFound
	}
	f.store.objects[dst] = content
	delete(f.store.objects, src)
	return nil
}
