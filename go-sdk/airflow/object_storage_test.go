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
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testContext is the Context of a task that has a client with nothing in it.
func testContext(t *testing.T) Context {
	t.Helper()
	logger, client, ti, dagRun := testValues()
	return NewContext(t.Context(), logger, client, ti, dagRun)
}

// stubBackend is a storageBackend that serves schemes and gives no file system.
type stubBackend struct{ schemes []string }

func (b stubBackend) Schemes() []string { return b.schemes }

func (stubBackend) FileSystem(Context, string, map[string]any) (fileSystem, error) {
	return nil, errors.New("stub")
}

// The string that a file system takes is container + "/" + key, as Python's .path is (run:
// ObjectStoragePath("s3://c@bucket/a/b").path == "bucket/a/b", and "bucket/" for the root).
func TestObjectStoragePathFileSystemPath(t *testing.T) {
	tests := map[string]string{
		"s3://b/k/x":    "b/k/x",
		"s3://b":        "b/",
		"s3://b/":       "b/",
		"s3://b/a/b/":   "b/a/b",
		"s3://c@b/a b":  "b/a b",
		"s3://b/a/../c": "b/a/../c",
		"file:///tmp/x": "/tmp/x",
		"/tmp/x":        "/tmp/x",
		"file:///":      "/",
		"/":             "/",
		"local:///tmp":  "/tmp",
	}
	for url, want := range tests {
		t.Run(url, func(t *testing.T) {
			assert.Equal(t, want, ObjectStoragePath(url).fsPath())
		})
	}
}

func TestStorageRegistryLooksUpTheSchemesOfABackend(t *testing.T) {
	backend := stubBackend{schemes: []string{"S3", "s3a"}}
	r := newStorageRegistry(backend)

	for _, scheme := range []string{"s3", "s3a"} {
		got, err := r.lookup(scheme)
		require.NoError(t, err)
		assert.Equal(t, backend, got.storageBackend)
	}
}

func TestStorageRegistryWithoutABackendWrapsTheError(t *testing.T) {
	r := newStorageRegistry(stubBackend{schemes: []string{"s3"}})

	_, err := r.lookup("gs")

	require.ErrorIs(t, err, ErrNoStorageBackend)
	assert.EqualError(
		t,
		err,
		`airflow: no storage backend for scheme "gs": this SDK build serves only the file and local schemes`,
	)
}

func TestStorageRegistryRefusesTwoBackendsForOneScheme(t *testing.T) {
	first := stubBackend{schemes: []string{"s3"}}
	r := newStorageRegistry(first)

	assert.PanicsWithValue(t,
		`airflow: the storage scheme "s3" of airflow.stubBackend is already served by `+
			`airflow.stubBackend`,
		func() { r.register(stubBackend{schemes: []string{"gs", "S3"}}) })

	// The backend that failed to register serves nothing, not even its other scheme.
	_, err := r.lookup("gs")
	assert.ErrorIs(t, err, ErrNoStorageBackend)
}

func TestStorageRegistryRefusesABackendWithNoScheme(t *testing.T) {
	assert.PanicsWithValue(t,
		"airflow: the storage backend airflow.stubBackend serves no scheme",
		func() { newStorageRegistry(stubBackend{}) })
}

func TestStorageRegistryServesLookupsWhileARegistration(t *testing.T) {
	r := newStorageRegistry(stubBackend{schemes: []string{"s3"}})
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, err := r.lookup("s3")
			assert.NoError(t, err)
		}()
		go func() {
			defer wg.Done()
			r.register(stubBackend{schemes: []string{"scheme" + string(rune('a'+i))}})
		}()
	}
	wg.Wait()
}

func TestTheBuiltInBackendsServeFileAndLocalOnly(t *testing.T) {
	for _, scheme := range []string{"file", "local"} {
		backend, err := storageBackends.lookup(scheme)
		require.NoError(t, err)
		assert.Equal(t, fileBackend{}, backend.storageBackend)
	}
	for _, scheme := range []string{"s3", "s3a", "gs", "abfs", "memory", ""} {
		_, err := storageBackends.lookup(scheme)
		assert.ErrorIs(t, err, ErrNoStorageBackend, scheme)
	}
}

func TestObjectStoragePathPicksTheFileSystemOfItsScheme(t *testing.T) {
	actx := testContext(t)

	for _, url := range []string{
		"/tmp/x", "file:///tmp/x", "local:///tmp/x", "file://c@/tmp/x", "/", "file:///",
	} {
		t.Run(url, func(t *testing.T) {
			got, err := ObjectStoragePath(url).fileSystem(actx)
			require.NoError(t, err)
			assert.Equal(t, localFileSystem{}, got)
		})
	}
}

func TestObjectStoragePathWithoutABackendFailsOnTheFirstUse(t *testing.T) {
	actx := testContext(t)
	// Building the path is no error: the author may build it where no backend is needed.
	p := ObjectStoragePath("s3://c@b/k")

	_, err := p.fileSystem(actx)

	require.ErrorIs(t, err, ErrNoStorageBackend)
	assert.EqualError(
		t,
		err,
		`airflow: no storage backend for scheme "s3": this SDK build serves only the file and local schemes`,
	)
}

func TestObjectStoragePathZeroValueHasNoFileSystem(t *testing.T) {
	var zero ObjectStoragePathRef

	_, err := zero.fileSystem(testContext(t))

	assert.EqualError(t, err, "airflow.ObjectStoragePath: the zero value is not a path; "+
		"build one with airflow.ObjectStoragePath(url)")
}

// The file backend ignores the connection and takes no storage option, as the notes of the
// guide say. Python forwards options to fsspec's LocalFileSystem.
func TestTheFileBackendIgnoresTheConnectionAndRefusesOptions(t *testing.T) {
	actx := testContext(t)

	withConnection := ObjectStoragePath("file:///tmp/x", WithConnID("anything"))
	_, err := withConnection.fileSystem(actx)
	require.NoError(t, err)

	withOptions := ObjectStoragePath("/tmp/x", WithStorageOptions(map[string]any{"b": 1, "a": 2}))
	_, err = withOptions.fileSystem(actx)
	assert.EqualError(t, err,
		`airflow: the file storage backend takes no storage options, but the path has "a"`)
}

// The file system gets Python's .path for each URL, whose slashes at the start stay and those at the
// end are gone (the rows are what Python gives).
func TestObjectStoragePathHandsTheFileSystemPythonsPath(t *testing.T) {
	for _, r := range pythonSlashRows {
		t.Run(r.url, func(t *testing.T) {
			assert.Equal(t, r.path, ObjectStoragePath(r.url).fsPath())
		})
	}
}
