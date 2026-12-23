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

package main

import (
	"errors"
	"io/fs"
	"regexp"

	"github.com/apache/airflow/go-sdk/airflow"
)

// objectStorageRoot is the directory the object storage Dags work in. The worker of the e2e stack
// is one container, so a Python task and a Go task see the same files.
const objectStorageRoot = "file:///tmp/go_object_storage"

// unsafeInPath matches what a run ID may hold but a directory name should not: a run ID such as
// manual__2026-12-24T00:00:00+00:00 has a colon and a plus.
var unsafeInPath = regexp.MustCompile(`[^A-Za-z0-9._-]`)

// runDirName is the name of the directory of the Dag run with this run ID.
func runDirName(runID string) string { return unsafeInPath.ReplaceAllString(runID, "_") }

// workDir returns the directory of one Dag run, so that a rerun does not read what an earlier run
// left.
func workDir(actx airflow.Context) *airflow.ObjectStoragePathRef {
	return airflow.ObjectStoragePath(objectStorageRoot).Join(runDirName(actx.DagRun().RunID))
}

// newObjectStorageDag passes paths between tasks, reads and writes files, and fails on a scheme
// that no backend serves. The end-to-end test adds a task of its own to it, in
// objectstorage_e2e.go, which is not an example to copy.
func newObjectStorageDag() *airflow.DagRef {
	dag := airflow.Dag("go_object_storage", airflow.DagSpec{
		Queue: "golang",
		Tags:  []string{"go", "native", "object-storage"},
	})
	made := dag.Task(makePath)
	dag.Task(readPath, airflow.Inputs(made))
	// A path that the Dag builds, which no store has: it travels as a literal and is never read.
	dag.Task(
		describePath,
		airflow.Inputs(airflow.Literal(
			airflow.ObjectStoragePath("s3://aws_default@bucket/some/key",
				airflow.WithStorageOptions(map[string]any{"anon": true})))),
	)
	dag.Task(nestedPaths)
	dag.Task(fileOperations)
	dag.Task(missingFile)
	dag.Task(missingBackend)
	addObjectStorageE2ETasks(dag)
	return dag
}

// makePath writes a file and returns its path, which Airflow stores as the ObjectStoragePath that
// Python writes.
func makePath(actx airflow.Context) (*airflow.ObjectStoragePathRef, error) {
	dir := workDir(actx)
	if err := dir.Mkdir(actx, true); err != nil {
		return nil, err
	}
	path := dir.Join("data.txt")
	return path, path.WriteBytes(actx, []byte("hello from go"))
}

// readPath takes the path that makePath returned, and reads what it names.
func readPath(actx airflow.Context, source *airflow.ObjectStoragePathRef) (map[string]any, error) {
	content, err := source.ReadBytes(actx)
	if err != nil {
		return nil, err
	}
	info, err := source.Stat(actx)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"path":    source.String(),
		"name":    source.Name(),
		"parent":  source.Parent().String(),
		"content": string(content),
		"size":    info.Size,
	}, nil
}

// describePath takes the literal path of the Dag and returns its parts.
func describePath(_ airflow.Context, p *airflow.ObjectStoragePathRef) (map[string]any, error) {
	return map[string]any{
		"path":      p.String(),
		"protocol":  p.Protocol(),
		"conn_id":   p.ConnID(),
		"container": p.Container(),
		"key":       p.Key(),
		"options":   p.StorageOptions(),
	}, nil
}

type nested struct {
	Primary *airflow.ObjectStoragePathRef            `json:"primary"`
	Many    []*airflow.ObjectStoragePathRef          `json:"many"`
	ByName  map[string]*airflow.ObjectStoragePathRef `json:"by_name"`
	Missing *airflow.ObjectStoragePathRef            `json:"missing"`
}

// nestedPaths returns paths inside a struct, a slice and a map, which Airflow stores as one value
// with an envelope at each place.
func nestedPaths(airflow.Context) (nested, error) {
	return nested{
		Primary: airflow.ObjectStoragePath(
			"s3://c@b/a",
			airflow.WithStorageOptions(map[string]any{"n": 1}),
		),
		Many: []*airflow.ObjectStoragePathRef{
			airflow.ObjectStoragePath("gs://b/x/"), airflow.ObjectStoragePath("/tmp/y"),
			// With a connection Python writes the path without the slash at its end.
			airflow.ObjectStoragePath("gs://c@b/x/"),
		},
		ByName: map[string]*airflow.ObjectStoragePathRef{
			"k": airflow.ObjectStoragePath("file:///tmp/z"),
		},
	}, nil
}

// fileOperations runs every method on the file backend, and returns what each saw.
func fileOperations(actx airflow.Context) (map[string]any, error) {
	dir := workDir(actx).Join("ops")
	if err := dir.Mkdir(actx, true); err != nil {
		return nil, err
	}
	for name, content := range map[string]string{"a.txt": "alpha", "b.txt": "beta"} {
		if err := dir.Join(name).WriteBytes(actx, []byte(content)); err != nil {
			return nil, err
		}
	}
	// A retry writes the same file again.
	if err := dir.Join("a.txt").WriteBytes(actx, []byte("alpha")); err != nil {
		return nil, err
	}
	names := func() ([]string, error) {
		var out []string
		for child, err := range dir.List(actx) {
			if err != nil {
				return nil, err
			}
			out = append(out, child.Name())
		}
		return out, nil
	}
	before, err := names()
	if err != nil {
		return nil, err
	}
	if err := dir.Join("a.txt").CopyTo(actx, dir.Join("c.txt")); err != nil {
		return nil, err
	}
	if err := dir.Join("b.txt").MoveTo(actx, dir.Join("d.txt")); err != nil {
		return nil, err
	}
	if err := dir.Join("a.txt").Remove(actx, false); err != nil {
		return nil, err
	}
	after, err := names()
	if err != nil {
		return nil, err
	}
	existing, err := dir.Join("c.txt").Exists(actx)
	if err != nil {
		return nil, err
	}
	gone, err := dir.Join("b.txt").Exists(actx)
	if err != nil {
		return nil, err
	}
	contents := map[string]string{}
	for _, name := range after {
		content, err := dir.Join(name).ReadBytes(actx)
		if err != nil {
			return nil, err
		}
		contents[name] = string(content)
	}
	return map[string]any{
		"before": before, "after": after, "contents": contents,
		"copy_exists": existing, "moved_source_exists": gone,
	}, nil
}

// missingFile reads a file that is not there, and shows that the error is the one to test for.
func missingFile(actx airflow.Context) (map[string]any, error) {
	missing := workDir(actx).Join("no", "such.txt")
	_, readErr := missing.ReadBytes(actx)
	_, statErr := missing.Stat(actx)
	exists, existsErr := missing.Exists(actx)
	return map[string]any{
		"read_is_not_exist": errors.Is(readErr, fs.ErrNotExist),
		"stat_is_not_exist": errors.Is(statErr, fs.ErrNotExist),
		"exists":            exists,
		"exists_error":      existsErr != nil,
	}, nil
}

// missingBackend writes to a scheme that this build does not serve, and returns the error.
func missingBackend(actx airflow.Context) (map[string]any, error) {
	err := airflow.ObjectStoragePath("s3://aws_default@bucket/key").WriteBytes(actx, []byte("x"))
	if err == nil {
		return nil, errors.New("writing to an s3 path succeeded")
	}
	return map[string]any{
		"is_no_backend": errors.Is(err, airflow.ErrNoStorageBackend),
		"message":       err.Error(),
	}, nil
}
