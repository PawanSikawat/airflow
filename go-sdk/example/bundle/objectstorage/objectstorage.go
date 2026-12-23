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

// Package objectstorage holds the stub tasks of the go_object_storage_stub Dag, which exchange
// ObjectStoragePath values with Python tasks. The worker of the e2e stack is one container, so a
// Python task and a Go task see the same files under /tmp.
package objectstorage

import (
	"regexp"

	"github.com/apache/airflow/go-sdk/airflow"
)

const root = "/tmp/go_object_storage_stub"

// unsafeInPath matches what a run ID may hold but a directory name should not, such as the colon
// and the plus of manual__2026-12-24T00:00:00+00:00. The Python task that writes beside these
// tasks names the directory of a run the same way (go-sdk/dags/go_examples.py).
var unsafeInPath = regexp.MustCompile(`[^A-Za-z0-9._-]`)

// ReadPath takes the path that a Python task returned, and returns what it reads from it.
func ReadPath(actx airflow.Context, source *airflow.ObjectStoragePathRef) (map[string]any, error) {
	content, err := source.ReadBytes(actx)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"path":      source.String(),
		"protocol":  source.Protocol(),
		"name":      source.Name(),
		"content":   string(content),
		"parent_of": source.Parent().String(),
	}, nil
}

// DescribePath takes a path that the Python Dag wrote in the call of the stub, as a literal that no
// task returned, and returns its parts and whether the file is there.
func DescribePath(actx airflow.Context, p *airflow.ObjectStoragePathRef) (map[string]any, error) {
	exists, err := p.Exists(actx)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"path":      p.String(),
		"protocol":  p.Protocol(),
		"container": p.Container(),
		"key":       p.Key(),
		"name":      p.Name(),
		"parent":    p.Parent().String(),
		"exists":    exists,
	}, nil
}

// MakePath writes a file and returns its path, which is an absolute path with no scheme.
func MakePath(actx airflow.Context) (*airflow.ObjectStoragePathRef, error) {
	dir := airflow.ObjectStoragePath(root).
		Join(unsafeInPath.ReplaceAllString(actx.DagRun().RunID, "_"))
	if err := dir.Mkdir(actx, true); err != nil {
		return nil, err
	}
	path := dir.Join("from_go.txt")
	return path, path.WriteBytes(actx, []byte("written by a Go stub task"))
}

// WriteBack writes a file next to the one that a Python task returned, and returns its path.
func WriteBack(
	actx airflow.Context,
	source *airflow.ObjectStoragePathRef,
) (*airflow.ObjectStoragePathRef, error) {
	back := source.Parent().Join("written_back.txt")
	return back, back.WriteBytes(actx, []byte("written back by a Go stub task"))
}
