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

package objectstorage

import (
	"context"
	"io"
	"log/slog"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/sdk"
)

type noClient struct{ sdk.Client }

func (noClient) GetVariable(
	context.Context,
	string,
) (string, error) {
	return "", sdk.VariableNotFound
}

func stubContext(t *testing.T, runID string) airflow.Context {
	t.Helper()
	t.Cleanup(func() { _ = os.RemoveAll(root + "/" + runID) })
	return airflow.NewContext(
		t.Context(), slog.New(slog.NewTextHandler(io.Discard, nil)), noClient{},
		airflow.TaskInstance{DagID: "go_object_storage_stub", TaskID: "t", RunID: runID},
		airflow.DagRun{DagID: "go_object_storage_stub", RunID: runID},
	)
}

func TestDescribePathReturnsThePartsOfALiteralPathThatIsNotThere(t *testing.T) {
	actx := stubContext(t, "unit-describe")

	got, err := DescribePath(actx, airflow.ObjectStoragePath(root+"/literal/never_written.txt"))

	require.NoError(t, err)
	assert.Equal(t, map[string]any{
		"path":      root + "/literal/never_written.txt",
		"protocol":  "",
		"container": "",
		"key":       "tmp/go_object_storage_stub/literal/never_written.txt",
		"name":      "never_written.txt",
		"parent":    root + "/literal",
		"exists":    false,
	}, got)
}

func TestTheStubTasksReadAndWriteBesideThePathTheyGet(t *testing.T) {
	actx := stubContext(t, "unit:stub")

	made, err := MakePath(actx)
	require.NoError(t, err)
	assert.Equal(t, root+"/unit_stub/from_go.txt", made.String())
	back, err := WriteBack(actx, made)
	require.NoError(t, err)
	assert.Equal(t, root+"/unit_stub/written_back.txt", back.String())

	read, err := ReadPath(actx, made)

	require.NoError(t, err)
	assert.Equal(t, "written by a Go stub task", read["content"])
	assert.Equal(t, root+"/unit_stub", read["parent_of"])
}
