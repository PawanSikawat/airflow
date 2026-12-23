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
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/sdk"
)

type stubClient struct {
	sdk.Client
	variables map[string]string
	deleted   []string
}

func (c *stubClient) DeleteVariable(_ context.Context, key string) error {
	if _, ok := c.variables[key]; !ok {
		return sdk.VariableNotFound
	}
	delete(c.variables, key)
	c.deleted = append(c.deleted, key)
	return nil
}

func (c *stubClient) GetVariable(_ context.Context, key string) (string, error) {
	if value, ok := c.variables[key]; ok {
		return value, nil
	}
	return "", sdk.VariableNotFound
}

// objectStorageContext is the Context of a run whose directory is removed when the test ends.
func objectStorageContext(t *testing.T, runID string) airflow.Context {
	t.Helper()
	t.Cleanup(func() { _ = os.RemoveAll("/tmp/go_object_storage/" + runID) })
	return airflow.NewContext(
		t.Context(), slog.New(slog.NewTextHandler(io.Discard, nil)), &stubClient{},
		airflow.TaskInstance{DagID: "go_object_storage", TaskID: "t", RunID: runID},
		airflow.DagRun{DagID: "go_object_storage", RunID: runID},
	)
}

func TestTheObjectStorageExampleDagsRegister(t *testing.T) {
	assert.NotPanics(t, func() {
		airflow.Bundle().Register(newObjectStorageDag(), newObjectStorageStopDag())
	})
}

func TestTheObjectStorageExampleWorksInADirectoryPerRun(t *testing.T) {
	actx := objectStorageContext(t, "run:1+x")

	assert.Equal(t, "file:///tmp/go_object_storage/run_1_x", workDir(actx).String())
}

func TestTheObjectStorageExampleReadsWhatItWrites(t *testing.T) {
	actx := objectStorageContext(t, "unit-read")

	path, err := makePath(actx)
	require.NoError(t, err)
	got, err := readPath(actx, path)

	require.NoError(t, err)
	assert.Equal(t, map[string]any{
		"path":    "file:///tmp/go_object_storage/unit-read/data.txt",
		"name":    "data.txt",
		"parent":  "file:///tmp/go_object_storage/unit-read",
		"content": "hello from go",
		"size":    int64(13),
	}, got)
}

func TestTheObjectStorageExampleFileOperations(t *testing.T) {
	actx := objectStorageContext(t, "unit-ops")

	got, err := fileOperations(actx)

	require.NoError(t, err)
	assert.Equal(t, map[string]any{
		"before":              []string{"a.txt", "b.txt"},
		"after":               []string{"c.txt", "d.txt"},
		"contents":            map[string]string{"c.txt": "alpha", "d.txt": "beta"},
		"copy_exists":         true,
		"moved_source_exists": false,
	}, got)
}

func TestTheObjectStorageExampleReportsAMissingFileAndAMissingBackend(t *testing.T) {
	actx := objectStorageContext(t, "unit-missing")

	missing, err := missingFile(actx)
	require.NoError(t, err)
	assert.Equal(t, map[string]any{
		"read_is_not_exist": true, "stat_is_not_exist": true, "exists": false, "exists_error": false,
	}, missing)

	backend, err := missingBackend(actx)
	require.NoError(t, err)
	assert.Equal(t, map[string]any{
		"is_no_backend": true,
		"message": `airflow: no storage backend for scheme "s3": ` +
			`this SDK build serves only the file and local schemes`,
	}, backend)
}

func TestTheObjectStorageExampleDescribesTheLiteralPath(t *testing.T) {
	path := airflow.ObjectStoragePath("s3://aws_default@bucket/some/key",
		airflow.WithStorageOptions(map[string]any{"anon": true}))

	got, err := describePath(objectStorageContext(t, "unit-describe"), path)

	require.NoError(t, err)
	assert.Equal(t, "bucket", got["container"])
	assert.Equal(t, "some/key", got["key"])
	assert.Equal(t, "aws_default", got["conn_id"])
}

func TestCheckNothingCommittedReportsAnEmptyDirectoryAsAnEmptyList(t *testing.T) {
	actx := objectStorageContext(t, "unit-check")
	require.NoError(t, workDir(actx).Join("slow").Mkdir(actx, true))
	client := actx.Client().(*stubClient)
	client.variables = map[string]string{
		slowWriteMarker(actx, "started"): "started",
		slowWriteMarker(actx, "ended"):   "ended",
	}

	got, err := checkNothingCommitted(actx)

	require.NoError(t, err)
	assert.Empty(t, client.variables, "the check deletes the markers of the run")
	assert.ElementsMatch(t, []string{
		slowWriteMarker(actx, "started"), slowWriteMarker(actx, "ended"),
	}, client.deleted)
	encoded, err := json.Marshal(got)
	require.NoError(t, err)
	assert.JSONEq(
		t,
		`{"write_ended": true, "target_exists": false, "left": [], "temporary": false}`,
		string(encoded),
	)
}

func TestCheckNothingCommittedFailsWhenSlowWriteNeverEndsItsWrite(t *testing.T) {
	actx := objectStorageContext(t, "unit-killed")
	require.NoError(t, workDir(actx).Join("slow").Mkdir(actx, true))
	wait, poll := slowWriteWait, slowWritePoll
	slowWriteWait, slowWritePoll = 50*time.Millisecond, 5*time.Millisecond
	t.Cleanup(func() { slowWriteWait, slowWritePoll = wait, poll })

	_, err := checkNothingCommitted(actx)

	assert.EqualError(t, err, "slowWrite did not end its write within 50ms")
}

// largeCopy leaves nothing behind: its 64 MiB are removed when it ends.
func TestLargeCopyCopiesEveryByteAndRemovesItsFiles(t *testing.T) {
	actx := objectStorageContext(t, "unit-large")

	got, err := largeCopy(actx)

	require.NoError(t, err)
	checksums := got["checksums"].(map[string]string)
	assert.Equal(t, checksums["expected"], checksums["source"])
	assert.Equal(t, checksums["expected"], checksums["native"])
	assert.Equal(t, checksums["expected"], checksums["streamed"])
	assert.Equal(t, largeChunks*chunkSize, got["bytes"])
	assert.NoDirExists(t, "/tmp/go_object_storage/unit-large/large")
}

func TestRunDirNameReplacesWhatADirectoryNameShouldNotHold(t *testing.T) {
	assert.Equal(
		t,
		"manual__2026-12-24T00_00_00_00_00",
		runDirName("manual__2026-12-24T00:00:00+00:00"),
	)
}
