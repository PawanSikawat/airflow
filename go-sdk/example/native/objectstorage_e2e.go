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

// The tasks in this file serve the end-to-end test of object storage, which needs a large copy
// whose memory it can measure and a write that it can stop at a known moment. They read the heap of
// the process and set Variables as markers, which a task of your own has no reason to do, so they
// are not an example to copy; objectstorage.go is.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/sdk"
)

// addObjectStorageE2ETasks adds to the Dag of objectstorage.go the task that only the end-to-end
// test needs.
func addObjectStorageE2ETasks(dag *airflow.DagRef) {
	dag.Task(largeCopy)
}

const (
	largeChunks = 64
	chunkSize   = 1 << 20
)

// largeCopy writes 64 MiB, then copies it to a path on the same connection and to one on another
// connection, and returns the checksums of the three files and how much the heap of the process
// grew, which is a few chunks when nothing holds the file. The file backend serves both copies, and
// a task cannot tell which of the two branches of CopyTo ran: the unit tests of package airflow
// prove that the second streams through the task, in 1 MiB chunks. The 64 MiB are removed when
// the task ends.
func largeCopy(actx airflow.Context) (map[string]any, error) {
	dir := workDir(actx).Join("large")
	if err := dir.Mkdir(actx, true); err != nil {
		return nil, err
	}
	defer func() { _ = dir.Remove(actx, true) }()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	source := dir.Join("source.bin")
	w, err := source.OpenWrite(actx)
	if err != nil {
		return nil, err
	}
	sum := sha256.New()
	chunk := make([]byte, chunkSize)
	for i := range largeChunks {
		for j := range chunk {
			chunk[j] = byte(i + j)
		}
		sum.Write(chunk)
		if _, err := w.Write(chunk); err != nil {
			_ = w.Close()
			return nil, err
		}
	}
	if err := w.Close(); err != nil {
		return nil, err
	}

	native := dir.Join("native.bin")
	if err := source.CopyTo(actx, native); err != nil {
		return nil, err
	}
	otherConnection := airflow.ObjectStoragePath(dir.String(), airflow.WithConnID("streamed")).
		Join("streamed.bin")
	if err := source.CopyTo(actx, otherConnection); err != nil {
		return nil, err
	}

	checksums := map[string]string{"expected": hex.EncodeToString(sum.Sum(nil))}
	for name, path := range map[string]*airflow.ObjectStoragePathRef{
		"source": source, "native": native, "streamed": otherConnection,
	} {
		digest, err := checksum(actx, path)
		if err != nil {
			return nil, err
		}
		checksums[name] = digest
	}
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	return map[string]any{
		"bytes":          largeChunks * chunkSize,
		"checksums":      checksums,
		"heap_growth_mb": (int64(after.HeapSys) - int64(before.HeapSys)) >> 20,
	}, nil
}

func checksum(actx airflow.Context, path *airflow.ObjectStoragePathRef) (string, error) {
	r, err := path.OpenRead(actx)
	if err != nil {
		return "", err
	}
	defer r.Close()
	sum := sha256.New()
	if _, err := io.Copy(sum, r); err != nil {
		return "", err
	}
	return hex.EncodeToString(sum.Sum(nil)), nil
}

// newObjectStorageStopDag writes a file slowly, until someone marks its task instance failed. The
// write is stopped with the task, so the target is never committed, and no temporary file is left.
func newObjectStorageStopDag() *airflow.DagRef {
	dag := airflow.Dag("go_object_storage_stop", airflow.DagSpec{
		Queue: "golang",
		Tags:  []string{"go", "native", "object-storage"},
	})
	slow := dag.Task(slowWrite)
	dag.Task(
		checkNothingCommitted,
		airflow.TaskSpec{TriggerRule: airflow.TriggerRuleAllDone},
	).After(slow)
	return dag
}

// How long checkNothingCommitted waits for slowWrite to end its write, and how often it looks. A
// slowWrite that was killed never sets its marker, and the wait then fails the check, so that a
// hard kill cannot pass as a clean stop.
var (
	slowWriteWait = 2 * time.Minute
	slowWritePoll = 500 * time.Millisecond
)

// slowWriteMarker names a Variable that slowWrite sets for the Dag run of actx.
func slowWriteMarker(actx airflow.Context, what string) string {
	return "go_object_storage_slow_" + what + "_" + runDirName(actx.DagRun().RunID)
}

// slowWrite writes 1 MiB every 200 ms for ten minutes, after telling the test that it has started.
// When the write is stopped it discards it, and then records in a Variable that it has, so that the
// task after it reads the directory once the write is over, and not while the stop is on its way.
func slowWrite(actx airflow.Context) error {
	dir := workDir(actx).Join("slow")
	if err := dir.Mkdir(actx, true); err != nil {
		return err
	}
	w, err := dir.Join("target.bin").OpenWrite(actx)
	if err != nil {
		return err
	}
	chunk := make([]byte, chunkSize)
	for i := range 3000 {
		if _, err := w.Write(chunk); err != nil {
			_ = w.Close()
			// The task is stopped, so what it sets is set without its context.
			ended := slowWriteMarker(actx, "ended")
			if setErr := actx.Client().SetVariable(context.WithoutCancel(actx), ended, "ended", ""); setErr != nil {
				return fmt.Errorf("stopped after %d chunks: %w (and %v)", i, err, setErr)
			}
			return fmt.Errorf("stopped after %d chunks: %w", i, err)
		}
		if i == 2 {
			if err := actx.Client().SetVariable(actx, slowWriteMarker(actx, "started"), "started", ""); err != nil {
				return err
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	return w.Close()
}

// checkNothingCommitted runs after the slow write was stopped, and returns what it left behind.
func checkNothingCommitted(actx airflow.Context) (map[string]any, error) {
	// Marking the task instance failed reaches the worker at its next heartbeat, and this task is
	// queued at once. Wait until slowWrite says that its write is over.
	ended := slowWriteMarker(actx, "ended")
	for deadline := time.Now().Add(slowWriteWait); ; time.Sleep(slowWritePoll) {
		value, err := actx.Client().GetVariable(actx, ended)
		if err == nil && value == "ended" {
			break
		}
		if err != nil && !errors.Is(err, sdk.VariableNotFound) {
			return nil, err
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("slowWrite did not end its write within %s", slowWriteWait)
		}
	}
	dir := workDir(actx).Join("slow")
	target, err := dir.Join("target.bin").Exists(actx)
	if err != nil {
		return nil, err
	}
	left := []string{}
	for child, err := range dir.List(actx) {
		if err != nil {
			return nil, err
		}
		left = append(left, child.Name())
	}
	slices.Sort(left)
	// The two markers have done their work, and a Variable outlives the run.
	for _, what := range []string{"started", "ended"} {
		err := actx.Client().DeleteVariable(actx, slowWriteMarker(actx, what))
		if err != nil && !errors.Is(err, sdk.VariableNotFound) {
			return nil, err
		}
	}
	return map[string]any{
		"write_ended":   true,
		"target_exists": target,
		"left":          left,
		"temporary": slices.ContainsFunc(
			left,
			func(name string) bool { return strings.HasSuffix(name, ".tmp") },
		),
	}, nil
}
