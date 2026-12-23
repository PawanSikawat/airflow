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

package sdk

import (
	"context"
	"time"

	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
)

// TIRunContext is a context.Context that also exposes the identifiers and
// scheduling timestamps of the task instance that is executing, along with the
// Dag run it belongs to.
//
// The runtime uses it to carry those values on the task's context. Task
// functions read them from the [github.com/apache/airflow/go-sdk/airflow.Context]
// they take first, which exposes the same TaskInstance and DagRun next to the
// logger and the client.
//
// It is an interface, and only this package implements it.
//
// The context package's advice against storing a Context in a struct
// (https://pkg.go.dev/context#hdr-Contexts_and_structs) is about domain types that would
// carry a request-scoped context in a field, not about a purpose-built context type.
// That is why [github.com/apache/airflow/go-sdk/airflow.Context], the value a task handler
// takes first, is a struct embedding context.Context.
type TIRunContext interface {
	context.Context

	// TaskInstance identifies the task instance that is executing.
	TaskInstance() TaskInstance
	// DagRun identifies the Dag run the task instance belongs to.
	DagRun() DagRun
}

// NewTIRunContext returns a TIRunContext that delegates context behaviour to
// ctx and exposes ti and dagRun. It panics on a nil ctx, mirroring the context
// package's own constructors. The runtime calls it to record the task instance
// and Dag run on the task's context.
func NewTIRunContext(ctx context.Context, ti TaskInstance, dagRun DagRun) TIRunContext {
	if ctx == nil {
		// This cannot happen from the runtime, which always passes a non-nil
		// base context. A nil ctx is a programming error in the caller, so
		// fail loudly instead of masking it.
		panic("sdk.NewTIRunContext: cannot create TIRunContext from nil context.Context")
	}
	return tiRunContext{Context: ctx, ti: ti.withOwnDagRun(), dagRun: dagRun}
}

// tiRunContext is the runtime implementation of TIRunContext.
type tiRunContext struct {
	context.Context

	ti     TaskInstance
	dagRun DagRun
}

// TaskInstance returns the task instance with its own copy of the nested Dag run, so a caller that
// writes to it changes nothing the context hands out later.
func (c tiRunContext) TaskInstance() TaskInstance { return c.ti.withOwnDagRun() }

func (c tiRunContext) DagRun() DagRun { return c.dagRun }

// TaskInstance identifies the currently executing task instance.
type TaskInstance struct {
	// DagID is the Dag's id.
	//
	// Deprecated: read DagRun.DagID. A Context stores the Dag run once, under the task instance,
	// and keeps this field only until the next major release.
	DagID string
	// RunID is the Dag run's id.
	//
	// Deprecated: read DagRun.RunID. A Context stores the Dag run once, under the task instance,
	// and keeps this field only until the next major release.
	RunID  string
	TaskID string
	// MapIndex is the index within a dynamically mapped task, or nil for an
	// unmapped (regular) task instance.
	MapIndex  *int
	TryNumber int
	// MaxTries is how many tries Airflow allows after the first, as Python's ti.max_tries. It is
	// passed through as Airflow sends it, and Airflow raises it when a task is cleared.
	MaxTries int
	// StartDate is when this task instance first started, in UTC. For a task that resumed after a
	// deferral it is the first start, as in Python.
	StartDate time.Time
	// ExpandedTICount is how many instances Airflow expanded the mapped task into, or nil for an
	// unmapped task. It is for display and arithmetic; it never says which element an instance
	// reads, because the runtime resolves an instance's arguments through the supervisor.
	ExpandedTICount *int
	// DagRun is the Dag run this task instance belongs to. It is set for every task the runtime
	// starts. It is nil only on a TaskInstance that code built by hand without one.
	DagRun *DagRun
}

// withOwnDagRun returns ti with DagRun pointing at a fresh copy of the Dag run, or nil if it was nil.
func (ti TaskInstance) withOwnDagRun() TaskInstance {
	if ti.DagRun != nil {
		own := *ti.DagRun
		ti.DagRun = &own
	}
	return ti
}

// DagRunType identifies how a Dag run was created.
type DagRunType = genmodels.DagRunType

// DagRun identifies the Dag run the current task instance belongs to and
// carries its scheduling timestamps, how it was created, and its conf. The
// time fields are in UTC. The *time.Time fields are nil when the supervisor did
// not provide a value (for example, a manually triggered run without a logical
// date).
type DagRun struct {
	DagID             string
	RunID             string
	LogicalDate       *time.Time
	DataIntervalStart *time.Time
	DataIntervalEnd   *time.Time
	RunAfter          time.Time
	// RunType says how the run was created, such as
	// [github.com/apache/airflow/go-sdk/airflow.DagRunTypeManual].
	RunType DagRunType
	// StartDate is when the Dag run started, in UTC, or nil when it has not.
	StartDate *time.Time
	// ClearNumber is how many times the Dag run was cleared. It is 0 for a run never cleared.
	ClearNumber int
	// PartitionKey is the run's partition key, or nil when it has none.
	PartitionKey *string
	// PartitionDate is the run's partition date, in UTC, or nil when it has none.
	PartitionDate *time.Time
	// TriggeringUserName is who triggered the run, or nil when nobody did, such as a scheduled run.
	TriggeringUserName *string
	// Note is the Dag run's note as the task instance started. It does not show a note set since,
	// by anyone, so a retry sees the note as it was when the retry started. It is nil when the run
	// has none.
	Note *string
	// Conf is the run configuration, empty when none was supplied. Integers are
	// int64, or uint64 above math.MaxInt64; floating-point values are float64.
	// [DagRun.UnmarshalConf] reads the conf into a struct with typed fields
	// instead.
	Conf map[string]any
}
