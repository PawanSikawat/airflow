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

package execution

import (
	"context"
	"log/slog"
	"sync/atomic"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
)

// defaultTaskOwner is the owner of a task that sets none, as Python's DEFAULT_OWNER.
const defaultTaskOwner = "airflow"

// buildTaskStarted returns the TaskStarted that describes the task to the supervisor, which builds
// from it the placeholder task that listeners read. It is the one place that decides the shape of the
// message: Airflow's core base wants the Dag's timetable in it, as the stored form of the timetable.
// map_index_template is not sent, because it is a deprecated no-op.
func buildTaskStarted(info bundle.TaskInfo, assets *runAssets) genmodels.TaskStarted {
	started := genmodels.TaskStarted{
		TaskType: info.TaskType,
		Owner:    info.Owner,
		Dag: genmodels.PlaceholderDag{
			Owner:     info.DagOwner,
			Tags:      info.Tags,
			Timetable: toTimetable(info.Timetable),
		},
	}
	if started.Owner == "" {
		started.Owner = defaultTaskOwner
	}
	if assets != nil {
		assets.mu.Lock()
		defer assets.mu.Unlock()
		for _, inlet := range assets.inlets {
			started.Inlets = append(started.Inlets, wireProfile(inlet))
		}
		for _, outlet := range assets.outlets {
			started.Outlets = append(started.Outlets, wireProfile(outlet))
		}
	}
	return started
}

func toTimetable(form map[string]any) genmodels.Timetable {
	timetable := make(genmodels.Timetable, len(form))
	for key, value := range form {
		timetable[key] = value
	}
	return timetable
}

// taskStartedRefused makes the runtime say once per process that the supervisor did not take
// TaskStarted, and log it at debug for the rest: an SDK newer than its supervisor would otherwise
// warn for every task, and the supervisor answers with an error for a message it does not know.
var taskStartedRefused atomic.Bool

// sendTaskStarted tells the supervisor what the task is, before any other message of the run. A
// listener hook cannot fail a task, so a message that is refused or cannot be sent is logged and the
// task runs on.
func sendTaskStarted(
	ctx context.Context,
	comm *CoordinatorComm,
	logger *slog.Logger,
	started genmodels.TaskStarted,
) {
	_, err := comm.Communicate(ctx, started)
	if err == nil {
		return
	}
	if taskStartedRefused.CompareAndSwap(false, true) {
		logger.Info("Supervisor did not take TaskStarted; the task runs without it", "error", err)
		return
	}
	logger.Debug("Supervisor did not take TaskStarted", "error", err)
}
