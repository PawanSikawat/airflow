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
	"fmt"
	"reflect"
	"slices"
)

// An operator that Python implements, from a binding or from [UseOperator], runs on a Python worker
// that builds it from its class and its arguments only (task-sdk, execution_time/provider_operator.py,
// build_provider_operator). The worker's task runner then reads some task settings from the operator
// object it built, which has none of the settings the Go Dag set, and reads others from Airflow. So
// every TaskSpec field is in exactly one class, and TestEveryTaskSpecFieldIsInOneClassOfAPythonOperator
// fails for a field that is in none or in two, so a field that a later change adds cannot be written
// and then ignored.
//
// Python's code is cited with the paths of airflow-core and task-sdk.
var (
	// pythonAppliedByWorker are the settings that reach the worker. ExecutionTimeout travels in
	// ti_context.execution_timeout (api_fastapi/execution_api/routes/task_instances.py:444-447),
	// which the worker passes to the operator it builds (execution_time/task_runner.py,
	// _build_provider_task, and provider_operator.py:184-185).
	pythonAppliedByWorker = []string{"ExecutionTimeout"}

	// pythonAppliedByAirflow are the settings that the scheduler or the API server read from the
	// serialized task, so the Python worker never needs them. Each is read as follows.
	//   - Retries, RetryDelay, RetryExponentialBackoff, MaxRetryDelay: models/taskinstance.py:1453
	//     takes max_tries from the serialized task; api_fastapi/execution_api/routes/task_instances.py:397
	//     answers should_retry from it; the delay is read on the server (models/taskinstance.py:2373-2374).
	//   - Queue, Pool, PoolSlots, WeightRule and PriorityWeight, Executor: TaskInstance.refresh_from_task,
	//     models/taskinstance.py:1706-1716.
	//   - TriggerRule: ti_deps/deps/trigger_rule_dep.py:115 and :207.
	//   - DependsOnPast, IgnoreFirstDependsOnPast, WaitForDownstream:
	//     ti_deps/deps/prev_dagrun_dep.py:156, :202 and :226.
	//   - WaitForPastDependsBeforeSkipping: nothing reads the task attribute.
	//     DepContext.wait_for_past_depends_before_skipping (ti_deps/dep_context.py:83) is an argument
	//     that the call sites of the scheduler pass, so the serialized task never needs it; the setting
	//     stays in this class because no worker applies it either.
	//   - MaxActiveTisPerDag, MaxActiveTisPerDagrun: ti_deps/deps/task_concurrency_dep.py:33-46.
	//   - StartDate, EndDate: models/dagrun.py:2226-2230 decide which tasks a run has.
	//   - OnFailureFailDagrun: models/dagrun.py:1318 and :1323.
	//   - Owner and DocMD: api_fastapi/core_api/datamodels/tasks.py:60 and :79.
	//   - TaskDisplayName: models/taskinstance.py:1527, api_fastapi/core_api/datamodels/tasks.py:59.
	//   - TaskID: the identity of the task.
	pythonAppliedByAirflow = []string{
		"Retries", "RetryDelay", "RetryExponentialBackoff", "MaxRetryDelay",
		"Queue", "Pool", "PoolSlots", "PriorityWeight", "WeightRule", "Executor",
		"TriggerRule", "DependsOnPast", "IgnoreFirstDependsOnPast", "WaitForDownstream",
		"WaitForPastDependsBeforeSkipping", "MaxActiveTisPerDag", "MaxActiveTisPerDagrun",
		"StartDate", "EndDate", "OnFailureFailDagrun", "Owner", "DocMD", "TaskDisplayName", "TaskID",
	}

	// pythonRejected are the settings that the worker would read from the operator it built, or
	// from nowhere, so a Go Dag that set one would see it ignored. The method that adds the task
	// refuses them. Python reads DoXComPush at execution_time/task_runner.py:1485 and :3544,
	// MapIndexTemplate at :395-397, the email fields at :3236, :3648 and :3658, and the inlets and
	// outlets at :395-397. The callbacks of a Go Dag are functions of this SDK or Python references, which
	// Airflow reads from the serialized task, and the worker of an operator that Python implements runs
	// the task callbacks of the operator it built, which has none.
	pythonRejected = []string{
		"DoXComPush", "MapIndexTemplate", "EmailOnFailure", "EmailOnRetry", "Inlets", "Outlets",
		"OnExecuteCallback", "OnSuccessCallback", "OnFailureCallback", "OnRetryCallback",
		"OnSkippedCallback",
	}
)

// checkPythonOperatorSpec panics when spec sets a field that a Python worker ignores for an operator
// that Python implements. method is the method the author called.
func checkPythonOperatorSpec(method, taskID, dagID string, spec TaskSpec) {
	value := reflect.ValueOf(spec)
	for _, name := range pythonRejected {
		field := value.FieldByName(name)
		if field.Kind() == reflect.Slice && field.Len() == 0 ||
			field.Kind() != reflect.Slice && field.IsZero() {
			continue
		}
		panic(fmt.Sprintf(
			"%s: task %q of Dag %q is an operator that Python implements, which does not apply "+
				"TaskSpec.%s: the Python worker builds the operator from its arguments and applies no "+
				"other task setting",
			method, taskID, dagID, name))
	}
}

// pythonSpecFields returns the names of every class, for the test that keeps them whole.
func pythonSpecFields() []string {
	return slices.Concat(pythonAppliedByWorker, pythonAppliedByAirflow, pythonRejected)
}
