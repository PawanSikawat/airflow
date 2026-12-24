/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.airflow.sdk.execution

import org.apache.airflow.sdk.Bundle
import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.TaskDef
import org.apache.airflow.sdk.execution.comm.OKResponse
import org.apache.airflow.sdk.execution.comm.PlaceholderDag
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.comm.TaskStarted

/** The owner Airflow gives a task that sets none: `[operators] default_owner`, which is `airflow` unless changed. */
private const val DEFAULT_OWNER = "airflow"

private val logger = Logger("TaskStarted")

private fun ownerOf(def: TaskDef): String = def.configValues["owner"] as? String ?: DEFAULT_OWNER

/**
 * The message that tells the supervisor what [taskDef] of [dag] is, as the first message of its run. The supervisor
 * hands it to its Python sidecar, which builds the task and the Dag that a listener reads from it, and fires the
 * listener hooks of the task instance. Everything in it is what the Dag serializer writes for the same task and Dag,
 * from the same functions: the `task_type`, the tags, and the timetable, which the supervisor requires in its stored
 * form. `dag.owner` is the owners of the Dag's tasks, without repeats, sorted and joined by `, ` as Python joins them.
 *
 * @param assets The task's assets of this run, whose inlets and outlets the message lists.
 * @throws IllegalArgumentException if the Dag's schedule is not one that can be serialized.
 */
internal fun buildTaskStarted(
  dag: DagDef,
  taskDef: TaskDef,
  assets: RunAssets,
): TaskStarted =
  TaskStarted().also { started ->
    started.taskType = taskTypeOf(taskDef)
    started.owner = ownerOf(taskDef)
    started.inlets = assets.taskInlets()
    started.outlets = assets.taskOutlets()
    started.dag =
      PlaceholderDag().also {
        it.owner =
          dag.tasks.values
            .mapTo(sortedSetOf()) { task -> ownerOf(task) }
            .joinToString(", ")
        it.tags = dagTags(dag.dagConfig).orEmpty()
        it.timetable = placeholderTimetable(dag.id, dag.dagConfig)
      }
  }

/**
 * Sends `TaskStarted` for the task that [request] starts, before the task's own first message, and waits for the
 * supervisor to take it. A task of a Dag declared in Java sends it, whether or not a listener is registered, which
 * costs one round trip; a task handler of a Python Dag does not, since the supervisor fires no hook for it.
 *
 * A listener hook cannot fail a task, so a message that the supervisor refuses, as a supervisor that predates it does,
 * or that cannot be sent is logged and the task goes on.
 */
internal suspend fun sendTaskStarted(
  bundle: Bundle,
  request: StartupDetails,
  coordinator: CoordinatorComm,
  assetsOf: (DagDef, TaskDef) -> RunAssets,
) {
  val dag = bundle.dags[request.ti.dagId] ?: return
  val taskDef = dag.tasks[request.ti.taskId] ?: return
  try {
    coordinator.communicate<OKResponse>(buildTaskStarted(dag, taskDef, assetsOf(dag, taskDef)))
  } catch (e: kotlinx.coroutines.CancellationException) {
    throw e
  } catch (e: org.apache.airflow.sdk.ApiError) {
    logger.info("Supervisor did not take TaskStarted", mapOf("error" to (e.message ?: e.javaClass.name)))
  } catch (e: Exception) {
    logger.warning("Could not send TaskStarted", mapOf("error" to e.errorText()))
  }
}
