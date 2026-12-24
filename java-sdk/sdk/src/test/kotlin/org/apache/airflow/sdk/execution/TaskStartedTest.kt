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

import org.apache.airflow.sdk.Asset
import org.apache.airflow.sdk.Bundle
import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.FakeXComTransport
import org.apache.airflow.sdk.NoopTask
import org.apache.airflow.sdk.OperatorFixtures
import org.apache.airflow.sdk.TaskDef
import org.apache.airflow.sdk.TriggerDagRun
import org.apache.airflow.sdk.UntilTask
import org.apache.airflow.sdk.internal.OperatorBuilder
import org.apache.airflow.sdk.schedule.Schedules
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

/** What the supervisor gets for a task, and what the Dag serializer writes for the same task and Dag. */
internal class TaskStartedTest {
  private fun assetsOf(
    dag: DagDef,
    task: TaskDef,
  ): RunAssets {
    val details = operatorDetails(task.id)
    return RunAssets.of(details, DeclaredAssets(task.inlets, task.outlets, dag.dagConfig["schedule"]), FakeXComTransport())
  }

  private fun started(
    dag: DagDef,
    taskId: String = "t",
  ) = dag.tasks.getValue(taskId).let { buildTaskStarted(dag, it, assetsOf(dag, it)) }

  private fun dagWith(vararg config: Pair<String, Any>): DagDef =
    DagDef("d").also { dag ->
      config.forEach { (key, value) -> dag.config(key, value) }
      dag.addTask("t", NoopTask::class.java)
    }

  @Test
  @DisplayName("Should send the task type that the Dag serializer writes, for every kind of task")
  fun taskTypeIsTheSerializedOne() {
    val dag = DagDef("d")
    dag.addTask("plain", NoopTask::class.java)
    dag.task("trigger", TriggerDagRun("downstream"))
    dag.task("operator", OperatorBuilder.of<Any?>(OperatorFixtures.Scripted::class.java, "Scripted").build())
    val loop = dag.loop("refine", 2)
    loop.task<Void>("step", NoopTask::class.java)
    loop.until("check", StopGate::class.java)
    // Registering settles the loop, which the serializer needs.
    Bundle(listOf(dag))
    @Suppress("UNCHECKED_CAST")
    val serialized =
      (serializeDag(dag, "", ".")["tasks"] as List<Map<String, Any?>>).associate {
        val data = it["__var"] as Map<String, Any?>
        data["task_id"] as String to data["task_type"] as String
      }
    assertEquals(dag.tasks.keys, serialized.keys)
    for (id in dag.tasks.keys) assertEquals(serialized[id], started(dag, id).taskType, id)
    assertEquals(setOf("JavaOperator", "TriggerDagRunOperator", "LoopGateOperator", "Scripted"), serialized.values.toSet())
  }

  @Test
  @DisplayName("Should send airflow as the owner of a task that sets none, and the owner it sets otherwise")
  fun ownerOfTheTask() {
    val dag = DagDef("d")
    dag.addTask(TaskDef("a", NoopTask::class.java))
    dag.addTask(TaskDef("b", NoopTask::class.java).config("owner", "sales"))
    assertEquals("airflow", started(dag, "a").owner)
    assertEquals("sales", started(dag, "b").owner)
  }

  @Test
  @DisplayName("Should send the owners of the Dag's tasks as the Dag's owner, without repeats, sorted, joined by a comma")
  fun ownerOfTheDag() {
    val dag = DagDef("d")
    dag.addTask(TaskDef("a", NoopTask::class.java).config("owner", "zed"))
    dag.addTask(TaskDef("b", NoopTask::class.java))
    dag.addTask(TaskDef("c", NoopTask::class.java).config("owner", "zed"))
    dag.addTask(TaskDef("d", NoopTask::class.java).config("owner", "alpha"))
    assertEquals("airflow, alpha, zed", started(dag, "a").dag.owner)
    assertEquals("airflow", started(DagDef("e").also { it.addTask("t", NoopTask::class.java) }).dag.owner)
  }

  @Test
  @DisplayName("Should send the tags as the Dag serializer writes them: sorted, without repeats, and none when there are none")
  fun tagsOfTheDag() {
    assertEquals(listOf("a", "b", "c"), started(dagWith("tags" to listOf("c", "a", "b", "a"))).dag.tags)
    assertEquals(emptyList<String>(), started(dagWith()).dag.tags)
    val dag = dagWith("tags" to listOf("c", "a"))
    @Suppress("UNCHECKED_CAST")
    assertEquals(serializeDag(dag, "", ".")["tags"], started(dag).dag.tags)
  }

  @Test
  @DisplayName("Should send the timetable a string schedule gives in its stored form, as Airflow builds it")
  fun timetableOfAStringSchedule() {
    fun timetable(vararg config: Pair<String, Any>) = started(dagWith(*config)).dag.timetable
    val simple = "airflow.timetables.simple."
    assertEquals(mapOf("__type" to "${simple}NullTimetable", "__var" to emptyMap<String, Any?>()), timetable())
    assertEquals(mapOf("__type" to "${simple}OnceTimetable", "__var" to emptyMap<String, Any?>()), timetable("schedule" to "@once"))
    assertEquals(
      mapOf("__type" to "${simple}ContinuousTimetable", "__var" to emptyMap<String, Any?>()),
      timetable("schedule" to "@continuous", "max_active_runs" to 1),
    )
    for (expression in listOf("@daily", "0 1 * * *", "@hourly")) {
      assertEquals(
        mapOf(
          "__type" to "airflow.timetables.trigger.CronTriggerTimetable",
          "__var" to mapOf("expression" to expression, "timezone" to "UTC", "interval" to 0.0, "run_immediately" to false),
        ),
        timetable("schedule" to expression),
        expression,
      )
    }
  }

  @Test
  @DisplayName("Should send the timezone of the Dag's start date with a cron schedule, as the Dag serializer writes it")
  fun timezoneOfACronSchedule() {
    val start = java.time.OffsetDateTime.parse("2026-01-01T00:00:00+02:00")
    val dag = dagWith("schedule" to "@daily", "start_date" to start)
    val form = started(dag).dag.timetable["__var"] as Map<*, *>
    assertEquals(7200, form["timezone"])
    assertEquals(serializeDag(dag, "", ".")["timezone"], form["timezone"])
  }

  @Test
  @DisplayName("Should send the timetable of a Timetable schedule exactly as the Dag serializer writes it, for every kind")
  fun timetableOfATimetableSchedule() {
    val kinds =
      listOf(
        Schedules.cron("0 3 * * *", "UTC"),
        Schedules.cron("@daily", "Europe/Amsterdam") { it.interval(java.time.Duration.ofHours(1)) },
        Schedules.cronDataInterval("0 3 * * *", "UTC"),
        Schedules.delta(java.time.Duration.ofHours(6)),
        Schedules.multipleCron(listOf("0 1 * * *", "0 2 * * *"), "UTC"),
      )
    for (kind in kinds) {
      val dag = dagWith("schedule" to kind)

      @Suppress("UNCHECKED_CAST")
      val written = serializeDag(dag, "", ".")["timetable"] as Map<String, Any?>
      assertEquals(written, started(dag).dag.timetable)
    }
  }

  @Test
  @DisplayName("Should list the inlets and outlets the task declares")
  fun assetsOfTheTask() {
    val dag = DagDef("d")
    dag
      .task<Void>("t", NoopTask::class.java)
      .inlets(Asset("in", "s3://lake/in"))
      .outlets(Asset("out", "s3://lake/out"))
    val message = started(dag)
    assertEquals(listOf("in"), message.inlets.map { it.name })
    assertEquals(listOf("s3://lake/in"), message.inlets.map { it.uri })
    assertEquals(listOf("out"), message.outlets.map { it.name })
    assertEquals(emptyList<Any>(), started(dagWith()).inlets)
  }

  @Test
  @DisplayName("Should refuse a Dag whose schedule cannot be serialized, which the sender then logs and goes on from")
  fun refusesAnInvalidSchedule() {
    val dag = dagWith("schedule" to "every tuesday")
    assertThrows(IllegalArgumentException::class.java) { started(dag) }
  }
}

class StopGate : UntilTask {
  override fun check(
    context: org.apache.airflow.sdk.Context,
    client: org.apache.airflow.sdk.Client,
  ) = org.apache.airflow.sdk
    .LoopDecision(true)
}
