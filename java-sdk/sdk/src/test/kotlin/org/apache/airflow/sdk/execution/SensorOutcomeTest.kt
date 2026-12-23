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

import org.apache.airflow.sdk.AirflowSkipException
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.Task
import org.apache.airflow.sdk.TaskDef
import org.apache.airflow.sdk.execution.comm.RescheduleTask
import org.apache.airflow.sdk.execution.comm.RetryTask
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.comm.TaskState
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.UUID
import java.util.concurrent.TimeUnit
import org.apache.airflow.sdk.execution.Client as TransportClient

/** How the runner ends a run that a sensor ends by reschedule, by its own timeout, or by skip. */
@Timeout(value = 30, unit = TimeUnit.SECONDS)
internal class SensorOutcomeTest {
  class Reschedules : Task {
    override fun execute(
      context: Context,
      client: Client,
    ): Unit = throw RescheduleException(at)

    companion object {
      val at: OffsetDateTime = OffsetDateTime.parse("2026-12-24T12:30:00.123456+05:30")
    }
  }

  class TimesOut : Task {
    override fun execute(
      context: Context,
      client: Client,
    ): Unit = throw SensorFailureException("Sensor has timed out; run duration of 301.2 seconds exceeds the specified timeout of 300.0.")
  }

  class Skips : Task {
    override fun execute(
      context: Context,
      client: Client,
    ): Unit = throw AirflowSkipException("Skipping due to neverFail is set to true.")
  }

  class ReadsItsRun : Task {
    override fun execute(
      context: Context,
      client: Client,
    ) {
      seen = context.sensorRun
    }

    companion object {
      var seen: SensorRun? = null
    }
  }

  private fun run(
    task: Class<out Task>,
    shouldRetry: Boolean,
    transport: TransportClient = OperatorTransport(),
    details: StartupDetails = operatorDetails("t", kwargs = null, shouldRetry = shouldRetry),
  ): Any = runTask(bundleOf(TaskDef("t", task)), details, Client(details, transport))

  @Test
  fun `a reschedule ends the run as up_for_reschedule, whatever should_retry says`() {
    for (shouldRetry in listOf(false, true)) {
      val transport = OperatorTransport()
      LogSender.messages.clear()

      val result = run(Reschedules::class.java, shouldRetry, transport)

      val reschedule = assertInstanceOf(RescheduleTask::class.java, result, "shouldRetry=$shouldRetry")
      assertEquals("up_for_reschedule", reschedule.state)
      assertEquals("RescheduleTask", reschedule.type)
      assertEquals(Reschedules.at.toInstant(), reschedule.rescheduleDate.toInstant())
      assertEquals(ZoneOffset.UTC, reschedule.rescheduleDate.offset, "the date is sent in UTC")
      assertTrue(reschedule.endDate != null)
      assertEquals(emptyList<Pair<String, Any?>>(), transport.xComs, "a reschedule pushes nothing")
      assertEquals(
        emptyList<String>(),
        LogSender.messages.filter { it.level == Level.ERROR }.map { it.event },
        "a reschedule is not logged as an error",
      )
      assertEquals(
        listOf("Rescheduling task, marking task as UP_FOR_RESCHEDULE"),
        LogSender.messages.filter { it.event.startsWith("Rescheduling") }.map { it.event },
      )
    }
  }

  @Test
  fun `a reschedule frame decodes as a RescheduleTask and keeps its dates to the microsecond`() {
    val sent = TaskResult.reschedule(Reschedules.at, OffsetDateTime.parse("2026-12-24T07:00:00.654321Z"))

    val buffers = Frame.encodeRequest(7, sent)
    val decoded = Frame.decode(buffers.flatMap { it.toByteArray().asList() }.toByteArray())

    assertEquals(7, decoded.id)
    val body = assertInstanceOf(RescheduleTask::class.java, decoded.body)
    assertEquals("RescheduleTask", body.type)
    assertEquals("up_for_reschedule", body.state)
    assertEquals(sent.rescheduleDate.toInstant(), body.rescheduleDate.toInstant())
    assertEquals(sent.endDate.toInstant(), body.endDate.toInstant())
    assertEquals(123456000, body.rescheduleDate.nano)
  }

  @Test
  fun `a sensor failure fails the run without a retry, whatever should_retry says`() {
    for (shouldRetry in listOf(false, true)) {
      val result = run(TimesOut::class.java, shouldRetry)

      val failed = assertInstanceOf(TaskState::class.java, result, "shouldRetry=$shouldRetry")
      assertEquals(TaskState.State.FAILED, failed.state, "shouldRetry=$shouldRetry")
    }
  }

  @Test
  fun `an ordinary failure still retries when should_retry is set`() {
    class Boom : Task {
      override fun execute(
        context: Context,
        client: Client,
      ): Unit = throw IllegalStateException("boom")
    }

    assertInstanceOf(RetryTask::class.java, run(Boom::class.java, shouldRetry = true))
  }

  @Test
  fun `a skip ends the run as skipped, whatever should_retry says`() {
    for (shouldRetry in listOf(false, true)) {
      val result = run(Skips::class.java, shouldRetry)

      assertEquals(TaskState.State.SKIPPED, assertInstanceOf(TaskState::class.java, result).state, "shouldRetry=$shouldRetry")
    }
  }

  @Test
  fun `the context carries the reschedule count and the first date of the try`() {
    val details = operatorDetails("t", kwargs = null)
    details.tiContext.taskRescheduleCount = 3
    details.tiContext.firstTaskRescheduleStartDate = "2026-12-24T10:00:00.5Z"
    ReadsItsRun.seen = null

    run(ReadsItsRun::class.java, shouldRetry = false, details = details)

    val seen = ReadsItsRun.seen!!
    assertEquals(3, seen.rescheduleCount)
    assertEquals(OffsetDateTime.parse("2026-12-24T10:00:00.5Z"), seen.firstStart)
  }

  @Test
  fun `a context with no reschedules has a count of zero and no date`() {
    ReadsItsRun.seen = null

    run(ReadsItsRun::class.java, shouldRetry = false)

    assertEquals(0, ReadsItsRun.seen!!.rescheduleCount)
    assertNull(ReadsItsRun.seen!!.firstStart)
  }

  @Test
  fun `the run asks the supervisor for the first date of its own task instance`() {
    val details = operatorDetails("t", kwargs = null)
    val asked = mutableListOf<UUID>()
    val transport =
      object : TransportClient by OperatorTransport() {
        override fun getTaskRescheduleStartDate(tiId: UUID): OffsetDateTime? {
          asked += tiId
          return OffsetDateTime.parse("2026-12-24T09:00:00Z")
        }
      }
    ReadsItsRun.seen = null

    run(ReadsItsRun::class.java, shouldRetry = false, transport = transport, details = details)

    assertTrue(asked.isEmpty(), "nothing is asked until a sensor needs it")
    assertEquals(OffsetDateTime.parse("2026-12-24T09:00:00Z"), ReadsItsRun.seen!!.fetchFirstStart!!())
    assertEquals(listOf(details.ti.id), asked)
  }
}
