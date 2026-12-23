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

import org.apache.airflow.sdk.Airflow
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.TaskDef
import org.apache.airflow.sdk.execution.comm.SucceedTask
import org.apache.airflow.sdk.internal.OperatorBuilder
import org.apache.airflow.sdk.provider.Operator
import org.apache.airflow.sdk.provider.ProviderOperator
import org.junit.jupiter.api.Assertions
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import sun.misc.Signal
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

/** What an [Killable]'s `onKill` saw, written from the signal thread. */
class KillRecord(
  val cancelledBefore: Boolean,
  val thread: String,
)

/** An operator that raises a stop signal at the step the test names, and records what `onKill` saw. */
@ProviderOperator(module = "ops.kill", name = "Killable")
class Killable : Operator<String> {
  @JvmField
  @Airflow.Param(templated = true)
  var text: String? = null

  override fun preExecute(
    context: Context,
    client: Client,
  ) = stopAt("preExecute")

  override fun execute(
    context: Context,
    client: Client,
  ): String {
    stopAt("execute")
    return "ok"
  }

  override fun postExecute(
    context: Context,
    client: Client,
    result: String,
  ) = stopAt("postExecute")

  override fun onKill(
    context: Context,
    client: Client,
  ) {
    kills += KillRecord(context.isCancelled(), Thread.currentThread().name)
    killed.countDown()
    when (behaviour) {
      "throw" -> throw IllegalStateException("onKill failed")
      "block" -> {
        Thread.sleep(300)
        blocked = true
      }
    }
  }

  companion object {
    @Volatile var step = ""

    @Volatile var signal = "TERM"

    @Volatile var twice = false

    @Volatile var behaviour = "return"

    @Volatile var blocked = false
    val kills = java.util.Collections.synchronizedList(mutableListOf<KillRecord>())
    var killed = CountDownLatch(1)

    fun reset(
      step: String = "",
      signal: String = "TERM",
      twice: Boolean = false,
      behaviour: String = "return",
    ) {
      this.step = step
      this.signal = signal
      this.twice = twice
      this.behaviour = behaviour
      blocked = false
      kills.clear()
      killed = CountDownLatch(1)
    }

    /** Raises the stop signal when [name] is the step to stop at, and waits until `onKill` has been called. */
    fun stopAt(name: String) {
      if (step != name) return
      Signal.raise(Signal(signal))
      Assertions.assertTrue(killed.await(10, TimeUnit.SECONDS), "onKill was not called for a stop at $name ")
      if (twice) Signal.raise(Signal(signal))
    }
  }
}

/** An operator with no onKill, which asks whether it was asked to stop. */
@ProviderOperator(module = "ops.kill", name = "Deaf")
class Deaf : Operator<String> {
  override fun execute(
    context: Context,
    client: Client,
  ): String =
    try {
      context.isCancelled()
      "answered"
    } catch (e: TaskCannotSeeStopRequestException) {
      "cannot see"
    }
}

@Timeout(value = 60, unit = TimeUnit.SECONDS)
class OperatorKillTest {
  private fun taskOf(cls: Class<*>) = TaskDef("t", OperatorBuilder.of<Any?>(cls, cls.simpleName).build())

  private fun killable(): TaskDef = taskOf(Killable::class.java)

  private val kwargs get() = listOf(literalBinding("text", "{{ ds }}"))

  private fun transport(step: String) =
    OperatorTransport(mapOf("up" to "x")).also {
      when (step) {
        "construct" -> it.beforeRead = { Killable.stopAt("construct") }
        "render" -> it.render = { values -> Killable.stopAt("render").let { values } }
        "push" -> it.beforePush = { Killable.stopAt("push") }
      }
    }

  /** Runs the operator with the signal `Cancellation` takes, and returns the result and whether the report waited for onKill. */
  private fun runStopped(
    task: TaskDef,
    step: String,
    binding: List<Map<String, Any?>> = kwargs,
  ): Pair<Any, OperatorTransport> {
    val transport = transport(step)
    val details = operatorDetails("t", if (step == "construct") listOf(xcomBinding("text", "up")) else binding)
    var result: Any? = null
    Cancellation().use { cancellation ->
      result =
        TaskRunner.runTask(
          bundleOf(task),
          details,
          org.apache.airflow.sdk
            .Client(details, transport),
          cancellation,
        )
      cancellation.finish()
    }
    return result!! to transport
  }

  @Test
  @DisplayName("Should call onKill once, after isCancelled turned true, for a stop at every step by SIGTERM")
  @Timeout(value = 120, unit = TimeUnit.SECONDS)
  fun shouldCallOnKillForAStopAtEveryStepBySigterm() = everyStep("TERM")

  // A JVM started in the background ignores SIGINT, and then the test is skipped.
  @Test
  @DisplayName("Should call onKill once, after isCancelled turned true, for a stop at every step by SIGINT")
  @Timeout(value = 120, unit = TimeUnit.SECONDS)
  fun shouldCallOnKillForAStopAtEveryStepBySigint() = everyStep("INT")

  private fun everyStep(signal: String) =
    withSignalRecorder(signal) { recorded ->
      for (step in listOf("construct", "render", "preExecute", "execute", "postExecute", "push")) {
        Killable.reset(step = step, signal = signal)
        val (result, transport) = runStopped(killable(), step)
        val label = "$step by SIG$signal"

        Assertions.assertEquals(1, Killable.kills.size, label)
        Assertions.assertTrue(Killable.kills.single().cancelledBefore, "isCancelled was true before onKill: $label")
        Assertions.assertNotEquals(Thread.currentThread().name, Killable.kills.single().thread, "a thread of its own: $label")
        // The run was not ended by the stop: it goes on, as StoppableTask does, and reports what it reaches.
        Assertions.assertInstanceOf(SucceedTask::class.java, result, label)
        Assertions.assertEquals(listOf("return_value" to "ok"), transport.xComs, label)
        Assertions.assertEquals(emptyList<String>(), recorded.toList(), "the JVM did not get the signal: $label")
      }
    }

  @Test
  @DisplayName("Should hand a second signal to the JVM and call onKill once")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldHandASecondSignalToTheJvm() =
    withSignalRecorder("TERM") { recorded ->
      Killable.reset(step = "execute", twice = true)

      runStopped(killable(), "execute")

      Assertions.assertEquals(1, Killable.kills.size)
      Assertions.assertEquals(listOf("SIGTERM"), pollSignals(recorded, 1))
    }

  @Test
  @DisplayName("Should hand the signal to the JVM when onKill throws")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldHandTheSignalBackWhenOnKillThrows() =
    withSignalRecorder("TERM") { recorded ->
      Killable.reset(step = "execute", behaviour = "throw")

      runStopped(killable(), "execute")

      Assertions.assertEquals(listOf("SIGTERM"), pollSignals(recorded, 1))
    }

  @Test
  @DisplayName("Should report only after onKill returned")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldWaitForOnKillBeforeReporting() =
    withSignalRecorder("TERM") {
      Killable.reset(step = "execute", behaviour = "block")

      runStopped(killable(), "execute")

      Assertions.assertTrue(Killable.blocked, "finish waited for onKill")
    }

  @Test
  @DisplayName("Should not call onKill for a stop after the run ended, and hold the signal until the result is sent")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldNotCallOnKillAfterTheRun() =
    withSignalRecorder("TERM") { recorded ->
      Killable.reset()
      val details = operatorDetails("t", kwargs)
      val transport = OperatorTransport()

      Cancellation().use { cancellation ->
        TaskRunner.runTask(
          bundleOf(killable()),
          details,
          org.apache.airflow.sdk
            .Client(details, transport),
          cancellation,
        )
        cancellation.finish()
        Signal.raise(Signal("TERM"))
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
        while (!cancellation.check()) {
          Assertions.assertTrue(System.nanoTime() < deadline, "the held signal was never seen")
          Thread.sleep(10)
        }
      }

      Assertions.assertEquals(0, Killable.kills.size)
      Assertions.assertEquals(emptyList<String>(), recorded.toList(), "the SDK held the signal")
    }

  @Test
  @DisplayName("Should leave the signal to the JVM and make isCancelled throw for an operator with no onKill")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldLeaveTheSignalAloneWithoutOnKill() =
    withSignalRecorder("TERM") { recorded ->
      val details = operatorDetails("t")
      val transport = OperatorTransport()

      val result =
        Cancellation().use {
          TaskRunner.runTask(
            bundleOf(taskOf(Deaf::class.java)),
            details,
            org.apache.airflow.sdk
              .Client(details, transport),
            it,
          )
        }
      Signal.raise(Signal("TERM"))

      Assertions.assertInstanceOf(SucceedTask::class.java, result)
      Assertions.assertEquals(listOf("return_value" to "cannot see"), transport.xComs)
      Assertions.assertEquals(listOf("SIGTERM"), pollSignals(recorded, 1))
    }
}
