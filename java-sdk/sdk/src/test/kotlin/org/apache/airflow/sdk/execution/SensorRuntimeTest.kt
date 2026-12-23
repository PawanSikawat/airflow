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

import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.PokeResult
import org.apache.airflow.sdk.SensorFixtures
import org.apache.airflow.sdk.SensorMode
import org.apache.airflow.sdk.SensorSettings
import org.apache.airflow.sdk.execution.comm.RescheduleTask
import org.apache.airflow.sdk.execution.comm.RetryTask
import org.apache.airflow.sdk.execution.comm.SucceedTask
import org.apache.airflow.sdk.execution.comm.TaskState
import org.apache.airflow.sdk.internal.BoundSensor
import org.apache.airflow.sdk.provider.BaseSensor
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import sun.misc.Signal
import java.lang.reflect.Modifier
import java.time.Duration
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

private const val GUARD = 5000

/** A sensor whose behaviour the test sets, as a Kotlin author writes one. Every poke counts, and a runaway loop fails after [GUARD]. */
open class ScriptedSensor : BaseSensor<Any?>() {
  override fun poke(
    context: Context,
    client: Client,
  ): PokeResult<Any?> {
    check(pokes.incrementAndGet() < GUARD) { "the sensor was poked $GUARD times" }
    return script(pokes.get())
  }

  override fun settings(): SensorSettings = settings

  init {
    created.incrementAndGet()
  }

  companion object {
    val pokes = AtomicInteger()
    val created = AtomicInteger()
    var script: (Int) -> PokeResult<Any?> = { PokeResult.done("v") }
    var settings: SensorSettings = SensorSettings.defaults().pokeInterval(Duration.ofMillis(2))

    fun reset() {
      pokes.set(0)
      created.set(0)
      script = { PokeResult.done("v") }
      settings = SensorSettings.defaults().pokeInterval(Duration.ofMillis(2))
    }
  }
}

/** Overrides onKill, so the SDK holds the stop signal and the wait between pokes ends at a stop. */
class KillableSensor : ScriptedSensor() {
  override fun onKill(
    context: Context,
    client: Client,
  ) {
    kills.incrementAndGet()
  }

  companion object {
    val kills = AtomicInteger()
  }
}

/** Overrides the hooks, and records what they saw in the order they ran. */
class HookedSensor : ScriptedSensor() {
  override fun preExecute(
    context: Context,
    client: Client,
  ) {
    events += "pre"
  }

  override fun postExecute(
    context: Context,
    client: Client,
    result: Any?,
  ) {
    events += "post:$result"
  }

  companion object {
    val events = mutableListOf<String>()
  }
}

/** A sensor with something to bind before it pokes, as a generated one has. [bind] fails when [failBind] is set. */
class BindingSensor :
  ScriptedSensor(),
  BoundSensor {
  override fun bind(
    context: Context,
    client: Client,
  ) {
    events += "bind"
    failBind?.let { throw it }
  }

  override fun preExecute(
    context: Context,
    client: Client,
  ) {
    events += "pre"
  }

  companion object {
    val events = mutableListOf<String>()
    var failBind: Exception? = null
  }
}

/** A Kotlin sensor of a non-null type with a postExecute override, which is the case the KDoc of BaseSensor warns about. */
class NonNullPostSensor : BaseSensor<String>() {
  override fun poke(
    context: Context,
    client: Client,
  ): PokeResult<String> = PokeResult.done(null)

  override fun postExecute(
    context: Context,
    client: Client,
    result: String,
  ) = Unit
}

/** The same sensor with the nullable type argument that the KDoc says to declare. */
class NullablePostSensor : BaseSensor<String?>() {
  override fun poke(
    context: Context,
    client: Client,
  ): PokeResult<String?> = PokeResult.done(null)

  override fun postExecute(
    context: Context,
    client: Client,
    result: String?,
  ) = Unit
}

/** A class between a sensor and its subclass, which overrides nothing: Kotlin writes forwarding stubs into it. */
abstract class MidSensor : BaseSensor<String>()

class DerivedFromMid : MidSensor() {
  override fun poke(
    context: Context,
    client: Client,
  ): PokeResult<String> = PokeResult.done("m")
}

@Timeout(value = 60, unit = TimeUnit.SECONDS)
internal class SensorRuntimeTest {
  @BeforeEach
  fun reset() {
    ScriptedSensor.reset()
    KillableSensor.kills.set(0)
    HookedSensor.events.clear()
    BindingSensor.events.clear()
    BindingSensor.failBind = null
    SensorFixtures.POKES.set(0)
    LogSender.messages.clear()
  }

  private fun dagWith(
    cls: Class<out org.apache.airflow.sdk.TaskDefinition>,
    config: (org.apache.airflow.sdk.TaskDef) -> Unit = {},
  ): org.apache.airflow.sdk.Bundle {
    val dag = DagDef("test_dag")
    config(
      dag.tasks.getOrPut("t") {
        org.apache.airflow.sdk.TaskDef
          .of("t", "test_dag", cls)
          .also { dag.addTask(it) }
      },
    )
    return org.apache.airflow.sdk
      .Bundle(listOf(dag))
  }

  private fun run(
    cls: Class<out org.apache.airflow.sdk.TaskDefinition> = ScriptedSensor::class.java,
    shouldRetry: Boolean = false,
    transport: OperatorTransport = OperatorTransport(),
    env: (String) -> String? = { null },
    config: (org.apache.airflow.sdk.TaskDef) -> Unit = {},
    cancellation: Cancellation? = null,
  ): Any {
    val details = operatorDetails("t", kwargs = null, shouldRetry = shouldRetry)
    return TaskRunner.runTask(
      dagWith(cls, config),
      details,
      org.apache.airflow.sdk
        .Client(details, transport),
      cancellation,
      env,
    )
  }

  @Test
  fun `execute is final, so a sensor cannot replace the loop`() {
    assertTrue(Modifier.isFinal(BaseSensor::class.java.getMethod("execute", Context::class.java, Client::class.java).modifiers))
  }

  @Test
  fun `a sensor that is done with a value pushes it as return_value`() {
    ScriptedSensor.script = { if (it < 3) PokeResult.notDone() else PokeResult.done("ready") }
    val transport = OperatorTransport()

    val result = run(transport = transport)

    assertInstanceOf(SucceedTask::class.java, result)
    assertEquals(listOf("return_value" to "ready"), transport.xComs)
    assertEquals(3, ScriptedSensor.pokes.get())
  }

  @Test
  fun `done with no value pushes nothing, and a poke that is done with a falsy value pushes it`() {
    for ((value, pushed) in listOf<Pair<Any?, Boolean>>(
      null to false,
      0 to true,
      "" to true,
      false to true,
      emptyList<String>() to true,
      0.0 to true,
    )) {
      val transport = OperatorTransport()
      ScriptedSensor.script = { PokeResult.done(value) }

      assertInstanceOf(SucceedTask::class.java, run(transport = transport), "$value")

      assertEquals(if (pushed) listOf("return_value" to value) else emptyList<Pair<String, Any?>>(), transport.xComs, "done($value)")
    }
  }

  @Test
  fun `do_xcom_push false pushes nothing`() {
    ScriptedSensor.script = { PokeResult.done("v") }
    val transport = OperatorTransport()

    run(transport = transport, config = { it.config("do_xcom_push", false) })

    assertEquals(emptyList<Pair<String, Any?>>(), transport.xComs)
  }

  @Test
  fun `a sensor of Void that is done pushes nothing, from Java`() {
    val transport = OperatorTransport()

    assertInstanceOf(SucceedTask::class.java, run(SensorFixtures.DoneWithNothing::class.java, transport = transport))

    assertEquals(emptyList<Pair<String, Any?>>(), transport.xComs)
  }

  @Test
  fun `a sensor written in Java runs with the settings it declares`() {
    val transport = OperatorTransport()

    run(SensorFixtures.Waits::class.java, transport = transport)

    assertEquals(3, SensorFixtures.POKES.get())
    assertEquals(listOf("return_value" to "ready"), transport.xComs)
  }

  @Test
  fun `a poke that returns null fails with a message that says what to return`() {
    val result = run(SensorFixtures.ReturnsNull::class.java)

    assertEquals(TaskState.State.FAILED, assertInstanceOf(TaskState::class.java, result).state)
    val error = LogSender.messages.single { it.level == Level.ERROR }
    assertEquals("Error executing task", error.event)
    assertTrue(error.arguments["error"].toString().contains("returned null from poke; return PokeResult.done(...) or PokeResult.notDone()"))
  }

  @Test
  fun `one object is created for a run, and every poke is on it`() {
    ScriptedSensor.script = { if (it < 4) PokeResult.notDone() else PokeResult.done("v") }

    run()

    assertEquals(1, ScriptedSensor.created.get())
    assertEquals(4, ScriptedSensor.pokes.get())
  }

  @Test
  fun `a sensor in reschedule mode that is not done reschedules the task and pushes nothing`() {
    ScriptedSensor.script = { PokeResult.notDone() }
    ScriptedSensor.settings = SensorSettings.defaults().mode(SensorMode.RESCHEDULE).pokeInterval(Duration.ofMinutes(5))
    val transport = OperatorTransport()

    val result = run(transport = transport, shouldRetry = true)

    val reschedule = assertInstanceOf(RescheduleTask::class.java, result)
    assertEquals("up_for_reschedule", reschedule.state)
    assertEquals(1, ScriptedSensor.pokes.get())
    assertEquals(emptyList<Pair<String, Any?>>(), transport.xComs)
    assertEquals(emptyList<String>(), LogSender.messages.filter { it.level == Level.ERROR }.map { it.event })
    val wait = Duration.between(reschedule.endDate, reschedule.rescheduleDate)
    assertTrue(wait >= Duration.ofMinutes(5) - Duration.ofSeconds(2) && wait <= Duration.ofMinutes(5) + Duration.ofSeconds(2), "$wait")
  }

  @Test
  fun `the config of the task overrides the settings of the class`() {
    ScriptedSensor.script = { PokeResult.notDone() }
    ScriptedSensor.settings = SensorSettings.defaults().mode(SensorMode.POKE).pokeInterval(Duration.ofMinutes(5))

    val result = run(config = { it.config("mode", SensorMode.RESCHEDULE).config("poke_interval", Duration.ofSeconds(90)) })

    val reschedule = assertInstanceOf(RescheduleTask::class.java, result)
    val wait = Duration.between(reschedule.endDate, reschedule.rescheduleDate)
    assertTrue(wait >= Duration.ofSeconds(88) && wait <= Duration.ofSeconds(92), "$wait")
  }

  @Test
  fun `a reschedule that has a count and a first date times out from that date, without a retry`() {
    ScriptedSensor.script = { PokeResult.notDone() }
    ScriptedSensor.settings =
      SensorSettings
        .defaults()
        .mode(SensorMode.RESCHEDULE)
        .pokeInterval(Duration.ofSeconds(1))
        .timeout(Duration.ofSeconds(60))
    val details = operatorDetails("t", kwargs = null, shouldRetry = true)
    details.tiContext.taskRescheduleCount = 2
    details.tiContext.firstTaskRescheduleStartDate =
      java.time.OffsetDateTime
        .now()
        .minusSeconds(600)
        .toString()

    val result =
      TaskRunner.runTask(
        dagWith(ScriptedSensor::class.java),
        details,
        org.apache.airflow.sdk
          .Client(details, OperatorTransport()),
      )

    assertEquals(TaskState.State.FAILED, assertInstanceOf(TaskState::class.java, result).state, "no RetryTask although should_retry")
    assertTrue(LogSender.messages.any { it.arguments["error"].toString().contains("Sensor has timed out; run duration of 6") })
  }

  @Test
  fun `a reschedule with a count and no date in the context asks the supervisor for it`() {
    ScriptedSensor.script = { PokeResult.notDone() }
    ScriptedSensor.settings =
      SensorSettings
        .defaults()
        .mode(SensorMode.RESCHEDULE)
        .pokeInterval(Duration.ofSeconds(1))
        .timeout(Duration.ofSeconds(60))
    val details = operatorDetails("t", kwargs = null)
    details.tiContext.taskRescheduleCount = 1
    val asked = AtomicInteger()
    val transport =
      object : org.apache.airflow.sdk.execution.Client by OperatorTransport() {
        override fun getTaskRescheduleStartDate(tiId: java.util.UUID): java.time.OffsetDateTime? {
          asked.incrementAndGet()
          return java.time.OffsetDateTime
            .now()
            .minusSeconds(600)
        }
      }

    val result =
      TaskRunner.runTask(
        dagWith(ScriptedSensor::class.java),
        details,
        org.apache.airflow.sdk
          .Client(details, transport),
      )

    assertEquals(1, asked.get())
    assertEquals(TaskState.State.FAILED, assertInstanceOf(TaskState::class.java, result).state)
  }

  @Test
  fun `a timeout fails the task without a retry, and softFail skips it`() {
    ScriptedSensor.script = { PokeResult.notDone() }
    ScriptedSensor.settings = SensorSettings.defaults().pokeInterval(Duration.ofMillis(5)).timeout(Duration.ofMillis(20))

    val failed = run(shouldRetry = true)
    assertEquals(TaskState.State.FAILED, assertInstanceOf(TaskState::class.java, failed).state)

    ScriptedSensor.settings = ScriptedSensor.settings.softFail(true)
    val skipped = run(shouldRetry = true)
    assertEquals(TaskState.State.SKIPPED, assertInstanceOf(TaskState::class.java, skipped).state)
  }

  @Test
  fun `an ordinary failure of a poke retries when should_retry is set`() {
    ScriptedSensor.script = { throw IllegalStateException("boom") }

    assertInstanceOf(RetryTask::class.java, run(shouldRetry = true))
    assertEquals(TaskState.State.FAILED, assertInstanceOf(TaskState::class.java, run(shouldRetry = false)).state)
  }

  @Test
  fun `the default timeout reaches the sensor through the environment the runner was given`() {
    ScriptedSensor.script = { PokeResult.notDone() }
    ScriptedSensor.settings = SensorSettings.defaults().pokeInterval(Duration.ofMillis(5))

    val result = run(env = { if (it == "AIRFLOW__SENSORS__DEFAULT_TIMEOUT") "0.03" else null }, shouldRetry = true)

    assertEquals(TaskState.State.FAILED, assertInstanceOf(TaskState::class.java, result).state)
    assertTrue(LogSender.messages.any { it.arguments["error"].toString().contains("exceeds the specified timeout of 0.03.") })
  }

  @Test
  fun `a bad default timeout fails the task without a retry, before anything is poked`() {
    val result = run(env = { if (it == "AIRFLOW__SENSORS__DEFAULT_TIMEOUT") "abc" else null }, shouldRetry = true)

    assertEquals(TaskState.State.FAILED, assertInstanceOf(TaskState::class.java, result).state)
    assertEquals(0, ScriptedSensor.pokes.get())
    assertTrue(
      LogSender.messages.any {
        it.arguments["error"].toString().contains(
          "AIRFLOW__SENSORS__DEFAULT_TIMEOUT is \"abc\", which is not a non-negative number of seconds",
        )
      },
    )
  }

  @Test
  fun `a timeout that the sensor sets is used whatever the environment says`() {
    ScriptedSensor.settings = SensorSettings.defaults().pokeInterval(Duration.ofMillis(2)).timeout(Duration.ofSeconds(30))

    assertInstanceOf(SucceedTask::class.java, run(env = { "abc" }))
  }

  @Test
  fun `a sensor is not a Task, and a sensor class that cannot be created fails without a retry`() {
    class NoPublicConstructor private constructor() : BaseSensor<String>() {
      override fun poke(
        context: Context,
        client: Client,
      ): PokeResult<String> = PokeResult.done("x")
    }

    val result = run(NoPublicConstructor::class.java, shouldRetry = true)

    assertEquals(TaskState.State.FAILED, assertInstanceOf(TaskState::class.java, result).state)
  }

  @Test
  fun `the hooks of Operator run around the loop, and postExecute gets what the loop returned`() {
    ScriptedSensor.script = { if (it < 2) PokeResult.notDone() else PokeResult.done("final") }

    run(HookedSensor::class.java)

    assertEquals(listOf("pre", "post:final"), HookedSensor.events)
    assertEquals(listOf("resolve", "construct", "preExecute", "execute", "postExecute", "push"), stepsLogged())
  }

  @Test
  fun `a sensor that overrides no hook has none, whatever the interface in between is`() {
    for (cls in listOf(ScriptedSensor::class.java, DerivedFromMid::class.java, SensorFixtures.Waits::class.java)) {
      val operator = SensorOperator(cls.getDeclaredConstructor().newInstance())

      assertFalse(operator.hasPreExecute, cls.simpleName)
      assertFalse(operator.hasPostExecute, cls.simpleName)
      assertNull(
        operator.stopHook(
          org.apache.airflow.sdk
            .Client(operatorDetails("t", null), OperatorTransport()),
        ),
        cls.simpleName,
      )
    }
    val hooked = SensorOperator(HookedSensor())
    assertTrue(hooked.hasPreExecute)
    assertTrue(hooked.hasPostExecute)
    assertNotNull(
      SensorOperator(KillableSensor()).stopHook(
        org.apache.airflow.sdk
          .Client(operatorDetails("t", null), OperatorTransport()),
      ),
    )
  }

  @Test
  fun `a sensor with a bind step is bound once, before preExecute and before the first poke`() {
    ScriptedSensor.settings = ScriptedSensor.settings.silentFail(true)
    var bindsBeforeFirstPoke = -1
    ScriptedSensor.script = {
      if (it == 1) bindsBeforeFirstPoke = BindingSensor.events.count { e -> e == "bind" }
      if (it < 3) PokeResult.notDone() else PokeResult.done("v")
    }

    assertInstanceOf(SucceedTask::class.java, run(BindingSensor::class.java))

    assertEquals(listOf("bind", "pre"), BindingSensor.events)
    assertEquals(1, bindsBeforeFirstPoke)
    assertEquals(3, ScriptedSensor.pokes.get())
  }

  @Test
  fun `a failing bind fails the task at once and retries, whatever silentFail or neverFail say`() {
    for (settings in listOf(
      SensorSettings.defaults(),
      SensorSettings.defaults().silentFail(true),
      SensorSettings.defaults().neverFail(true),
      SensorSettings.defaults().softFail(true),
    )) {
      ScriptedSensor.reset()
      BindingSensor.events.clear()
      BindingSensor.failBind = IllegalStateException("the owner could not be made")
      ScriptedSensor.settings = settings.pokeInterval(Duration.ofMillis(2))

      val result = run(BindingSensor::class.java, shouldRetry = true)

      assertInstanceOf(RetryTask::class.java, result, settings.toString())
      assertEquals(0, ScriptedSensor.pokes.get(), settings.toString())
      assertEquals(listOf("bind"), BindingSensor.events, "preExecute does not run after a failed bind")
    }
  }

  @Test
  fun `a failing bind fails the task for good when it has no retries left`() {
    BindingSensor.failBind = IllegalStateException("boom")
    ScriptedSensor.settings = ScriptedSensor.settings.neverFail(true)

    val result = run(BindingSensor::class.java, shouldRetry = false)

    assertEquals(TaskState.State.FAILED, assertInstanceOf(TaskState::class.java, result).state)
  }

  @Test
  fun `a Kotlin sensor that is done with null declares a nullable type, or its postExecute fails`() {
    assertInstanceOf(SucceedTask::class.java, run(NullablePostSensor::class.java))

    val result = run(NonNullPostSensor::class.java, shouldRetry = false)

    assertEquals(TaskState.State.FAILED, assertInstanceOf(TaskState::class.java, result).state)
  }

  @Test
  fun `a sensor that does not hold the stop signal waits with a sleep that needs none`() {
    // With a Cancellation that holds nothing, asking for a stop request throws: the sensor must not ask.
    ScriptedSensor.script = { if (it < 3) PokeResult.notDone() else PokeResult.done("v") }

    Cancellation().use { cancellation ->
      assertInstanceOf(SucceedTask::class.java, run(cancellation = cancellation))
    }
    assertEquals(3, ScriptedSensor.pokes.get())
  }

  @Test
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun `a stop request wakes the wait of a sensor that overrides onKill, and the loop ends`() =
    withSignalRecorder("TERM") { recorded ->
      ScriptedSensor.settings = SensorSettings.defaults().pokeInterval(Duration.ofMinutes(10))
      ScriptedSensor.script = {
        if (it == 1) Signal.raise(Signal("TERM"))
        PokeResult.notDone()
      }
      val started = System.nanoTime()

      Cancellation().use { cancellation ->
        val result = run(KillableSensor::class.java, cancellation = cancellation)
        cancellation.finish()

        assertEquals(TaskState.State.FAILED, assertInstanceOf(TaskState::class.java, result).state)
      }

      assertEquals(1, KillableSensor.kills.get(), "onKill was called once")
      assertEquals(1, ScriptedSensor.pokes.get(), "no poke followed the stop")
      assertTrue(Duration.ofNanos(System.nanoTime() - started) < Duration.ofSeconds(20), "the wait of ten minutes ended at the stop")
      assertEquals(emptyList<String>(), recorded.toList(), "the JVM did not get the signal")
      assertTrue(LogSender.messages.any { it.arguments["error"].toString().contains("Airflow asked the sensor to stop") })
    }

  @Test
  @Timeout(value = 30, unit = TimeUnit.SECONDS)
  fun `a poke that fails because of a stop request is not skipped by neverFail`() =
    withSignalRecorder("TERM") { _ ->
      ScriptedSensor.settings = SensorSettings.defaults().pokeInterval(Duration.ofMillis(2)).neverFail(true)
      ScriptedSensor.script = {
        Signal.raise(Signal("TERM"))
        // The signal is handled on a thread of its own: wait for onKill, which runs after the request is recorded.
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
        while (KillableSensor.kills.get() == 0 && System.nanoTime() < deadline) Thread.sleep(2)
        throw IllegalStateException("connection closed by the stop")
      }

      Cancellation().use { cancellation ->
        val result = run(KillableSensor::class.java, cancellation = cancellation)
        cancellation.finish()

        assertEquals(TaskState.State.FAILED, assertInstanceOf(TaskState::class.java, result).state, "not SKIPPED")
      }

      assertEquals(1, ScriptedSensor.pokes.get(), "the loop ended at the first poke")
    }

  private fun stepsLogged(): List<String> = LogSender.messages.filter { it.event == "Operator step" }.map { it.arguments["step"] as String }
}
