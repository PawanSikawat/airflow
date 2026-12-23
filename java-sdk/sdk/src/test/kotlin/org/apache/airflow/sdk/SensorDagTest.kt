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

package org.apache.airflow.sdk

import org.apache.airflow.sdk.execution.serializeDag
import org.apache.airflow.sdk.internal.Refs
import org.apache.airflow.sdk.provider.BaseSensor
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import java.time.Duration
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/** A sensor that counts the objects made of it, and says how it waits through [mode]. */
open class DagSideSensor : BaseSensor<String>() {
  init {
    created.incrementAndGet()
  }

  override fun poke(
    context: Context,
    client: Client,
  ): PokeResult<String> = PokeResult.done("x")

  override fun settings(): SensorSettings = SensorSettings.defaults().let { s -> mode?.let { s.mode(it) } ?: s }

  companion object {
    val created = AtomicInteger()
    var mode: SensorMode? = null
  }
}

class ReschedulingSensor : DagSideSensor() {
  override fun settings(): SensorSettings =
    SensorSettings
      .defaults()
      .mode(SensorMode.RESCHEDULE)
      .pokeInterval(Duration.ofMinutes(5))
      .timeout(Duration.ofHours(1))
      .maxWait(Duration.ofMinutes(10))
      .exponentialBackoff(true)
      .silentFail(true)
}

class BothFlagsSensor : DagSideSensor() {
  override fun settings(): SensorSettings = SensorSettings.defaults().softFail(true).neverFail(true)
}

class ThrowingConstructorSensor : DagSideSensor() {
  init {
    throw IllegalStateException("no connection to the service")
  }
}

class ThrowingSettingsSensor : DagSideSensor() {
  override fun settings(): SensorSettings = throw IllegalStateException("settings are not ready")
}

class PrivateConstructorSensor private constructor() : DagSideSensor()

private class NotATask : TaskDefinition

internal class SensorNoop : Task {
  override fun execute(
    context: Context,
    client: Client,
  ) = Unit
}

@Timeout(value = 30, unit = TimeUnit.SECONDS)
internal class SensorDagTest {
  @BeforeEach
  fun reset() {
    DagSideSensor.created.set(0)
    DagSideSensor.mode = null
  }

  @Suppress("UNCHECKED_CAST")
  private fun serialized(dag: DagDef): Map<String, Map<String, Any?>> =
    (serializeDag(dag, "", ".")["tasks"] as List<Map<String, Any?>>).associate {
      (it["__var"] as Map<String, Any?>).let { v ->
        v["task_id"] as String to
          v
      }
    }

  private fun task(
    dag: DagDef,
    id: String,
  ) = serialized(dag).getValue(id)

  @Test
  fun `a sensor is declared by class on a Dag, in a group, and for a Python Dag, and no object is made`() {
    val dag = DagDef("d")
    val wait = dag.task<String>("wait", DagSideSensor::class.java)
    dag.taskGroup("g").task<String>("inside", ReschedulingSensor::class.java)
    val bundle = Bundle(listOf(dag)).register("python_dag", "py_wait", DagSideSensor::class.java)

    assertEquals(DagSideSensor::class.java, dag.tasks.getValue("wait").sensorClass)
    assertEquals(ReschedulingSensor::class.java, dag.tasks.getValue("g.inside").sensorClass)
    assertEquals(DagSideSensor::class.java, bundle.taskDef("python_dag", "py_wait")?.sensorClass)
    assertNotNull(bundle.taskDef("d", "wait"))
    assertNull(dag.tasks.getValue("wait").trigger)
    assertEquals(0, DagSideSensor.created.get(), "declaring a sensor never runs its constructor")
    assertEquals("wait", wait.def.id)
  }

  @Test
  fun `a task and a sensor of the same id are a duplicate, and a Python Dag keeps its own duplicate check`() {
    val dag = DagDef("d")
    dag.task<Any?>("a", SensorNoop::class.java)

    assertEquals(
      "Tasks in Dag have duplicate ID: a",
      assertThrows(IllegalArgumentException::class.java) { dag.task<String>("a", DagSideSensor::class.java) }.message,
    )
    assertEquals(
      "Dag 'd' is declared in Java; attach its tasks with addTask(...) rather than registering task handlers for them",
      assertThrows(IllegalArgumentException::class.java) { Bundle(listOf(dag)).register("d", "w", DagSideSensor::class.java) }.message,
    )
  }

  @Test
  fun `a sensor writes _is_sensor, reschedule and the colour, and none of its settings`() {
    val dag = DagDef("d")
    dag.task<String>("wait", DagSideSensor::class.java)
    dag.task<String>("later", ReschedulingSensor::class.java)

    val wait = task(dag, "wait")
    val later = task(dag, "later")

    assertEquals(true, wait["_is_sensor"])
    assertEquals(false, wait["reschedule"])
    assertEquals("#e6f1f2", wait["ui_color"])
    assertEquals(true, later["reschedule"])
    assertEquals(
      mapOf(
        "task_id" to "wait",
        "task_type" to "JavaOperator",
        "_task_module" to "airflow.sdk.coordinators.java",
        "language" to "java",
        "template_fields" to emptyList<Any?>(),
        "is_stub" to true,
        "_needs_expansion" to false,
        "_is_sensor" to true,
        "reschedule" to false,
        "ui_color" to "#e6f1f2",
      ),
      wait,
    )
    for (key in listOf("mode", "poke_interval", "timeout", "max_wait", "exponential_backoff", "soft_fail", "never_fail", "silent_fail")) {
      assertFalse(key in later, "$key is inert in Python's serialization, so it is never written")
    }
  }

  @Test
  fun `the config of a sensor overrides its mode, in both directions, and is not written`() {
    val dag = DagDef("d")
    dag.task<String>("to_reschedule", DagSideSensor::class.java).also {
      dag.tasks.getValue("to_reschedule").config("mode", SensorMode.RESCHEDULE)
    }
    dag.task<String>("to_poke", ReschedulingSensor::class.java).also {
      dag.tasks
        .getValue("to_poke")
        .config("mode", SensorMode.POKE)
        .config("poke_interval", Duration.ofSeconds(9))
    }

    assertEquals(true, task(dag, "to_reschedule")["reschedule"])
    assertEquals(false, task(dag, "to_poke")["reschedule"])
    assertFalse("poke_interval" in task(dag, "to_poke"))
    assertFalse("mode" in task(dag, "to_poke"))
  }

  @Test
  fun `the object is made when the Dag is serialized, once for each serialization`() {
    val dag = DagDef("d")
    dag.task<String>("wait", DagSideSensor::class.java)

    serialized(dag)
    serialized(dag)

    assertEquals(2, DagSideSensor.created.get())
  }

  @Test
  fun `serializing twice gives the same bytes`() {
    val dag = DagDef("d")
    dag.task<String>("wait", ReschedulingSensor::class.java)
    dag.task<String>("also", DagSideSensor::class.java)

    assertEquals(serializeDag(dag, "", ".").toString(), serializeDag(dag, "", ".").toString())
  }

  @Test
  fun `a sensor class that cannot be created fails the serialization with the cause`() {
    val cases =
      mapOf(
        ThrowingConstructorSensor::class.java to "no connection to the service",
        ThrowingSettingsSensor::class.java to "settings are not ready",
        PrivateConstructorSensor::class.java to
          "Cannot instantiate task class. A task class must be public, concrete, and declare a public no-argument constructor",
      )
    for ((cls, cause) in cases) {
      val dag = DagDef("d")
      dag.task<String>("wait", cls)

      val error = assertThrows(IllegalStateException::class.java) { serialized(dag) }

      assertEquals("Cannot create sensor class ${cls.name} to read its settings(): $cause", error.message, cls.simpleName)
    }
  }

  @Test
  fun `both flags fail the serialization, spelled as the layer that set them`() {
    val dag = DagDef("d")
    dag.task<String>("wait", BothFlagsSensor::class.java)
    assertEquals(
      "Sensor 'wait' of Dag 'd' sets softFail and neverFail, which are mutually exclusive; set only one",
      assertThrows(Exception::class.java) { serialized(dag) }.message,
    )

    val byConfig = DagDef("d")
    byConfig.task<String>("wait", DagSideSensor::class.java)
    byConfig.tasks
      .getValue("wait")
      .config("soft_fail", true)
      .config("never_fail", true)
    assertEquals(
      "Sensor 'wait' of Dag 'd' sets soft_fail and never_fail, which are mutually exclusive; set only one",
      assertThrows(Exception::class.java) { serialized(byConfig) }.message,
    )
  }

  @Test
  fun `the other task settings of a sensor are written as for any task`() {
    val dag = DagDef("d")
    dag.task<String>("wait", DagSideSensor::class.java)
    dag.tasks
      .getValue("wait")
      .config("retries", 3)
      .config("pool", "slow")

    val wait = task(dag, "wait")

    assertEquals(3, wait["retries"])
    assertEquals("slow", wait["pool"])
    assertEquals(true, wait["_is_sensor"])
  }

  @Test
  fun `config takes the sensor keys on a sensor, with their types checked`() {
    val dag = DagDef("d")
    val def = dag.task<String>("wait", DagSideSensor::class.java).let { dag.tasks.getValue("wait") }
    def
      .config("mode", SensorMode.RESCHEDULE)
      .config("poke_interval", Duration.ofSeconds(3))
      .config("timeout", Duration.ofSeconds(4))
      .config("max_wait", Duration.ofSeconds(5))
      .config("exponential_backoff", true)
      .config("soft_fail", false)
      .config("never_fail", true)
      .config("silent_fail", true)

    assertEquals(
      SensorSettings
        .defaults()
        .mode(SensorMode.RESCHEDULE)
        .pokeInterval(Duration.ofSeconds(3))
        .timeout(Duration.ofSeconds(4))
        .maxWait(Duration.ofSeconds(5))
        .exponentialBackoff(true)
        .softFail(false)
        .neverFail(true)
        .silentFail(true),
      def.sensorConfig,
    )
    assertTrue(def.configValues.isEmpty(), "a sensor key never reaches the values the serializer writes")

    val refusals =
      listOf(
        Triple(
          "poke_interval",
          "5 seconds",
          "Value for task config key 'poke_interval' must be a java.time.Duration, got: java.lang.String",
        ),
        Triple("timeout", 5, "Value for task config key 'timeout' must be a java.time.Duration, got: java.lang.Integer"),
        Triple("mode", "reschedule", "Value for task config key 'mode' must be a SensorMode, got: java.lang.String"),
        Triple("soft_fail", "yes", "Value for task config key 'soft_fail' must be a Boolean, got: java.lang.String"),
        Triple("poke_interval", Duration.ofSeconds(-5), "Value for task config key 'poke_interval' must not be negative, got: PT-5S"),
        Triple("max_wait", Duration.ofSeconds(-5), "Value for task config key 'max_wait' must not be negative, got: PT-5S"),
        Triple("timeout", null, "Value for task config key 'timeout' must not be null"),
        Triple(
          "poke_interval",
          Duration.ofSeconds(86400000000000),
          "Value for task config key 'poke_interval' must be at most 86399999999999 seconds, got: PT24000000000H",
        ),
        Triple(
          "timeout",
          Duration.ofSeconds(86399999999999).plusNanos(1),
          "Value for task config key 'timeout' must be at most 86399999999999 seconds, got: PT23999999999H59M59.000000001S",
        ),
        Triple(
          "max_wait",
          Duration.ofSeconds(Long.MAX_VALUE),
          "Value for task config key 'max_wait' must be at most 86399999999999 seconds, got: PT2562047788015215H30M7S",
        ),
      )
    for ((key, value, message) in refusals) {
      assertEquals(message, assertThrows(IllegalArgumentException::class.java) { def.config(key, value) }.message, "$key=$value")
    }
  }

  @Test
  fun `a task that is not a sensor refuses every sensor key as unknown`() {
    val def = TaskDef("plain", SensorNoop::class.java)

    for (key in listOf("mode", "poke_interval", "timeout", "max_wait", "exponential_backoff", "soft_fail", "never_fail", "silent_fail")) {
      assertEquals(
        "Unknown task config key: '$key'",
        assertThrows(IllegalArgumentException::class.java) { def.config(key, true) }.message,
        key,
      )
    }
  }

  @Test
  fun `a TaskDefinition that is neither a Task nor a sensor is refused`() {
    assertEquals(
      "Task 'x' of Dag 'd' runs class ${NotATask::class.java.name}, which is a TaskDefinition but neither a Task nor a BaseSensor",
      assertThrows(IllegalArgumentException::class.java) { DagDef("d").task<Any?>("x", NotATask::class.java) }.message,
    )
  }

  @Test
  fun `a switch cannot choose a sensor, because it names its case by a Task class`() {
    val dag = DagDef("d")
    val sensor = dag.task<String>("wait", DagSideSensor::class.java)
    val switch = dag.Switch("pick", TestSwitchForSensors::class.java)

    assertEquals(
      "Switch 'pick' cannot choose 'wait': a switch names its case by a Task class, and a sensor is not a Task",
      assertThrows(IllegalArgumentException::class.java) { switch.Case(sensor) }.message,
    )
  }

  @Test
  fun `a sensor can be the side of a condition, which names tasks and not classes`() {
    val dag = DagDef("d")
    val sensor = dag.task<String>("wait", DagSideSensor::class.java)

    dag.If("check", TestConditionForSensors::class.java).Then(sensor)

    assertEquals(true, task(dag, "wait")["_is_sensor"])
  }

  @Test
  fun `a sensor cannot be mapped`() {
    val dag = DagDef("d")
    val def = TaskDef.of("wait", "d", DagSideSensor::class.java)
    dag.addTask(def)

    val error =
      assertThrows(IllegalArgumentException::class.java) {
        Refs.record(dag, listOf("wait"), emptyList()) {
          Refs.callMapped<String>("", def, listOf("a", "b"), Arg.lit("x"), object : Deps {}.expand(listOf("a", "b")))
        }
      }

    assertEquals("Task 'wait' is a sensor, which cannot be mapped", error.message)
  }
}

class TestSwitchForSensors : SwitchTask {
  override fun choose(
    context: Context,
    client: Client,
  ): Class<out Task> = SensorNoop::class.java
}

class TestConditionForSensors : ConditionTask {
  override fun decide(
    context: Context,
    client: Client,
  ): Boolean = true
}
