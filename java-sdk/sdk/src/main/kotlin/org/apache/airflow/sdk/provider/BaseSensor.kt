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

package org.apache.airflow.sdk.provider

import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.PokeResult
import org.apache.airflow.sdk.SensorMode
import org.apache.airflow.sdk.SensorSettings
import org.apache.airflow.sdk.TaskDefinition
import org.apache.airflow.sdk.execution.SensorRun
import org.apache.airflow.sdk.internal.PokeLoop
import org.apache.airflow.sdk.internal.overridesOperatorHook
import org.apache.airflow.sdk.internal.resolveSensorSettings
import java.time.Duration
import java.util.concurrent.TimeUnit
import kotlin.Throws

/**
 * The Java form of Python's `BaseSensorOperator`: a class that is a task which pokes until what it waits for is there. Write
 * [poke], and say how it waits in [settings]; the SDK owns the loop, which is [execute].
 *
 * ```java
 * public class WaitForFile extends BaseSensor<String> {
 *   @Override
 *   public PokeResult<String> poke(Context context, Client client) {
 *     return Files.exists(path) ? PokeResult.done(path.toString()) : PokeResult.notDone();
 *   }
 *
 *   @Override
 *   public SensorSettings settings() {
 *     return SensorSettings.defaults().mode(SensorMode.RESCHEDULE).pokeInterval(Duration.ofMinutes(5));
 *   }
 * }
 * ```
 *
 * [org.apache.airflow.sdk.DagDef.task] adds the class to a Dag, and [org.apache.airflow.sdk.Bundle.register] attaches it to a task
 * that a Python Dag declares. A sensor is not a [org.apache.airflow.sdk.Task]: it cannot be a setup, a teardown, a condition or a
 * switch, and it cannot be mapped.
 *
 * Airflow creates one object of the class for each run, with its public no-argument constructor. A task in [SensorMode.POKE] mode
 * is one run that loops, so the object lives through every poke. In [SensorMode.RESCHEDULE] mode each poke is a run, in a JVM of
 * its own, and the object lives through one poke.
 *
 * A sensor that is done with a value pushes it as the task's `return_value`; one that is done with no value, `done(null)`, pushes
 * nothing. [preExecute], [postExecute] and [onKill] run as they do for any [Operator], around the whole loop. A class that
 * overrides [onKill] is told when Airflow asks it to stop, and then the wait between two pokes ends at once.
 *
 * A Kotlin sensor that can be done with `null` declares a nullable type argument, as `BaseSensor<String?>`. With `BaseSensor<String>`
 * a [postExecute] override fails with a `NullPointerException` for `done(null)`, because Kotlin checks the non-null `result`
 * where it enters the override. A Java sensor has no such check.
 *
 * @param R What the sensor is done with. `Void` says there is no value.
 */
abstract class BaseSensor<R> :
  Operator<R>,
  TaskDefinition {
  /**
   * One poke: looks for what the sensor waits for.
   *
   * @return [PokeResult.done], with a value when there is one, or [PokeResult.notDone].
   * @throws Exception when the poke fails. With `silentFail` the sensor logs it and goes on; with `neverFail` it skips the task; a
   *    [org.apache.airflow.sdk.AirflowSkipException] always skips it. Otherwise the task fails, and its retries apply.
   */
  @Throws(Exception::class)
  abstract fun poke(
    context: Context,
    client: Client,
  ): PokeResult<R>

  /**
   * How the sensor waits. Whatever it leaves unset takes Python's default, and the Dag's `config` of the task overrides it. The
   * SDK reads it once for each run of the task, and once when the Dag is serialized, to learn the mode.
   */
  open fun settings(): SensorSettings = SensorSettings.defaults()

  /**
   * The loop: pokes until the sensor is done, waits between pokes or asks Airflow to reschedule the task, and fails with a timeout
   * as Python's `BaseSensorOperator.execute` does. It cannot be overridden: write [poke].
   *
   * @return The value the sensor is done with, or `null` when it is done with none.
   */
  @Throws(Exception::class)
  @Suppress("UNCHECKED_CAST")
  final override fun execute(
    context: Context,
    client: Client,
  ): R {
    val dagId = context.dagRun.dagId
    val taskId = context.ti.taskId
    val run = context.sensorRun ?: SensorRun()
    val config = context.taskDef?.sensorConfig ?: SensorSettings.defaults()
    val settings = resolveSensorSettings(dagId, taskId, settings(), config, run.getenv)
    // A stop request is only visible to a task whose stop signal the SDK holds, which is one that overrides onKill.
    val held = javaClass.overridesOperatorHook("onKill", Context::class.java, Client::class.java)
    val loop =
      PokeLoop(
        dagId = dagId,
        taskId = taskId,
        settings = settings,
        run = run,
        poke = {
          @Suppress("USELESS_ELVIS")
          poke(context, client)
            ?: throw IllegalStateException(
              "Sensor '$taskId' of Dag '$dagId' returned null from poke; return PokeResult.done(...) or PokeResult.notDone()",
            )
        },
        sleep = { wait -> sleep(context, held, wait) },
        stopRequested = { held && context.isCancelled() },
      )
    return loop.run() as R
  }

  // The three hooks of Operator are declared here so that a Java subclass overrides a method of this class. Without them Kotlin
  // writes a bridge for each into this class, and javac warns about overriding a bridge, which a build with -Werror fails.

  /** Does nothing, as [Operator.preExecute] does; a sensor overrides it to run something before the loop. */
  @Throws(Exception::class)
  override fun preExecute(
    context: Context,
    client: Client,
  ) {
  }

  /** Does nothing, as [Operator.postExecute] does; a sensor overrides it to run something after the loop, with its value. */
  @Throws(Exception::class)
  override fun postExecute(
    context: Context,
    client: Client,
    result: R,
  ) {
  }

  /** Does nothing, as [Operator.onKill] does. A sensor that overrides it is told when Airflow asks it to stop. */
  @Throws(Exception::class)
  override fun onKill(
    context: Context,
    client: Client,
  ) {
  }

  private fun sleep(
    context: Context,
    held: Boolean,
    wait: Duration,
  ): Boolean {
    val positive = !wait.isNegative && !wait.isZero
    try {
      if (held) return if (positive) context.awaitCancellation(wait) else context.isCancelled()
      if (positive) TimeUnit.NANOSECONDS.sleep(TimeUnit.NANOSECONDS.convert(wait))
      return false
    } catch (e: InterruptedException) {
      Thread.currentThread().interrupt()
      throw e
    }
  }
}
