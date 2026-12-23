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

package org.apache.airflow.e2e.nativedag;

import static java.lang.System.Logger.Level.INFO;
import static org.apache.airflow.e2e.NativeBundleBuilder.QUEUE;

import java.time.Duration;
import java.util.List;
import org.apache.airflow.sdk.*;
import org.apache.airflow.sdk.provider.BaseSensor;

/**
 * Native Java Dags that run sensors, for a test to compare with the states and log records they leave:
 *
 * <ul>
 *   <li>{@code java_native_sensors_e2e}: a sensor for each setting and outcome, all ended before {@code finish};
 *   <li>{@code java_native_sensors_default_timeout_e2e}: a sensor that sets no timeout, so it ends at {@code [sensors]
 *       default_timeout}, which the e2e stack sets to 300 seconds;
 *   <li>{@code java_native_sensors_class_e2e}: sensors that are {@link BaseSensor} classes, one done with a value and one
 *       done with none;
 *   <li>{@code java_native_sensors_annotation_e2e}: sensors declared with {@code @Airflow.Task.Sensor}, in {@link
 *       SensorAnnotationDag};
 *   <li>{@code java_native_sensors_stop_e2e}: a sensor that overrides {@code onKill} and is stopped while it waits;
 *   <li>{@code java_native_sensors_execution_timeout_e2e}: a poke-mode sensor that runs past its {@code
 *       execution_timeout}.
 * </ul>
 */
public class SensorDags {
  private static final System.Logger log = System.getLogger(SensorDags.class.getName());

  /** The Variable that tells the sensors of a Dag run that the flag is set, so each run has its own. */
  static String flagKey(Context context) {
    return "java_sensors_flag_" + context.dagRun.runId;
  }

  /** The Variable that counts the pokes of one sensor in one Dag run: the only state that survives a reschedule. */
  static String counterKey(Context context, String name) {
    return "java_sensors_" + name + "_" + context.dagRun.runId;
  }

  static boolean flagIsSet(Context context, Client client) {
    return client.getVariable(flagKey(context)) != null;
  }

  /** Adds one to the counter of a sensor and returns the new count. */
  static int bump(Context context, Client client, String name) {
    var key = counterKey(context, name);
    var value = client.getVariable(key);
    var count = value == null ? 0 : Integer.parseInt(value.toString());
    client.setVariable(key, Integer.toString(count + 1), "poke counter of " + name);
    return count + 1;
  }

  /** Sets the flag after a pause, which the sensors that wait for it outlast. */
  public static class ArmFlag implements Task {
    @Override
    public void execute(Context context, Client client) throws Exception {
      Thread.sleep(12_000);
      client.setVariable(flagKey(context), "armed", "set by arm_flag");
    }
  }

  /** Done once the flag is set, with a value that a task after it reads. */
  public abstract static class WaitsForFlag extends BaseSensor<String> {
    @Override
    public PokeResult<String> poke(Context context, Client client) {
      return flagIsSet(context, client) ? PokeResult.done("flag was set") : PokeResult.notDone();
    }
  }

  /** Waits a minute between pokes by its own settings; the Dag's config makes it two seconds. */
  public static class WaitPoke extends WaitsForFlag {
    @Override
    public SensorSettings settings() {
      return SensorSettings.defaults().pokeInterval(Duration.ofMinutes(1)).timeout(Duration.ofMinutes(2));
    }
  }

  public static class WaitReschedule extends WaitsForFlag {
    @Override
    public SensorSettings settings() {
      return SensorSettings.defaults()
          .mode(SensorMode.RESCHEDULE)
          .pokeInterval(Duration.ofSeconds(5))
          .timeout(Duration.ofMinutes(2));
    }
  }

  public static class WaitBackoff extends WaitsForFlag {
    @Override
    public SensorSettings settings() {
      return SensorSettings.defaults()
          .pokeInterval(Duration.ofSeconds(1))
          .maxWait(Duration.ofSeconds(3))
          .exponentialBackoff(true)
          .timeout(Duration.ofMinutes(2));
    }
  }

  /** Fails while the flag is not set, which a sensor with {@code silentFail} survives. */
  public static class WaitSilent extends BaseSensor<String> {
    @Override
    public PokeResult<String> poke(Context context, Client client) {
      if (!flagIsSet(context, client)) {
        throw new IllegalStateException("the flag is not set, and this poke says so with an error");
      }
      return PokeResult.done("flag was set");
    }

    @Override
    public SensorSettings settings() {
      return SensorSettings.defaults()
          .pokeInterval(Duration.ofSeconds(2))
          .silentFail(true)
          .timeout(Duration.ofMinutes(2));
    }
  }

  /** Is never done. */
  public abstract static class NeverDone extends BaseSensor<Void> {
    @Override
    public PokeResult<Void> poke(Context context, Client client) {
      return PokeResult.notDone();
    }
  }

  public static class TimesOut extends NeverDone {
    @Override
    public SensorSettings settings() {
      return SensorSettings.defaults().pokeInterval(Duration.ofSeconds(2)).timeout(Duration.ofSeconds(8));
    }
  }

  public static class TimesOutSoft extends NeverDone {
    @Override
    public SensorSettings settings() {
      return SensorSettings.defaults()
          .mode(SensorMode.RESCHEDULE)
          .pokeInterval(Duration.ofSeconds(2))
          .timeout(Duration.ofSeconds(6))
          .softFail(true);
    }
  }

  /** Every poke fails. */
  public abstract static class AlwaysFails extends BaseSensor<Void> {
    @Override
    public PokeResult<Void> poke(Context context, Client client) {
      throw new IllegalStateException("the lookup failed");
    }
  }

  public static class BrokenNeverFail extends AlwaysFails {
    @Override
    public SensorSettings settings() {
      return SensorSettings.defaults().pokeInterval(Duration.ofSeconds(1)).neverFail(true);
    }
  }

  public static class BrokenRetries extends AlwaysFails {
    @Override
    public SensorSettings settings() {
      return SensorSettings.defaults().pokeInterval(Duration.ofSeconds(1));
    }
  }

  /**
   * Is not done twice, fails once, and then is never done again. With a retry and a timeout, it shows that the retry starts
   * the timeout again.
   */
  public static class RestartsClock extends BaseSensor<Void> {
    @Override
    public PokeResult<Void> poke(Context context, Client client) {
      var count = bump(context, client, "restarts_clock");
      if (context.ti.tryNumber == 1 && count >= 3) {
        throw new IllegalStateException("the first try fails on its third poke");
      }
      return PokeResult.notDone();
    }

    @Override
    public SensorSettings settings() {
      return SensorSettings.defaults()
          .mode(SensorMode.RESCHEDULE)
          .pokeInterval(Duration.ofSeconds(5))
          .timeout(Duration.ofSeconds(30));
    }
  }

  /** Reads what {@code wait_poke} was done with. */
  public static class UseValue implements Task {
    @Override
    public void execute(Context context, Client client) {
      var value = client.getXCom("wait_poke");
      log.log(INFO, "The sensor said {0}", value);
      client.setXCom(value);
    }
  }

  public static class Finish implements Task {
    @Override
    public void execute(Context context, Client client) {}
  }

  /** A sensor for each setting and outcome. Every sensor ends before {@code finish}, which runs whatever happened. */
  static DagDef sensors() {
    var dag = newDag("java_native_sensors_e2e");
    var finish = dag.task("finish", Finish.class).config("trigger_rule", "all_done");
    dag.task("arm_flag", ArmFlag.class).before(finish);
    // The class asks for a minute between pokes, and the Dag's config of the task makes it two seconds.
    var poke = dag.<String>task("wait_poke", WaitPoke.class).config("poke_interval", Duration.ofSeconds(2));
    poke.before(finish);
    dag.task("use_value", UseValue.class).after(poke).before(finish);
    dag.task("wait_reschedule", WaitReschedule.class).before(finish);
    dag.task("wait_backoff", WaitBackoff.class).before(finish);
    dag.task("wait_silent", WaitSilent.class).before(finish);
    // A sensor that times out fails without a retry, whatever its retries are.
    dag.task("times_out", TimesOut.class)
        .config("retries", 2)
        .config("retry_delay", Duration.ofSeconds(5))
        .before(finish);
    dag.task("times_out_soft", TimesOutSoft.class).before(finish);
    dag.task("broken_never_fail", BrokenNeverFail.class).before(finish);
    // A poke error with no flag is an ordinary failure, so the retry applies.
    dag.task("broken_retries", BrokenRetries.class)
        .config("retries", 1)
        .config("retry_delay", Duration.ofSeconds(5))
        .before(finish);
    dag.task("restarts_clock", RestartsClock.class)
        .config("retries", 1)
        .config("retry_delay", Duration.ofSeconds(5))
        .before(finish);
    return dag;
  }

  /** A sensor in reschedule mode with no timeout of its own, which a minute-long poke interval keeps cheap. */
  public static class NoTimeout extends NeverDone {
    @Override
    public SensorSettings settings() {
      return SensorSettings.defaults().mode(SensorMode.RESCHEDULE).pokeInterval(Duration.ofSeconds(30));
    }
  }

  static DagDef defaultTimeout() {
    var dag = newDag("java_native_sensors_default_timeout_e2e");
    dag.task("no_timeout", NoTimeout.class);
    return dag;
  }

  /** Done at its first poke with a value, which it pushes. */
  public static class FoundSensor extends BaseSensor<String> {
    @Override
    public PokeResult<String> poke(Context context, Client client) {
      return PokeResult.done("found orders");
    }
  }

  /** Done at its first poke with no value, which pushes nothing. */
  public static class NilSensor extends BaseSensor<String> {
    @Override
    public PokeResult<String> poke(Context context, Client client) {
      return PokeResult.done(null);
    }
  }

  /** Done at its first poke with a value that is falsy and not absent, which is pushed. */
  public static class ZeroSensor extends BaseSensor<Integer> {
    @Override
    public PokeResult<Integer> poke(Context context, Client client) {
      return PokeResult.done(0);
    }
  }

  static DagDef classSensors() {
    var dag = newDag("java_native_sensors_class_e2e");
    dag.task("class_sensor", FoundSensor.class);
    dag.task("class_sensor_nil", NilSensor.class);
    dag.task("class_sensor_zero", ZeroSensor.class);
    return dag;
  }

  /** Overrides {@code onKill}, so a stop request ends its long wait at once. */
  public static class Stoppable extends NeverDone {
    @Override
    public SensorSettings settings() {
      return SensorSettings.defaults().pokeInterval(Duration.ofMinutes(10)).timeout(Duration.ofHours(1));
    }

    @Override
    public void onKill(Context context, Client client) {
      log.log(INFO, "OnKill saw isCancelled={0}", context.isCancelled());
    }
  }

  static DagDef stop() {
    var dag = newDag("java_native_sensors_stop_e2e");
    dag.task("waiter", Stoppable.class);
    return dag;
  }

  /** Is stopped by the supervisor at its {@code execution_timeout}, which the poke loop does not time. */
  public static class RunsPastExecutionTimeout extends NeverDone {
    @Override
    public SensorSettings settings() {
      return SensorSettings.defaults().pokeInterval(Duration.ofSeconds(2)).timeout(Duration.ofMinutes(10));
    }
  }

  static DagDef executionTimeout() {
    var dag = newDag("java_native_sensors_execution_timeout_e2e");
    dag.task("slow", RunsPastExecutionTimeout.class).config("execution_timeout", Duration.ofSeconds(5));
    return dag;
  }

  private static DagDef newDag(String id) {
    return new DagDef(id)
        .config("catchup", false)
        .config("tags", List.of("java-sdk", "native", "e2e", "sensors"))
        .config("queue", QUEUE);
  }

  /** The Dags declared with a {@link DagDef}. {@link SensorAnnotationDag} is registered by class. */
  public static List<DagDef> build() {
    return List.of(sensors(), defaultTimeout(), classSensors(), stop(), executionTimeout());
  }
}
