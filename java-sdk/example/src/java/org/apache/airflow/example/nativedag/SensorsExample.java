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

// "native" is a Java keyword, so the native-Dag examples live in "nativedag".
package org.apache.airflow.example.nativedag;

import static java.lang.System.Logger.Level.INFO;

import java.time.Duration;
import org.apache.airflow.sdk.*;
import org.apache.airflow.sdk.provider.BaseSensor;

// Sensors: tasks that poke until what they wait for is there. A sensor method returns boolean, or a
// PokeResult to be done with a value that the tasks after it read. The SDK owns the loop: it waits
// between pokes, or in reschedule mode gives up the worker slot and lets Airflow run the task again,
// and it fails the task with a timeout. Only the settings written on the annotation are applied, and
// Python's defaults apply to the rest.
@Airflow.Dag(
    id = "java_native_sensors_example",
    description = "Sensors declared with annotations",
    queue = "java",
    tags = {"example", "java-sdk"})
public class SensorsExample {
  private static final System.Logger log = System.getLogger(SensorsExample.class.getName());

  // The Variable that says the file is there. A task of the Dag run that sets it is the way to
  // release the sensors: airflow variables set java_sensors_example_ready_<run_id> orders.csv
  private static String readyKey(Context context) {
    return "java_sensors_example_ready_" + context.dagRun.runId;
  }

  // Done with no value once the Variable is set. The task keeps its worker slot between pokes, which
  // are two seconds apart, and fails with a timeout after a minute.
  @Airflow.Task.Sensor(id = "wait_for_file", pokeInterval = "PT2S", timeout = "PT1M")
  public boolean waitForFile(Context context, Client client) {
    return client.getVariable(readyKey(context)) != null;
  }

  // Done with the value of the Variable, which downstream tasks read. In reschedule mode each poke is
  // a run of the task, so a long interval costs no worker slot. The backoff doubles the wait for each
  // poke, up to the longest wait.
  @Airflow.Task.Sensor(
      id = "wait_for_report",
      mode = SensorMode.RESCHEDULE,
      pokeInterval = "PT30S",
      maxWait = "PT5M",
      exponentialBackoff = true,
      timeout = "PT2H",
      softFail = true,
      retries = 1)
  public PokeResult<String> waitForReport(Context context, Client client) {
    var value = client.getVariable(readyKey(context));
    return value == null ? PokeResult.notDone() : PokeResult.done(value.toString());
  }

  @Airflow.Task(id = "load")
  public void load(String name) {
    log.log(INFO, "Loading {0}", name);
  }

  @Airflow.Deps
  static class Wiring implements SensorsExampleDeps {
    void depends() {
      waitForFile();
      load(waitForReport());
    }
  }

  // The same kind of sensor as a class, for a Dag declared with DagDef. settings() says how it waits.
  // A class that also overrides onKill is told when Airflow asks the task to stop, and its wait ends at once.
  public static class WaitForOrders extends BaseSensor<String> {
    @Override
    public PokeResult<String> poke(Context context, Client client) {
      var ready = client.getVariable(readyKey(context));
      return ready == null ? PokeResult.notDone() : PokeResult.done("found " + ready);
    }

    @Override
    public SensorSettings settings() {
      return SensorSettings.defaults()
          .mode(SensorMode.RESCHEDULE)
          .pokeInterval(Duration.ofMinutes(1))
          .timeout(Duration.ofHours(6));
    }
  }

  public static class Report implements Task {
    @Override
    public void execute(Context context, Client client) {
      log.log(INFO, "The sensor said {0}", client.getXCom("wait_for_orders"));
    }
  }

  // A sensor class is added to a Dag as a task is. The Dag's config of the task overrides what the class
  // says in settings(), with Python's names: here the timeout.
  public static DagDef buildClassDag() {
    var dag = new DagDef("java_native_sensors_class_example").config("queue", "java");
    var wait =
        dag.<String>task("wait_for_orders", WaitForOrders.class)
            .config("timeout", Duration.ofHours(1))
            .config("retries", 1);
    dag.task("report", Report.class).after(wait);
    return dag;
  }

  // The body of a stub task of a Python Dag, which is a sensor: Airflow holds the task in
  // up_for_reschedule between pokes, and the Python Dag declares nothing about it.
  public static class Handlers {
    @Airflow.TaskHandler.Sensor(
        dag = "java_task_handler_sensor_example",
        task = "wait_for_report",
        mode = SensorMode.RESCHEDULE,
        pokeInterval = "PT30S",
        timeout = "PT1H")
    public PokeResult<String> waitForReport(Context context, Client client) {
      var value = client.getVariable("java_sensors_example_ready_" + context.dagRun.runId);
      return value == null ? PokeResult.notDone() : PokeResult.done(value.toString());
    }
  }
}
