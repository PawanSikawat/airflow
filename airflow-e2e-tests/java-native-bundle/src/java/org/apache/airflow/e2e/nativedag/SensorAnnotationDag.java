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

import static org.apache.airflow.e2e.NativeBundleBuilder.QUEUE;

import org.apache.airflow.sdk.*;

/**
 * A native Java Dag of sensors declared with annotations. {@code annotated_sensor} waits in reschedule mode for the flag that
 * {@code annotated_flag} sets, and takes a data parameter from {@code annotated_note}; {@code annotated_boolean} is a poke-mode
 * sensor that is done with no value.
 */
@Airflow.Dag(
    id = "java_native_sensors_annotation_e2e",
    description = "Sensors of the Airflow E2E tests, declared with annotations",
    catchup = false,
    queue = QUEUE,
    tags = {"java-sdk", "native", "e2e", "sensors"})
public class SensorAnnotationDag {
  /** Done once the flag is set; the arguments are injected as they are for any task. */
  @Airflow.Task.Sensor(
      id = "annotated_sensor",
      mode = SensorMode.RESCHEDULE,
      pokeInterval = "PT5S",
      timeout = "PT2M",
      retries = 1)
  public PokeResult<String> annotatedSensor(Context context, Client client, String note) {
    return SensorDags.flagIsSet(context, client)
        ? PokeResult.done(note + ": flag was set")
        : PokeResult.notDone();
  }

  @Airflow.Task(id = "annotated_flag")
  public void annotatedFlag(Context context, Client client) throws Exception {
    Thread.sleep(12_000);
    client.setVariable(SensorDags.flagKey(context), "armed", "set by annotated_flag");
  }

  @Airflow.Task(id = "annotated_note")
  public String annotatedNote() {
    return "from the note task";
  }

  @Airflow.Task.Sensor(id = "annotated_boolean", pokeInterval = "PT2S", timeout = "PT2M")
  public boolean annotatedBoolean(Context context, Client client) {
    return SensorDags.flagIsSet(context, client);
  }

  @Airflow.Deps
  static class Wiring implements SensorAnnotationDagDeps {
    void depends() {
      annotatedFlag();
      annotatedSensor(annotatedNote());
      annotatedBoolean();
    }
  }
}
