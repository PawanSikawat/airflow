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

package org.apache.airflow.example.nativedag;

import static java.lang.System.Logger.Level.INFO;
import static java.nio.charset.StandardCharsets.UTF_8;

import java.io.IOException;
import org.apache.airflow.sdk.*;

// Object storage. "write_report" writes a file and returns its path, which Airflow stores as the
// ObjectStoragePath that Python writes, so a Python task, a Java task and a stub task all read each
// other's paths. "archive" takes that path as a parameter, copies the file and lists the directory.
// This SDK serves the file scheme, so the Dag works on files of the worker; a path with another
// scheme, such as s3://, fails with NoStorageBackendException.
@Airflow.Dag(
    id = "java_native_object_storage_example",
    description = "Paths in object storage: write, pass between tasks, copy and list",
    queue = "java",
    tags = {"example", "java-sdk"})
public class ObjectStorageExample {
  private static final System.Logger log = System.getLogger(ObjectStorageExample.class.getName());

  // The directory the Dag works in. A path built here reads nothing and needs no connection.
  private static final ObjectStoragePath REPORTS =
      ObjectStoragePath.of("file:///tmp/java_object_storage_example");

  // Methods that move bytes take the Context, which stops a transfer when Airflow asks the task to
  // stop. A task that implements StoppableTask or has an @Airflow.OnKill method sees the request.
  @Airflow.Task(id = "write_report")
  public ObjectStoragePath writeReport(Context context, Client client) throws IOException {
    REPORTS.mkdir(client, true);
    var report = REPORTS.resolve("daily.json");
    report.writeBytes(context, client, "{\"rows\": 3}".getBytes(UTF_8));
    return report;
  }

  @Airflow.Task(id = "archive")
  public void archive(ObjectStoragePath report, Context context, Client client) throws IOException {
    report.copyTo(context, client, report.parent().resolve("daily.bak"));
    // The Stream of list holds the store's listing open, so close it.
    try (var children = report.parent().list(client)) {
      children.forEach(child -> log.log(INFO, "found {0}", child));
    }
  }

  @Airflow.Deps
  static class Wiring implements ObjectStorageExampleDeps {
    void depends() {
      archive(writeReport());
    }
  }
}
