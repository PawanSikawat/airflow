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

import com.google.testing.compile.CompilationSubject.assertThat
import com.google.testing.compile.Compiler
import com.google.testing.compile.JavaFileObjects
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

/**
 * Coverage of behaviour the processor already had, not of code in this change: it accepts any class as a parameter and
 * a result and a checked exception on a task. It keeps a task that uses a path from stopping to compile.
 */
class ObjectStoragePathProcessorTest {
  @Test
  @DisplayName(
    "coverage: a task that takes and returns an ObjectStoragePath and throws IOException compiles, as the generated execute declares Exception",
  )
  fun taskWithAPathAndACheckedException() {
    val compilation =
      Compiler.javac().withProcessors(AirflowProcessor()).compile(
        JavaFileObjects.forSourceString(
          "org.apache.airflow.example.PathExample",
          """
          package org.apache.airflow.example;

          import java.io.IOException;
          import org.apache.airflow.sdk.Airflow;
          import org.apache.airflow.sdk.Client;
          import org.apache.airflow.sdk.Context;
          import org.apache.airflow.sdk.ObjectStoragePath;

          @Airflow.Dag
          public class PathExample {
            @Airflow.Task
            public ObjectStoragePath make(Context context, Client client) throws IOException {
              return ObjectStoragePath.of("file:///tmp/x");
            }

            @Airflow.Task
            public ObjectStoragePath copy(ObjectStoragePath source) throws IOException {
              return source.resolve("y");
            }

            @Airflow.Deps
            static class Wiring implements PathExampleDeps {
              void depends() {
                copy(make());
              }
            }
          }
          """,
        ),
      )

    assertThat(compilation).succeeded()
    assertThat(compilation).generatedSourceFile("org.apache.airflow.example.PathExampleBuilder")
  }
}
