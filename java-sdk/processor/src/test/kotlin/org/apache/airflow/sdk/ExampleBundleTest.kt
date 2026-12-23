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

import com.google.testing.compile.Compilation
import com.google.testing.compile.CompilationSubject.assertThat
import com.google.testing.compile.Compiler
import com.google.testing.compile.JavaFileObjects
import org.junit.jupiter.api.Assertions
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.io.File
import javax.tools.JavaFileObject

/**
 * Builds the example bundle as the JVM does at startup: compiles every example with the processor, then calls
 * `ExampleBundleBuilder.build()`, which registers every Dag and checks that each task is wired. An example whose
 * `depends()` leaves a task out fails here, not when the example bundle starts in Airflow.
 */
class ExampleBundleTest {
  private fun compileExamples(): Compilation {
    val sources =
      File("../example/src/java")
        .walkTopDown()
        .filter { it.isFile && it.extension == "java" }
        .map {
          JavaFileObjects.forSourceString(
            it
              .relativeTo(File("../example/src/java"))
              .path
              .removeSuffix(".java")
              .replace('/', '.'),
            it.readText(),
          )
        }.toList()
    Assertions.assertTrue(sources.size > 10, "the examples were found")
    return Compiler.javac().withProcessors(AirflowProcessor()).compile(sources)
  }

  @Test
  @DisplayName("build every Dag of the example bundle, as its main class does at startup")
  fun buildTheExampleBundle() {
    val compilation = compileExamples()
    assertThat(compilation).succeeded()
    val classes =
      compilation
        .generatedFiles()
        .filter { it.kind == JavaFileObject.Kind.CLASS }
        .associate {
          it.name
            .removePrefix("/CLASS_OUTPUT/")
            .removeSuffix(".class")
            .replace('/', '.') to it.openInputStream().readBytes()
        }
    val loader =
      object : ClassLoader(javaClass.classLoader) {
        override fun findClass(name: String): Class<*> {
          val bytes = classes[name] ?: throw ClassNotFoundException(name)
          return defineClass(name, bytes, 0, bytes.size)
        }
      }

    val bundle = loader.loadClass("org.apache.airflow.example.ExampleBundleBuilder").getMethod("build").invoke(null)

    Assertions.assertTrue(bundle is Bundle)
  }
}
