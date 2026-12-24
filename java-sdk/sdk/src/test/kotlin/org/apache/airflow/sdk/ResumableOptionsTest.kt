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

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.time.Duration

class ResumableOptionsTest {
  private fun seen(o: ResumableOptions) =
    listOf(o.externalIdKey(), o.durable(), o.resumeOnRetry(), o.resumeStatusChecks(), o.resumeStatusCheckInterval())

  @Test
  @DisplayName("Should default to Python's: remote_job_id, durable, resume on retry, 3 checks, 10 seconds apart")
  fun defaults() {
    assertEquals(listOf("remote_job_id", true, true, 3, Duration.ofSeconds(10)), seen(ResumableOptions.builder().build()))
  }

  @Test
  @DisplayName("Should change only the option each setter names")
  fun eachSetter() {
    val defaults = seen(ResumableOptions.builder().build())

    assertEquals(defaults.toMutableList().also { it[0] = "spark_app_id" }, seen(options { externalIdKey("spark_app_id") }))
    assertEquals(defaults.toMutableList().also { it[1] = false }, seen(options { durable(false) }))
    assertEquals(defaults.toMutableList().also { it[2] = false }, seen(options { resumeOnRetry(false) }))
    assertEquals(defaults.toMutableList().also { it[3] = 5 }, seen(options { resumeStatusChecks(5) }))
    assertEquals(
      defaults.toMutableList().also {
        it[4] = Duration.ofMillis(250)
      },
      seen(options { resumeStatusCheckInterval(Duration.ofMillis(250)) }),
    )
  }

  @Test
  @DisplayName("Should accept what Python accepts: an empty key, the key of the record, no checks, a zero or negative wait")
  fun acceptsWhatPythonAccepts() {
    assertEquals("", options { externalIdKey("") }.externalIdKey())
    assertEquals("__airflow_durable__", options { externalIdKey("__airflow_durable__") }.externalIdKey())
    assertEquals(0, options { resumeStatusChecks(0) }.resumeStatusChecks())
    assertEquals(-1, options { resumeStatusChecks(-1) }.resumeStatusChecks())
    assertEquals(Duration.ZERO, options { resumeStatusCheckInterval(Duration.ZERO) }.resumeStatusCheckInterval())
    assertEquals(Duration.ofSeconds(-1), options { resumeStatusCheckInterval(Duration.ofSeconds(-1)) }.resumeStatusCheckInterval())
  }

  @Test
  @DisplayName("Should build independent objects from one builder, and a builder that goes on does not change an object built")
  fun buildTwice() {
    val builder = ResumableOptions.builder().externalIdKey("a")
    val first = builder.build()
    val second = builder.externalIdKey("b").durable(false).build()

    assertNotSame(first, second)
    assertEquals("a", first.externalIdKey())
    assertTrue(first.durable())
    assertEquals("b", second.externalIdKey())
    assertFalse(second.durable())
    assertNotSame(builder.build(), builder.build())
  }
}
