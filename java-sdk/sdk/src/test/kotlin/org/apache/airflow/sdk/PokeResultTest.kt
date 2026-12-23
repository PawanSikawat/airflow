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
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

internal class PokeResultTest {
  @Test
  fun `done carries its value`() {
    val result = PokeResult.done("rows")

    assertTrue(result.isDone)
    assertEquals("rows", result.value())
  }

  @Test
  fun `done with null is done with no value`() {
    val result = PokeResult.done<String>(null)

    assertTrue(result.isDone)
    assertNull(result.value())
  }

  @Test
  fun `not done is not done and has no value`() {
    val result = PokeResult.notDone<String>()

    assertFalse(result.isDone)
    assertNull(result.value())
  }

  @Test
  fun `a falsy value is still a value`() {
    for (value in listOf<Any>(0, false, "", emptyList<String>())) {
      assertEquals(value, PokeResult.done(value).value(), "$value")
    }
  }

  @Test
  fun `results compare by what they carry`() {
    assertEquals(PokeResult.done(1), PokeResult.done(1))
    assertEquals(PokeResult.done(1).hashCode(), PokeResult.done(1).hashCode())
    assertNotEquals(PokeResult.done(1), PokeResult.done(2))
    assertNotEquals(PokeResult.done<Int>(null), PokeResult.notDone<Int>())
    assertEquals("PokeResult.done(1)", PokeResult.done(1).toString())
    assertEquals("PokeResult.notDone()", PokeResult.notDone<Int>().toString())
  }
}
