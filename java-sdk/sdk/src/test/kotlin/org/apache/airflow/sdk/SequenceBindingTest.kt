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

import org.apache.airflow.sdk.execution.UnsupportedArgBindingException
import org.apache.airflow.sdk.execution.comm.LoopContext
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.comm.TIRunContext
import org.apache.airflow.sdk.internal.ArgValues
import org.apache.airflow.sdk.internal.TaskArgs
import org.apache.airflow.sdk.internal.TypeRef
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.apache.airflow.sdk.execution.comm.TaskInstance as CommTaskInstance

/** A stub handler's parameters, bound from what `ti_run` sends for a Python Dag. */
internal class SequenceBindingTest {
  private fun details(
    bindings: List<Map<String, Any?>>?,
    loop: LoopContext? = null,
  ) = StartupDetails().also { details ->
    details.ti =
      CommTaskInstance().also {
        it.dagId = "d"
        it.runId = "r"
        it.taskId = "t"
        it.tryNumber = 1
      }
    details.tiContext =
      TIRunContext().also {
        it.argBindings = bindings
        it.loop = loop
      }
  }

  private fun argsFor(
    bindings: List<Map<String, Any?>>,
    transport: LoopTransport,
  ): TaskArgs = TaskArgs.of(taskContext(), Client(details(bindings), transport), bindings.size)

  private val sizes = mapOf("kind" to "sequence", "name" to "sizes", "task_id" to "measure")

  @Test
  @DisplayName("Should give an XComSequence parameter a lazy sequence over the binding's task")
  fun shouldBindSequenceLazily() {
    val transport = LoopTransport(sequence = listOf(10L, 20L, 30L))
    val args = argsFor(listOf(sizes), transport)

    val sequence = args.require(0, object : TypeRef<XComSequence<Long>>() {})

    assertEquals(emptyList<String>(), transport.requests)
    assertEquals(3, sequence.length())
    assertEquals(20L, sequence.get(1))
    assertEquals(listOf(10L, 20L, 30L), sequence.toList())
    assertEquals(
      listOf(
        "count d/r/measure/return_value previous=false",
        "item measure 1 previous=false",
        "slice measure previous=false",
      ),
      transport.requests,
    )
  }

  @Test
  @DisplayName("Should bind a sequence next to the literal and xcom arguments of the same stub call")
  fun shouldBindSequenceBesideOtherKinds() {
    val transport = LoopTransport(xcoms = mapOf("up" to "raw"), sequence = listOf(1L))
    val args =
      argsFor(
        listOf(
          mapOf("kind" to "literal", "name" to "bucket", "value" to "b"),
          sizes,
          mapOf("kind" to "xcom", "name" to "path", "task_id" to "up"),
        ),
        transport,
      )

    assertEquals("b", args.require(0, String::class.java))
    assertEquals(1, args.require(1, object : TypeRef<XComSequence<Long>>() {}).length())
    assertEquals("raw", args.require(2, String::class.java))
  }

  @Test
  @DisplayName("Should refuse a sequence read by a parameter that is not an XComSequence, without a retry")
  fun shouldRefuseSequenceReadAsAList() {
    val args = argsFor(listOf(sizes), LoopTransport())

    val error = assertThrows(UnsupportedArgBindingException::class.java) { args.get(0, object : TypeRef<List<Long>>() {}) }

    assertEquals("Task argument \"sizes\" is every result of task \"measure\", so its parameter must be an XComSequence<E>", error.message)
  }

  @Test
  @DisplayName("Should refuse a param binding, which Airflow resolves before a stub handler starts")
  fun shouldRefuseParam() {
    val args = argsFor(listOf(mapOf("kind" to "param", "name" to "arg0")), LoopTransport())

    val error = assertThrows(UnsupportedArgBindingException::class.java) { args.get(0, String::class.java) }

    assertEquals(
      "Task argument \"arg0\" arrived unresolved, but Airflow resolves a mapped instance's arguments before " +
        "it starts a stub task, so this Airflow and this SDK disagree about who resolves them",
      error.message,
    )
  }

  @Test
  @DisplayName("Should refuse a param binding read as an XComSequence just the same")
  fun shouldRefuseParamReadAsSequence() {
    val args = argsFor(listOf(mapOf("kind" to "param", "name" to "arg0")), LoopTransport())

    assertThrows(UnsupportedArgBindingException::class.java) { args.get(0, object : TypeRef<XComSequence<Long>>() {}) }
  }

  @Test
  @DisplayName("Should refuse a kwargs binding before any parameter reads it, naming it as the double star it is")
  fun shouldRefuseKwargs() {
    val error = assertThrows(UnsupportedArgBindingException::class.java) { argsFor(listOf(mapOf("kind" to "kwargs")), LoopTransport()) }

    assertEquals(
      "Task argument \"**\" has binding kind \"kwargs\", which this version of java-sdk cannot bind; " +
        "upgrade it to match this Airflow release",
      error.message,
    )
  }

  @Test
  @DisplayName("Should bind a TaskInput field declared as an XComSequence from a sequence binding")
  fun shouldBindSequenceIntoTaskInput() {
    val transport = LoopTransport(sequence = listOf(5L, 6L))
    val details = details(listOf(sizes))

    val input = ArgValues.bindInput(taskContext(), Client(details, transport), SizesInput::class.java)

    assertEquals(listOf(5L, 6L), input.sizes!!.toList())
  }

  @Test
  @DisplayName("Should leave a TaskInput field that is not an XComSequence to refuse a sequence")
  fun shouldRefuseSequenceIntoPlainTaskInputField() {
    val details = details(listOf(sizes))

    assertThrows(UnsupportedArgBindingException::class.java) {
      ArgValues.bindInput(taskContext(), Client(details, LoopTransport()), ListInput::class.java)
    }
  }

  @Test
  @DisplayName("Should refuse a literal binding at an XComSequence parameter, which has no task to read")
  fun shouldNotReadLiteralAsSequence() {
    val args = argsFor(listOf(mapOf("kind" to "literal", "name" to "sizes", "value" to null)), LoopTransport())

    val error = assertThrows(IllegalArgumentException::class.java) { args.get(0, object : TypeRef<XComSequence<Long>>() {}) }

    assertEquals(
      "Task 't' reads parameter #0 as an XComSequence, which reads the results of a task, but the Dag passes it a literal",
      error.message,
    )
  }

  /**
   * A stub handler in the body of a Python task loop, as the processor generates one: its `Loop<T>`
   * comes from the loop context and the previous iteration, and the sequence of an upstream it reads
   * from outside the loop comes as a `sequence` binding, which core's `normalize_loops` writes.
   */
  @Test
  @DisplayName("Should run a stub handler in a task loop that reads the previous iteration and a sequence")
  fun shouldRunStubHandlerInLoop() {
    val transport = LoopTransport(previous = mapOf("refine.evaluate" to 1.5), sequence = listOf(1.0, 1.25))
    val loop =
      LoopContext().also {
        it.index = 3
        it.maxIterations = 10
        it.terminalTaskId = "refine.evaluate"
        it.terminalIsMapped = false
      }
    val details = details(listOf(mapOf("kind" to "sequence", "name" to "history", "task_id" to "refine.evaluate")), loop)
    val client = Client(details, transport)
    val context = taskContext().also { it.loopReader = readLoop(details, client, gate = false) }

    val history = TaskArgs.of(context, client, 1).require(0, object : TypeRef<XComSequence<Double>>() {})

    assertEquals(3, context.loop().index)
    assertEquals(1.5, context.loop().getPrevious(java.lang.Double::class.java))
    assertEquals(listOf(1.0, 1.25), history.toList())
  }

  class SizesInput : TaskInput {
    @JvmField var sizes: XComSequence<Long>? = null
  }

  class ListInput : TaskInput {
    @JvmField var sizes: List<Long>? = null
  }
}
