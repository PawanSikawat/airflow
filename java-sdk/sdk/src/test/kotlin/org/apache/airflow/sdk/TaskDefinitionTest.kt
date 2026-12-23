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
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

internal class TaskDefinitionTest {
  private class NoOp : Task {
    override fun execute(
      context: Context,
      client: Client,
    ) = Unit
  }

  /** A definition that is not a Task, as a class of another kind of task would be. */
  private class Other : TaskDefinition

  @Test
  fun `a Task is a TaskDefinition`() {
    assertTrue(TaskDefinition::class.java.isAssignableFrom(Task::class.java))
    assertTrue(TaskDefinition::class.java.isAssignableFrom(StoppableTask::class.java))
  }

  @Test
  fun `a Task class is declared through the three widened entry points as before`() {
    val dag = DagDef("d")
    val viaDag = dag.task<Any?>("a", NoOp::class.java)
    val group = dag.taskGroup("g")
    val viaGroup = group.task<Any?>("b", NoOp::class.java)
    val bundle = Bundle(emptyList()).register("python_dag", "c", NoOp::class.java)

    assertEquals(NoOp::class.java, dag.tasks.getValue("a").definition)
    assertEquals(NoOp::class.java, dag.tasks.getValue("g.b").definition)
    assertSame(dag.tasks.getValue("g.b"), viaGroup.def)
    assertSame(dag.tasks.getValue("a"), viaDag.def)
    assertEquals(NoOp::class.java, bundle.taskDef("python_dag", "c")?.definition)
  }

  @Test
  fun `a TaskDefinition that is not a Task is refused with its Dag and task named`() {
    val dag = DagDef("d")
    val expected = "Task 'x' of Dag 'd' runs class ${Other::class.java.name}, which is a TaskDefinition but neither a Task nor a BaseSensor"

    assertEquals(expected, assertThrows(IllegalArgumentException::class.java) { dag.task<Any?>("x", Other::class.java) }.message)
    assertEquals(
      expected.replace("'x'", "'g.x'"),
      assertThrows(IllegalArgumentException::class.java) { dag.taskGroup("g").task<Any?>("x", Other::class.java) }.message,
    )
    assertEquals(
      expected.replace("Dag 'd'", "Dag 'python_dag'"),
      assertThrows(IllegalArgumentException::class.java) { Bundle(emptyList()).register("python_dag", "x", Other::class.java) }.message,
    )
    assertTrue(dag.tasks.isEmpty(), "a refused declaration leaves nothing behind")
  }

  /**
   * The widening must stay invisible to a caller compiled against 1.0.0: `Class<out Task>` and `Class<out TaskDefinition>` erase to
   * the same descriptor, so the methods keep the signature that 1.0.0 callers link to.
   */
  @Test
  fun `the widened methods keep the descriptors of 1_0_0`() {
    val clazz = Class::class.java
    val string = String::class.java

    assertEquals(
      "(Ljava/lang/String;Ljava/lang/Class;)Lorg/apache/airflow/sdk/TaskRef;",
      descriptor(DagDef::class.java.getMethod("task", string, clazz)),
    )
    assertEquals(
      "(Ljava/lang/String;Ljava/lang/Class;)Lorg/apache/airflow/sdk/TaskRef;",
      descriptor(TaskGroupRef::class.java.getMethod("task", string, clazz)),
    )
    assertEquals(
      "(Ljava/lang/String;Ljava/lang/String;Ljava/lang/Class;)Lorg/apache/airflow/sdk/Bundle;",
      descriptor(Bundle::class.java.getMethod("register", string, string, clazz)),
    )
  }

  private fun descriptor(method: java.lang.reflect.Method): String =
    java.lang.invoke.MethodType
      .methodType(method.returnType, method.parameterTypes)
      .toMethodDescriptorString()
}
