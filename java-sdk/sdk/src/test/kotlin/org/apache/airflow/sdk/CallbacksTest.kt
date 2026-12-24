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

import org.apache.airflow.sdk.deadline.Deadlines
import org.apache.airflow.sdk.execution.serializeDag
import org.apache.airflow.sdk.internal.Refs
import org.apache.airflow.sdk.python.Python
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.OffsetDateTime

private class CbTask : Task {
  override fun execute(
    context: Context,
    client: Client,
  ) = Unit
}

private class CbCondition : ConditionTask {
  override fun decide(
    context: Context,
    client: Client,
  ) = true
}

private class CbSwitch : SwitchTask {
  override fun choose(
    context: Context,
    client: Client,
  ): Class<out Task> = CbTask::class.java
}

private fun fail(block: () -> Unit): String? = assertThrows(IllegalArgumentException::class.java, block).message

private val FUNCTION = Callback { _, _ -> }
private val OTHER_FUNCTION = Callback { _, _ -> }
private val NOTIFY = Python.callbackRef("my_plugin.alerts.notify", mapOf("channel" to "#ops"))
private val PAGE = Python.callbackRef("my_plugin.alerts.page", emptyMap<String, Any?>())
private val NOTIFY_FORM = mapOf("kind" to "python_sync", "path" to "my_plugin.alerts.notify", "kwargs" to mapOf("channel" to "#ops"))
private val PAGE_FORM = mapOf("kind" to "python_sync", "path" to "my_plugin.alerts.page", "kwargs" to emptyMap<String, Any?>())

/** The five task-level methods of one handle, each adding a callback of one type. */
private class Handle(
  val name: String,
  val functions: (Int, Array<Callback?>) -> Unit,
  val references: (Int, Array<PythonCallback?>) -> Unit,
  val build: (DagDef) -> Unit,
)

private val TYPES = listOf("on_execute_callback", "on_success_callback", "on_failure_callback", "on_retry_callback", "on_skipped_callback")

private fun taskOf(
  dag: DagDef,
  id: String = "t",
): Map<String, Any?> {
  @Suppress("UNCHECKED_CAST")
  val tasks = (serializeDag(dag, "", ".")["tasks"] as List<Map<String, Any?>>).map { it["__var"] as Map<String, Any?> }
  return tasks.first { it["task_id"] == id }
}

private fun flags(written: Map<String, Any?>): Set<String> = written.keys.filter { it.startsWith("has_on_") }.toSet()

private fun callTask(
  ref: TaskRef<*>,
  index: Int,
  callbacks: Array<Callback?>,
) {
  when (index) {
    0 -> ref.onExecuteCallback(*callbacks)
    1 -> ref.onSuccessCallback(*callbacks)
    2 -> ref.onFailureCallback(*callbacks)
    3 -> ref.onRetryCallback(*callbacks)
    else -> ref.onSkippedCallback(*callbacks)
  }
}

private fun callTaskRefs(
  ref: TaskRef<*>,
  index: Int,
  callbacks: Array<PythonCallback?>,
) {
  when (index) {
    0 -> ref.onExecuteCallback(*callbacks)
    1 -> ref.onSuccessCallback(*callbacks)
    2 -> ref.onFailureCallback(*callbacks)
    3 -> ref.onRetryCallback(*callbacks)
    else -> ref.onSkippedCallback(*callbacks)
  }
}

private val HANDLES: List<Pair<String, (DagDef) -> Pair<(Int, Array<Callback?>) -> Unit, (Int, Array<PythonCallback?>) -> Unit>>> =
  listOf(
    "TaskRef" to { dag ->
      val ref = dag.task<Any?>("t", CbTask::class.java)
      Pair({ i, c -> callTask(ref, i, c) }, { i, c -> callTaskRefs(ref, i, c) })
    },
    "TaskDef" to { dag ->
      val def = TaskDef("t", CbTask::class.java)
      dag.addTask(def)
      Pair(
        { i, c ->
          when (i) {
            0 -> def.onExecuteCallback(*c)
            1 -> def.onSuccessCallback(*c)
            2 -> def.onFailureCallback(*c)
            3 -> def.onRetryCallback(*c)
            else -> def.onSkippedCallback(*c)
          }
        },
        { i, c ->
          when (i) {
            0 -> def.onExecuteCallback(*c)
            1 -> def.onSuccessCallback(*c)
            2 -> def.onFailureCallback(*c)
            3 -> def.onRetryCallback(*c)
            else -> def.onSkippedCallback(*c)
          }
        },
      )
    },
    "ConditionRef" to { dag ->
      val ref = dag.If("t", CbCondition::class.java)
      Pair(
        { i, c ->
          when (i) {
            0 -> ref.onExecuteCallback(*c)
            1 -> ref.onSuccessCallback(*c)
            2 -> ref.onFailureCallback(*c)
            3 -> ref.onRetryCallback(*c)
            else -> ref.onSkippedCallback(*c)
          }
        },
        { i, c ->
          when (i) {
            0 -> ref.onExecuteCallback(*c)
            1 -> ref.onSuccessCallback(*c)
            2 -> ref.onFailureCallback(*c)
            3 -> ref.onRetryCallback(*c)
            else -> ref.onSkippedCallback(*c)
          }
        },
      )
    },
    "SwitchRef" to { dag ->
      val ref = dag.Switch("t", CbSwitch::class.java)
      Pair(
        { i, c ->
          when (i) {
            0 -> ref.onExecuteCallback(*c)
            1 -> ref.onSuccessCallback(*c)
            2 -> ref.onFailureCallback(*c)
            3 -> ref.onRetryCallback(*c)
            else -> ref.onSkippedCallback(*c)
          }
        },
        { i, c ->
          when (i) {
            0 -> ref.onExecuteCallback(*c)
            1 -> ref.onSuccessCallback(*c)
            2 -> ref.onFailureCallback(*c)
            3 -> ref.onRetryCallback(*c)
            else -> ref.onSkippedCallback(*c)
          }
        },
      )
    },
    "LoopTaskRef" to { dag ->
      val ref = LoopTaskRef.of(dag.task<Any?>("t", CbTask::class.java))
      Pair({ i, c -> callTask(ref, i, c) }, { i, c -> callTaskRefs(ref, i, c) })
    },
    "a task of a group" to { dag ->
      val ref = dag.taskGroup("g").task<Any?>("t", CbTask::class.java)
      Pair({ i, c -> callTask(ref, i, c) }, { i, c -> callTaskRefs(ref, i, c) })
    },
    "a setup" to { dag ->
      val ref = dag.setup<Any?>("t", CbTask::class.java)
      Pair({ i, c -> callTask(ref, i, c) }, { i, c -> callTaskRefs(ref, i, c) })
    },
    "a teardown" to { dag ->
      val ref = dag.teardown<Any?>("t", CbTask::class.java)
      Pair({ i, c -> callTask(ref, i, c) }, { i, c -> callTaskRefs(ref, i, c) })
    },
    "a task that triggers a Dag" to { dag ->
      val ref = dag.task("t", TriggerDagRun("other"))
      Pair({ i, c -> callTask(ref, i, c) }, { i, c -> callTaskRefs(ref, i, c) })
    },
  )

private fun taskId(handle: String) = if (handle == "a task of a group") "g.t" else "t"

class TaskCallbacksTest {
  @Test
  @DisplayName("every handle writes the flag of the type it was called for, and nothing for a function's body")
  fun functionsWriteOnlyTheFlag() {
    HANDLES.forEach { (name, make) ->
      TYPES.forEachIndexed { index, type ->
        val dag = DagDef("d")
        make(dag).first(index, arrayOf(FUNCTION, OTHER_FUNCTION))
        val written = taskOf(dag, taskId(name))

        assertEquals(setOf("has_$type"), flags(written), "$name $type")
        assertEquals(true, written["has_$type"], "$name $type")
        assertFalse(written.containsKey("callback_defs"), "$name $type")
      }
    }
  }

  @Test
  @DisplayName("every handle writes a Python reference as callback_defs of its type, with the flag")
  fun referencesWriteDefs() {
    HANDLES.forEach { (name, make) ->
      TYPES.forEachIndexed { index, type ->
        val dag = DagDef("d")
        make(dag).second(index, arrayOf(NOTIFY))
        val written = taskOf(dag, taskId(name))

        assertEquals(setOf("has_$type"), flags(written), "$name $type")
        assertEquals(mapOf(type to listOf(NOTIFY_FORM)), written["callback_defs"], "$name $type")
      }
    }
  }

  @Test
  @DisplayName("functions and references of one type keep their own order, and each call adds to the last")
  fun mixedOrder() {
    val dag = DagDef("d")
    dag
      .task<Any?>("t", CbTask::class.java)
      .onFailureCallback(NOTIFY)
      .onFailureCallback(FUNCTION)
      .onFailureCallback(PAGE, Python.callbackRef("c.d", emptyMap<String, Any?>()))
      .onRetryCallback(PAGE)

    val written = taskOf(dag)

    assertEquals(setOf("has_on_failure_callback", "has_on_retry_callback"), flags(written))
    assertEquals(
      mapOf(
        "on_failure_callback" to
          listOf(NOTIFY_FORM, PAGE_FORM, mapOf("kind" to "python_sync", "path" to "c.d", "kwargs" to emptyMap<String, Any?>())),
        "on_retry_callback" to listOf(PAGE_FORM),
      ),
      written["callback_defs"],
    )
  }

  @Test
  @DisplayName("a call that adds nothing writes nothing, and a task with no call writes no flag")
  fun empty() {
    val dag = DagDef("d")
    dag.task<Any?>("t", CbTask::class.java).onFailureCallback(*emptyArray<Callback>()).onSuccessCallback(*emptyArray<PythonCallback>())
    dag.task<Any?>("u", CbTask::class.java)

    assertEquals(emptySet<String>(), flags(taskOf(dag, "t")))
    assertFalse(taskOf(dag, "t").containsKey("callback_defs"))
    assertEquals(emptySet<String>(), flags(taskOf(dag, "u")))
  }

  @Test
  @DisplayName("a mapped task writes the flags and references under partial_kwargs, where Airflow reads them")
  fun mapped() {
    val dag = DagDef("d")
    Refs.record(dag, listOf("files", "m"), emptyList()) {
      val files = Refs.node<Any>("", TaskDef("files", CbTask::class.java)).def
      val def = TaskDef("m", CbTask::class.java)
      MappedTaskRef<Any>(def).onFailureCallback(FUNCTION).onRetryCallback(NOTIFY)
      Refs.callMapped<Any>("", def, listOf("path"), listOf(MappedInput.Expand(SourceNode.Of(files))))
    }

    val written = taskOf(dag, "m")
    val partial = written["partial_kwargs"] as Map<*, *>

    assertEquals(emptySet<String>(), flags(written))
    assertFalse(written.containsKey("callback_defs"))
    assertEquals(true, partial["has_on_failure_callback"])
    assertEquals(true, partial["has_on_retry_callback"])
    assertEquals(mapOf("on_retry_callback" to listOf(NOTIFY_FORM)), partial["callback_defs"])
  }

  @Test
  @DisplayName("a null callback is refused with its position, and none of the call's callbacks is added")
  fun nullElement() {
    val dag = DagDef("d")
    val ref = dag.task<Any?>("t", CbTask::class.java)

    assertEquals("onFailureCallback of task 't': callbacks[1] is null", fail { ref.onFailureCallback(FUNCTION, null) })
    assertEquals("onRetryCallback of task 't': callbacks[0] is null", fail { ref.onRetryCallback(null as PythonCallback?, NOTIFY) })
    assertEquals(emptySet<String>(), flags(taskOf(dag)))
  }

  @Test
  @DisplayName("a Python reference with an executor is refused in a list, where only a deadline alert takes one")
  fun executorRefused() {
    val dag = DagDef("d")
    val withExecutor = Python.callbackRef("a.b", emptyMap<String, Any?>(), "CeleryExecutor")

    assertEquals(
      "onExecuteCallback of task 't': callbacks[1] is a Python.callbackRef with an executor, which only the callback of a " +
        "deadline alert takes",
      fail { dag.task<Any?>("t", CbTask::class.java).onExecuteCallback(NOTIFY, withExecutor) },
    )
    assertEquals(
      "onSuccessCallback of Dag 'd': callbacks[0] is a Python.callbackRef with an executor, which only the callback of a " +
        "deadline alert takes",
      fail { dag.onSuccessCallback(withExecutor) },
    )
  }

  @Test
  @DisplayName("the same function twice is written once per call, and the flag stays true")
  fun sameFunctionTwice() {
    val dag = DagDef("d")
    dag.task<Any?>("t", CbTask::class.java).onSuccessCallback(FUNCTION, FUNCTION)

    assertEquals(true, taskOf(dag)["has_on_success_callback"])
  }

  @Test
  @DisplayName("a task callback flag is not a task config key, so config still refuses it")
  fun configRefusesFlags() {
    val ref = DagDef("d").task<Any?>("t", CbTask::class.java)

    TYPES.forEach { type ->
      assertTrue(fail { ref.config("has_$type", true) }!!.contains("has_$type"), type)
      assertTrue(fail { ref.config("callback_defs", emptyMap<String, Any?>()) }!!.contains("callback_defs"))
    }
  }

  @Test
  @DisplayName("serializing twice writes the same callbacks")
  fun stable() {
    val dag = DagDef("d")
    dag
      .task<Any?>("t", CbTask::class.java)
      .onFailureCallback(NOTIFY)
      .onFailureCallback(FUNCTION)

    assertEquals(serializeDag(dag, "", "."), serializeDag(dag, "", "."))
  }
}

class DagCallbacksTest {
  private fun dagOf(dag: DagDef) = serializeDag(dag, "", ".")

  @Test
  @DisplayName("a Dag writes the flag of each type it was called for, and the references as callback_defs")
  fun flagsAndDefs() {
    val dag = DagDef("d")
    dag
      .onSuccessCallback(FUNCTION)
      .onSuccessCallback(NOTIFY)
      .onFailureCallback(PAGE)
      .onFailureCallback(FUNCTION)
    dag.task<Any?>("t", CbTask::class.java)

    val written = dagOf(dag)

    assertEquals(true, written["has_on_success_callback"])
    assertEquals(true, written["has_on_failure_callback"])
    assertEquals(
      mapOf("on_success_callback" to listOf(NOTIFY_FORM), "on_failure_callback" to listOf(PAGE_FORM)),
      written["callback_defs"],
    )
  }

  @Test
  @DisplayName("a Dag with only one type writes that flag alone, and one with a function alone writes no callback_defs")
  fun oneType() {
    val dag = DagDef("d")
    dag.onFailureCallback(FUNCTION)

    val written = dagOf(dag)

    assertEquals(true, written["has_on_failure_callback"])
    assertFalse(written.containsKey("has_on_success_callback"))
    assertFalse(written.containsKey("callback_defs"))
  }

  @Test
  @DisplayName("an empty call writes no flag, whereas Python writes true for an empty list")
  fun emptyDagList() {
    val dag = DagDef("d")
    dag.onSuccessCallback(*emptyArray<Callback>())

    val written = dagOf(dag)

    assertFalse(written.containsKey("has_on_success_callback"))
    assertFalse(written.containsKey("callback_defs"))
  }

  @Test
  @DisplayName("a null Dag callback is refused with its position")
  fun nullElement() {
    val dag = DagDef("d")

    assertEquals("onSuccessCallback of Dag 'd': callbacks[2] is null", fail { dag.onSuccessCallback(FUNCTION, FUNCTION, null) })
    assertEquals("onFailureCallback of Dag 'd': callbacks[0] is null", fail { dag.onFailureCallback(null as PythonCallback?) })
    assertFalse(dagOf(dag).containsKey("has_on_success_callback"))
  }

  @Test
  @DisplayName("the flags and callbacks are Dag settings no config key takes")
  fun configRefuses() {
    val dag = DagDef("d")

    listOf("has_on_success_callback", "has_on_failure_callback", "callback_defs", "deadline").forEach { key ->
      assertTrue(fail { dag.config(key, true) }!!.contains(key), key)
    }
  }

  @Test
  @DisplayName("Dag callbacks are written with the Dag whichever order they were declared in")
  fun orderOfCalls() {
    val first = DagDef("d")
    first.onFailureCallback(NOTIFY)
    first.task<Any?>("t", CbTask::class.java)
    val second = DagDef("d")
    second.task<Any?>("t", CbTask::class.java)
    second.onFailureCallback(NOTIFY)

    assertEquals(dagOf(first), dagOf(second))
  }
}

class DeadlineDeclarationTest {
  private val queuedAt = Deadlines.dagRunQueuedAt()

  private fun alertsOf(dag: DagDef): Any? = serializeDag(dag, "", ".")["deadline"]

  @Test
  @DisplayName("a Dag with no alert writes a null deadline, as Python writes None for an empty list")
  fun none() {
    val dag = DagDef("d")
    assertEquals(null, alertsOf(dag))
    dag.deadline()
    assertEquals(null, alertsOf(dag))
  }

  @Test
  @DisplayName("each alert is its name if it has one, its reference, its interval in seconds and its Python callback")
  fun alerts() {
    val dag = DagDef("d")
    dag.deadline(
      DeadlineAlert("sla", queuedAt, Duration.ofHours(1), NOTIFY),
      DeadlineAlert(
        Deadlines.dagRunLogicalDate(),
        Duration.ofMillis(1500),
        Python.callbackRef("a.b", emptyMap<String, Any?>(), "CeleryExecutor"),
      ),
      DeadlineAlert(
        Deadlines.fixedDatetime(OffsetDateTime.parse("2026-12-31T00:00:00+01:00")),
        Duration.ZERO,
        Python.asyncCallbackRef("my_plugin.alerts.slack", mapOf("channel" to "#ops"), "default"),
      ),
      DeadlineAlert("slow", Deadlines.averageRuntime(10, 3), Duration.ofMinutes(10), PAGE),
      DeadlineAlert(Deadlines.averageRuntime(), Duration.ofSeconds(60), PAGE),
      DeadlineAlert(
        "batch",
        Python.deadlineReferenceRef("my_plugin.deadlines.Landed", mapOf("batch" to "eu")),
        Duration.ofMinutes(30),
        Python.asyncCallbackRef("a.b", emptyMap<String, Any?>()),
      ),
    )

    assertEquals(
      listOf(
        mapOf("name" to "sla", "reference" to mapOf("kind" to "dag_run_queued_at"), "interval" to 3600.0, "callback" to NOTIFY_FORM),
        mapOf(
          "reference" to mapOf("kind" to "dag_run_logical_date"),
          "interval" to 1.5,
          "callback" to
            mapOf("kind" to "python_sync", "path" to "a.b", "kwargs" to emptyMap<String, Any?>(), "executor" to "CeleryExecutor"),
        ),
        mapOf(
          "reference" to mapOf("kind" to "fixed_datetime", "at" to "2026-12-30T23:00:00.000000+00:00"),
          "interval" to 0.0,
          "callback" to
            mapOf(
              "kind" to "python_async",
              "path" to "my_plugin.alerts.slack",
              "kwargs" to mapOf("channel" to "#ops"),
              "queue" to "default",
            ),
        ),
        mapOf(
          "name" to "slow",
          "reference" to mapOf("kind" to "average_runtime", "max_runs" to 10, "min_runs" to 3),
          "interval" to 600.0,
          "callback" to PAGE_FORM,
        ),
        mapOf("reference" to mapOf("kind" to "average_runtime"), "interval" to 60.0, "callback" to PAGE_FORM),
        mapOf(
          "name" to "batch",
          "reference" to
            mapOf("kind" to "python", "path" to "my_plugin.deadlines.Landed", "kwargs" to mapOf("batch" to "eu")),
          "interval" to 1800.0,
          "callback" to mapOf("kind" to "python_async", "path" to "a.b", "kwargs" to emptyMap<String, Any?>()),
        ),
      ),
      alertsOf(dag),
    )
  }

  @Test
  @DisplayName("each call adds to the alerts, in order, and the same alert may be declared twice")
  fun appends() {
    val alert = DeadlineAlert("sla", queuedAt, Duration.ofHours(1), PAGE)
    val one = DagDef("d")
    one.deadline(alert, alert)
    val two = DagDef("d")
    two.deadline(alert).deadline(alert)

    assertEquals(2, (alertsOf(one) as List<*>).size)
    assertEquals(alertsOf(one), alertsOf(two))
  }

  @Test
  @DisplayName("a null alert is refused with its position, and none of the call's alerts is added")
  fun nullAlert() {
    val dag = DagDef("d")

    assertEquals(
      "deadline of Dag 'd': alerts[1] is null",
      fail { dag.deadline(DeadlineAlert(queuedAt, Duration.ZERO, PAGE), null) },
    )
    assertEquals(null, alertsOf(dag))
  }

  @Test
  @DisplayName("the name rules for the function of an alert name it by its name or position, and only the tests reach them")
  fun unreadableFunction() {
    assertEquals(
      "The callback of deadline alert 1 is not a lambda or a method reference, so its method name cannot be read (an anonymous " +
        "class, or a Kotlin function reference on a Kotlin interface, has none). Pass a static method reference, such as Reports::escalate",
      fail {
        DeadlineAlert(
          queuedAt,
          Duration.ZERO,
          object : Callback {
            override fun call(
              context: CallbackContext,
              client: Client,
            ) = Unit
          },
        ).functionPath(1)
      },
    )
    assertTrue(
      fail { DeadlineAlert("sla", queuedAt, Duration.ZERO, Callback(CallbackFixtures::escalate)).functionPath(0) }!!
        .startsWith("The callback of deadline alert 'sla' is the compiler-generated function"),
    )
  }

  @Test
  @DisplayName("an alert whose callback is a lambda, a bound reference or an overload gets the same refusal as any function")
  fun unreadableFunctionRefusedAtTheDag() {
    val dag = DagDef("d")
    val refusal =
      "The callback of deadline alert 'sla' is a function of this SDK, which a worker runs through a coordinator, and " +
        "that needs a callback queue this SDK does not take. Pass a Python.callbackRef or a Python.asyncCallbackRef"
    val callbacks =
      listOf(
        Callback { _, _ -> },
        Callback(CallbackFixtures::escalate),
        object : Callback {
          override fun call(
            context: CallbackContext,
            client: Client,
          ) = Unit
        },
      )

    callbacks.forEach { callback ->
      assertEquals(refusal, fail { dag.deadline(DeadlineAlert("sla", queuedAt, Duration.ZERO, callback)) })
    }
    assertEquals(null, alertsOf(dag))
  }

  @Test
  @DisplayName("an alert whose callback is a function of this SDK is refused, with a Python callback as the way out")
  fun functionRefused() {
    val dag = DagDef("d")
    val staticReference = javaStaticReference()

    assertEquals(
      "The callback of deadline alert 'sla' is a function of this SDK, which a worker runs through a coordinator, and " +
        "that needs a callback queue this SDK does not take. Pass a Python.callbackRef or a Python.asyncCallbackRef",
      fail { dag.deadline(DeadlineAlert("sla", queuedAt, Duration.ZERO, staticReference)) },
    )
    assertEquals(null, alertsOf(dag))
  }

  @Test
  @DisplayName("the callback form of an alert that holds a function is an error, as it cannot be declared")
  fun functionHasNoForm() {
    assertThrows(IllegalStateException::class.java) {
      DeadlineAlert(queuedAt, Duration.ZERO, FUNCTION).callbackForm()
    }
  }

  private fun javaStaticReference(): Callback = CallbackFixtures.staticReference()
}
