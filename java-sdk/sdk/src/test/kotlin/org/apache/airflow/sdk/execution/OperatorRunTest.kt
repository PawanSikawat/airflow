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

package org.apache.airflow.sdk.execution

import org.apache.airflow.sdk.OperatorFixtures
import org.apache.airflow.sdk.TaskDef
import org.apache.airflow.sdk.execution.comm.RetryTask
import org.apache.airflow.sdk.execution.comm.SucceedTask
import org.apache.airflow.sdk.execution.comm.TaskState
import org.apache.airflow.sdk.internal.OperatorBuilder
import org.apache.airflow.sdk.provider.Operator
import org.junit.jupiter.api.Assertions
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import java.time.Duration
import java.time.Instant
import java.time.OffsetDateTime
import java.util.concurrent.TimeUnit

@Timeout(value = 60, unit = TimeUnit.SECONDS)
class OperatorRunTest {
  private fun task(
    id: String,
    cls: Class<*>,
    build: OperatorBuilder<Any?>.() -> Unit = {},
  ): TaskDef = TaskDef(id, OperatorBuilder.of<Any?>(cls, cls.simpleName).also(build).build())

  private fun run(
    task: TaskDef,
    kwargs: List<Map<String, Any?>>? = emptyList(),
    shouldRetry: Boolean = false,
    xcoms: Map<String, Any?> = emptyMap(),
  ): Pair<Any, OperatorTransport> {
    LogSender.messages.clear()
    val transport = OperatorTransport(xcoms)
    val details = operatorDetails(task.id, kwargs, shouldRetry)
    val result =
      TaskRunner.runTask(
        bundleOf(task),
        details,
        org.apache.airflow.sdk
          .Client(details, transport),
      )
    return result to transport
  }

  @Test
  @DisplayName("Should run an operator that overrides only execute, and push its result")
  fun shouldRunTheSmallestOperator() {
    OperatorFixtures.reset()

    val (result, transport) = run(task("t", OperatorFixtures.MinimalOperator::class.java))

    Assertions.assertInstanceOf(SucceedTask::class.java, result)
    Assertions.assertEquals(listOf("return_value" to "done"), transport.xComs)
    Assertions.assertEquals(listOf("resolve", "construct", "execute", "push"), stepsLogged())
  }

  @Test
  @DisplayName("Should find which optional methods an operator overrides, in a subclass and in an inherited override")
  fun shouldDetectOverriddenHooks() {
    fun hooks(cls: Class<*>) =
      org.apache.airflow.sdk.internal.OperatorSpec
        .of(cls)
        .let { listOf(it.hasPreExecute, it.hasPostExecute, it.hasOnKill) }

    Assertions.assertEquals(listOf(false, false, false), hooks(OperatorFixtures.MinimalOperator::class.java))
    Assertions.assertEquals(listOf(true, true, false), hooks(OperatorFixtures.Scripted::class.java))
    Assertions.assertEquals(listOf(false, true, false), hooks(OperatorFixtures.ListOperator::class.java))
    Assertions.assertEquals(listOf(false, false, true), hooks(OperatorFixtures.DerivedOperator::class.java))
    Assertions.assertEquals(listOf(false, false, true), hooks(OperatorFixtures.InheritingOperator::class.java))
    Assertions.assertEquals(listOf(false, false, false), hooks(OperatorFixtures.MistypedOperator::class.java))
    // Kotlin gives a class a stub for each default method it does not override, which is no override.
    Assertions.assertEquals(listOf(true, false, false), hooks(RenderTarget::class.java))
    Assertions.assertEquals(listOf(true, true, true), hooks(KotlinOverridesAll::class.java))
    Assertions.assertEquals(listOf(false, false, false), hooks(KotlinOverridesNothing::class.java))
    // A concrete result type, in Java and in Kotlin, as the e2e's operators have.
    Assertions.assertEquals(listOf(true, true, false), hooks(OperatorFixtures.Scripted::class.java))
    Assertions.assertEquals(listOf(false, true, false), hooks(KotlinStringPost::class.java))
    // A generic base, which erases its type variable, still overrides.
    Assertions.assertEquals(listOf(false, true, false), hooks(OperatorFixtures.FromGenericBase::class.java))
    // An interface between Operator and the class: Java and Kotlin agree that overriding nothing is overriding nothing.
    Assertions.assertEquals(listOf(false, false, false), hooks(OperatorFixtures.JavaMidNothing::class.java))
    Assertions.assertEquals(listOf(false, false, true), hooks(OperatorFixtures.JavaMidWithKill::class.java))
    Assertions.assertEquals(listOf(false, false, false), hooks(KotlinMidNothing::class.java))
    Assertions.assertEquals(listOf(false, false, true), hooks(KotlinMidWithKill::class.java))
    // Kotlin gives postExecute(..., Int) a bridge; a Java int parameter has none, so it overrides nothing.
    Assertions.assertEquals(listOf(false, true, false), hooks(KotlinIntPost::class.java))
    Assertions.assertEquals(listOf(false, false, false), hooks(OperatorFixtures.JavaIntPost::class.java))
    // A class that delegates the whole interface with `by` counts as overriding every method.
    Assertions.assertEquals(listOf(true, true, true), hooks(KotlinDelegating::class.java))
  }

  @Test
  @DisplayName("Should warn for a primitive postExecute of a Java class, and for none of the overrides that are right")
  fun shouldWarnOnlyForWhatOverridesNothing() {
    fun warnings(cls: Class<*>) =
      org.apache.airflow.sdk.internal.OperatorSpec
        .of(cls)
        .mistypedHooks

    Assertions.assertEquals(listOf("postExecute(Context, Client, int)"), warnings(OperatorFixtures.JavaIntPost::class.java))
    for (cls in listOf(
      OperatorFixtures.FromGenericBase::class.java,
      KotlinIntPost::class.java,
      KotlinStringPost::class.java,
      OperatorFixtures.Scripted::class.java,
      KotlinMidNothing::class.java,
    )) {
      Assertions.assertEquals(emptyList<String>(), warnings(cls), cls.simpleName)
    }
  }

  @Test
  @DisplayName("Should warn once for each optional method with the wrong signature, and call the default one")
  fun shouldWarnForEveryMistypedHook() {
    OperatorFixtures.reset()

    val (result, _) = run(task("t", OperatorFixtures.MistypedOperator::class.java))

    Assertions.assertInstanceOf(SucceedTask::class.java, result)
    val warnings = LogSender.messages.filter { it.level == Level.WARNING }.map { it.event }
    Assertions.assertEquals(3, warnings.size, "$warnings")
    for (signature in listOf("preExecute(Context)", "postExecute(Context, Client, Integer)", "onKill(Context)")) {
      Assertions.assertEquals(1, warnings.count { signature in it }, "$signature in $warnings")
    }
    Assertions.assertEquals(listOf("resolve", "construct", "execute", "push"), stepsLogged())
  }

  @Test
  @DisplayName("Should take every step in order and push after postExecute, which gets the result")
  fun shouldTakeEveryStepInOrder() {
    OperatorFixtures.reset()

    val (result, transport) = run(task("t", OperatorFixtures.Scripted::class.java))

    Assertions.assertInstanceOf(SucceedTask::class.java, result)
    Assertions.assertEquals(listOf("resolve", "construct", "preExecute", "execute", "postExecute", "push"), stepsLogged())
    Assertions.assertEquals(listOf("preExecute", "execute", "postExecute"), OperatorFixtures.EVENTS)
    Assertions.assertEquals("result", OperatorFixtures.seenResult)
    Assertions.assertEquals(listOf("return_value" to "result"), transport.xComs)
    Assertions.assertEquals(1, OperatorFixtures.instances, "one object for each run")
  }

  @Test
  @DisplayName("Should end the run at the step that fails, for every combination of outcomes")
  fun shouldEndAtTheFailedStep() {
    for (pre in listOf("ok", "throw", "error")) {
      for (execute in listOf("ok", "throw", "null", "nonretry")) {
        for (post in listOf("ok", "throw")) {
          for (shouldRetry in listOf(true, false)) {
            OperatorFixtures.reset()
            OperatorFixtures.pre = pre
            OperatorFixtures.execute = execute
            OperatorFixtures.post = post
            val label = "pre=$pre execute=$execute post=$post retry=$shouldRetry"

            val (result, transport) = run(task("t", OperatorFixtures.Scripted::class.java), shouldRetry = shouldRetry)

            val failedAt =
              when {
                pre != "ok" -> "preExecute"
                execute == "throw" || execute == "nonretry" -> "execute"
                post != "ok" -> "postExecute"
                else -> null
              }
            val expectedSteps =
              listOf("resolve", "construct", "preExecute", "execute", "postExecute", "push").let { steps ->
                if (failedAt == null) steps else steps.take(steps.indexOf(failedAt) + 1)
              }
            Assertions.assertEquals(expectedSteps, stepsLogged(), label)
            if (failedAt == null) {
              Assertions.assertInstanceOf(SucceedTask::class.java, result, label)
              // A null result is an element, as for a task method.
              Assertions.assertEquals(listOf("return_value" to (if (execute == "null") null else "result")), transport.xComs, label)
            } else {
              val retries = shouldRetry && !(failedAt == "execute" && execute == "nonretry")
              if (retries) {
                Assertions.assertInstanceOf(
                  RetryTask::class.java,
                  result,
                  label,
                )
              } else {
                Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state, label)
              }
              Assertions.assertEquals(emptyList<Pair<String, Any?>>(), transport.xComs, label)
            }
          }
        }
      }
    }
  }

  @Test
  @DisplayName("Should give every step the same context and client")
  fun shouldGiveEveryStepTheSameContextAndClient() {
    OperatorFixtures.reset()
    run(task("t", OperatorFixtures.Scripted::class.java))

    Assertions.assertEquals(3, OperatorFixtures.CONTEXTS.size)
    Assertions.assertEquals(
      1,
      OperatorFixtures.CONTEXTS
        .map { System.identityHashCode(it) }
        .toSet()
        .size,
    )
    Assertions.assertEquals(
      1,
      OperatorFixtures.CLIENTS
        .map { System.identityHashCode(it) }
        .toSet()
        .size,
    )
  }

  @Test
  @DisplayName("Should push nothing for an operator whose result is Void, and a null for any other")
  fun shouldPushNothingForVoid() {
    val (voidResult, voidTransport) = run(task("t", OperatorFixtures.VoidOperator::class.java))
    Assertions.assertInstanceOf(SucceedTask::class.java, voidResult)
    Assertions.assertEquals(emptyList<Pair<String, Any?>>(), voidTransport.xComs)
    Assertions.assertEquals(listOf("resolve", "construct", "execute"), stepsLogged())

    OperatorFixtures.reset()
    OperatorFixtures.execute = "null"
    val (_, transport) = run(task("t", OperatorFixtures.Scripted::class.java))
    Assertions.assertEquals(listOf("return_value" to null), transport.xComs)
  }

  @Test
  @DisplayName("Should hand a generic result to postExecute and push it")
  fun shouldPushAGenericResult() {
    OperatorFixtures.reset()

    val (_, transport) = run(task("t", OperatorFixtures.ListOperator::class.java))

    Assertions.assertEquals(listOf("return_value" to listOf("a")), transport.xComs)
    Assertions.assertEquals(listOf("a"), OperatorFixtures.seenResult)
  }

  @Test
  @DisplayName("Should push nothing when do_xcom_push is false, and still run postExecute")
  fun shouldHonourDoXComPush() {
    OperatorFixtures.reset()
    val scripted = task("t", OperatorFixtures.Scripted::class.java).also { it.config("do_xcom_push", false) }

    val (result, transport) = run(scripted)

    Assertions.assertInstanceOf(SucceedTask::class.java, result)
    Assertions.assertEquals(emptyList<Pair<String, Any?>>(), transport.xComs)
    Assertions.assertEquals(listOf("preExecute", "execute", "postExecute"), OperatorFixtures.EVENTS)
  }

  @Test
  @DisplayName("Should fail without a retry when the operator constructor throws")
  fun shouldFailWithoutRetryWhenTheConstructorThrows() {
    val (result, _) = run(task("t", OperatorFixtures.ConstructorThrows::class.java), shouldRetry = true)

    Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    Assertions.assertEquals("Task class constructor threw an exception", LogSender.messages.single { it.level == Level.ERROR }.event)
  }

  @Test
  @DisplayName("Should set each field from the arguments the run context carries, and keep the initializer of one it leaves out")
  fun shouldFillTheFields() {
    OperatorFixtures.reset()
    val echo = task("t", OperatorFixtures.EchoOperator::class.java) { literal("text", "x") }
    val kwargs =
      listOf(
        literalBinding("text", "hello"),
        literalBinding("wait", 1.5, mapOf("type" to "number", "format" to "duration-seconds")),
        literalBinding("since_time", "2026-12-01T08:00:00Z", mapOf("type" to "string", "format" to "date-time")),
        literalBinding("until", "2026-12-01T08:00:00", mapOf("type" to "string", "format" to "date-time")),
        literalBinding("labels", mapOf("a" to "b")),
        literalBinding("count", 7L),
        literalBinding("anything", listOf(1L, "two")),
      )
    val seen = mutableMapOf<String, Any?>()

    val (result, _) = runCapturing(echo, kwargs, seen)

    Assertions.assertInstanceOf(SucceedTask::class.java, result)
    Assertions.assertEquals("hello", seen["text"])
    Assertions.assertEquals(Duration.ofMillis(1500), seen["wait"])
    Assertions.assertEquals(Instant.parse("2026-12-01T08:00:00Z"), seen["since"])
    Assertions.assertEquals(OffsetDateTime.parse("2026-12-01T08:00:00Z"), seen["until"], "no offset reads as UTC")
    Assertions.assertEquals(null, seen["items"])
    Assertions.assertEquals(mapOf("a" to "b"), seen["labels"])
    Assertions.assertEquals(7, seen["count"])
    Assertions.assertEquals("initial", seen["note"], "an argument the call left out keeps the field's initializer")
    Assertions.assertEquals(listOf(1L, "two"), seen["anything"])
  }

  private fun runCapturing(
    task: TaskDef,
    kwargs: List<Map<String, Any?>>,
    seen: MutableMap<String, Any?>,
    xcoms: Map<String, Any?> = emptyMap(),
  ): Pair<Any, OperatorTransport> {
    CapturingEcho.seen = seen
    val capturing = TaskDef(task.id, OperatorBuilder.of<Any?>(CapturingEcho::class.java, "CapturingEcho").literal("text", "x").build())
    return run(capturing, kwargs, xcoms = xcoms)
  }

  /** Reads its fields back in execute, so the test sees what the runner set. */
  @org.apache.airflow.sdk.provider.ProviderOperator(module = "ops.echo", name = "Echo")
  class CapturingEcho : Operator<String> {
    @JvmField
    @org.apache.airflow.sdk.Airflow.Param(required = true, templated = true)
    var text: String? = null

    @JvmField @org.apache.airflow.sdk.Airflow.Param
    var wait: Duration? = null

    @JvmField
    @org.apache.airflow.sdk.Airflow.Param(name = "since_time")
    var since: Instant? = null

    @JvmField @org.apache.airflow.sdk.Airflow.Param
    var until: OffsetDateTime? = null

    @JvmField
    @org.apache.airflow.sdk.Airflow.Param(templated = true)
    var items: List<String>? = null

    @JvmField @org.apache.airflow.sdk.Airflow.Param
    var labels: Map<String, Any?> = emptyMap()

    @JvmField @org.apache.airflow.sdk.Airflow.Param
    var count: Int = 3

    @JvmField @org.apache.airflow.sdk.Airflow.Param
    var note: String = "initial"

    @JvmField @org.apache.airflow.sdk.Airflow.Param
    var anything: Any? = null

    override fun execute(
      context: org.apache.airflow.sdk.Context,
      client: org.apache.airflow.sdk.Client,
    ): String {
      seen.putAll(
        mapOf(
          "text" to text,
          "wait" to wait,
          "since" to since,
          "until" to until,
          "items" to items,
          "labels" to labels,
          "count" to count,
          "note" to note,
          "anything" to anything,
        ),
      )
      return "ok"
    }

    companion object {
      var seen: MutableMap<String, Any?> = mutableMapOf()
    }
  }

  @Test
  @DisplayName("Should pull the result of an upstream task for an argument bound to it")
  fun shouldPullAnUpstreamResult() {
    val seen = mutableMapOf<String, Any?>()

    val (result, _) =
      runCapturing(
        task("t", OperatorFixtures.EchoOperator::class.java) { literal("text", "x") },
        listOf(xcomBinding("text", "produce")),
        seen,
        mapOf(
          "produce" to "from produce",
        ),
      )

    Assertions.assertInstanceOf(SucceedTask::class.java, result)
    Assertions.assertEquals("from produce", seen["text"])
  }

  @Test
  @DisplayName("Should fail without a retry when a required argument was not passed, or one the operator does not take was")
  fun shouldFailTheDagShapeErrorsWithoutRetry() {
    val echo = { task("t", OperatorFixtures.EchoOperator::class.java) { literal("text", "x") } }

    val (missing, _) = run(echo(), kwargs = emptyList(), shouldRetry = true)
    Assertions.assertEquals(TaskState.State.FAILED, (missing as TaskState).state)
    Assertions.assertEquals(
      "required argument 'text' (EchoOperator.text) was not passed to this task",
      (LogSender.messages.single { it.level == Level.ERROR }.arguments["error"] as Throwable).message,
    )

    val (unknown, _) = run(echo(), kwargs = listOf(literalBinding("text", "a"), literalBinding("nope", 1L)), shouldRetry = true)
    Assertions.assertEquals(TaskState.State.FAILED, (unknown as TaskState).state)
    Assertions.assertTrue(
      (LogSender.messages.single { it.level == Level.ERROR }.arguments["error"] as Throwable).message!!.startsWith(
        "the call passed 'nope', which operator EchoOperator does not take; it takes 'text', 'wait', 'since_time'",
      ),
    )
  }

  @Test
  @DisplayName("Should fail without a retry when the run context has no provider_operator")
  fun shouldFailWhenThereIsNoProviderOperator() {
    val (result, _) = run(task("t", OperatorFixtures.MinimalOperator::class.java), kwargs = null, shouldRetry = true)

    Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    Assertions.assertEquals(
      "the run context has no provider_operator; this operator needs an Airflow with Execution API 2027-02-28 or later",
      (LogSender.messages.single { it.level == Level.ERROR }.arguments["error"] as Throwable).message,
    )
  }

  @Test
  @DisplayName("Should fail without a retry when a literal does not decode into its field, and retry when an upstream result does not")
  fun shouldFailWhenAnArgumentDoesNotDecode() {
    val echo = { task("t", OperatorFixtures.EchoOperator::class.java) { literal("text", "x") } }

    // A literal is the Dag's own mistake: a retry would read the same value, as Python's ProviderOperatorError is not retried.
    for (bad in listOf(
      literalBinding("count", "seven"),
      literalBinding("wait", Double.NaN, mapOf("type" to "number", "format" to "duration-seconds")),
    )) {
      val (result, _) = run(echo(), kwargs = listOf(literalBinding("text", "a"), bad), shouldRetry = true)

      Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
      val message = (LogSender.messages.single { it.level == Level.ERROR }.arguments["error"] as Throwable).message!!
      Assertions.assertTrue(message.startsWith("argument '${bad["name"]}' (EchoOperator."), message)
    }

    // The result of another task can differ on the next try, so a retry is worth it.
    val (retried, _) =
      run(
        echo(),
        kwargs = listOf(literalBinding("text", "a"), xcomBinding("anything", "up")),
        shouldRetry = true,
        xcoms = mapOf("up" to "x"),
      )
    Assertions.assertInstanceOf(SucceedTask::class.java, retried)
    val (decodeFails, _) =
      run(
        task("t", OperatorFixtures.ShapesOperator::class.java),
        kwargs = listOf(xcomBinding("big", "up")),
        shouldRetry = true,
        xcoms = mapOf("up" to "seven"),
      )
    Assertions.assertInstanceOf(RetryTask::class.java, decodeFails)
  }

  /** One templated argument of each kind, which the test reads back in execute. */
  @org.apache.airflow.sdk.provider.ProviderOperator(module = "ops.render", name = "RenderTarget")
  class RenderTarget : Operator<String> {
    @JvmField
    @org.apache.airflow.sdk.Airflow.Param(templated = true)
    var text: String? = null

    @JvmField
    @org.apache.airflow.sdk.Airflow.Param(templated = true)
    var items: List<String>? = null

    @JvmField
    @org.apache.airflow.sdk.Airflow.Param(templated = true)
    var strings: Map<String, String>? = null

    @JvmField
    @org.apache.airflow.sdk.Airflow.Param(templated = true)
    var objects: Map<String, Any?>? = null

    @JvmField
    @org.apache.airflow.sdk.Airflow.Param(templated = true)
    var count: Int = 0

    @JvmField
    @org.apache.airflow.sdk.Airflow.Param(templated = true)
    var flag: Boolean = false

    @JvmField
    @org.apache.airflow.sdk.Airflow.Param(templated = true)
    var anything: Any? = null

    @JvmField
    @org.apache.airflow.sdk.Airflow.Param(templated = true)
    var wait: Duration? = null

    @JvmField
    @org.apache.airflow.sdk.Airflow.Param(templated = true)
    var at: Instant? = null

    @JvmField
    @org.apache.airflow.sdk.Airflow.Param(templated = true)
    var point: OperatorFixtures.Point? = null

    @JvmField @org.apache.airflow.sdk.Airflow.Param
    var plain: String = "plain"

    override fun preExecute(
      context: org.apache.airflow.sdk.Context,
      client: org.apache.airflow.sdk.Client,
    ) {
      events += "preExecute"
    }

    override fun execute(
      context: org.apache.airflow.sdk.Context,
      client: org.apache.airflow.sdk.Client,
    ): String {
      seen =
        mapOf(
          "text" to text,
          "items" to items,
          "strings" to strings,
          "objects" to objects,
          "count" to count,
          "flag" to flag,
          "anything" to anything,
          "wait" to wait,
          "at" to at,
          "point" to point,
          "plain" to plain,
        )
      return "ok"
    }

    companion object {
      var seen: Map<String, Any?> = emptyMap()
      val events = mutableListOf<String>()
    }
  }

  private val everyKind =
    listOf(
      literalBinding("text", "run on {{ ds }}"),
      literalBinding("items", listOf("{{ ds }}", "plain")),
      literalBinding("strings", mapOf("k" to "{{ ds }}")),
      literalBinding("objects", mapOf("n" to listOf(1L, "{{ ds }}"), "big" to 9007199254740993L)),
      literalBinding("count", 3L),
      literalBinding("flag", true),
      literalBinding("anything", "{{ ds }}"),
      literalBinding("wait", 1.5, mapOf("type" to "number", "format" to "duration-seconds")),
      literalBinding("at", "2026-12-01T08:00:00Z", mapOf("type" to "string", "format" to "date-time")),
      literalBinding("point", mapOf("x" to 1L, "y" to 2L)),
      literalBinding("plain", "not templated"),
    )

  private fun renderTarget() = task("t", RenderTarget::class.java)

  @Test
  @DisplayName("Should send exactly the literal templated fields in one request, by Python name, and set what comes back")
  fun shouldRenderEveryKindOfField() {
    RenderTarget.events.clear()
    val details = operatorDetails("t", everyKind)
    val transport = OperatorTransport()
    transport.render = { values -> values.mapValues { (name, value) -> if (name == "text") "run on 2026-12-01" else value } }
    LogSender.messages.clear()

    val result =
      TaskRunner.runTask(
        bundleOf(renderTarget()),
        details,
        org.apache.airflow.sdk
          .Client(details, transport),
      )

    Assertions.assertInstanceOf(SucceedTask::class.java, result)
    Assertions.assertEquals(1, transport.renders.size)
    Assertions.assertEquals(
      setOf("text", "items", "strings", "objects", "count", "flag", "anything", "wait", "at", "point"),
      transport.renders.single().keys,
      "the plain argument is not a template field",
    )
    Assertions.assertEquals(1.5, transport.renders.single()["wait"])
    Assertions.assertEquals(9007199254740993L, (transport.renders.single()["objects"] as Map<*, *>)["big"])
    val seen = RenderTarget.seen
    Assertions.assertEquals("run on 2026-12-01", seen["text"])
    Assertions.assertEquals(listOf("{{ ds }}", "plain"), seen["items"])
    Assertions.assertEquals(mapOf("n" to listOf(1L, "{{ ds }}"), "big" to 9007199254740993L), seen["objects"])
    Assertions.assertEquals(3, seen["count"])
    Assertions.assertEquals(true, seen["flag"])
    Assertions.assertEquals(Duration.ofMillis(1500), seen["wait"])
    Assertions.assertEquals(Instant.parse("2026-12-01T08:00:00Z"), seen["at"])
    Assertions.assertEquals("not templated", seen["plain"])
    Assertions.assertEquals(listOf("resolve", "construct", "render", "preExecute", "execute", "push"), stepsLogged())
    Assertions.assertEquals(
      listOf("anything", "at", "count", "flag", "items", "objects", "point", "strings", "text", "wait"),
      LogSender.messages.single { it.arguments["step"] == "render" }.arguments["fields"],
    )
  }

  @Test
  @DisplayName("Should send no request for an operator with no literal template field, one bound to a task result, or a task")
  fun shouldSendNothingWhenThereIsNothingToRender() {
    val cases =
      listOf(
        task("t", OperatorFixtures.MinimalOperator::class.java) to emptyList(),
        task("t", RenderTarget::class.java) to listOf(literalBinding("plain", "x")),
        task("t", RenderTarget::class.java) to listOf(xcomBinding("text", "produce")),
      )
    for ((operator, kwargs) in cases) {
      val details = operatorDetails("t", kwargs)
      val transport = OperatorTransport(mapOf("produce" to "{{ ds }}"))

      val result =
        TaskRunner.runTask(
          bundleOf(operator),
          details,
          org.apache.airflow.sdk
            .Client(details, transport),
        )

      Assertions.assertInstanceOf(SucceedTask::class.java, result)
      Assertions.assertEquals(emptyList<Map<String, Any?>>(), transport.renders, "$kwargs")
    }
    Assertions.assertEquals("{{ ds }}", RenderTarget.seen["text"], "a result of another task is passed as it is, unrendered")
    val details = operatorDetails("t")
    val transport = OperatorTransport()
    TaskRunner.runTask(
      bundleOf(TaskDef("t", OperatorBuilder.of<Any?>(OperatorFixtures.PlainOperator::class.java, "PlainOperator").build())),
      details,
      org.apache.airflow.sdk
        .Client(details, transport),
    )
    Assertions.assertEquals(emptyList<Map<String, Any?>>(), transport.renders)
  }

  @Test
  @DisplayName("Should fail before preExecute with Airflow's own message when a template does not render, and retry")
  fun shouldFailBeforeAnyHookWhenRenderingFails() {
    RenderTarget.events.clear()
    val details = operatorDetails("t", everyKind, shouldRetry = true)
    val transport = OperatorTransport()
    transport.render = { throw TemplateRenderException("Template field 'text' failed to render: UndefinedError: 'nope' is undefined") }
    LogSender.messages.clear()

    val result =
      TaskRunner.runTask(
        bundleOf(renderTarget()),
        details,
        org.apache.airflow.sdk
          .Client(details, transport),
      )

    Assertions.assertInstanceOf(RetryTask::class.java, result)
    Assertions.assertEquals(emptyList<String>(), RenderTarget.events)
    Assertions.assertEquals(listOf("resolve", "construct", "render"), stepsLogged())
    Assertions.assertEquals(
      "Template field 'text' failed to render: UndefinedError: 'nope' is undefined",
      (LogSender.messages.single { it.level == Level.ERROR }.arguments["error"] as Throwable).message,
    )
    Assertions.assertEquals(emptyList<Pair<String, Any?>>(), transport.xComs)
  }

  @Test
  @DisplayName("Should fail when the reply leaves out a field, and ignore a field it adds")
  fun shouldCheckTheReplyFields() {
    val details = operatorDetails("t", everyKind)
    val missing = OperatorTransport().also { t -> t.render = { values -> values - "items" } }
    val (_, _) = LogSender.messages.clear() to 0

    val failed =
      TaskRunner.runTask(
        bundleOf(renderTarget()),
        details,
        org.apache.airflow.sdk
          .Client(details, missing),
      )

    Assertions.assertEquals(TaskState.State.FAILED, (failed as TaskState).state)
    Assertions.assertEquals(
      "the supervisor did not render the template field \"items\"",
      (LogSender.messages.single { it.level == Level.ERROR }.arguments["error"] as Throwable).message,
    )

    val extra = OperatorTransport().also { t -> t.render = { values -> values + ("surplus" to "x") } }
    val details2 = operatorDetails("t", everyKind)
    val ok =
      TaskRunner.runTask(
        bundleOf(renderTarget()),
        details2,
        org.apache.airflow.sdk
          .Client(details2, extra),
      )
    Assertions.assertInstanceOf(SucceedTask::class.java, ok)
  }

  @Test
  @DisplayName("Should fail naming the field when a rendered value does not decode into its type")
  fun shouldFailWhenARenderedValueDoesNotDecode() {
    val details = operatorDetails("t", everyKind)
    val transport = OperatorTransport().also { t -> t.render = { values -> values + ("count" to "three") } }
    LogSender.messages.clear()

    val result =
      TaskRunner.runTask(
        bundleOf(renderTarget()),
        details,
        org.apache.airflow.sdk
          .Client(details, transport),
      )

    Assertions.assertInstanceOf(TaskState::class.java, result)
    val message = (LogSender.messages.single { it.level == Level.ERROR }.arguments["error"] as Throwable).message!!
    Assertions.assertTrue(
      message.startsWith("template field \"count\" (RenderTarget.count): cannot decode the rendered value into int: "),
      message,
    )
  }

  @Test
  @DisplayName("Should render again on a second run of the same task, and keep the author's own values unchanged")
  fun shouldRenderEachRunOnItsOwn() {
    val argument = linkedMapOf<String, Any?>("n" to arrayListOf<Any?>("{{ ds }}"))
    val builder = OperatorBuilder.of<Any?>(RenderTarget::class.java, "RenderTarget").literal("objects", argument)
    val taskDef = TaskDef("t", builder.build())
    val bundle = bundleOf(taskDef)
    val kwargs = listOf(literalBinding("objects", argument))
    for (run in 1..2) {
      val details = operatorDetails("t", kwargs)
      val transport = OperatorTransport()
      transport.render = { values -> mapOf("objects" to mapOf("n" to listOf("rendered $run"))) }
      TaskRunner.runTask(
        bundle,
        details,
        org.apache.airflow.sdk
          .Client(details, transport),
      )
      Assertions.assertEquals(mapOf("n" to listOf("rendered $run")), RenderTarget.seen["objects"])
    }
    Assertions.assertEquals(linkedMapOf<String, Any?>("n" to arrayListOf<Any?>("{{ ds }}")), argument)
  }

  @org.apache.airflow.sdk.provider.ProviderOperator(module = "ops.k", name = "KotlinAll")
  class KotlinOverridesAll : Operator<List<String>> {
    override fun execute(
      context: org.apache.airflow.sdk.Context,
      client: org.apache.airflow.sdk.Client,
    ): List<String> = emptyList()

    override fun preExecute(
      context: org.apache.airflow.sdk.Context,
      client: org.apache.airflow.sdk.Client,
    ) = Unit

    override fun postExecute(
      context: org.apache.airflow.sdk.Context,
      client: org.apache.airflow.sdk.Client,
      result: List<String>,
    ) = Unit

    override fun onKill(
      context: org.apache.airflow.sdk.Context,
      client: org.apache.airflow.sdk.Client,
    ) = Unit
  }

  @org.apache.airflow.sdk.provider.ProviderOperator(module = "ops.k", name = "KotlinNothing")
  class KotlinOverridesNothing : Operator<Int> {
    override fun execute(
      context: org.apache.airflow.sdk.Context,
      client: org.apache.airflow.sdk.Client,
    ): Int = 1
  }

  @org.apache.airflow.sdk.provider.ProviderOperator(module = "ops.k", name = "KotlinStringPost")
  class KotlinStringPost : Operator<String> {
    override fun execute(
      context: org.apache.airflow.sdk.Context,
      client: org.apache.airflow.sdk.Client,
    ): String = "x"

    override fun postExecute(
      context: org.apache.airflow.sdk.Context,
      client: org.apache.airflow.sdk.Client,
      result: String,
    ) = Unit
  }

  @org.apache.airflow.sdk.provider.ProviderOperator(module = "ops.k", name = "KotlinIntPost")
  class KotlinIntPost : Operator<Int> {
    override fun execute(
      context: org.apache.airflow.sdk.Context,
      client: org.apache.airflow.sdk.Client,
    ): Int = 1

    override fun postExecute(
      context: org.apache.airflow.sdk.Context,
      client: org.apache.airflow.sdk.Client,
      result: Int,
    ) = Unit
  }

  interface KotlinMid : Operator<String>

  interface KotlinMidKill : Operator<String> {
    override fun onKill(
      context: org.apache.airflow.sdk.Context,
      client: org.apache.airflow.sdk.Client,
    ) = Unit
  }

  @org.apache.airflow.sdk.provider.ProviderOperator(module = "ops.k", name = "KotlinMidNothing")
  class KotlinMidNothing : KotlinMid {
    override fun execute(
      context: org.apache.airflow.sdk.Context,
      client: org.apache.airflow.sdk.Client,
    ): String = "x"
  }

  @org.apache.airflow.sdk.provider.ProviderOperator(module = "ops.k", name = "KotlinMidWithKill")
  class KotlinMidWithKill : KotlinMidKill {
    override fun execute(
      context: org.apache.airflow.sdk.Context,
      client: org.apache.airflow.sdk.Client,
    ): String = "x"
  }

  @org.apache.airflow.sdk.provider.ProviderOperator(module = "ops.k", name = "KotlinDelegating")
  class KotlinDelegating(
    delegate: Operator<String> = KotlinMidNothing(),
  ) : Operator<String> by delegate
}
