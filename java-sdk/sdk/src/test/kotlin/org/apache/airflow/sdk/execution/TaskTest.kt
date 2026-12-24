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

import org.apache.airflow.sdk.AirflowSkipException
import org.apache.airflow.sdk.Bundle
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.ConditionTask
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.PlainCheckingTask
import org.apache.airflow.sdk.PlainWaitingTask
import org.apache.airflow.sdk.StoppableTask
import org.apache.airflow.sdk.SwitchTask
import org.apache.airflow.sdk.Task
import org.apache.airflow.sdk.TaskDef
import org.apache.airflow.sdk.TriggerDagRun
import org.apache.airflow.sdk.execution.comm.BundleInfo
import org.apache.airflow.sdk.execution.comm.DagRun
import org.apache.airflow.sdk.execution.comm.RetryTask
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.comm.SucceedTask
import org.apache.airflow.sdk.execution.comm.TIRunContext
import org.apache.airflow.sdk.execution.comm.TaskInstance
import org.apache.airflow.sdk.execution.comm.TaskState
import org.apache.airflow.sdk.internal.TaskArgs
import org.apache.airflow.sdk.internal.ValueTask
import org.junit.jupiter.api.Assertions
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import sun.misc.Signal
import java.io.ByteArrayOutputStream
import java.io.PrintStream
import java.time.OffsetDateTime
import java.util.UUID
import java.util.concurrent.CancellationException
import java.util.concurrent.TimeUnit

class TaskTest {
  @Test
  @DisplayName("Should execute task and return success")
  fun shouldExecuteTaskAndReturnSuccess() {
    val result = runTask(bundleWith("success", SuccessTask::class.java), startupDetails(taskId = "success"), noOpClient())

    Assertions.assertInstanceOf(SucceedTask::class.java, result)
  }

  @Test
  @DisplayName("Should return failed when a task throws CancellationException, as a future it waits for does")
  fun shouldReturnFailedWhenTaskThrowsCancellationException() {
    val result = runTask(bundleWith("cancelled", CancelledTask::class.java), startupDetails(taskId = "cancelled"), noOpClient())

    Assertions.assertInstanceOf(TaskState::class.java, result)
    Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
  }

  @Test
  @DisplayName("Should leave signals alone when a stoppable task runs without a server")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldLeaveSignalsAloneWithoutServer() =
    withSignalRecorder("TERM") { recorded ->
      val result = runTask(bundleWith("stoppable", StoppableSuccessTask::class.java), startupDetails(taskId = "stoppable"), noOpClient())

      Assertions.assertInstanceOf(SucceedTask::class.java, result)
      Signal.raise(Signal("TERM"))
      Assertions.assertEquals(listOf("SIGTERM"), pollSignals(recorded, 1), "running the task should not leave a trap open")
    }

  @Test
  @DisplayName("Should push a null result as a null XCom")
  fun shouldPushNullResult() {
    val transport = RecordingTransport()

    val details = startupDetails(taskId = "null_result")
    val result = runTask(bundleWith("null_result", NullResultTask::class.java), details, Client(details, transport))

    Assertions.assertInstanceOf(SucceedTask::class.java, result)
    Assertions.assertEquals(listOf("return_value" to null), transport.xComs)
  }

  @Test
  @DisplayName("Should return removed when task is missing")
  fun shouldReturnRemovedWhenTaskIsMissing() {
    val result = runTask(bundleWith("other", SuccessTask::class.java), startupDetails(taskId = "missing"), noOpClient())

    Assertions.assertInstanceOf(TaskState::class.java, result)
    Assertions.assertEquals(TaskState.State.REMOVED, (result as TaskState).state)
  }

  @Test
  @DisplayName("Should return failed when task throws")
  fun shouldReturnFailedWhenTaskThrows() {
    val result = runTask(bundleWith("failing", FailingTask::class.java), startupDetails(taskId = "failing"), noOpClient())

    Assertions.assertInstanceOf(TaskState::class.java, result)
    Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
  }

  @Test
  @DisplayName("Should return retry when task throws and should_retry is true")
  fun shouldReturnRetryWhenTaskThrowsAndShouldRetryIsTrue() {
    val details = startupDetails(taskId = "failing")
    details.tiContext?.shouldRetry = true
    val result = runTask(bundleWith("failing", FailingTask::class.java), details, noOpClient())

    Assertions.assertInstanceOf(RetryTask::class.java, result)
  }

  @Test
  @DisplayName("Should return failed when task throws an Error")
  fun shouldReturnFailedWhenTaskThrowsError() {
    val result = runTask(bundleWith("erroring", ErrorThrowingTask::class.java), startupDetails(taskId = "erroring"), noOpClient())

    Assertions.assertInstanceOf(TaskState::class.java, result)
    Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
  }

  @Test
  @DisplayName("Should not duplicate the stack trace to stderr when task fails")
  fun shouldNotDuplicateStackTraceToStderrWhenTaskFails() {
    val captured = ByteArrayOutputStream()
    val original = System.err
    System.setErr(PrintStream(captured))
    try {
      runTask(bundleWith("failing", FailingTask::class.java), startupDetails(taskId = "failing"), noOpClient())
    } finally {
      System.setErr(original)
    }

    Assertions.assertEquals("", captured.toString())
  }

  @Test
  @DisplayName("Should return failed and log an actionable message when task class has no public no-argument constructor")
  fun shouldReturnFailedWhenTaskClassHasNoNoArgConstructor() {
    LogSender.messages.clear()
    val result =
      runTask(bundleWith("uninstantiable", NoDefaultConstructorTask::class.java), startupDetails(taskId = "uninstantiable"), noOpClient())

    Assertions.assertInstanceOf(TaskState::class.java, result)
    Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    val message = LogSender.messages.single { it.level == Level.ERROR }
    Assertions.assertTrue(message.event.contains("public no-argument constructor")) { "unexpected event: ${message.event}" }
    Assertions.assertEquals(NoDefaultConstructorTask::class.java.name, message.arguments["taskClass"])
  }

  @Test
  @DisplayName("Should return failed and log the constructor failure when task class constructor throws")
  fun shouldReturnFailedWhenTaskClassConstructorThrows() {
    LogSender.messages.clear()
    val result =
      runTask(bundleWith("throwing", ThrowingConstructorTask::class.java), startupDetails(taskId = "throwing"), noOpClient())

    Assertions.assertInstanceOf(TaskState::class.java, result)
    Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    val message = LogSender.messages.single { it.level == Level.ERROR }
    Assertions.assertEquals("Task class constructor threw an exception", message.event)
    Assertions.assertEquals(ThrowingConstructorTask::class.java.name, message.arguments["taskClass"])
    Assertions.assertInstanceOf(IllegalStateException::class.java, message.arguments["error"])
    Assertions.assertEquals("constructor boom", (message.arguments["error"] as Throwable).message)
  }

  @Test
  @DisplayName("Should return failed and log an initialization failure when the task class static initializer throws")
  fun shouldReturnFailedWhenTaskClassStaticInitializerThrows() {
    LogSender.messages.clear()
    val result =
      runTask(bundleWith("static_init", StaticInitFailureTask::class.java), startupDetails(taskId = "static_init"), noOpClient())

    Assertions.assertInstanceOf(TaskState::class.java, result)
    Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    val message = LogSender.messages.single { it.level == Level.ERROR }
    Assertions.assertEquals("Error initializing task class", message.event)
    Assertions.assertEquals(StaticInitFailureTask::class.java.name, message.arguments["taskClass"])
  }

  @Test
  @DisplayName("Should return retry when the task class fails to initialize and should_retry is true")
  fun shouldReturnRetryWhenTaskClassFailsToInitializeAndShouldRetryIsTrue() {
    val details = startupDetails(taskId = "static_init")
    details.tiContext?.shouldRetry = true
    val result = runTask(bundleWith("static_init", StaticInitFailureTask::class.java), details, noOpClient())

    Assertions.assertInstanceOf(RetryTask::class.java, result)
  }

  @Test
  @DisplayName("Should return failed and never retry when task class cannot be instantiated, even if should_retry is true")
  fun shouldReturnFailedEvenIfShouldRetryIsTrueWhenTaskClassCannotBeInstantiated() {
    for (taskClass in listOf(NoDefaultConstructorTask::class.java, ThrowingConstructorTask::class.java)) {
      val details = startupDetails(taskId = "uninstantiable")
      details.tiContext?.shouldRetry = true
      val result = runTask(bundleWith("uninstantiable", taskClass), details, noOpClient())

      Assertions.assertInstanceOf(TaskState::class.java, result) { "unexpected result for ${taskClass.simpleName}: $result" }
      Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    }
  }

  @Test
  @DisplayName("Should fail a plain task that checks for a stop request, without a retry even if should_retry is true")
  fun shouldReturnFailedWithoutRetryWhenPlainTaskChecksForStopRequest() {
    for (taskClass in listOf(PlainCheckingTask::class.java, PlainWaitingTask::class.java)) {
      val details = startupDetails(taskId = "checking")
      details.tiContext?.shouldRetry = true
      val result = Cancellation().use { TaskRunner.runTask(bundleWith("checking", taskClass), details, noOpClient(), it) }

      Assertions.assertInstanceOf(TaskState::class.java, result) { "unexpected result for ${taskClass.simpleName}: $result" }
      Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    }
  }

  @Test
  @DisplayName("Should thread the task definition into the execution context")
  fun shouldThreadTaskDefIntoContext() {
    val result =
      runTask(
        bundleWith("asserting", TaskDefAssertingTask::class.java),
        startupDetails(taskId = "asserting"),
        noOpClient(),
      )

    Assertions.assertInstanceOf(SucceedTask::class.java, result)
  }

  @Test
  @DisplayName("Should push a condition's result and skip the side it did not take")
  fun shouldSkipTheSideNotTaken() {
    TestCondition.decision = true
    val transport = RecordingTransport()

    val result =
      runTask(conditionBundle(withElse = true), startupDetails(taskId = "gate"), Client(startupDetails("gate"), transport))

    Assertions.assertInstanceOf(SucceedTask::class.java, result)
    Assertions.assertEquals(listOf("report_empty"), transport.skipped)
    Assertions.assertEquals(
      listOf("skipmixin_key" to mapOf("skipped" to listOf("report_empty")), "return_value" to true),
      transport.xComs,
    )
    Assertions.assertEquals(
      listOf("xcom:skipmixin_key", "skip:[report_empty]", "xcom:return_value"),
      transport.events,
    )
  }

  @Test
  @DisplayName("Should skip the then side when a condition does not hold")
  fun shouldSkipThenSideWhenConditionIsFalse() {
    TestCondition.decision = false
    val transport = RecordingTransport()

    runTask(conditionBundle(withElse = true), startupDetails(taskId = "gate"), Client(startupDetails("gate"), transport))

    Assertions.assertEquals(listOf("load"), transport.skipped)
    Assertions.assertEquals(false, transport.xComs.last().second)
    Assertions.assertEquals(listOf("xcom:skipmixin_key", "skip:[load]", "xcom:return_value"), transport.events)
  }

  @Test
  @DisplayName("Should skip nothing when a one-sided condition holds")
  fun shouldSkipNothingWhenOneSidedConditionHolds() {
    TestCondition.decision = true
    val transport = RecordingTransport()

    runTask(conditionBundle(withElse = false), startupDetails(taskId = "gate"), Client(startupDetails("gate"), transport))

    Assertions.assertEquals(emptyList<String>(), transport.skipped)
    Assertions.assertEquals(listOf("return_value" to true), transport.xComs)
    Assertions.assertEquals(listOf("xcom:return_value"), transport.events)
  }

  @Test
  @DisplayName("Should fail a condition that throws, without pushing or skipping anything")
  fun shouldFailConditionThatThrows() {
    TestCondition.decision = null
    val transport = RecordingTransport()

    val result =
      runTask(conditionBundle(withElse = true), startupDetails(taskId = "gate"), Client(startupDetails("gate"), transport))

    Assertions.assertInstanceOf(TaskState::class.java, result)
    Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    Assertions.assertEquals(emptyList<String>(), transport.skipped)
    Assertions.assertEquals(emptyList<Pair<String, Any>>(), transport.xComs)
  }

  @Test
  @DisplayName("Should push the case a switch chose and skip every other one")
  fun shouldSkipTheCasesNotChosen() {
    TestSwitch.choice = HandleLongTask::class.java
    val transport = RecordingTransport()

    val result = runTask(switchBundle(), startupDetails(taskId = "pick"), Client(startupDetails("pick"), transport))

    Assertions.assertInstanceOf(SucceedTask::class.java, result)
    Assertions.assertEquals(listOf("handle_short"), transport.skipped)
    Assertions.assertEquals(
      listOf("skipmixin_key" to mapOf("skipped" to listOf("handle_short")), "return_value" to "handle_long"),
      transport.xComs,
    )
  }

  @Test
  @DisplayName("Should fail a switch that chose a task it cannot run")
  fun shouldFailSwitchThatChoseAnUnknownCase() {
    TestSwitch.choice = SuccessTask::class.java
    val transport = RecordingTransport()

    val result = runTask(switchBundle(), startupDetails(taskId = "pick"), Client(startupDetails("pick"), transport))

    Assertions.assertInstanceOf(TaskState::class.java, result)
    Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    Assertions.assertEquals(emptyList<String>(), transport.skipped)
    Assertions.assertEquals(emptyList<Pair<String, Any>>(), transport.xComs)
  }

  @Test
  @DisplayName("Should fail a generated switch that chose a task of the Dag that is not one of its cases")
  fun shouldFailGeneratedSwitchThatChoseANonCase() {
    val dag = DagDef("test_dag")
    val long = dag.task<Unit>("handle_long", HandleLongTask::class.java)
    val short = dag.task<Unit>("handle_short", HandleShortTask::class.java)
    dag.task<Unit>("unlisted", UnlistedTask::class.java)
    dag.Switch("pick", TestGeneratedSwitch::class.java).Case(long).Case(short)
    val transport = RecordingTransport()

    val result = runTask(Bundle(listOf(dag)), startupDetails(taskId = "pick"), Client(startupDetails("pick"), transport))

    Assertions.assertInstanceOf(TaskState::class.java, result)
    Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    Assertions.assertEquals(emptyList<String>(), transport.skipped)
    Assertions.assertEquals(emptyList<Pair<String, Any>>(), transport.xComs)
  }

  @Test
  @DisplayName("Should run a trigger task itself and push the ID of the run it started")
  fun shouldRunTriggerTask() {
    val transport = RecordingTransport()

    val result = runTask(triggerBundle(), startupDetails(taskId = "trigger"), Client(startupDetails("trigger"), transport))

    Assertions.assertInstanceOf(SucceedTask::class.java, result)
    Assertions.assertEquals(listOf("downstream"), transport.triggered)
    Assertions.assertTrue("trigger_run_id" in transport.xComs.map { it.first }) { "pushed: ${transport.xComs}" }
  }

  @Test
  @DisplayName("Should fail a trigger task whose client throws, including when the client throws CancellationException")
  fun shouldFailTriggerTaskWhenClientThrows() {
    for (failure in listOf(IllegalStateException("boom"), CancellationException("the request was cancelled"))) {
      val transport = RecordingTransport().also { it.triggerFailure = failure }

      val result = runTask(triggerBundle(), startupDetails(taskId = "trigger"), Client(startupDetails("trigger"), transport))

      Assertions.assertInstanceOf(TaskState::class.java, result, failure.javaClass.simpleName)
      Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state, failure.javaClass.simpleName)
      Assertions.assertFalse("trigger_run_id" in transport.xComs.map { it.first }, failure.javaClass.simpleName)
    }
  }

  @Test
  @DisplayName("Should skip a task that throws AirflowSkipException, push nothing and not retry")
  fun shouldSkipTaskThatThrowsAirflowSkipException() {
    for (shouldRetry in listOf(false, true)) {
      val transport = RecordingTransport()
      val details = startupDetails(taskId = "skipping")
      details.tiContext?.shouldRetry = shouldRetry

      val result = runTask(bundleWith("skipping", SkippingTask::class.java), details, Client(details, transport))

      Assertions.assertInstanceOf(TaskState::class.java, result, "shouldRetry=$shouldRetry")
      Assertions.assertEquals(TaskState.State.SKIPPED, (result as TaskState).state, "shouldRetry=$shouldRetry")
      Assertions.assertEquals(emptyList<Pair<String, Any?>>(), transport.xComs, "shouldRetry=$shouldRetry")
    }
  }

  @Test
  @DisplayName("Should take an AirflowSkipException with no message, as Python's has none, and from Java")
  fun shouldSkipWithoutAMessage() {
    Assertions.assertEquals("", AirflowSkipException().message)
    Assertions.assertEquals(
      "",
      AirflowSkipException::class.java
        .getConstructor()
        .newInstance()
        .message,
    )
    val result = runTask(bundleWith("silent", SilentSkippingTask::class.java), startupDetails(taskId = "silent"), noOpClient())

    Assertions.assertEquals(TaskState.State.SKIPPED, (result as TaskState).state)
  }

  @Test
  @DisplayName("Should skip a task whose skip is the cause of another exception only when thrown directly")
  fun shouldNotUnwrapAWrappedSkip() {
    val details = startupDetails(taskId = "wrapping")
    details.tiContext?.shouldRetry = true

    val result = runTask(bundleWith("wrapping", WrappedSkippingTask::class.java), details, noOpClient())

    Assertions.assertInstanceOf(RetryTask::class.java, result)
  }

  @Test
  @DisplayName("Should skip a condition that throws AirflowSkipException without skipping any case")
  fun shouldSkipConditionThatThrowsAirflowSkipException() {
    TestCondition.decision = null
    TestCondition.skip = true
    val transport = RecordingTransport()
    try {
      val result =
        runTask(conditionBundle(withElse = true), startupDetails(taskId = "gate"), Client(startupDetails("gate"), transport))

      Assertions.assertEquals(TaskState.State.SKIPPED, (result as TaskState).state)
      Assertions.assertEquals(emptyList<String>(), transport.skipped)
      Assertions.assertEquals(emptyList<Pair<String, Any?>>(), transport.xComs)
    } finally {
      TestCondition.skip = false
      TestCondition.decision = true
    }
  }

  @Test
  @DisplayName("Should fail a task without a retry when a binding cannot be bound, though Airflow allows retries")
  fun shouldFailWithoutRetryWhenBindingCannotBeBound() {
    for (binding in listOf(mapOf("kind" to "mystery", "name" to "x"), mapOf("kind" to "param", "name" to "x"))) {
      val details = startupDetails(taskId = "binds")
      details.tiContext?.shouldRetry = true
      details.tiContext?.argBindings = listOf(binding)
      BindsOneArgument.ran = false

      val result = runTask(bundleWith("binds", BindsOneArgument::class.java), details, Client(details, RecordingTransport()))

      Assertions.assertInstanceOf(TaskState::class.java, result, "$binding")
      Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state, "$binding")
      Assertions.assertFalse(BindsOneArgument.ran, "$binding")
    }
  }

  @Test
  @DisplayName("Should report the message of the exception as the error of a failed task, and as that of a retry")
  fun shouldReportTheErrorOfAFailedOrRetriedTask() {
    val failed = runTask(bundleWith("failing", FailingTask::class.java), startupDetails(taskId = "failing"), noOpClient())
    val details = startupDetails(taskId = "failing")
    details.tiContext?.shouldRetry = true
    val retried = runTask(bundleWith("failing", FailingTask::class.java), details, noOpClient())

    Assertions.assertEquals("boom", (failed as TaskState).error)
    Assertions.assertEquals("boom", (retried as RetryTask).error)
  }

  @Test
  @DisplayName("Should report the class name when the exception has no message, an empty one included")
  fun shouldReportTheClassNameWhenThereIsNoMessage() {
    for ((thrown, expected) in listOf(
      IllegalStateException() to "java.lang.IllegalStateException",
      IllegalStateException("") to "java.lang.IllegalStateException",
      NoClassDefFoundError() to "java.lang.NoClassDefFoundError",
    )) {
      val result =
        runTask(
          bundleWith("throws", ThrowsTask::class.java),
          startupDetails(taskId = "throws").also { ThrowsTask.thrown = thrown },
          noOpClient(),
        )

      Assertions.assertEquals(expected, (result as TaskState).error, thrown.toString())
    }
  }

  @Test
  @DisplayName("Should report the message of the exception thrown, not that of its cause, and not cut short")
  fun shouldReportTheOuterMessageInFull() {
    val long = "x".repeat(100_000)
    for ((thrown, expected) in listOf(
      RuntimeException("outer", IllegalStateException("inner")) to "outer",
      RuntimeException(long) to long,
    )) {
      ThrowsTask.thrown = thrown
      val result = runTask(bundleWith("throws", ThrowsTask::class.java), startupDetails(taskId = "throws"), noOpClient())

      Assertions.assertEquals(expected, (result as TaskState).error)
    }
  }

  @Test
  @DisplayName("Should replace a lone surrogate of the message with U+FFFD, which the supervisor decodes without a guard")
  fun shouldReplaceALoneSurrogateInTheError() {
    ThrowsTask.thrown = IllegalStateException("bad \ud800 and \udc00 but \ud83d\ude00 is fine")
    val failed = runTask(bundleWith("throws", ThrowsTask::class.java), startupDetails(taskId = "throws"), noOpClient())
    val details = startupDetails(taskId = "throws")
    details.tiContext?.shouldRetry = true
    val retried = runTask(bundleWith("throws", ThrowsTask::class.java), details, noOpClient())

    Assertions.assertEquals("bad \ufffd and \ufffd but \ud83d\ude00 is fine", (failed as TaskState).error)
    Assertions.assertEquals("bad \ufffd and \ufffd but \ud83d\ude00 is fine", (retried as RetryTask).error)
  }

  @Test
  @DisplayName("Should report what failed before the task ran: the constructor, the class, an argument binding, a trigger")
  fun shouldReportTheErrorOfAFailureBeforeTheTaskRan() {
    fun errorOf(
      taskId: String,
      taskClass: Class<out Task>,
    ) = (runTask(bundleWith(taskId, taskClass), startupDetails(taskId = taskId), noOpClient()) as TaskState).error

    Assertions.assertEquals("constructor boom", errorOf("throwing", ThrowingConstructorTask::class.java))
    Assertions.assertTrue(
      errorOf(
        "uninstantiable",
        NoDefaultConstructorTask::class.java,
      ).toString().startsWith("Cannot instantiate task class ${NoDefaultConstructorTask::class.java.name}: "),
    )
    Assertions.assertEquals("java.lang.ExceptionInInitializerError", errorOf("static_init", StaticInitFailureTask::class.java))

    val details = startupDetails(taskId = "binds")
    details.tiContext?.argBindings = listOf(mapOf("kind" to "mystery", "name" to "x"))
    val binding = runTask(bundleWith("binds", BindsOneArgument::class.java), details, Client(details, RecordingTransport()))
    Assertions.assertTrue((binding as TaskState).error.toString().contains("mystery"), "${binding.error}")

    val trigger = RecordingTransport().also { it.triggerFailure = IllegalStateException("trigger boom") }
    val triggered = runTask(triggerBundle(), startupDetails(taskId = "trigger"), Client(startupDetails("trigger"), trigger))
    Assertions.assertEquals("trigger boom", (triggered as TaskState).error)
  }

  @Test
  @DisplayName("Should report no error for a skipped task or a removed one")
  fun shouldReportNoErrorWhenTheTaskDidNotFail() {
    ThrowsTask.thrown = AirflowSkipException("skip it")
    val skipped = runTask(bundleWith("throws", ThrowsTask::class.java), startupDetails(taskId = "throws"), noOpClient())
    val removed = runTask(bundleWith("other", SuccessTask::class.java), startupDetails(taskId = "missing"), noOpClient())

    Assertions.assertEquals(TaskState.State.SKIPPED, (skipped as TaskState).state)
    Assertions.assertNull(skipped.error)
    Assertions.assertEquals(TaskState.State.REMOVED, (removed as TaskState).state)
    Assertions.assertNull(removed.error)
  }

  @Test
  @DisplayName("Should call onKill of a StoppableTask on a stop signal during execute, with isCancelled already true")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldCallOnKillOfAStoppableTaskThroughTheRunner() =
    withSignalRecorder("TERM") { recorded ->
      StopsItself.reset()
      val details = startupDetails(taskId = "t")

      val result =
        Cancellation().use {
          val outcome = TaskRunner.runTask(bundleWith("t", StopsItself::class.java), details, Client(details, RecordingTransport()), it)
          it.finish()
          outcome
        }

      Assertions.assertInstanceOf(SucceedTask::class.java, result)
      Assertions.assertEquals(listOf(true), StopsItself.kills.toList(), "onKill ran once, after isCancelled turned true")
      Assertions.assertEquals(emptyList<String>(), recorded.toList(), "the JVM did not get the signal")
    }

  @Test
  @DisplayName("Should log the steps a task of each kind takes, and only the steps it takes")
  fun shouldLogTheStepsOfEachKindOfTask() {
    TestCondition.decision = true
    val cases =
      listOf(
        Triple("a hand-written Task", bundleWith("t", SuccessTask::class.java), listOf("resolve", "construct", "execute")),
        Triple("a StoppableTask", bundleWith("t", StoppableSuccessTask::class.java), listOf("resolve", "construct", "execute")),
        Triple("a ValueTask with a result", bundleWith("t", ResultTask::class.java), listOf("resolve", "construct", "execute", "push")),
        Triple("a ValueTask over void", bundleWith("t", VoidValueTask::class.java), listOf("resolve", "construct", "execute")),
        Triple(
          "a condition",
          conditionBundle(withElse = true),
          listOf("resolve", "construct", "execute", "decide", "push"),
        ),
      )
    for ((name, bundle, expected) in cases) {
      val taskId = if (name == "a condition") "gate" else "t"
      LogSender.messages.clear()
      val details = startupDetails(taskId = taskId)
      runTask(bundle, details, Client(details, RecordingTransport()))
      Assertions.assertEquals(expected, stepsLogged(), name)
    }
  }

  @Test
  @DisplayName("Should log the decide step before the decider runs, so a decider that throws still shows it")
  fun shouldLogDecideBeforeTheDeciderRuns() {
    TestCondition.decision = null
    LogSender.messages.clear()
    val details = startupDetails(taskId = "gate")

    val result = runTask(conditionBundle(withElse = true), details, Client(details, RecordingTransport()))

    Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    Assertions.assertEquals(listOf("resolve", "construct", "execute", "decide"), stepsLogged())
  }

  @Test
  @DisplayName("Should log no step past the one that failed, and push nothing")
  fun shouldStopTheStepsAtTheFailure() {
    LogSender.messages.clear()
    val transport = RecordingTransport()
    val details = startupDetails(taskId = "t")

    val result = runTask(bundleWith("t", FailingValueTask::class.java), details, Client(details, transport))

    Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    Assertions.assertEquals(listOf("resolve", "construct", "execute"), stepsLogged())
    Assertions.assertEquals(emptyList<Pair<String, Any?>>(), transport.xComs)
  }

  @Test
  @DisplayName("Should push the result of a value task, a null included, and nothing for a void method or a hand-written task")
  fun shouldPushWhatAValueTaskReturns() {
    val results: List<Any?> = listOf(null, "", 0, false, emptyList<Any>(), emptyMap<String, Any>(), mapOf("a" to 1), Long.MAX_VALUE)
    for (result in results) {
      for (returnsValue in listOf(true, false)) {
        ConfiguredValueTask.result = result
        ConfiguredValueTask.returnsValue = returnsValue
        val transport = RecordingTransport()
        val details = startupDetails(taskId = "t")

        val outcome = runTask(bundleWith("t", ConfiguredValueTask::class.java), details, Client(details, transport))

        Assertions.assertInstanceOf(SucceedTask::class.java, outcome)
        Assertions.assertEquals(
          if (returnsValue) listOf("return_value" to result) else emptyList(),
          transport.xComs,
          "result $result, returnsValue $returnsValue",
        )
      }
    }
  }

  @Test
  @DisplayName("Should push nothing when do_xcom_push is false, for a task of every kind that has a result")
  fun shouldPushNothingWhenDoXComPushIsFalse() {
    TestCondition.decision = true
    val results: List<Any?> = listOf(null, "", 0, false, emptyList<Any>(), mapOf("a" to 1))
    for (unset in listOf(true, false)) {
      for (result in results) {
        ConfiguredValueTask.result = result
        ConfiguredValueTask.returnsValue = true
        val task = TaskDef("t", ConfiguredValueTask::class.java)
        if (!unset) task.config("do_xcom_push", false)
        val transport = RecordingTransport()
        val details = startupDetails(taskId = "t")

        val outcome = runTask(Bundle(listOf(DagDef("test_dag").addTask(task))), details, Client(details, transport))

        Assertions.assertInstanceOf(SucceedTask::class.java, outcome)
        Assertions.assertEquals(if (unset) listOf("return_value" to result) else emptyList(), transport.xComs, "result $result")
      }
    }

    // A condition still skips what it did not choose; only its own result is not pushed.
    val dag = DagDef("test_dag")
    val load = dag.task<Unit>("load", SuccessTask::class.java)
    val reportEmpty = dag.task<Unit>("report_empty", SuccessTask::class.java)
    dag
      .If("gate", TestCondition::class.java)
      .Then(load)
      .Else(reportEmpty)
      .config("do_xcom_push", false)
    val transport = RecordingTransport()
    val details = startupDetails(taskId = "gate")

    runTask(Bundle(listOf(dag)), details, Client(details, transport))

    Assertions.assertEquals(listOf("skipmixin_key" to mapOf("skipped" to listOf("report_empty"))), transport.xComs)
    Assertions.assertEquals(listOf("report_empty"), transport.skipped)
  }

  @Test
  @DisplayName("Should push once when a hand-written task pushes its own result, and push no second value")
  fun shouldLeaveAHandWrittenTasksOwnPushAlone() {
    val transport = RecordingTransport()
    val details = startupDetails(taskId = "t")

    runTask(bundleWith("t", SelfPushingTask::class.java), details, Client(details, transport))

    Assertions.assertEquals(listOf("return_value" to "own"), transport.xComs)
  }

  @Test
  @DisplayName("Should run a value task's call when a caller asks it to execute")
  fun shouldExecuteAValueTaskThroughItsCall() {
    ResultTask.calls = 0

    val context =
      Context(
        dagRun =
          org.apache.airflow.sdk
            .DagRun("d", "r", null, null, null, null, null, emptyMap()),
        ti =
          org.apache.airflow.sdk
            .TaskInstance("d", "r", "t", null, 1),
      )
    ResultTask().execute(context, noOpClient())

    Assertions.assertEquals(1, ResultTask.calls)
    Assertions.assertTrue(ResultTask().returnsValue(), "a value task has a result unless it says otherwise")
  }

  @Test
  @DisplayName("Should create one task object for each run")
  fun shouldCreateOneTaskObjectPerRun() {
    CountedTask.created = 0
    val details = startupDetails(taskId = "t")

    runTask(bundleWith("t", CountedTask::class.java), details, Client(details, RecordingTransport()))

    Assertions.assertEquals(1, CountedTask.created)
  }

  private fun stepsLogged(): List<String> = LogSender.messages.filter { it.event == "Operator step" }.map { it.arguments["step"] as String }

  /** The shape the annotation processor generates for a task handler with one data parameter. */
  class BindsOneArgument : Task {
    override fun execute(
      context: Context,
      client: Client,
    ) {
      TaskArgs.of(context, client, 1).get(0, String::class.java)
      ran = true
    }

    companion object {
      var ran = false
    }
  }

  private fun triggerBundle(): Bundle {
    val dag = DagDef("test_dag")
    dag.task("trigger", TriggerDagRun("downstream"))
    return Bundle(listOf(dag))
  }

  private fun switchBundle(): Bundle {
    val dag = DagDef("test_dag")
    val long = dag.task<Unit>("handle_long", HandleLongTask::class.java)
    val short = dag.task<Unit>("handle_short", HandleShortTask::class.java)
    dag.Switch("pick", TestSwitch::class.java).Case(long).Case(short)
    return Bundle(listOf(dag))
  }

  private fun conditionBundle(withElse: Boolean): Bundle {
    val dag = DagDef("test_dag")
    val load = dag.task<Unit>("load", SuccessTask::class.java)
    val reportEmpty = dag.task<Unit>("report_empty", SuccessTask::class.java)
    val condition = dag.If("gate", TestCondition::class.java).Then(load)
    if (withElse) condition.Else(reportEmpty)
    return Bundle(listOf(dag))
  }

  private fun bundleWith(
    taskId: String,
    taskClass: Class<out Task>,
  ): Bundle {
    val dag = DagDef("test_dag").addTask(TaskDef(taskId, taskClass))
    return Bundle(listOf(dag))
  }

  private fun startupDetails(taskId: String): StartupDetails =
    StartupDetails().also {
      it.ti =
        TaskInstance().also { o ->
          o.id = UUID.randomUUID()
          o.taskId = taskId
          o.dagId = "test_dag"
          o.runId = "manual__2026-03-31T00:00:00+00:00"
          o.tryNumber = 1
          o.dagVersionId = UUID.randomUUID()
        }
      it.dagRelPath = "/dev/null"
      it.bundleInfo =
        BundleInfo().also { info ->
          info.name = "bundle"
          info.version = "1"
        }
      it.startDate = OffsetDateTime.parse("2026-03-31T00:00:00Z")
      it.tiContext =
        TIRunContext().apply {
          dagRun =
            DagRun().apply {
              dagId = "test_dag"
              runId = "manual__2026-03-31T00:00:00+00:00"
            }
        }
      it.sentryIntegration = ""
    }

  private fun noOpClient() =
    Client(
      startupDetails(taskId = "unused"),
      object : org.apache.airflow.sdk.execution.Client {
        override fun getConnection(id: String) = throw UnsupportedOperationException("not used in test")

        override fun getVariable(key: String) = throw UnsupportedOperationException("not used in test")

        override fun setVariable(
          key: String,
          value: String,
          description: String?,
        ): Unit = throw UnsupportedOperationException("not used in test")

        override fun deleteVariable(key: String): Unit = throw UnsupportedOperationException("not used in test")

        override fun getXCom(
          key: String,
          dagId: String,
          taskId: String,
          runId: String,
          mapIndex: Int?,
          includePriorDates: Boolean,
        ) = throw UnsupportedOperationException("not used in test")

        override fun setXCom(
          key: String,
          value: Any?,
          dagId: String,
          taskId: String,
          runId: String,
          mapIndex: Int,
        ): Unit = throw UnsupportedOperationException("not used in test")

        override fun getTaskStateStore(
          tiId: UUID,
          key: String,
        ) = throw UnsupportedOperationException("not used in test")

        override fun setTaskStateStore(
          tiId: UUID,
          key: String,
          value: Any,
          expiresAt: OffsetDateTime?,
        ): Unit = throw UnsupportedOperationException("not used in test")

        override fun deleteTaskStateStore(
          tiId: UUID,
          key: String,
        ): Unit = throw UnsupportedOperationException("not used in test")

        override fun clearTaskStateStore(tiId: UUID): Unit = throw UnsupportedOperationException("not used in test")

        override fun skipDownstreamTasks(taskIds: List<String>): Unit = throw UnsupportedOperationException("not used in test")

        override fun triggerDagRun(
          dagId: String,
          runId: String,
          logicalDate: OffsetDateTime?,
          runAfter: OffsetDateTime?,
          conf: Map<String, Any?>?,
          resetDagRun: Boolean,
          note: String?,
        ): Boolean = throw UnsupportedOperationException("not used in test")

        override fun getDagRunState(
          dagId: String,
          runId: String,
        ): String = throw UnsupportedOperationException("not used in test")

        override fun isDagPaused(dagId: String): Boolean = throw UnsupportedOperationException("not used in test")
      },
    )

  /** Decides what [decision] holds; a null one throws, standing for a condition body that fails. */
  class TestCondition : ConditionTask {
    override fun decide(
      context: Context,
      client: Client,
    ): Boolean = decision ?: throw if (skip) AirflowSkipException("nothing to branch on") else IllegalStateException("boom")

    companion object {
      var decision: Boolean? = true
      var skip = false
    }
  }

  class HandleLongTask : Task {
    override fun execute(
      context: Context,
      client: Client,
    ) = Unit
  }

  class HandleShortTask : Task {
    override fun execute(
      context: Context,
      client: Client,
    ) = Unit
  }

  /** Chooses whatever [choice] holds, so a test can drive it to a case or past one. */
  class TestSwitch : SwitchTask {
    override fun choose(
      context: Context,
      client: Client,
    ): Class<out Task> = choice

    companion object {
      var choice: Class<out Task> = HandleLongTask::class.java
    }
  }

  class UnlistedTask : Task {
    override fun execute(
      context: Context,
      client: Client,
    ) = Unit
  }

  /** The shape the annotation processor generates: it returns the class of a task, here one that is no case. */
  class TestGeneratedSwitch : SwitchTask {
    override fun choose(
      context: Context,
      client: Client,
    ): Class<out Task> = UnlistedTask::class.java
  }

  /** Records what a deciding task pushed and asked to skip, and the order of the two. */
  private class RecordingTransport : org.apache.airflow.sdk.execution.Client {
    val xComs = mutableListOf<Pair<String, Any?>>()
    val skipped = mutableListOf<String>()
    val events = mutableListOf<String>()
    val triggered = mutableListOf<String>()
    var triggerFailure: Throwable? = null

    override fun setXCom(
      key: String,
      value: Any?,
      dagId: String,
      taskId: String,
      runId: String,
      mapIndex: Int,
    ) {
      xComs += key to value
      events += "xcom:$key"
    }

    override fun skipDownstreamTasks(taskIds: List<String>) {
      skipped += taskIds
      events += "skip:$taskIds"
    }

    override fun getConnection(id: String) = throw UnsupportedOperationException("not used in test")

    override fun getVariable(key: String) = throw UnsupportedOperationException("not used in test")

    override fun setVariable(
      key: String,
      value: String,
      description: String?,
    ): Unit = throw UnsupportedOperationException("not used in test")

    override fun deleteVariable(key: String): Unit = throw UnsupportedOperationException("not used in test")

    override fun getXCom(
      key: String,
      dagId: String,
      taskId: String,
      runId: String,
      mapIndex: Int?,
      includePriorDates: Boolean,
    ) = throw UnsupportedOperationException("not used in test")

    override fun getTaskStateStore(
      tiId: UUID,
      key: String,
    ) = throw UnsupportedOperationException("not used in test")

    override fun setTaskStateStore(
      tiId: UUID,
      key: String,
      value: Any,
      expiresAt: OffsetDateTime?,
    ): Unit = throw UnsupportedOperationException("not used in test")

    override fun deleteTaskStateStore(
      tiId: UUID,
      key: String,
    ): Unit = throw UnsupportedOperationException("not used in test")

    override fun clearTaskStateStore(tiId: UUID): Unit = throw UnsupportedOperationException("not used in test")

    override fun triggerDagRun(
      dagId: String,
      runId: String,
      logicalDate: OffsetDateTime?,
      runAfter: OffsetDateTime?,
      conf: Map<String, Any?>?,
      resetDagRun: Boolean,
      note: String?,
    ): Boolean {
      triggered += dagId
      triggerFailure?.let { throw it }
      return false
    }

    override fun getDagRunState(
      dagId: String,
      runId: String,
    ): String = throw UnsupportedOperationException("not used in test")

    override fun isDagPaused(dagId: String): Boolean = throw UnsupportedOperationException("not used in test")
  }

  class ResultTask : ValueTask {
    override fun call(
      context: Context,
      client: Client,
    ): Any? {
      calls++
      return "result"
    }

    companion object {
      var calls = 0
    }
  }

  class VoidValueTask : ValueTask {
    override fun call(
      context: Context,
      client: Client,
    ): Any? = null

    override fun returnsValue() = false
  }

  class FailingValueTask : ValueTask {
    override fun call(
      context: Context,
      client: Client,
    ): Any? = throw IllegalStateException("boom")
  }

  class ConfiguredValueTask : ValueTask {
    override fun call(
      context: Context,
      client: Client,
    ): Any? = result

    override fun returnsValue() = returnsValue

    companion object {
      var result: Any? = null
      var returnsValue = true
    }
  }

  class SelfPushingTask : Task {
    override fun execute(
      context: Context,
      client: Client,
    ) {
      client.setXCom(value = "own")
    }
  }

  class CountedTask : Task {
    init {
      created++
    }

    override fun execute(
      context: Context,
      client: Client,
    ) {
    }

    companion object {
      var created = 0
    }
  }

  class StopsItself : StoppableTask {
    override fun execute(
      context: Context,
      client: Client,
    ) {
      Signal.raise(Signal("TERM"))
      Assertions.assertTrue(killed.await(10, TimeUnit.SECONDS), "onKill was not called")
    }

    override fun onKill(context: Context) {
      kills += context.isCancelled()
      killed.countDown()
    }

    companion object {
      val kills = java.util.Collections.synchronizedList(mutableListOf<Boolean>())
      var killed = java.util.concurrent.CountDownLatch(1)

      fun reset() {
        kills.clear()
        killed = java.util.concurrent.CountDownLatch(1)
      }
    }
  }

  class SuccessTask : Task {
    override fun execute(
      context: Context,
      client: Client,
    ) {
    }
  }

  class StoppableSuccessTask : StoppableTask {
    override fun execute(
      context: Context,
      client: Client,
    ) {
    }

    override fun onKill(context: Context) = Unit
  }

  class CancelledTask : Task {
    override fun execute(
      context: Context,
      client: Client,
    ): Unit = throw CancellationException("the future this task waits for was cancelled")
  }

  /** What the processor generates for a task method that returns a reference type and returns null. */
  class NullResultTask : ValueTask {
    override fun call(
      context: Context,
      client: Client,
    ): Any? = null
  }

  /** The shape the annotation processor generates: the method's result is pushed, so a throw pushes nothing. */
  class SkippingTask : ValueTask {
    override fun call(
      context: Context,
      client: Client,
    ): Any? = skipping()

    private fun skipping(): Long = throw AirflowSkipException("no rows to process")
  }

  class SilentSkippingTask : Task {
    override fun execute(
      context: Context,
      client: Client,
    ): Unit = throw AirflowSkipException()
  }

  class WrappedSkippingTask : Task {
    override fun execute(
      context: Context,
      client: Client,
    ): Unit = throw IllegalStateException("wrapped", AirflowSkipException("not the task's own"))
  }

  /** Throws [thrown], which a test sets. */
  class ThrowsTask : Task {
    override fun execute(
      context: Context,
      client: Client,
    ): Unit = throw thrown

    companion object {
      var thrown: Throwable = IllegalStateException()
    }
  }

  class FailingTask : Task {
    override fun execute(
      context: Context,
      client: Client,
    ): Unit = throw IllegalStateException("boom")
  }

  class ErrorThrowingTask : Task {
    override fun execute(
      context: Context,
      client: Client,
    ): Unit = throw NoClassDefFoundError("simulated")
  }

  class ThrowingConstructorTask : Task {
    init {
      throw IllegalStateException("constructor boom")
    }

    override fun execute(
      context: Context,
      client: Client,
    ) {
    }
  }

  class StaticInitFailureTask : Task {
    companion object {
      init {
        throw IllegalStateException("static init boom")
      }
    }

    override fun execute(
      context: Context,
      client: Client,
    ) {
    }
  }

  class NoDefaultConstructorTask(
    unused: String,
  ) : Task {
    override fun execute(
      context: Context,
      client: Client,
    ): Unit = throw IllegalStateException("should not be reachable")
  }

  class TaskDefAssertingTask : Task {
    override fun execute(
      context: Context,
      client: Client,
    ) {
      check(context.taskDef?.id == context.ti.taskId) {
        "expected the runner to thread the task definition into the context"
      }
    }
  }
}
