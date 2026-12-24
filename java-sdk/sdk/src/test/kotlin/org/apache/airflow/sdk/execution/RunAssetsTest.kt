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

import org.apache.airflow.sdk.ApiError
import org.apache.airflow.sdk.Asset
import org.apache.airflow.sdk.AssetAlias
import org.apache.airflow.sdk.AssetRef
import org.apache.airflow.sdk.Bundle
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.TaskDef
import org.apache.airflow.sdk.TriggerDagRun
import org.apache.airflow.sdk.execution.comm.RetryTask
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.comm.SucceedTask
import org.apache.airflow.sdk.execution.comm.TaskState
import org.apache.airflow.sdk.schedule.Schedules
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

class RunAssetsTest {
  private val orders = Asset("orders", "s3://lake/orders")
  private val supervisor = AssetSupervisor()

  @BeforeEach
  fun reset() {
    AssetRecordingTask.ran = 0
    LogSender.messages.clear()
  }

  private fun run(
    details: StartupDetails,
    configure: DagDef.() -> Unit,
  ): Any = TaskRunner.runTask(dagBundle(configure), details, Client(details, supervisor))

  private fun withAssets(
    inlets: Array<org.apache.airflow.sdk.AssetLike> = emptyArray(),
    outlets: Array<org.apache.airflow.sdk.AssetLike> = emptyArray(),
    schedule: org.apache.airflow.sdk.Timetable? = null,
  ): DagDef.() -> Unit =
    {
      schedule?.let { schedule(it) }
      task<Unit>("t", AssetRecordingTask::class.java).inlets(*inlets).outlets(*outlets)
    }

  @Test
  @DisplayName("a task whose run context has its assets asks Airflow once whether they are active, and no URI is normalized")
  fun contextAssetsAreValidatedOnce() {
    val details =
      assetDetails(
        "t",
        taskAssetsWire(
          inlets = listOf(wireProfile("Asset", "orders", "s3://lake/orders")),
          outlets = listOf(wireProfile("AssetAlias", "exports")),
        ),
      )

    val result = run(details, withAssets(arrayOf(orders), arrayOf(AssetAlias("exports"))))

    assertInstanceOf(SucceedTask::class.java, result)
    assertEquals(1, AssetRecordingTask.ran)
    assertEquals(listOf("ValidateInletsAndOutlets"), supervisor.calls)
    assertEquals(listOf("resolve", "construct", "assets", "execute"), stepsLogged())
  }

  @Test
  @DisplayName("a task with no inlet and no outlet sends no request and logs no assets step")
  fun noAssetsNoRequests() {
    val details = assetDetails("t", taskAssetsWire())

    val result = run(details, withAssets())

    assertInstanceOf(SucceedTask::class.java, result)
    assertEquals(emptyList<String>(), supervisor.calls)
    assertEquals(listOf("resolve", "construct", "execute"), stepsLogged())
  }

  @Test
  @DisplayName("an outlet alone is validated too")
  fun outletAloneIsValidated() {
    val details = assetDetails("t", taskAssetsWire(outlets = listOf(wireProfile("Asset", "orders", "s3://lake/orders"))))

    run(details, withAssets(outlets = arrayOf(orders)))

    assertEquals(listOf("ValidateInletsAndOutlets"), supervisor.calls)
  }

  @Test
  @DisplayName("an inactive asset fails the task before it runs, without a retry even when Airflow would retry it")
  fun inactiveAssetFailsWithoutRetry() {
    supervisor.inactive = listOf(profileOf("Asset", "a", "b"), profileOf("AssetNameRef", "c", null))
    val details = assetDetails("t", taskAssetsWire(inlets = listOf(wireProfile("Asset", "a", "b"))), shouldRetry = true)

    val result = run(details, withAssets(arrayOf(Asset("a", "b"))))

    assertInstanceOf(TaskState::class.java, result)
    assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    assertEquals(0, AssetRecordingTask.ran)
  }

  @Test
  @DisplayName("the inactive-asset message is Python's: every profile is an asset key with a name and a URI, written with repr")
  fun inactiveAssetMessage() {
    val message =
      InactiveAssetsException(
        listOf(
          Profile.Concrete("a", "b"),
          Profile.NameRef("c"),
          Profile.UriRef("s3://x/y"),
          Profile.Concrete("it's", "\u00e9\n"),
        ),
      ).message

    assertEquals(
      "Task has the following inactive assets in its inlets or outlets: Asset(name='a', uri='b'), " +
        "Asset(name='c', uri='c'), Asset(name='s3://x/y', uri='s3://x/y'), Asset(name=\"it's\", uri='\u00e9\\n')",
      message,
    )
  }

  @Test
  @DisplayName("repr writes the quotes and escapes Python writes")
  fun pythonReprCases() {
    assertEquals("'plain'", pythonRepr("plain"))
    assertEquals("\"it's\"", pythonRepr("it's"))
    assertEquals("'it\\'s \"q\"'", pythonRepr("it's \"q\""))
    assertEquals("'a\\\\b'", pythonRepr("a\\b"))
    assertEquals("'\\n\\r\\t'", pythonRepr("\n\r\t"))
    assertEquals("'\\x00\\x7f\\x85'", pythonRepr("\u0000\u007f\u0085"))
    assertEquals("'\\u200b\\xa0'", pythonRepr("\u200b\u00a0"))
    assertEquals("'\\U000e0001'", pythonRepr(String(Character.toChars(0xE0001))))
    assertEquals("'" + String(Character.toChars(0x1F600)) + "'", pythonRepr(String(Character.toChars(0x1F600))))
  }

  @Test
  @DisplayName("an inlet reference that resolves is looked up before Airflow is asked about inactive assets")
  fun inletReferenceResolves() {
    supervisor.byName["orders"] = assetOf("orders", "s3://lake/orders")
    supervisor.byUri["s3://lake/raw"] = assetOf("raw", "s3://lake/raw")
    val details =
      assetDetails(
        "t",
        taskAssetsWire(inlets = listOf(wireProfile("AssetNameRef", name = "orders"), wireProfile("AssetUriRef", uri = "s3://lake/raw"))),
      )

    val result = run(details, withAssets(arrayOf(AssetRef.byName("orders"), AssetRef.byUri("s3://lake/raw"))))

    assertInstanceOf(SucceedTask::class.java, result)
    assertEquals(
      listOf("GetAssetByName:orders", "GetAssetByUri:s3://lake/raw", "ValidateInletsAndOutlets"),
      supervisor.calls,
    )
  }

  @Test
  @DisplayName("an inlet reference that points at no asset fails the task and follows the task's retry setting")
  fun inletReferenceMissFollowsRetry() {
    val wire = taskAssetsWire(inlets = listOf(wireProfile("AssetNameRef", name = "gone")))

    val failed = run(assetDetails("t", wire), withAssets(arrayOf(AssetRef.byName("gone"))))
    val retried = run(assetDetails("t", wire, shouldRetry = true), withAssets(arrayOf(AssetRef.byName("gone"))))

    assertEquals(TaskState.State.FAILED, (failed as TaskState).state)
    assertInstanceOf(RetryTask::class.java, retried)
    assertEquals(0, AssetRecordingTask.ran)
    assertEquals(List(2) { "GetAssetByName:gone" }, supervisor.calls)
    assertEquals(
      "AssetRef.byName(\"gone\") points at no asset",
      LogSender.messages.last { it.event == "Error executing task" }.let { (it.arguments["error"] as Throwable).message },
    )
  }

  @Test
  @DisplayName("an outlet reference is not looked up before the task asks for it")
  fun outletReferenceIsNotLookedUp() {
    val details = assetDetails("t", taskAssetsWire(outlets = listOf(wireProfile("AssetNameRef", name = "gone"))))

    val result = run(details, withAssets(outlets = arrayOf(AssetRef.byName("gone"))))

    assertInstanceOf(SucceedTask::class.java, result)
    assertEquals(listOf("ValidateInletsAndOutlets"), supervisor.calls)
  }

  @Test
  @DisplayName("an error of a request fails the task and follows the retry setting")
  fun requestErrorsFollowRetry() {
    supervisor.failure = ApiError("[GENERIC_ERROR] boom")
    val wire = taskAssetsWire(inlets = listOf(wireProfile("Asset", "orders", "s3://lake/orders")))

    val failed = run(assetDetails("t", wire), withAssets(arrayOf(orders)))
    val retried = run(assetDetails("t", wire, shouldRetry = true), withAssets(arrayOf(orders)))

    assertEquals(TaskState.State.FAILED, (failed as TaskState).state)
    assertInstanceOf(RetryTask::class.java, retried)
    assertEquals(0, AssetRecordingTask.ran)
  }

  @Test
  @DisplayName("without task_assets, the declared assets and the schedule's are normalized in one request, and none is asked again")
  fun declaredAssetsAreNormalizedOnce() {
    val customers = Asset.fromUri("S3://Lake/Customers")
    val raw = Asset("raw")
    val details = assetDetails("t", null)

    val result =
      run(
        details,
        withAssets(
          inlets = arrayOf(customers),
          outlets = arrayOf(orders, raw, AssetAlias("exports"), AssetRef.byName("x")),
          schedule = Schedules.asset(Asset.any(orders, Asset("scheduled", "S3://Lake/Sched"), AssetRef.byName("r"))),
        ),
      )

    assertInstanceOf(SucceedTask::class.java, result)
    assertEquals(
      listOf(
        "NormalizeAssetUris:[S3://Lake/Customers, s3://lake/orders, raw, S3://Lake/Sched]",
        "ValidateInletsAndOutlets",
      ),
      supervisor.calls,
    )
  }

  @Test
  @DisplayName("without task_assets, a task with no inlet and no outlet sends no request, whatever its Dag schedules on")
  fun scheduleAloneSendsNothing() {
    val details = assetDetails("t", null)

    run(details, withAssets(schedule = Schedules.asset(orders)))

    assertEquals(emptyList<String>(), supervisor.calls)
  }

  @Test
  @DisplayName("a handler of a Python Dag, which declares no asset, uses none when the run context has none")
  fun handlerWithoutTaskAssets() {
    val dag = DagDef("test_dag").also { it.addTask(TaskDef("t", AssetRecordingTask::class.java)) }
    val bundle = Bundle(emptyList())
    bundle.taskHandlers["test_dag"] = dag
    val details = assetDetails("t", null)

    val result = TaskRunner.runTask(bundle, details, Client(details, supervisor))

    assertInstanceOf(SucceedTask::class.java, result)
    assertEquals(emptyList<String>(), supervisor.calls)
  }

  @Test
  @DisplayName("a URI the supervisor does not normalize, or cannot, fails the task with its own text")
  fun normalizationFailures() {
    val details = assetDetails("t", null)
    val declare = withAssets(outlets = arrayOf(orders))

    supervisor.failure = ApiError("[GENERIC_ERROR] bad scheme")
    run(details, declare)
    val failure = LogSender.messages.last { it.event == "Error executing task" }.arguments["error"] as Throwable
    supervisor.failure = null
    val bundle = dagBundle(declare)
    val partial =
      object : org.apache.airflow.sdk.execution.Client by supervisor {
        override fun normalizeAssetUris(uris: List<String>): Map<String, String> = emptyMap()
      }
    TaskRunner.runTask(bundle, details, Client(details, partial))
    val missing = LogSender.messages.last { it.event == "Error executing task" }.arguments["error"] as Throwable

    assertEquals("normalizing the asset URIs: [GENERIC_ERROR] bad scheme", failure.message)
    assertEquals("the supervisor did not normalize the asset URI \"s3://lake/orders\"", missing.message)
  }

  @Test
  @DisplayName("an asset Airflow sends that the SDK cannot read fails the task with the profile in the message")
  fun unreadableProfile() {
    val details = assetDetails("t", taskAssetsWire(inlets = listOf(wireProfile("Asset"))))

    val result = run(details, withAssets(arrayOf(orders)))

    assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    assertEquals(
      "Airflow sent the task an asset it cannot read: {type=Asset, name=null, uri=null}",
      LogSender.messages.last { it.event == "Error executing task" }.let { (it.arguments["error"] as Throwable).message },
    )
  }

  @Test
  @DisplayName("an asset profile without its name or its URI takes the other, as Python's from_profile does")
  fun profileTakesTheOtherField() {
    assertEquals(Profile.Concrete("n", "n"), Profile.of(profileOf("Asset", "n", null)))
    assertEquals(Profile.Concrete("u", "u"), Profile.of(profileOf("Asset", null, "u")))
    assertEquals(Profile.Concrete("n", "u"), Profile.of(profileOf("Asset", "n", "u")))
    assertEquals(Profile.UriRef("u"), Profile.of(profileOf("AssetUriRef", null, "u")))
    assertThrows(IllegalStateException::class.java) { Profile.of(profileOf("Nonsense", "n", "u")) }
  }

  @Test
  @DisplayName("a task that triggers a Dag run honours its inlets and outlets too: an inactive asset fails it without a retry")
  fun triggerTaskIsValidated() {
    supervisor.inactive = listOf(profileOf("Asset", "a", "b"))
    val details = assetDetails("trigger", taskAssetsWire(outlets = listOf(wireProfile("Asset", "a", "b"))), shouldRetry = true)

    val result =
      run(details) {
        task("trigger", TriggerDagRun("downstream")).outlets(Asset("a", "b"))
      }

    assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    assertEquals(listOf("ValidateInletsAndOutlets"), supervisor.calls)
  }
}
