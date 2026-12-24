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

// Serializes the shared test Dags with this SDK, for
// scripts/ci/lang_sdk_serialization/compare.py:
//
//   java -cp <sdk test runtime classpath> org.apache.airflow.sdk.conformance.SerializeJavaKt \
//       scripts/ci/lang_sdk_serialization/test_dags.yaml serialized_java.json
//
// Each Dag is built with the interface API and written as the runtime answers
// a parse request, keyed by Dag ID. A task's `upstream` becomes an ordering
// edge, which a Java task serializes the same way as a data edge.
package org.apache.airflow.sdk.conformance

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper
import org.apache.airflow.sdk.Arg
import org.apache.airflow.sdk.Asset
import org.apache.airflow.sdk.AssetAlias
import org.apache.airflow.sdk.AssetExpression
import org.apache.airflow.sdk.AssetLike
import org.apache.airflow.sdk.AssetWatcher
import org.apache.airflow.sdk.Bundle
import org.apache.airflow.sdk.Callback
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.ConditionRef
import org.apache.airflow.sdk.ConditionTask
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.DeadlineAlert
import org.apache.airflow.sdk.DeadlineReference
import org.apache.airflow.sdk.Deps
import org.apache.airflow.sdk.Label
import org.apache.airflow.sdk.LoopDecision
import org.apache.airflow.sdk.LoopRef
import org.apache.airflow.sdk.OperatorTask
import org.apache.airflow.sdk.PartitionMapper
import org.apache.airflow.sdk.PokeResult
import org.apache.airflow.sdk.SensorMode
import org.apache.airflow.sdk.SwitchRef
import org.apache.airflow.sdk.SwitchTask
import org.apache.airflow.sdk.Task
import org.apache.airflow.sdk.TaskGroupRef
import org.apache.airflow.sdk.TaskRef
import org.apache.airflow.sdk.Timetable
import org.apache.airflow.sdk.TriggerDagRun
import org.apache.airflow.sdk.UntilTask
import org.apache.airflow.sdk.deadline.Deadlines
import org.apache.airflow.sdk.execution.serializeDag
import org.apache.airflow.sdk.internal.Field
import org.apache.airflow.sdk.internal.FieldType
import org.apache.airflow.sdk.internal.OperatorBuilder
import org.apache.airflow.sdk.internal.PythonParam
import org.apache.airflow.sdk.internal.SchemaFields
import org.apache.airflow.sdk.provider.BaseSensor
import org.apache.airflow.sdk.python.Python
import org.apache.airflow.sdk.schedule.Direction
import org.apache.airflow.sdk.schedule.Mappers
import org.apache.airflow.sdk.schedule.Schedules
import org.apache.airflow.sdk.schedule.TemporalOptions
import org.apache.airflow.sdk.schedule.WaitPolicy
import org.apache.airflow.sdk.schedule.Window
import org.yaml.snakeyaml.LoaderOptions
import org.yaml.snakeyaml.Yaml
import org.yaml.snakeyaml.constructor.AbstractConstruct
import org.yaml.snakeyaml.constructor.SafeConstructor
import org.yaml.snakeyaml.nodes.Node
import org.yaml.snakeyaml.nodes.ScalarNode
import org.yaml.snakeyaml.nodes.Tag
import java.io.File
import java.time.Duration
import java.time.OffsetDateTime
import java.util.function.Consumer

// A switch names its cases by class, so each task of a Dag runs a class of its own. The pool has
// room for the largest Dag in test_dags.yaml and a few more; the serialized task type is not compared.
class ConformanceTask1 : Task {
  override fun execute(
    context: Context,
    client: Client,
  ) = Unit
}

class ConformanceTask2 : Task {
  override fun execute(
    context: Context,
    client: Client,
  ) = Unit
}

class ConformanceTask3 : Task {
  override fun execute(
    context: Context,
    client: Client,
  ) = Unit
}

class ConformanceTask4 : Task {
  override fun execute(
    context: Context,
    client: Client,
  ) = Unit
}

class ConformanceTask5 : Task {
  override fun execute(
    context: Context,
    client: Client,
  ) = Unit
}

class ConformanceTask6 : Task {
  override fun execute(
    context: Context,
    client: Client,
  ) = Unit
}

class ConformanceTask7 : Task {
  override fun execute(
    context: Context,
    client: Client,
  ) = Unit
}

class ConformanceTask8 : Task {
  override fun execute(
    context: Context,
    client: Client,
  ) = Unit
}

class ConformanceTask9 : Task {
  override fun execute(
    context: Context,
    client: Client,
  ) = Unit
}

class ConformanceTask10 : Task {
  override fun execute(
    context: Context,
    client: Client,
  ) = Unit
}

class ConformanceTask11 : Task {
  override fun execute(
    context: Context,
    client: Client,
  ) = Unit
}

class ConformanceTask12 : Task {
  override fun execute(
    context: Context,
    client: Client,
  ) = Unit
}

private val taskPool: List<Class<out Task>> =
  listOf(
    ConformanceTask1::class.java,
    ConformanceTask2::class.java,
    ConformanceTask3::class.java,
    ConformanceTask4::class.java,
    ConformanceTask5::class.java,
    ConformanceTask6::class.java,
    ConformanceTask7::class.java,
    ConformanceTask8::class.java,
    ConformanceTask9::class.java,
    ConformanceTask10::class.java,
    ConformanceTask11::class.java,
    ConformanceTask12::class.java,
  )

class ConformanceCondition : ConditionTask {
  override fun decide(
    context: Context,
    client: Client,
  ) = true
}

class ConformanceUntil : UntilTask {
  override fun check(
    context: Context,
    client: Client,
  ) = LoopDecision(true)
}

// A sensor that the YAML gives its settings through `config`, which is how a Dag overrides what a sensor class says.
class ConformanceSensor : BaseSensor<Any?>() {
  override fun poke(
    context: Context,
    client: Client,
  ): PokeResult<Any?> = PokeResult.done(null)
}

// Never run, only serialized, so any task class will do.
class ConformanceSwitch : SwitchTask {
  override fun choose(
    context: Context,
    client: Client,
  ): Class<out Task> = ConformanceTask1::class.java
}

fun main(args: Array<String>) {
  require(args.size == 2) { "usage: SerializeJava <test_dags.yaml> <output.json>" }
  val cases = YAMLMapper().readTree(File(args[0])).path("dags")
  typedProviderArguments = readTypedProviderArguments(File(args[0]))
  val bundle = Bundle()
  cases.forEach { bundle.register(buildDag(it)) }
  val serialized =
    bundle.dags.values.associate { dag ->
      dag.id to mapOf("__version" to 3, "dag" to serializeDag(dag, "", "."))
    }
  ObjectMapper().writerWithDefaultPrettyPrinter().writeValue(File(args[1]), serialized)
}

// A case sets a callback key to true; each SDK builds a function of its own, and only the flag is compared.
private val NOOP_CALLBACK = Callback { _, _ -> }

private fun buildReference(reference: JsonNode): DeadlineReference =
  when (val kind = reference.path("kind").asText()) {
    "dag_run_logical_date" -> Deadlines.dagRunLogicalDate()
    "dag_run_queued_at" -> Deadlines.dagRunQueuedAt()
    "fixed_datetime" -> Deadlines.fixedDatetime(triggerDateTime(reference.path("at").asText()))
    "average_runtime" ->
      when {
        reference.has("min_runs") -> Deadlines.averageRuntime(reference.path("max_runs").asInt(), reference.path("min_runs").asInt())
        reference.has("max_runs") -> Deadlines.averageRuntime(reference.path("max_runs").asInt())
        else -> Deadlines.averageRuntime()
      }
    else -> throw IllegalArgumentException("unknown deadline reference kind '$kind'")
  }

// An alert's callback runs a Python path, as a Python Dag's alert does, so its form is the same on both sides.
private fun buildAlert(alert: JsonNode): DeadlineAlert {
  val callback = alert.path("callback")

  @Suppress("UNCHECKED_CAST")
  val kwargs = toJsonValue(callback.path("kwargs")) as Map<String, *>? ?: emptyMap<String, Any?>()
  val python = Python.callbackRef(callback.path("path").asText(), kwargs)
  val interval = Duration.ofNanos(Math.round(alert.path("interval").asDouble() * 1e9))
  val reference = buildReference(alert.path("reference"))
  return if (alert.has("name")) {
    DeadlineAlert(alert.path("name").asText(), reference, interval, python)
  } else {
    DeadlineAlert(reference, interval, python)
  }
}

private fun buildDag(case: JsonNode): DagDef {
  val dag = DagDef(case.path("dag_id").asText())
  val assets =
    case
      .path("assets")
      .fields()
      .asSequence()
      .associate { (key, entry) -> key to buildAsset(entry) }
  case.path("spec").fields().forEach { (key, value) ->
    if (key == "schedule" && value.isObject) {
      dag.schedule(buildSchedule(value, assets))
    } else if (key == "schedule" && value.isNull) {
      dag.schedule(Schedules.none())
    } else if (key == "on_success_callback" && value.asBoolean()) {
      dag.onSuccessCallback(NOOP_CALLBACK)
    } else if (key == "on_failure_callback" && value.asBoolean()) {
      dag.onFailureCallback(NOOP_CALLBACK)
    } else if (key == "deadline") {
      dag.deadline(*value.map { buildAlert(it) }.toTypedArray())
    } else {
      dag.config(key, toValue(SchemaFields.DAG, key, value))
    }
  }

  // A group ID is fully qualified, so its parent is whatever comes before the last dot.
  // A loop is a group with a bound, so the group of each entry of `loops` is made as a loop.
  val loops = case.path("loops").associateBy { it.path("group").asText() }
  val groups = linkedMapOf<String, TaskGroupRef>()
  case.path("groups").forEach { node ->
    val groupId = node.asText()
    val parentId = groupId.substringBeforeLast('.', "")
    val localId = groupId.substringAfterLast('.')
    val parent = groups[parentId]
    val maxIterations = loops[groupId]?.path("max_iterations")?.asInt()
    groups[groupId] =
      when {
        maxIterations == null && parent == null -> dag.taskGroup(localId)
        maxIterations == null -> parent!!.taskGroup(localId)
        parent == null -> dag.loop(localId, maxIterations)
        else -> parent.loop(localId, maxIterations)
      }
  }

  val tasks = linkedMapOf<String, TaskRef<*>>()
  val unusedTaskClasses = taskPool.iterator()
  // A decider names tasks that may be declared after it, so its cases are wired once every task exists.
  val deciders = mutableListOf<Pair<Deps.Flow, JsonNode>>()
  case.path("tasks").forEach { task ->
    val groupId = task.path("group").asText("")
    val localId = task.path("task_id").asText()
    val branch = task.path("branch")
    val trigger = task.path("trigger_dag_run")
    val sensor = task.path("sensor")
    val providerOperator = task.path("provider_operator")
    val useOperator = task.path("use_operator")
    val isProviderTask = !providerOperator.isMissingNode || !useOperator.isMissingNode
    val flag = { key: String -> task.path(key).let { !it.isMissingNode && strictBoolean(key, it) } }
    val isSetup = flag("is_setup")
    val isTeardown = flag("is_teardown")
    // As serialize_python.py does: a setup or a teardown is a plain or a trigger task, and not both.
    require(!(isSetup && isTeardown)) { "task '$localId': is_setup and is_teardown cannot both be set" }
    require(!(isSetup || isTeardown) || branch.isMissingNode) {
      "task '$localId': a setup or a teardown cannot be combined with branch"
    }
    val definition =
      when {
        !sensor.isMissingNode || isProviderTask -> ConformanceTask1::class.java
        branch.isMissingNode -> {
          require(unusedTaskClasses.hasNext()) {
            "Dag '${dag.id}' has more tasks than the ${taskPool.size} classes in taskPool; add a ConformanceTask class"
          }
          unusedTaskClasses.next()
        }
        branch.has("cases") -> ConformanceSwitch::class.java
        else -> ConformanceCondition::class.java
      }
    val ref =
      when {
        isProviderTask -> {
          require(branch.isMissingNode && trigger.isMissingNode && sensor.isMissingNode) {
            "task '$localId': a provider operator cannot be combined with branch, sensor or trigger_dag_run"
          }
          val operator = providerTask(dag.id, localId, providerOperator, useOperator, tasks)
          val group = if (groupId.isEmpty()) null else groups.getValue(groupId)
          when {
            isSetup -> group?.setup(localId, operator) ?: dag.setup(localId, operator)
            isTeardown -> group?.teardown(localId, operator) ?: dag.teardown(localId, operator)
            else -> group?.task(localId, operator) ?: dag.task(localId, operator)
          }
        }
        !sensor.isMissingNode -> {
          require(branch.isMissingNode && trigger.isMissingNode && !isSetup && !isTeardown) {
            "task '$localId': a sensor is a plain task, and takes no branch, trigger_dag_run, is_setup or is_teardown"
          }
          if (groupId.isEmpty()) {
            dag.task<Any?>(localId, ConformanceSensor::class.java)
          } else {
            groups.getValue(groupId).task<Any?>(localId, ConformanceSensor::class.java)
          }.also { sensor.fields().forEach { (key, value) -> it.config(key, sensorValue(key, value)) } }
        }
        !trigger.isMissingNode ->
          triggerDagRun(trigger).let {
            val group = if (groupId.isEmpty()) null else groups.getValue(groupId)
            when {
              isSetup -> group?.setup(localId, it) ?: dag.setup(localId, it)
              isTeardown -> group?.teardown(localId, it) ?: dag.teardown(localId, it)
              else -> group?.task(localId, it) ?: dag.task(localId, it)
            }
          }
        isSetup ->
          if (groupId.isEmpty()) dag.setup<Any?>(localId, definition) else groups.getValue(groupId).setup<Any?>(localId, definition)
        isTeardown ->
          if (groupId.isEmpty()) dag.teardown<Any?>(localId, definition) else groups.getValue(groupId).teardown<Any?>(localId, definition)
        groupId.isEmpty() -> dag.task<Any?>(localId, definition)
        else -> groups.getValue(groupId).task<Any?>(localId, definition)
      }
    if (!branch.isMissingNode) {
      deciders += (if (branch.has("cases")) SwitchRef.of(ref) else asCondition(ref)) to branch
    }
    // on_failure_fail_dagrun is a setting of a teardown alone, so the generated task table leaves it out.
    task.path("spec").fields().forEach { (key, value) ->
      when (key) {
        "inlets" -> ref.inlets(*value.map { assets.getValue(it.asText()) }.toTypedArray())
        "outlets" -> ref.outlets(*value.map { assets.getValue(it.asText()) }.toTypedArray())
        "on_failure_fail_dagrun" -> ref.config(key, strictBoolean(key, value))
        "on_execute_callback" -> if (value.asBoolean()) ref.onExecuteCallback(NOOP_CALLBACK)
        "on_success_callback" -> if (value.asBoolean()) ref.onSuccessCallback(NOOP_CALLBACK)
        "on_failure_callback" -> if (value.asBoolean()) ref.onFailureCallback(NOOP_CALLBACK)
        "on_retry_callback" -> if (value.asBoolean()) ref.onRetryCallback(NOOP_CALLBACK)
        "on_skipped_callback" -> if (value.asBoolean()) ref.onSkippedCallback(NOOP_CALLBACK)
        else -> ref.config(key, toValue(SchemaFields.TASK, key, value))
      }
    }
    // A task's `upstream` handles and its `literals` are its call arguments, in that order, so the
    // Dag carries the binding spec a stub call would. Names are positional, as the Go SDK names
    // them: the interface API has no signature to read parameter names from.
    val inputs: List<Arg<*>> =
      task.path("upstream").map { tasks.getValue(it.asText()) } +
        task.path("literals").map { Arg.lit(toJsonValue(it)) }
    inputs.filterIsInstance<TaskRef<*>>().forEach { ref.after(it) }
    ref.def.inputs += inputs
    ref.def.inputNames += inputs.indices.map { "arg$it" }
    // A task outside a loop reads every iteration of a task in it, as an XComSequence parameter would.
    val loopOf = { id: String -> loops.keys.firstOrNull { id == it || id.startsWith("$it.") } }
    inputs.forEachIndexed { i, input ->
      val upstream = (input as? TaskRef<*>)?.def?.id ?: return@forEachIndexed
      val producer = loopOf(upstream.substringBeforeLast('.', ""))
      if (producer != null && producer != loopOf(groupId)) ref.def.sequenceInputNames += "arg$i"
    }
    tasks[ref.def.id] = ref
  }

  deciders.forEach { (decider, branch) ->
    when (decider) {
      is SwitchRef -> branch.path("cases").forEach { decider.Case(tasks.getValue(it.asText())) }
      is ConditionRef -> {
        decider.Then(tasks.getValue(branch.path("then").asText()))
        branch.path("else").takeIf { !it.isMissingNode }?.let { decider.Else(tasks.getValue(it.asText())) }
      }
      else -> throw IllegalStateException("Unknown decider: $decider")
    }
  }

  loops.forEach { (groupId, loop) ->
    loop.path("until").takeIf { !it.isMissingNode }?.let {
      (groups.getValue(groupId) as LoopRef).until(it.asText(), ConformanceUntil::class.java)
    }
  }

  case.path("order_edges").forEach { edge ->
    val node = { id: String -> groups[id] as Deps.Flow? ?: tasks.getValue(id) }
    val downstream = node(edge[1].asText())
    // A third item is the label of the edge.
    val labeled = if (edge.size() > 2) Label.of(edge[2].asText()).on(downstream) else downstream
    node(edge[0].asText()).before(labeled)
  }
  return dag
}

/**
 * Reads a Dag's `schedule` object: `{assets: <condition>}`, which schedules on a condition of the case's assets, or a
 * `type` that names the Python class of a timetable, with the keywords of its constructor.
 */
private fun buildSchedule(
  node: JsonNode,
  assets: Map<String, AssetLike>,
): Timetable =
  if (node.has("type")) {
    buildTimetable(node, assets)
  } else {
    require(node.has("assets") && node.size() == 1) { "unknown schedule: $node" }
    Schedules.asset(buildCondition(node.path("assets"), assets))
  }

private fun JsonNode.args(): List<JsonNode> = path("args").toList()

private fun JsonNode.kw(key: String): JsonNode? = path("kwargs").path(key).takeIf { !it.isMissingNode }

/** A duration of the YAML: a `!timedelta`, which the tag-blind reader gives as the number of seconds. */
private fun seconds(node: JsonNode): Duration = Duration.ofNanos((node.asText().toDouble() * 1e9).toLong())

/** `run_immediately` is a bool or a `!timedelta`. */
private fun runImmediately(node: JsonNode): Any = if (node.isBoolean) node.booleanValue() else seconds(node)

private fun buildTimetable(
  node: JsonNode,
  assets: Map<String, AssetLike>,
): Timetable {
  val args = node.args()
  val timezone = node.kw("timezone")?.asText() ?: ""
  return when (val type = node.path("type").asText()) {
    "CronTriggerTimetable" ->
      Schedules.cron(args[0].asText(), timezone) { o ->
        node.kw("interval")?.let { o.interval(seconds(it)) }
        node.kw("run_immediately")?.let {
          if (runImmediately(it) is Boolean) o.runImmediately(it.booleanValue()) else o.runImmediately(seconds(it))
        }
      }
    "CronDataIntervalTimetable" -> Schedules.cronDataInterval(args[0].asText(), timezone)
    "MultipleCronTriggerTimetable" ->
      Schedules.multipleCron(args.map { it.asText() }, timezone) { o ->
        node.kw("interval")?.let { o.interval(seconds(it)) }
        node.kw("run_immediately")?.let {
          if (runImmediately(it) is Boolean) o.runImmediately(it.booleanValue()) else o.runImmediately(seconds(it))
        }
      }
    "CronPartitionTimetable" ->
      Schedules.cronPartition(args[0].asText(), timezone) { o ->
        node.kw("run_offset")?.let { o.runOffset(it.asInt()) }
        node.kw("run_immediately")?.let {
          if (runImmediately(it) is Boolean) o.runImmediately(it.booleanValue()) else o.runImmediately(seconds(it))
        }
        node.kw("key_format")?.let { o.keyFormat(it.asText()) }
      }
    "DeltaTriggerTimetable" ->
      node.kw("interval")?.let { Schedules.delta(seconds(args[0]), seconds(it)) } ?: Schedules.delta(seconds(args[0]))
    "DeltaDataIntervalTimetable" -> Schedules.deltaDataInterval(seconds(args[0]))
    "EventsTimetable" ->
      Schedules.events(args[0].map { OffsetDateTime.parse(it.asText()) }) { o ->
        node.kw("restrict_to_events")?.let { o.restrictToEvents(it.booleanValue()) }
        node.kw("description")?.let { o.description(it.asText()) }
      }
    "PartitionedAtRuntime" -> Schedules.partitionedAtRuntime()
    "AssetTriggeredTimetable" ->
      node.kw("batch_asset_events")?.let { Schedules.asset(buildAssets(node.kw("assets")!!, assets), it.booleanValue()) }
        ?: Schedules.asset(buildAssets(node.kw("assets")!!, assets))
    "AssetOrTimeSchedule" -> {
      val condition = buildAssets(node.kw("assets")!!, assets)
      val inner = buildTimetable(node.kw("timetable")!!, assets)
      node.kw("batch_asset_events")?.let { Schedules.assetOrTime(condition, inner, it.booleanValue()) }
        ?: Schedules.assetOrTime(condition, inner)
    }
    "AssetAndTimeSchedule" ->
      Schedules.assetAndTime(
        buildAssets(node.kw("assets")!!, assets),
        buildTimetable(node.kw("timetable")!!, assets),
      )
    "PartitionedAssetTimetable" ->
      Schedules.partitionedAsset(buildAssets(node.kw("assets")!!, assets)) { o ->
        node.kw("default_partition_mapper")?.let { o.defaultMapper(buildMapper(it, assets)) }
        node.kw("partition_mapper_config")?.path("asset_map")?.forEach { pair ->
          o.mapper(assets.getValue(pair[0].asText()), buildMapper(pair[1], assets))
        }
        node.kw("batch_asset_events")?.let { o.batchAssetEvents(it.booleanValue()) }
      }
    else -> throw IllegalArgumentException("unknown timetable type $type")
  }
}

/** `{assets: <condition>}`, the form of a condition inside a timetable's keywords. */
private fun buildAssets(
  node: JsonNode,
  assets: Map<String, AssetLike>,
): AssetExpression = buildCondition(node.path("assets"), assets)

private fun temporalOptions(node: JsonNode): Consumer<TemporalOptions> =
  Consumer { o ->
    node.kw("timezone")?.let { o.timezone(it.asText()) }
    node.kw("input_format")?.let { o.inputFormat(it.asText()) }
    node.kw("output_format")?.let { o.outputFormat(it.asText()) }
    node.kw("max_downstream_keys")?.let { o.maxDownstreamKeys(it.asInt()) }
  }

private fun buildMapper(
  node: JsonNode,
  assets: Map<String, AssetLike>,
): PartitionMapper {
  val args = node.args()
  val max = node.kw("max_downstream_keys")?.asInt()
  return when (val type = node.path("type").asText()) {
    "IdentityMapper" -> max?.let { Mappers.identity(it) } ?: Mappers.identity()
    "FixedKeyMapper" -> max?.let { Mappers.fixedKey(args[0].asText(), it) } ?: Mappers.fixedKey(args[0].asText())
    "AllowedKeyMapper" ->
      node.kw("allowed_keys")!!.map { it.asText() }.let { keys -> max?.let { Mappers.allowedKey(keys, it) } ?: Mappers.allowedKey(keys) }
    "StartOfHourMapper" -> Mappers.startOfHour(temporalOptions(node))
    "StartOfDayMapper" -> Mappers.startOfDay(temporalOptions(node))
    "StartOfWeekMapper" -> Mappers.startOfWeek(temporalOptions(node))
    "StartOfMonthMapper" -> Mappers.startOfMonth(temporalOptions(node))
    "StartOfQuarterMapper" -> Mappers.startOfQuarter(temporalOptions(node))
    "StartOfYearMapper" -> Mappers.startOfYear(temporalOptions(node))
    "ChainMapper" ->
      args.map { buildMapper(it, assets) }.let { mappers ->
        max?.let { Mappers.chain(mappers, it) } ?: Mappers.chain(mappers)
      }
    "ProductMapper" ->
      Mappers.product(args.map { buildMapper(it, assets) }) { o ->
        node.kw("delimiter")?.let { o.delimiter(it.asText()) }
        max?.let { o.maxDownstreamKeys(it) }
      }
    "RollupMapper" ->
      Mappers.rollup(buildMapper(node.kw("upstream_mapper")!!, assets), buildWindow(node.kw("window")!!)) { o ->
        node.kw("wait_policy")?.let { o.waitPolicy(buildWaitPolicy(it)) }
        max?.let { o.maxDownstreamKeys(it) }
      }
    "FanOutMapper" ->
      Mappers.fanOut(buildMapper(node.kw("upstream_mapper")!!, assets), buildWindow(node.kw("window")!!)) { o ->
        node.kw("downstream_mapper")?.let { o.downstream(buildMapper(it, assets)) }
        max?.let { o.maxDownstreamKeys(it) }
      }
    else -> throw IllegalArgumentException("unknown partition mapper type $type")
  }
}

private fun buildWindow(node: JsonNode): Window {
  val direction = node.kw("direction")?.let { Direction.valueOf(it.asText().uppercase()) }
  return when (val type = node.path("type").asText()) {
    "HourWindow" -> direction?.let { Mappers.hourWindow(it) } ?: Mappers.hourWindow()
    "DayWindow" -> direction?.let { Mappers.dayWindow(it) } ?: Mappers.dayWindow()
    "WeekWindow" -> direction?.let { Mappers.weekWindow(it) } ?: Mappers.weekWindow()
    "MonthWindow" -> direction?.let { Mappers.monthWindow(it) } ?: Mappers.monthWindow()
    "QuarterWindow" -> direction?.let { Mappers.quarterWindow(it) } ?: Mappers.quarterWindow()
    "YearWindow" -> direction?.let { Mappers.yearWindow(it) } ?: Mappers.yearWindow()
    "SegmentWindow" -> Mappers.segmentWindow(node.args()[0].map { it.asText() })
    else -> throw IllegalArgumentException("unknown window type $type")
  }
}

private fun buildWaitPolicy(node: JsonNode): WaitPolicy =
  when (val type = node.path("type").asText()) {
    "WaitForAll" -> Mappers.waitForAll()
    "MinimumCount" -> Mappers.minimumCount(node.args()[0].asInt())
    else -> throw IllegalArgumentException("unknown wait policy type $type")
  }

/** A condition of a case's assets: the key of an entry of `assets`, or `{all: [...]}` or `{any: [...]}`. */
private fun buildCondition(
  node: JsonNode,
  assets: Map<String, AssetLike>,
): AssetExpression {
  if (node.isTextual) return assets.getValue(node.asText())
  val (kind, items) = node.fields().next()
  val conditions = items.map { buildCondition(it, assets) }.toTypedArray()
  return if (kind == "all") Asset.all(*conditions) else Asset.any(*conditions)
}

/** Reads an entry of a Dag's `assets`: an alias, or an asset with the keywords of Python's `Asset` and its watchers. */
private fun buildAsset(entry: JsonNode): AssetLike {
  if (entry.has("alias")) return AssetAlias(entry.path("alias").asText(), entry.path("group").asText(""))
  val name = entry.path("name").takeIf { !it.isMissingNode }?.asText()
  val uri = entry.path("uri").takeIf { !it.isMissingNode }?.asText()
  val group = entry.path("group").takeIf { !it.isMissingNode }?.asText()
  val extra = entry.path("extra").takeIf { !it.isMissingNode }?.let { toJsonValue(it) as Map<String, Any?> }
  val asset =
    when {
      name != null && uri != null ->
        Asset(name, uri) { options ->
          group?.let(options::group)
          extra?.let(options::extra)
        }
      name != null -> Asset(name).also { require(group == null && extra == null) { "Asset(name) takes no group or extra here" } }
      else -> Asset.fromUri(uri!!).also { require(group == null && extra == null) { "fromUri takes no group or extra here" } }
    }
  val watchers =
    entry.path("watchers").map { watcher ->
      val trigger = watcher.path("trigger")
      val kwargs =
        trigger
          .path("kwargs")
          .takeIf { !it.isMissingNode }
          ?.let { toJsonValue(it) as Map<String, Any?> }
          .orEmpty()
      AssetWatcher(watcher.path("name").asText(), Python.triggerRef(trigger.path("classpath").asText(), kwargs))
    }
  return if (watchers.isEmpty()) asset else asset.withWatchers(*watchers.toTypedArray())
}

/** Reads a yaml boolean as it is, rather than as JsonNode.asBoolean, which also takes "true" or 1. */
private fun strictBoolean(
  key: String,
  value: JsonNode,
): Boolean {
  require(value.isBoolean) { "$key is not a boolean: $value" }
  return value.booleanValue()
}

/** Reads the template fields of a TriggerDagRunOperator from a task of test_dags.yaml. */
private fun triggerDagRun(node: JsonNode): TriggerDagRun {
  val trigger = TriggerDagRun(node.path("trigger_dag_id").asText())
  node.fields().forEach { (key, value) ->
    when (key) {
      "trigger_dag_id" -> Unit
      "logical_date", "run_after" -> trigger.config(key, triggerDateTime(value.asText()))
      "conf" -> trigger.config(key, toJsonValue(value) as Map<*, *>)
      "wait_for_completion", "skip_when_already_exists", "reset_dag_run", "fail_when_dag_is_paused", "deferrable" ->
        trigger.config(key, value.asBoolean())
      "poke_interval" -> trigger.config(key, Duration.ofSeconds(value.asLong()))
      "allowed_states", "failed_states" -> trigger.config(key, value.map { it.asText() })
      else -> trigger.config(key, value.asText())
    }
  }
  return trigger
}

/**
 * A trigger task's `logical_date` or `run_after` from the fixture. The fixture spells one the way
 * Python spells a datetime, with a space, so the separator is normalised before parsing.
 */
private fun triggerDateTime(text: String): OffsetDateTime = OffsetDateTime.parse(text.replaceFirst(" ", "T"))

/** The handle of a task declared as a decider, whose type argument no caller reads. */
@Suppress("UNCHECKED_CAST")
private fun asCondition(ref: TaskRef<*>): ConditionRef = ConditionRef.of(ref as TaskRef<Boolean>)

/** Reads a YAML sensor setting as the Java type the `config` key takes: a mode, a duration or a flag. */
private fun sensorValue(
  key: String,
  node: JsonNode,
): Any =
  when (key) {
    "mode" -> SensorMode.valueOf(node.asText().uppercase())
    // `!timedelta` is a number of seconds.
    "poke_interval", "timeout", "max_wait" -> Duration.ofNanos((node.asText().toDouble() * 1e9).toLong())
    else -> strictBoolean(key, node)
  }

/** Reads a YAML value as the Java type the config key takes. */
private fun toValue(
  table: Map<String, Field>,
  key: String,
  node: JsonNode,
): Any =
  when (requireNotNull(table[key]) { "Unknown config key: '$key'" }.type) {
    FieldType.STRING -> node.asText()
    FieldType.BOOLEAN -> node.asBoolean()
    FieldType.INTEGER -> node.asInt()
    FieldType.NUMBER -> node.numberValue()
    // `!datetime` is an ISO 8601 timestamp, and `!timedelta` a number of seconds.
    FieldType.DATETIME -> OffsetDateTime.parse(node.asText())
    FieldType.TIMEDELTA -> Duration.ofNanos((node.asText().toDouble() * 1e9).toLong())
    FieldType.STRING_ARRAY, FieldType.DAG_RUN_STATES -> node.map { it.asText() }
    FieldType.JSON_OBJECT -> toJsonValue(node)!!
  }

/** Reads a YAML literal as the plain value `Serde` writes out. */
private fun toJsonValue(node: JsonNode): Any? =
  when {
    node.isNull -> null
    node.isTextual -> node.asText()
    node.isBoolean -> node.asBoolean()
    node.isIntegralNumber -> node.numberValue()
    node.isNumber -> node.asDouble()
    node.isArray -> node.map { toJsonValue(it) }
    else -> node.fields().asSequence().associate { (key, value) -> key to toJsonValue(value) }
  }

// ---- provider operators ----

/** The arguments of each provider operator task, by Dag and task ID, as typed values: `!timedelta` is a Duration. */
private var typedProviderArguments: Map<Pair<String, String>, Map<String, Any?>> = emptyMap()

/**
 * Reads the YAML again with its `!timedelta` and `!datetime` tags kept as types, which the tree of [YAMLMapper] loses:
 * an argument that is a duration says so only by its tag, and the binding it becomes declares its type.
 */
private fun readTypedProviderArguments(file: File): Map<Pair<String, String>, Map<String, Any?>> {
  val constructor =
    object : SafeConstructor(LoaderOptions()) {
      init {
        yamlConstructors[Tag("!timedelta")] =
          object : AbstractConstruct() {
            override fun construct(node: Node): Any = Duration.ofNanos(((node as ScalarNode).value.toDouble() * 1e9).toLong())
          }
        yamlConstructors[Tag("!datetime")] =
          object : AbstractConstruct() {
            override fun construct(node: Node): Any = OffsetDateTime.parse((node as ScalarNode).value.replaceFirst(" ", "T"))
          }
      }
    }
  val result = linkedMapOf<Pair<String, String>, Map<String, Any?>>()

  @Suppress("UNCHECKED_CAST")
  val document = Yaml(constructor).load<Map<String, Any?>>(file.readText())
  (document["dags"] as List<Map<String, Any?>>).forEach { dag ->
    (dag["tasks"] as List<Map<String, Any?>>? ?: emptyList()).forEach { task ->
      val entry = (task["provider_operator"] ?: task["use_operator"]) as Map<String, Any?>? ?: return@forEach
      result[dag["dag_id"] as String to task["task_id"] as String] = entry["arguments"] as Map<String, Any?>
    }
  }
  return result
}

/**
 * A task of `provider_operator`, a binding of a Python operator that declares the type of each argument from the value
 * the case gives it, or of `use_operator`, an operator added by its class path. An argument of `{result_of: <task>}`
 * is the whole result of that task.
 */
private fun providerTask(
  dagId: String,
  taskId: String,
  binding: JsonNode,
  use: JsonNode,
  tasks: Map<String, TaskRef<*>>,
): OperatorTask<Any?> {
  val typed = typedProviderArguments.getValue(dagId to taskId)
  val entry = if (binding.isMissingNode) use else binding
  val classpath = entry.path("class").asText()
  val resultOf = { value: Any? ->
    ((value as? Map<*, *>)?.takeIf { it.size == 1 }?.get("result_of") as String?)?.let { tasks.getValue(it) }
  }
  if (!use.isMissingNode) {
    return OperatorTask.useOperator(classpath, typed.mapValues { (_, value) -> resultOf(value) ?: value })
  }
  val templated = binding.path("template_fields").map { it.asText() }.toSet()
  val optional = binding.path("optional").map { it.asText() }.toSet()
  val params =
    binding.path("params").map { it.asText() }.map { name ->
      val type = typed[name]?.takeIf { resultOf(it) == null }?.javaClass ?: Any::class.java
      PythonParam(name, name, type, name !in optional, name in templated)
    }
  val builder = OperatorBuilder.python<Any?>(classpath.substringBeforeLast('.'), classpath.substringAfterLast('.'), classpath, params)
  typed.forEach { (name, value) -> resultOf(value)?.let { builder.resultOf(name, it) } ?: builder.literal(name, value) }
  return builder.build()
}
