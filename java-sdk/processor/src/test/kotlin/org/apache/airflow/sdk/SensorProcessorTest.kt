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
import org.apache.airflow.sdk.execution.comm.BundleInfo
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.comm.TIRunContext
import org.apache.airflow.sdk.execution.comm.XComResult
import org.apache.airflow.sdk.internal.BoundSensor
import org.apache.airflow.sdk.provider.BaseSensor
import org.junit.jupiter.api.Assertions
import org.junit.jupiter.api.Test
import java.lang.reflect.Proxy
import java.time.OffsetDateTime
import java.util.UUID
import javax.tools.JavaFileObject

private const val SENSOR_IMPORTS =
  """
  package org.apache.airflow.example;
  import java.util.List;
  import org.apache.airflow.sdk.*;
  """

private fun compileSensor(
  source: String,
  vararg options: String,
): Compilation =
  Compiler
    .javac()
    .withProcessors(AirflowProcessor())
    .withOptions(*options)
    .compile(JavaFileObjects.forSourceString("org.apache.airflow.example.TestExample", source))

private fun generated(
  compilation: Compilation,
  name: String,
): String =
  compilation
    .generatedSourceFile(name)
    .get()
    .getCharContent(true)
    .toString()

/** Binds a generated sensor as the runner does. The generated body reads nothing from a context or a client when it has no data parameter. */
private fun bind(sensor: BaseSensor<*>) {
  try {
    BoundSensor::class.java.getMethod("bind", Context::class.java, Client::class.java).invoke(sensor, null, null)
  } catch (e: java.lang.reflect.InvocationTargetException) {
    throw e.targetException
  }
}

/** Serves the XComs of upstream tasks by task id, and counts every read, as the transport of a run does. */
private class CountingTransport(
  private val xcoms: Map<String, Any?>,
) {
  val reads = mutableListOf<String>()

  fun proxy(): Any =
    Proxy.newProxyInstance(javaClass.classLoader, arrayOf(Class.forName("org.apache.airflow.sdk.execution.Client"))) { _, method, args ->
      if (method.name == "getXCom") {
        val taskId = args[2] as String
        reads += taskId
        XComResult().also {
          it.key = args[0] as String
          it.value = xcoms[taskId]
        }
      } else {
        throw UnsupportedOperationException(method.name)
      }
    }
}

/** What `ti_run` sends for a task: its argument bindings, as the runner stores them. */
private fun details(bindings: List<Map<String, Any?>>): StartupDetails =
  StartupDetails().also {
    it.ti =
      org.apache.airflow.sdk.execution.comm.TaskInstance().also { o ->
        o.id = UUID.randomUUID()
        o.taskId = "ready"
        o.dagId = "d"
        o.runId = "r"
        o.tryNumber = 1
        o.dagVersionId = UUID.randomUUID()
      }
    it.dagRelPath = "/dev/null"
    it.bundleInfo = BundleInfo().also { info -> info.name = "bundle" }
    it.startDate = OffsetDateTime.parse("2026-03-31T00:00:00Z")
    it.tiContext =
      TIRunContext().apply {
        dagRun =
          org.apache.airflow.sdk.execution.comm.DagRun().apply {
            dagId = "d"
            runId = "r"
          }
        argBindings = bindings
      }
    it.sentryIntegration = ""
  }

/** A run of a generated sensor as the runner makes it: the operator binds it, then runs its loop, with a client over [transport]. */
private fun runSensor(
  sensor: BaseSensor<*>,
  bindings: List<Map<String, Any?>>,
  transport: CountingTransport,
): Any? {
  val details = details(bindings)
  val client =
    Client::class.java.declaredConstructors
      .single { it.parameterCount == 3 }
      .newInstance(details, transport.proxy(), { _: String -> null }) as Client
  val context = Context(DagRun("d", "r", null, null, null, null, null, emptyMap()), TaskInstance("d", "r", "ready", null, 1))
  val operator =
    Class
      .forName("org.apache.airflow.sdk.execution.SensorOperator")
      .getDeclaredConstructor(BaseSensor::class.java)
      .newInstance(sensor)
  val type = operator.javaClass
  try {
    type
      .getMethod("construct", StartupDetails::class.java, TaskDef::class.java, Context::class.java, Client::class.java)
      .invoke(operator, details, TaskDef.sensor("ready", sensor.javaClass as Class<out BaseSensor<*>>), context, client)
    return type.getMethod("execute", Context::class.java, Client::class.java).invoke(operator, context, client)
  } catch (e: java.lang.reflect.InvocationTargetException) {
    throw e.targetException
  }
}

private fun literal(
  name: String,
  value: Any?,
) = mapOf("name" to name, "kind" to "literal", "value" to value)

private fun fromTask(
  name: String,
  taskId: String,
) = mapOf("name" to name, "kind" to "xcom", "task_id" to taskId)

class SensorProcessorTest {
  private fun dag(body: String) =
    """
    $SENSOR_IMPORTS
    @Airflow.Dag
    public class TestExample {
      $body
      @Airflow.Deps
      static class Wiring implements TestExampleDeps {
        void depends() { ${"\$DEPENDS"} }
      }
    }
    """

  private fun handlers(body: String) =
    """
    $SENSOR_IMPORTS
    public class TestExample {
      $body
    }
    """

  private fun loaded(compilation: Compilation): ClassLoader {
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
    return object : ClassLoader(javaClass.classLoader) {
      override fun findClass(name: String): Class<*> {
        val bytes = classes[name] ?: throw ClassNotFoundException(name)
        return defineClass(name, bytes, 0, bytes.size)
      }
    }
  }

  /** Compiles as a build with `-Werror` does, since the generated code must not warn either. */
  private fun strict(source: String) = compileSensor(source, "-Xlint:all", "-Werror")

  private fun failsWith(
    source: String,
    message: String,
  ) {
    val compilation = compileSensor(source)
    assertThat(compilation).failed()
    assertThat(compilation).hadErrorContaining(message)
  }

  @Test
  fun `a boolean sensor generates a BaseSensor that is done with no value`() {
    val compilation =
      strict(
        dag(
          """
          @Airflow.Task.Sensor(id = "wait")
          public boolean waitForFile() { return true; }
          """.replace("DEPENDS", ""),
        ).replace("\$DEPENDS", "waitForFile();"),
      )

    assertThat(compilation).succeeded()
    val source = generated(compilation, "org.apache.airflow.example.TestExampleBuilder")
    Assertions.assertTrue(source.contains("public static final class WaitForFile extends BaseSensor<Void>"), source)
    Assertions.assertTrue(source.contains("PokeResult.<Void>done(null) : PokeResult.<Void>notDone()"), source)
    val deps = generated(compilation, "org.apache.airflow.example.TestExampleDeps")
    Assertions.assertTrue(deps.contains("TaskDef.sensor(\"wait\", TestExampleBuilder.WaitForFile.class)"), deps)
    Assertions.assertFalse(source.contains("settings()"), "no attribute was written, so the class says nothing about how it waits")
  }

  @Test
  fun `a PokeResult sensor is a BaseSensor of its type argument, and its handle carries that type`() {
    val compilation =
      strict(
        dag(
          """
          @Airflow.Task.Sensor
          public PokeResult<List<String>> files() { return PokeResult.done(List.of("a")); }
          @Airflow.Task
          public void use(List<String> names) {}
          """,
        ).replace("\$DEPENDS", "use(files());"),
      )

    assertThat(compilation).succeeded()
    val source = generated(compilation, "org.apache.airflow.example.TestExampleBuilder")
    Assertions.assertTrue(source.contains("class Files extends BaseSensor<List<String>>"), source)
    Assertions.assertTrue(source.contains("return this.owner.files();"), source)
    val deps = generated(compilation, "org.apache.airflow.example.TestExampleDeps")
    Assertions.assertTrue(deps.contains("TaskRef<List<String>> files()"), deps)
  }

  @Test
  fun `a boolean sensor has a handle of Void`() {
    val compilation =
      strict(
        dag(
          """
          @Airflow.Task.Sensor public boolean ready() { return true; }
          """,
        ).replace("\$DEPENDS", "ready();"),
      )

    assertThat(compilation).succeeded()
    Assertions.assertTrue(generated(compilation, "org.apache.airflow.example.TestExampleDeps").contains("TaskRef<Void> ready()"))
  }

  @Test
  fun `only the attributes the author wrote reach settings`() {
    val cases =
      mapOf(
        "" to null,
        "(id = \"s\")" to null,
        "(mode = SensorMode.RESCHEDULE)" to "SensorSettings.defaults().mode(SensorMode.RESCHEDULE)",
        "(pokeInterval = \"PT5M\")" to "SensorSettings.defaults().pokeInterval(Duration.parse(\"PT5M\"))",
        "(timeout = \"PT1H\", maxWait = \"PT10S\")" to
          "SensorSettings.defaults().timeout(Duration.parse(\"PT1H\")).maxWait(Duration.parse(\"PT10S\"))",
        "(exponentialBackoff = true, silentFail = true)" to "SensorSettings.defaults().exponentialBackoff(true).silentFail(true)",
        "(softFail = false)" to "SensorSettings.defaults().softFail(false)",
        "(neverFail = true)" to "SensorSettings.defaults().neverFail(true)",
        "(softFail = true)" to "SensorSettings.defaults().softFail(true)",
        "(timeout = \"\")" to "SensorSettings.defaults()",
      )

    for ((attributes, settings) in cases) {
      val compilation =
        strict(
          dag("@Airflow.Task.Sensor$attributes public boolean ready() { return true; }").replace("\$DEPENDS", "ready();"),
        )

      assertThat(compilation).succeeded()
      val source = generated(compilation, "org.apache.airflow.example.TestExampleBuilder")
      if (settings == null) {
        Assertions.assertFalse(source.contains("settings()"), "$attributes: $source")
      } else {
        Assertions.assertTrue(source.contains("return $settings;"), "$attributes: $source")
      }
    }
  }

  @Test
  fun `every attribute together compiles and is carried`() {
    val compilation =
      strict(
        dag(
          """
          @Airflow.Task.Sensor(
            id = "all", mode = SensorMode.RESCHEDULE, pokeInterval = "PT30S", timeout = "PT2H", maxWait = "PT5M",
            exponentialBackoff = true, softFail = true, silentFail = true, retries = 3, pool = "slow")
          public boolean ready() { return true; }
          """,
        ).replace("\$DEPENDS", "ready();"),
      )

    assertThat(compilation).succeeded()
    val source = generated(compilation, "org.apache.airflow.example.TestExampleBuilder")
    val deps = generated(compilation, "org.apache.airflow.example.TestExampleDeps")
    Assertions.assertTrue(
      source.contains(
        "return SensorSettings.defaults().mode(SensorMode.RESCHEDULE).pokeInterval(Duration.parse(\"PT30S\"))" +
          ".timeout(Duration.parse(\"PT2H\"))" +
          ".maxWait(Duration.parse(\"PT5M\")).exponentialBackoff(true).softFail(true).silentFail(true);",
      ),
      source,
    )
    // The task attributes are task config, and the sensor ones are not.
    Assertions.assertTrue(deps.contains(".config(\"retries\", 3)"), deps)
    Assertions.assertTrue(deps.contains(".config(\"pool\", \"slow\")"), deps)
    Assertions.assertFalse(deps.contains(".config(\"mode\"") || deps.contains(".config(\"poke_interval\""), deps)
  }

  @Test
  fun `a data parameter is read once and the declaring class is made once for the run`() {
    val compilation =
      strict(
        dag(
          """
          @Airflow.Task
          public String name() { return "x"; }
          @Airflow.Task.Sensor
          public boolean ready(Client client, String name, Context context) { return true; }
          """,
        ).replace("\$DEPENDS", "ready(name());"),
      )

    assertThat(compilation).succeeded()
    val source = generated(compilation, "org.apache.airflow.example.TestExampleBuilder")
    Assertions.assertTrue(source.contains("implements BoundSensor"), source)
    Assertions.assertTrue(source.contains("public void bind(Context context, Client client) throws Exception"), source)
    Assertions.assertTrue(source.contains("this.owner = new TestExample()"), source)
    Assertions.assertTrue(source.contains("this.owner.ready(client, this.name, context)"), source)
    // The binding is not behind a flag in poke, where silentFail and neverFail would handle its failure.
    val poke = source.substringAfter("public PokeResult<Void> poke(")
    Assertions.assertFalse(poke.contains("this.owner = new TestExample()"), poke)
    Assertions.assertFalse(source.contains("bound"), source)
  }

  /** What the generated `poke` of a sensor with data parameters saw, once for every poke. */
  private fun seen(loader: ClassLoader): List<*> =
    loader.loadClass("org.apache.airflow.example.TestExample").getField("SEEN").get(null) as List<*>

  @Test
  fun `a sensor with flat data parameters is bound once, and every poke sees the bound values`() {
    val compilation =
      strict(
        dag(
          """
          public static final List<String> SEEN = new java.util.ArrayList<>();
          @Airflow.Task
          public String name() { return "x"; }
          @Airflow.Task
          public List<String> regions() { return List.of(); }
          @Airflow.Task.Sensor(pokeInterval = "PT0.001S")
          public boolean ready(String name, List<String> regions) {
            SEEN.add(name + ":" + regions);
            return SEEN.size() >= 3;
          }
          """,
        ).replace("\$DEPENDS", "ready(name(), regions());"),
      )
    assertThat(compilation).succeeded()
    val loader = loaded(compilation)
    val sensor =
      loader.loadClass("org.apache.airflow.example.TestExampleBuilder\$Ready").getDeclaredConstructor().newInstance() as BaseSensor<*>
    val transport = CountingTransport(mapOf("name" to "alpha"))

    val result = runSensor(sensor, listOf(fromTask("name", "name"), literal("regions", listOf("eu", "us"))), transport)

    Assertions.assertNull(result)
    Assertions.assertEquals(listOf("alpha:[eu, us]", "alpha:[eu, us]", "alpha:[eu, us]"), seen(loader))
    // The upstream result is read once, in bind, and not again by each of the three pokes.
    Assertions.assertEquals(listOf("name"), transport.reads)
    val source = generated(compilation, "org.apache.airflow.example.TestExampleBuilder")
    val bind = source.substringAfter("public void bind(Context context, Client client)").substringBefore("public PokeResult")
    val poke = source.substringAfter("public PokeResult<Void> poke(")
    Assertions.assertTrue(bind.contains("TaskArgs args = TaskArgs.of(context, client, 2);"), bind)
    Assertions.assertTrue(bind.contains("this.name = args.get(0, String.class);"), bind)
    Assertions.assertTrue(bind.contains("this.regions = args.get(1, new TypeRef<List<String>>() {});"), bind)
    Assertions.assertFalse(poke.contains("args"), poke)
    Assertions.assertFalse(poke.contains("TaskArgs"), poke)
    Assertions.assertFalse(poke.contains("bindInput"), poke)
  }

  @Test
  fun `a sensor with a TaskInput is bound once, and every poke sees its fields`() {
    val compilation =
      strict(
        dag(
          """
          public static final List<String> SEEN = new java.util.ArrayList<>();
          public static class Wanted implements TaskInput {
            public String name;
            public List<String> regions;
          }
          @Airflow.Task.Sensor(pokeInterval = "PT0.001S")
          public boolean ready(Wanted wanted) {
            SEEN.add(wanted.name + ":" + wanted.regions);
            return SEEN.size() >= 3;
          }
          """,
        ).replace("\$DEPENDS", "ready(lit(null));"),
      )
    assertThat(compilation).succeeded()
    val loader = loaded(compilation)
    val sensor =
      loader.loadClass("org.apache.airflow.example.TestExampleBuilder\$Ready").getDeclaredConstructor().newInstance() as BaseSensor<*>
    val transport = CountingTransport(mapOf("name" to "alpha"))

    runSensor(sensor, listOf(fromTask("name", "name"), literal("regions", listOf("eu", "us"))), transport)

    Assertions.assertEquals(listOf("alpha:[eu, us]", "alpha:[eu, us]", "alpha:[eu, us]"), seen(loader))
    Assertions.assertEquals(listOf("name"), transport.reads)
    val source = generated(compilation, "org.apache.airflow.example.TestExampleBuilder")
    val bind = source.substringAfter("public void bind(Context context, Client client)").substringBefore("public PokeResult")
    val poke = source.substringAfter("public PokeResult<Void> poke(")
    Assertions.assertTrue(bind.contains("this.wanted = ArgValues.bindInput(context, client, TestExample.Wanted.class);"), bind)
    Assertions.assertFalse(poke.contains("bindInput"), poke)
    Assertions.assertFalse(poke.contains("ArgValues"), poke)
  }

  @Test
  fun `a sensor in a loop body has a LoopTaskRef handle, and a later task reads the sequence of its values`() {
    val compilation =
      strict(
        """
        $SENSOR_IMPORTS
        @Airflow.Dag
        public class TestExample {
          @Airflow.Loop(id = "poll", maxIterations = 3)
          static class Poll {
            @Airflow.Task.Sensor(id = "ready")
            public boolean ready(Loop<Object> loop) { return loop.index > 1; }
            @Airflow.Task.Sensor(id = "files")
            public PokeResult<String> files(Loop<String> loop) { return PokeResult.done("a"); }
            @Airflow.Task.Sensor(id = "nothing")
            public PokeResult<Void> nothing() { return PokeResult.done(null); }
          }
          @Airflow.Task
          public void report(XComSequence<String> names) {}
          @Airflow.Task
          public void countAll(XComSequence<Object> all) {}
          @Airflow.Task
          public void none(XComSequence<Integer> counts) {}
          @Airflow.Deps
          static class Wiring implements TestExampleDeps {
            void depends() {
              LoopTaskRef<Void> ready = poll().ready();
              LoopTaskRef<String> files = poll().files();
              poll().nothing();
              report(files);
              countAll(files);
            }
          }
        }
        """,
      )

    assertThat(compilation).succeeded()
    val deps = generated(compilation, "org.apache.airflow.example.TestExampleDeps")
    Assertions.assertTrue(deps.contains("default LoopTaskRef<Void> ready()"), deps)
    Assertions.assertTrue(deps.contains("default LoopTaskRef<String> files()"), deps)
    Assertions.assertTrue(deps.contains("default LoopTaskRef<Void> nothing()"), deps)
    Assertions.assertTrue(deps.contains("report(LoopTaskRef<? extends String> names)"), deps)
    Assertions.assertTrue(deps.contains("countAll(LoopTaskRef<?> all)"), deps)
    // A boolean sensor and a PokeResult<Void> one are done with no value, so no sequence of theirs can feed a task.
    Assertions.assertFalse(deps.contains("none(LoopTaskRef"), deps)
  }

  @Test
  fun `a sensor in a loop body that takes a data parameter compiles`() {
    val compilation =
      strict(
        """
        $SENSOR_IMPORTS
        @Airflow.Dag
        public class TestExample {
          @Airflow.Task public String name() { return "x"; }
          @Airflow.Loop(id = "poll", maxIterations = 2)
          static class Poll {
            @Airflow.Task.Sensor public boolean ready(String name, Loop<Object> loop) { return true; }
          }
          @Airflow.Deps
          static class Wiring implements TestExampleDeps {
            void depends() { poll().ready(name()); }
          }
        }
        """,
      )

    assertThat(compilation).succeeded()
  }

  @Test
  fun `a parameter named like a generated field does not clash`() {
    val compilation =
      strict(
        dag(
          """
          @Airflow.Task public String owner() { return "x"; }
          @Airflow.Task.Sensor
          public boolean ready(String owner, String bound) { return true; }
          """,
        ).replace("\$DEPENDS", "var o = owner(); ready(o, o);"),
      )

    assertThat(compilation).succeeded()
  }

  @Test
  fun `a sensor in a task group is declared with its group prefix`() {
    val compilation =
      strict(
        """
        $SENSOR_IMPORTS
        @Airflow.Dag
        public class TestExample {
          @Airflow.TaskGroup(id = "g")
          public static class Group {
            @Airflow.Task.Sensor public boolean inside() { return true; }
          }
          @Airflow.Deps
          static class Wiring implements TestExampleDeps {
            void depends() { group().inside(); }
          }
        }
        """,
      )

    assertThat(compilation).succeeded()
    val deps = generated(compilation, "org.apache.airflow.example.TestExampleDeps")
    Assertions.assertTrue(deps.contains("TaskDef.sensor(\"g.inside\""), deps)
  }

  @Test
  fun `a sensor handler registers a BaseSensor against the Python Dag`() {
    val compilation =
      strict(
        handlers(
          """
          @Airflow.TaskHandler.Sensor(dag = "etl", task = "wait", mode = SensorMode.RESCHEDULE)
          public boolean ready() { return true; }
          """,
        ),
      )

    assertThat(compilation).succeeded()
    val source = generated(compilation, "org.apache.airflow.example.TestExampleHandlers")
    Assertions.assertTrue(source.contains("bundle.register(\"etl\", \"wait\", Ready.class)"), source)
    Assertions.assertTrue(source.contains("class Ready extends BaseSensor<Void>"), source)
    Assertions.assertTrue(source.contains("SensorSettings.defaults().mode(SensorMode.RESCHEDULE)"), source)
  }

  @Test
  fun `a sensor handler takes its task id from the method name when it names none`() {
    val compilation =
      strict(
        handlers("@Airflow.TaskHandler.Sensor(dag = \"etl\") public PokeResult<String> waitForReport() { return PokeResult.notDone(); }"),
      )

    assertThat(compilation).succeeded()
    Assertions.assertTrue(
      generated(compilation, "org.apache.airflow.example.TestExampleHandlers").contains("bundle.register(\"etl\", \"waitForReport\""),
    )
  }

  @Test
  fun `a class that holds only a sensor handler and a mixed class each get one registrar`() {
    val only = strict(handlers("@Airflow.TaskHandler.Sensor(dag = \"etl\", task = \"a\") public boolean a() { return true; }"))
    val mixed =
      strict(
        handlers(
          """
          @Airflow.TaskHandler.Sensor(dag = "etl", task = "a") public boolean a() { return true; }
          @Airflow.TaskHandler(dag = "etl", task = "b") public void b() {}
          """,
        ),
      )

    for (compilation in listOf(only, mixed)) {
      assertThat(compilation).succeeded()
      Assertions.assertEquals(
        1,
        compilation.generatedSourceFiles().count { it.name.endsWith("TestExampleHandlers.java") },
      )
    }
    val source = generated(mixed, "org.apache.airflow.example.TestExampleHandlers")
    Assertions.assertTrue(
      source.contains("bundle.register(\"etl\", \"a\", A.class)") && source.contains("bundle.register(\"etl\", \"b\", B.class)"),
      source,
    )
  }

  @Test
  fun `the generated sensor runs, with the author's object made once and settings as written`() {
    val compilation =
      strict(
        handlers(
          """
          static int made;
          int pokes;
          public TestExample() { made++; }
          @Airflow.TaskHandler.Sensor(dag = "etl", task = "wait", pokeInterval = "PT7S", softFail = true)
          public PokeResult<String> ready() { return ++pokes < 3 ? PokeResult.notDone() : PokeResult.done("ok"); }
          """,
        ),
      )
    assertThat(compilation).succeeded()
    val loader = loaded(compilation)
    val sensor =
      loader
        .loadClass(
          "org.apache.airflow.example.TestExampleHandlers\$Ready",
        ).getDeclaredConstructor()
        .newInstance() as BaseSensor<*>

    // The generated body reads nothing from the context or the client, so a call with none is the smallest one that runs it.
    bind(sensor)
    val poke = sensor.javaClass.getMethod("poke", Context::class.java, Client::class.java)
    val results = List(3) { poke.invoke(sensor, null, null) as PokeResult<*> }

    Assertions.assertEquals(listOf(false, false, true), results.map { it.isDone })
    Assertions.assertEquals("ok", results.last().value())
    Assertions.assertEquals(
      1,
      loader
        .loadClass("org.apache.airflow.example.TestExample")
        .getDeclaredField("made")
        .also {
          it.isAccessible =
            true
        }.get(null),
    )
    val settings = sensor.settings()
    Assertions.assertEquals(
      SensorSettings.defaults().pokeInterval(java.time.Duration.ofSeconds(7)).softFail(true),
      settings,
    )
  }

  @Test
  fun `the generated sensor makes its object in bind, so a failing constructor fails before any poke`() {
    val compilation =
      strict(
        handlers(
          """
          static int pokes;
          public TestExample() { throw new IllegalStateException("no owner"); }
          @Airflow.TaskHandler.Sensor(dag = "etl", task = "wait", silentFail = true)
          public boolean ready() { pokes++; return true; }
          """,
        ),
      )
    assertThat(compilation).succeeded()
    val loader = loaded(compilation)
    val sensor =
      loader.loadClass("org.apache.airflow.example.TestExampleHandlers\$Ready").getDeclaredConstructor().newInstance() as BaseSensor<*>

    val failure = Assertions.assertThrows(IllegalStateException::class.java) { bind(sensor) }

    Assertions.assertEquals("no owner", failure.message)
    Assertions.assertEquals(
      0,
      loader
        .loadClass("org.apache.airflow.example.TestExample")
        .getDeclaredField("pokes")
        .also { it.isAccessible = true }
        .get(null),
    )
  }

  @Test
  fun `a method that returns something else is refused with what it returns`() {
    for ((type, printed) in listOf("int" to "int", "String" to "java.lang.String", "void" to "void", "Boolean" to "java.lang.Boolean")) {
      failsWith(
        dag("@Airflow.Task.Sensor public $type m() { ${if (type == "void") "" else "return null;"} }").replace("\$DEPENDS", ""),
        "@Airflow.Task.Sensor method 'm' returns $printed; a sensor method returns boolean or PokeResult<T>",
      )
    }
    failsWith(
      handlers("@Airflow.TaskHandler.Sensor(dag = \"d\") public int m() { return 1; }"),
      "@Airflow.TaskHandler.Sensor method 'm' returns int; a sensor method returns boolean or PokeResult<T>",
    )
  }

  @Test
  fun `a raw PokeResult is refused`() {
    failsWith(
      dag("@SuppressWarnings(\"rawtypes\") @Airflow.Task.Sensor public PokeResult m() { return null; }").replace("\$DEPENDS", ""),
      "@Airflow.Task.Sensor method 'm' returns a raw PokeResult; give it a type argument, as PokeResult<String>",
    )
  }

  @Test
  fun `a PokeResult of a wildcard or of a type variable is refused, because the generated class extends BaseSensor of it`() {
    failsWith(
      dag("@Airflow.Task.Sensor public PokeResult<?> m() { return null; }").replace("\$DEPENDS", ""),
      "@Airflow.Task.Sensor method 'm' returns org.apache.airflow.sdk.PokeResult<?>; the generated class extends " +
        "BaseSensor of that type, " +
        "so give PokeResult a concrete type argument, as PokeResult<String>",
    )
    failsWith(
      dag("@Airflow.Task.Sensor public <T> PokeResult<T> m() { return null; }").replace("\$DEPENDS", ""),
      "so give PokeResult a concrete type argument, as PokeResult<String>",
    )
    failsWith(
      dag("@Airflow.Task.Sensor public <T> PokeResult<List<T>> m() { return null; }").replace("\$DEPENDS", ""),
      "so give PokeResult a concrete type argument, as PokeResult<String>",
    )
  }

  @Test
  fun `a duration that is not ISO-8601, or is negative, is refused`() {
    for (name in listOf("pokeInterval", "timeout", "maxWait")) {
      failsWith(
        dag("@Airflow.Task.Sensor($name = \"5 minutes\") public boolean m() { return true; }").replace("\$DEPENDS", ""),
        "Annotation attribute '$name' is not valid ISO-8601: '5 minutes'",
      )
      failsWith(
        dag("@Airflow.Task.Sensor($name = \"PT-5S\") public boolean m() { return true; }").replace("\$DEPENDS", ""),
        "Annotation attribute '$name' must not be negative: 'PT-5S'",
      )
      failsWith(
        handlers("@Airflow.TaskHandler.Sensor(dag = \"d\", $name = \"-PT1M\") public boolean m() { return true; }"),
        "Annotation attribute '$name' must not be negative: '-PT1M'",
      )
    }
    failsWith(
      dag("@Airflow.Task.Sensor(pokeInterval = \"\") public boolean m() { return true; }").replace("\$DEPENDS", ""),
      "Annotation attribute 'pokeInterval' is not valid ISO-8601: ''",
    )
  }

  @Test
  fun `a duration over the limit is refused, even one too big to parse, and the limit itself compiles`() {
    for (name in listOf("pokeInterval", "timeout", "maxWait")) {
      for (text in listOf(
        "PT24000000000000H",
        "PT86400000000000S",
        "PT86399999999999.000000001S",
        // Too big for Duration.parse, which is not a spelling error.
        "PT9223372036854775808S",
        "P9223372036854775808D",
      )) {
        failsWith(
          dag("@Airflow.Task.Sensor($name = \"$text\") public boolean m() { return true; }").replace("\$DEPENDS", ""),
          "Annotation attribute '$name' must be at most 86399999999999 seconds: '$text'",
        )
        failsWith(
          handlers("@Airflow.TaskHandler.Sensor(dag = \"d\", $name = \"$text\") public boolean m() { return true; }"),
          "Annotation attribute '$name' must be at most 86399999999999 seconds: '$text'",
        )
      }
      assertThat(
        strict(dag("@Airflow.Task.Sensor($name = \"PT86399999999999S\") public boolean m() { return true; }").replace("\$DEPENDS", "m();")),
      ).succeeded()
    }
  }

  @Test
  fun `softFail and neverFail together are refused, once on either annotation`() {
    failsWith(
      dag("@Airflow.Task.Sensor(softFail = true, neverFail = true) public boolean m() { return true; }").replace("\$DEPENDS", ""),
      "@Airflow.Task.Sensor on 'm' sets softFail and neverFail to true, which are mutually exclusive; set only one",
    )
    failsWith(
      handlers("@Airflow.TaskHandler.Sensor(dag = \"d\", softFail = true, neverFail = true) public boolean m() { return true; }"),
      "@Airflow.TaskHandler.Sensor on 'm' sets softFail and neverFail to true, which are mutually exclusive; set only one",
    )
    assertThat(
      strict(handlers("@Airflow.TaskHandler.Sensor(dag = \"d\", softFail = true, neverFail = false) public boolean m() { return true; }")),
    ).succeeded()
  }

  @Test
  fun `a mapped sensor is refused`() {
    failsWith(
      dag("@Airflow.Mapped @Airflow.Task.Sensor public boolean m(String a) { return true; }").replace("\$DEPENDS", ""),
      "@Airflow.Mapped on 'm', which is a sensor; a sensor cannot be mapped",
    )
    failsWith(
      handlers("@Airflow.Mapped @Airflow.TaskHandler.Sensor(dag = \"d\") public boolean m(String a) { return true; }"),
      "@Airflow.Mapped on 'm', which is a sensor; a sensor cannot be mapped",
    )
  }

  @Test
  fun `an OnKill method that names a sensor is refused`() {
    failsWith(
      dag(
        """
        @Airflow.Task.Sensor(id = "t") public boolean m() { return true; }
        @Airflow.OnKill(task = "t") public void k() {}
        """,
      ).replace("\$DEPENDS", ""),
      "@Airflow.OnKill method 'k' names task 't', which is a sensor; override onKill in a BaseSensor class instead",
    )
    failsWith(
      handlers(
        """
        @Airflow.TaskHandler.Sensor(dag = "d", task = "t") public boolean m() { return true; }
        @Airflow.OnKill(task = "t") public void k() {}
        """,
      ),
      "@Airflow.OnKill method 'k' names task 't', which is a sensor; override onKill in a BaseSensor class instead",
    )
  }

  @Test
  fun `a sensor cannot also be a task, a setup, a teardown, a condition or a switch`() {
    for (other in listOf("@Airflow.Task", "@Airflow.Setup", "@Airflow.Teardown", "@Airflow.If", "@Airflow.Switch")) {
      failsWith(
        dag("$other @Airflow.Task.Sensor public boolean m() { return true; }").replace("\$DEPENDS", ""),
        "a task is declared by one of them alone",
      )
    }
    failsWith(
      handlers("@Airflow.TaskHandler(dag = \"d\") @Airflow.TaskHandler.Sensor(dag = \"d\") public boolean m() { return true; }"),
      "Method 'm' carries @Airflow.TaskHandler and @Airflow.TaskHandler.Sensor; a task is declared by one of them alone",
    )
  }

  @Test
  fun `a sensor handler must name its Dag, and its method must not be overloaded or take varargs`() {
    failsWith(
      handlers("@Airflow.TaskHandler.Sensor(dag = \"\") public boolean m() { return true; }"),
      "@Airflow.TaskHandler.Sensor on 'm' must name the Dag the Python file declares",
    )
    failsWith(
      handlers(
        """
        @Airflow.TaskHandler.Sensor(dag = "d", task = "a") public boolean m() { return true; }
        @Airflow.TaskHandler.Sensor(dag = "d", task = "b") public boolean m(String s) { return true; }
        """,
      ),
      "overloads task-handler method 'm'",
    )
    failsWith(
      handlers("@Airflow.TaskHandler.Sensor(dag = \"d\") public boolean m(String... s) { return true; }"),
      "Cannot create task from vararg function m",
    )
  }

  @Test
  fun `a sensor class that overrides every hook compiles under -Xlint all -Werror`() {
    val compilation =
      strict(
        """
        $SENSOR_IMPORTS
        public class TestExample {
          public static class Hooked extends org.apache.airflow.sdk.provider.BaseSensor<String> {
            @Override public PokeResult<String> poke(Context context, Client client) { return PokeResult.done("x"); }
            @Override public SensorSettings settings() { return SensorSettings.defaults(); }
            @Override public void preExecute(Context context, Client client) {}
            @Override public void postExecute(Context context, Client client, String result) {}
            @Override public void onKill(Context context, Client client) {}
          }
        }
        """,
      )

    assertThat(compilation).succeeded()
  }

  @Test
  fun `the 1_0_0 annotation surface still compiles, with a deprecated attribute under -Werror`() {
    val compilation =
      strict(
        dag("@Airflow.Task(id = \"a\", retries = 1) public void a() {}").replace("\$DEPENDS", "a();"),
      )

    assertThat(compilation).succeeded()
  }
}
