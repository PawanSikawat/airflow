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
import org.junit.jupiter.api.Assertions
import org.junit.jupiter.api.Assumptions
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import javax.tools.JavaFileObject

private const val IMPORTS =
  """
  package org.apache.airflow.example;
  import java.time.Duration;
  import java.util.List;
  import java.util.Map;
  import org.apache.airflow.sdk.*;
  import org.apache.airflow.sdk.provider.*;
  """

private fun operatorSource(
  body: String,
  annotation: String = "@ProviderOperator(module = \"ops.demo\", name = \"Demo\")",
  header: String = "public class Op implements Operator<String>",
) = """
  $IMPORTS
  $annotation
  $header {
    $body
    @Override public String execute(Context context, Client client) { return "x"; }
  }
"""

private fun compileOperator(
  source: String,
  vararg options: String,
): Compilation =
  Compiler
    .javac()
    .withProcessors(AirflowProcessor())
    .withOptions(*options)
    .compile(JavaFileObjects.forSourceString("org.apache.airflow.example.Op", source))

class OperatorProcessorTest {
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

  @Test
  @DisplayName("generate a binding whose builder has a method for each parameter, and one for a task result on a templated one")
  fun generateTheBinding() {
    val compilation =
      compileOperator(
        operatorSource(
          """
          @Airflow.Param(required = true, templated = true) public String command;
          @Airflow.Param public Duration timeout;
          @Airflow.Param(name = "env_vars") public Map<String, String> env;
          @Airflow.Param public int retriesLeft = 3;
          """,
          "@ProviderOperator(module = \"ops.demo\", name = \"Demo\", description = \"does it\", canSkipDownstream = true)",
        ),
      )

    assertThat(compilation).succeeded()
    val binding = loaded(compilation).loadClass("org.apache.airflow.example.Demo")
    val builder = binding.getMethod("builder").invoke(null)
    val methods =
      builder.javaClass.methods.filter { it.declaringClass == builder.javaClass }.map {
        it.name +
          it.parameterTypes.map { p -> p.simpleName }
      }
    Assertions.assertEquals(
      setOf("command[String]", "command[Arg]", "timeout[Duration]", "env[Map]", "retriesLeft[int]", "build[]"),
      methods.toSet(),
    )
    Assertions.assertEquals("ops.demo", binding.getField("MODULE").get(null))
    Assertions.assertEquals("does it", binding.getField("DESCRIPTION").get(null))
    Assertions.assertEquals(true, binding.getField("CAN_SKIP_DOWNSTREAM").get(null))
    val build = builder.javaClass.getMethod("command", String::class.java).invoke(builder, "echo")
    Assertions.assertSame(builder, build)
    Assertions.assertTrue(builder.javaClass.getMethod("build").invoke(builder) is OperatorTask<*>)
    val missing = loaded(compilation).loadClass("org.apache.airflow.example.Demo").getMethod("builder").invoke(null)
    val error =
      Assertions.assertThrows(java.lang.reflect.InvocationTargetException::class.java) {
        missing.javaClass.getMethod("build").invoke(missing)
      }
    Assertions.assertEquals("Demo needs the argument command; set it with .command(...)", error.cause?.message)
  }

  @Test
  @DisplayName("compile the binding of an operator with more than ten parameters, with warnings as errors")
  fun generateWithManyParameters() {
    val fields = (1..12).joinToString("\n") { "@Airflow.Param public long p$it;" }

    val compilation = compileOperator(operatorSource(fields), "-Xlint:all", "-Werror")

    assertThat(compilation).succeededWithoutWarnings()
  }

  @Test
  @DisplayName("compile the binding of an operator that inherits a parameter and returns a parameterized result")
  fun generateForInheritedParametersAndGenericResults() {
    val source =
      """
      $IMPORTS
      public class Op {
        public abstract static class Base { @Airflow.Param(required = true) public String shared; }
        @ProviderOperator(module = "ops.demo", name = "Demo")
        public static class Impl extends Base implements Operator<List<String>> {
          @Airflow.Param public List<Map<String, Long>> rows;
          @Override public List<String> execute(Context context, Client client) { return List.of(); }
        }
      }
      """
    val compilation = compileOperator(source, "-Xlint:all", "-Werror")

    assertThat(compilation).succeededWithoutWarnings()
    val generated =
      compilation
        .generatedSourceFile("org.apache.airflow.example.Demo")
        .get()
        .getCharContent(true)
        .toString()
    Assertions.assertTrue("public OperatorTask<List<String>> build()" in generated, generated)
    Assertions.assertTrue("public Builder shared(String value)" in generated, generated)
  }

  @Test
  @DisplayName("refuse what the generated binding cannot compile, with the texts of the processor")
  fun refuseWhatTheBindingCannotCompile() {
    val cases =
      listOf(
        operatorSource("", header = "class Op implements Operator<String>") to "@ProviderOperator class Op must be public and concrete",
        operatorSource(
          "",
          header = "public abstract class Op implements Operator<String>",
        ).replace("@Override public String execute(Context context, Client client) { return \"x\"; }", "") to
          "@ProviderOperator class Op must be public and concrete",
        operatorSource("public Op(int x) {}") to "@ProviderOperator class Op needs a public no-argument constructor",
        operatorSource(
          "",
          header = "public class Op",
        ).replace("@Override public String execute(Context context, Client client) { return \"x\"; }", "") to
          "@ProviderOperator class Op must implement org.apache.airflow.sdk.provider.Operator",
        operatorSource("", annotation = "@ProviderOperator(module = \"ops\", name = \"Op\")") to
          "@ProviderOperator name 'Op' is also the class's simple name, so the processor cannot generate the binding; rename the class, for example to 'OpImpl'",
        operatorSource("", annotation = "@ProviderOperator(module = \" \", name = \"Demo\")") to
          "@ProviderOperator on Op needs a non-blank module",
        operatorSource("", annotation = "@ProviderOperator(module = \"ops\", name = \"\")") to
          "@ProviderOperator on Op needs a non-blank name",
        operatorSource("", annotation = "@ProviderOperator(module = \"ops\", name = \"my-op\")") to
          "@ProviderOperator name 'my-op' on Op must be a Python class name",
        operatorSource("", annotation = "@ProviderOperator(module = \"ops.1x\", name = \"Demo\")") to
          "@ProviderOperator module 'ops.1x' on Op must be a dotted Python module path",
        operatorSource("", annotation = "@ProviderOperator(module = \"ops\", name = \"class\")") to
          "@ProviderOperator name 'class' on Op is a Java keyword",
        operatorSource("", annotation = "@ProviderOperator(module = \"ops\", name = \"String\")") to
          "@ProviderOperator name 'String' is also the name of a type that Op or the generated binding uses",
        operatorSource("", annotation = "@ProviderOperator(module = \"ops\", name = \"Context\")") to
          "@ProviderOperator name 'Context' is also the name of a type that Op or the generated binding uses",
        operatorSource("", annotation = "@ProviderOperator(module = \"ops\", name = \"Builder\")") to
          "@ProviderOperator name 'Builder' is also the name of a type",
        operatorSource("@Airflow.Param public Duration d;", annotation = "@ProviderOperator(module = \"ops\", name = \"Duration\")") to
          "@ProviderOperator name 'Duration' is also the name of a type",
        operatorSource("@Airflow.Param private String x;") to "@Param field 'x' of Op must be public, non-static and non-final",
        operatorSource("@Airflow.Param public static String x;") to "@Param field 'x' of Op must be public, non-static and non-final",
        operatorSource(
          "@Airflow.Param public final String x = \"a\";",
        ) to "@Param field 'x' of Op must be public, non-static and non-final",
        operatorSource("@Airflow.Param public String a; @Airflow.Param(name = \"a\") public String b;") to
          "@Param fields 'a' and 'b' of Op both take the Python name 'a'",
        operatorSource("@Airflow.Param(name = \"bad name\") public String a;") to
          "has the Python name 'bad name', which is not a Python identifier",
        operatorSource("@Airflow.Param public String wait;") to
          "has the name of a method of Object that the generated builder cannot declare",
        operatorSource("", header = "public class Op<T> implements Operator<T>") to "leaves the result type of Operator open as T",
        operatorSource("@Airflow.Param public T x;", header = "public class Op<T> implements Operator<String>") to
          "has a type with a type variable",
      )
    for ((source, expected) in cases) {
      val compilation = compileOperator(source)
      assertThat(compilation).failed()
      if (expected.isNotEmpty()) assertThat(compilation).hadErrorContaining(expected)
    }
  }

  @Test
  @DisplayName("refuse two operators of one package that take one binding name")
  fun refuseTwoBindingsWithOneName() {
    val source =
      """
      $IMPORTS
      public class Op {
        @ProviderOperator(module = "a", name = "Same") public static class One implements Operator<String> {
          @Override public String execute(Context context, Client client) { return "x"; }
        }
        @ProviderOperator(module = "b", name = "Same") public static class Two implements Operator<String> {
          @Override public String execute(Context context, Client client) { return "x"; }
        }
      }
      """
    val compilation = compileOperator(source)

    assertThat(compilation).failed()
    assertThat(compilation).hadErrorContaining("@ProviderOperator name 'Same' is used by two classes in package org.apache.airflow.example")
  }

  @Test
  @DisplayName("declare a task whose method returns an OperatorTask, in a Dag the processor wires, with a role kept")
  fun generateAnOperatorTaskMethod() {
    val compilation =
      compileOperator(
        """
        $IMPORTS
        @Airflow.Dag
        public class Op {
          @ProviderOperator(module = "ops.demo", name = "Demo")
          public static class Impl implements Operator<String> {
            @Airflow.Param(required = true) public String command;
            @Override public String execute(Context context, Client client) { return "x"; }
          }
          @Airflow.Task(id = "run", retries = 2) public OperatorTask<String> run() { return Demo.builder().command("go").build(); }
          @Airflow.Setup public OperatorTask<String> prepare() { return Demo.builder().command("prep").build(); }
          @Airflow.Task public void after(String value) {}
          @Airflow.Deps static class Wiring implements OpDeps {
            void depends() { after(run()); prepare().before(run()); }
          }
        }
        """,
      )

    assertThat(compilation).succeeded()
    val view = assertThat(compilation).generatedSourceFile("org.apache.airflow.example.OpDeps").contentsAsUtf8String()
    view.contains("return Refs.node(\"\", new TaskDef(\"run\", new Op().run()).config(\"retries\", 2));")
    view.contains("TaskDef.setup(\"prepare\", new Op().prepare())")
    view.contains("default TaskRef<String> run()")
    assertThat(compilation).generatedSourceFile("org.apache.airflow.example.OpBuilder").contentsAsUtf8String().doesNotContain("class Run")
    val dag = loaded(compilation).loadClass("org.apache.airflow.example.OpBuilder").getMethod("build").invoke(null) as DagDef
    Assertions.assertEquals("Op", dag.id)
  }

  @Test
  @DisplayName("declare a task whose method returns OperatorTask.useOperator, and refuse a setting a Python worker ignores")
  fun generateAPythonOperatorTaskMethod() {
    fun build(
      attributes: String,
      member: String = "",
    ): DagDef {
      val compilation =
        compileOperator(
          """
          $IMPORTS
          @Airflow.Dag
          public class Op {
            $member
            @Airflow.Task(id = "shell"$attributes) public OperatorTask<Object> shell() {
              return OperatorTask.useOperator("airflow.providers.standard.operators.bash.BashOperator", java.util.Map.of("bash_command", "true"));
            }
            @Airflow.Task public void after(Object value) {}
            @Airflow.Deps static class Wiring implements OpDeps {
              void depends() { after(shell()); }
            }
          }
          """,
        )
      assertThat(compilation).succeeded()
      return try {
        loaded(compilation).loadClass("org.apache.airflow.example.OpBuilder").getMethod("build").invoke(null) as DagDef
      } catch (e: java.lang.reflect.InvocationTargetException) {
        throw e.cause!!
      }
    }

    Assertions.assertEquals("Op", build(", retries = 2").id)
    val refused = Assertions.assertThrows(IllegalArgumentException::class.java) { build(", doXcomPush = false") }
    Assertions.assertEquals(
      "Task \"shell\" is an operator that Python implements, which does not apply @Airflow.Task(doXcomPush): " +
        "the Python worker builds the operator from its arguments and applies no other task setting",
      refused.message,
    )
    Assertions.assertEquals(
      "Task \"shell\" is an operator that Python implements, which does not apply @Airflow.OnFailureCallback: " +
        "the Python worker builds the operator from its arguments and applies no other task setting",
      Assertions
        .assertThrows(IllegalArgumentException::class.java) {
          build("", "@Airflow.OnFailureCallback(task = \"shell\") public void failed(CallbackContext c, Client k) {}")
        }.message,
    )
  }

  @Test
  @DisplayName("refuse a task method that returns an OperatorTask with a parameter, a checked exception, @Mapped or an @OnKill method")
  fun refuseBadOperatorTaskMethods() {
    fun dag(method: String) =
      """
      $IMPORTS
      @Airflow.Dag
      public class Op {
        @ProviderOperator(module = "ops.demo", name = "Demo")
        public static class Impl implements Operator<String> {
          @Override public String execute(Context context, Client client) { return "x"; }
        }
        $method
        @Airflow.Deps static class Wiring implements OpDeps { void depends() { run(); } }
      }
      """
    val cases =
      mapOf(
        "@Airflow.Task public OperatorTask<String> run(String x) { return null; }" to
          "@Airflow.Task method 'run' returns an OperatorTask, so it runs when the Dag is built rather than when the task runs; it takes no parameters",
        "@Airflow.Task public OperatorTask<String> run() throws Exception { return null; }" to
          "@Airflow.Task method 'run' returns an OperatorTask, so it runs when the Dag is built, where a checked exception cannot be thrown; it must not throw: java.lang.Exception",
        "@Airflow.Mapped @Airflow.Task public OperatorTask<String> run() { return null; }" to
          "returns an OperatorTask, which takes no arguments to expand",
        "@Airflow.Task public OperatorTask<String> run() { return null; } @Airflow.OnKill(task = \"run\") public void stop() {}" to
          "@Airflow.OnKill method 'stop' names task 'run', which returns an OperatorTask; that task has no onKill hook of its own",
      )
    for ((method, expected) in cases) {
      val compilation = compileOperator(dag(method))
      assertThat(compilation).failed()
      assertThat(compilation).hadErrorContaining(expected)
    }
  }

  @Test
  @DisplayName("refuse what the binding cannot compile: an equals field, a templated Arg field, a private type, a generic task method")
  fun refuseMoreWhatTheBindingCannotCompile() {
    val cases =
      listOf(
        operatorSource("@Airflow.Param public Object equals;") to
          "has the name of a method of Object that the generated builder cannot declare",
        operatorSource("@Airflow.Param(templated = true) public Arg<String> source;") to "is templated and has the type Arg",
        operatorSource("private static class Hidden {} @Airflow.Param public Hidden hidden;") to
          "has the type org.apache.airflow.example.Op.Hidden, which the generated binding",
        operatorSource("private static class Hidden {} @Airflow.Param public List<Hidden> hidden;") to
          "which the generated binding in package org.apache.airflow.example cannot name",
      )
    for ((source, expected) in cases) {
      val compilation = compileOperator(source)
      assertThat(compilation).failed()
      assertThat(compilation).hadErrorContaining(expected)
    }
    val generic =
      compileOperator(
        """
        $IMPORTS
        @Airflow.Dag
        public class Op {
          @ProviderOperator(module = "ops.demo", name = "Demo")
          public static class Impl implements Operator<String> {
            @Override public String execute(Context context, Client client) { return "x"; }
          }
          @Airflow.Task public <T> OperatorTask<T> run() { return null; }
          @Airflow.Deps static class Wiring implements OpDeps { void depends() { run(); } }
        }
        """,
      )
    assertThat(generic).failed()
    assertThat(generic).hadErrorContaining("returns an OperatorTask and is generic")
  }

  @Test
  @DisplayName("refuse a binding name that the operator's own code uses, such as Airflow or Instant, and take one it does not")
  fun refuseABindingNameTheCodeUses() {
    for (name in listOf("Airflow", "Instant", "Duration")) {
      val compilation =
        compileOperator(
          """
          $IMPORTS
          import java.time.Instant;
          @ProviderOperator(module = "ops.demo", name = "$name")
          public class Op implements Operator<String> {
            @Override public String execute(Context context, Client client) { return Instant.now().toString() + Airflow.class + Duration.ZERO; }
          }
          """,
        )
      assertThat(compilation).failed()
      assertThat(compilation).hadErrorContaining("@ProviderOperator name '$name' is also ")
    }
    assertThat(compileOperator(operatorSource(""))).succeeded()
  }

  @Test
  @DisplayName("refuse a binding name that a class of the package has, and a nested operator that is not static")
  fun refuseAnExistingClassAndAnInnerOperator() {
    val other =
      JavaFileObjects.forSourceString(
        "org.apache.airflow.example.Demo",
        "package org.apache.airflow.example; public class Demo {}",
      )
    val operator = JavaFileObjects.forSourceString("org.apache.airflow.example.Op", operatorSource(""))
    val existing = Compiler.javac().withProcessors(AirflowProcessor()).compile(operator, other)
    assertThat(existing).failed()
    assertThat(existing).hadErrorContaining("@ProviderOperator name 'Demo' is already a class in package org.apache.airflow.example")

    val inner =
      compileOperator(
        """
        $IMPORTS
        public class Op {
          @ProviderOperator(module = "ops.demo", name = "Demo")
          public class Impl implements Operator<String> {
            @Override public String execute(Context context, Client client) { return "x"; }
          }
        }
        """,
      )
    assertThat(inner).failed()
    assertThat(inner).hadErrorContaining("must be public and concrete, and a nested class must be static")
  }

  @Test
  @DisplayName("take the parameters of a generic superclass as the type the subclass gives, base class first")
  fun generateForAGenericSuperclassWithItsFieldsFirst() {
    val source =
      """
      $IMPORTS
      public class Op {
        public abstract static class Base<T> { @Airflow.Param public T shared; }
        @ProviderOperator(module = "ops.demo", name = "Demo")
        public static class Impl extends Base<String> implements Operator<String> {
          @Airflow.Param public Duration own;
          @Airflow.Param(templated = true) public int count;
          @Override public String execute(Context context, Client client) { return "x"; }
        }
      }
      """
    val compilation = compileOperator(source, "-Xlint:all", "-Werror")

    assertThat(compilation).succeededWithoutWarnings()
    val generated =
      compilation
        .generatedSourceFile("org.apache.airflow.example.Demo")
        .get()
        .getCharContent(true)
        .toString()
    Assertions.assertTrue("public Builder shared(String value)" in generated, generated)
    Assertions.assertTrue(generated.indexOf("shared(") < generated.indexOf("own("), "the base class's field comes first")
    // A primitive takes a boxed task result: javac rejects an Arg of anything else.
    Assertions.assertTrue("public Builder count(Arg<? extends Integer> value)" in generated, generated)
  }

  @Test
  @DisplayName("compile the binding of a deprecated operator and a deprecated field type with warnings as errors")
  fun generateForDeprecatedTypes() {
    val source =
      """
      $IMPORTS
      public class Op {
        @Deprecated public static class Old {}
        @Deprecated
        @ProviderOperator(module = "ops.demo", name = "Demo")
        public static class Impl implements Operator<String> {
          @SuppressWarnings("deprecation") @Airflow.Param public Old old;
          @Override public String execute(Context context, Client client) { return "x"; }
        }
      }
      """
    // The author's own file warns about the deprecated use; only the generated file must be clean.
    val compilation = compileOperator(source, "-Xlint:all")

    assertThat(compilation).succeeded()
    Assertions.assertEquals(
      emptyList<String>(),
      compilation.warnings().filter { it.source?.name?.contains("Demo") == true }.map { it.getMessage(null) },
    )
  }

  @Test
  @DisplayName("compile at the newest source level with warnings as errors, which a fixed RELEASE_11 would warn about")
  fun generateWithoutASourceVersionWarning() {
    Assumptions.assumeTrue(Runtime.version().feature() >= 17, "javac must run on JDK 17 or later for --release 17")

    val compilation = compileOperator(operatorSource("@Airflow.Param public String a;"), "--release", "17", "-Xlint:all", "-Werror")

    assertThat(compilation).succeededWithoutWarnings()
  }
}
