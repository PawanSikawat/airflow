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

@file:Suppress("PLATFORM_CLASS_MAPPED_TO_KOTLIN")

package org.apache.airflow.sdk

import com.squareup.javapoet.ClassName
import com.squareup.javapoet.CodeBlock
import com.squareup.javapoet.JavaFile
import com.squareup.javapoet.MethodSpec
import com.squareup.javapoet.ParameterizedTypeName
import com.squareup.javapoet.TypeName
import com.squareup.javapoet.TypeSpec
import com.squareup.javapoet.WildcardTypeName
import org.apache.airflow.sdk.internal.ArgValues
import org.apache.airflow.sdk.internal.BoundSensor
import org.apache.airflow.sdk.internal.DagSource
import org.apache.airflow.sdk.internal.Field
import org.apache.airflow.sdk.internal.FieldType
import org.apache.airflow.sdk.internal.GROUP_ID
import org.apache.airflow.sdk.internal.Loops
import org.apache.airflow.sdk.internal.OperatorBuilder
import org.apache.airflow.sdk.internal.OperatorNames
import org.apache.airflow.sdk.internal.Refs
import org.apache.airflow.sdk.internal.SchemaFields
import org.apache.airflow.sdk.internal.TaskArgs
import org.apache.airflow.sdk.internal.TypeRef
import org.apache.airflow.sdk.internal.ValueTask
import org.apache.airflow.sdk.internal.deriveJoinNodeIds
import org.apache.airflow.sdk.internal.foldArgName
import org.apache.airflow.sdk.internal.registrarName
import org.apache.airflow.sdk.provider.BaseSensor
import org.apache.airflow.sdk.provider.Operator
import org.apache.airflow.sdk.provider.ProviderOperator
import java.time.Duration
import java.time.OffsetDateTime
import java.time.format.DateTimeParseException
import javax.annotation.processing.AbstractProcessor
import javax.annotation.processing.ProcessingEnvironment
import javax.annotation.processing.RoundEnvironment
import javax.annotation.processing.SupportedAnnotationTypes
import javax.lang.model.SourceVersion
import javax.lang.model.element.AnnotationMirror
import javax.lang.model.element.AnnotationValue
import javax.lang.model.element.Element
import javax.lang.model.element.ElementKind
import javax.lang.model.element.ExecutableElement
import javax.lang.model.element.Modifier
import javax.lang.model.element.NestingKind
import javax.lang.model.element.TypeElement
import javax.lang.model.element.VariableElement
import javax.lang.model.type.DeclaredType
import javax.lang.model.type.IntersectionType
import javax.lang.model.type.PrimitiveType
import javax.lang.model.type.TypeKind
import javax.lang.model.type.TypeMirror
import javax.lang.model.type.TypeVariable
import javax.lang.model.type.WildcardType
import javax.tools.Diagnostic
import java.lang.reflect.Modifier as ReflectModifier
import org.apache.airflow.sdk.internal.builderName as generatedBuilderName

/**
 * @suppress
 *
 * Annotation processor for [Airflow.Dag].
 *
 * This is registered as a standard javac processor via
 * `META-INF/services/javax.annotation.processing.Processor`; not intended to be
 * instantiated or referenced directly.
 *
 * For each class annotated with [Airflow.Dag], generates:
 *
 * - A `*Builder` class containing one inner class per [Airflow.Task]-annotated
 *   method (implementing [ValueTask]), and a static `build()` that constructs the
 *   [DagDef], lowers every explicitly-written `@Airflow.Dag` attribute into a
 *   `DagDef.config` call, calls the class's [Airflow.Schedule] method, if it has one, to set the
 *   Dag's timetable, then runs the class's [Airflow.Deps] class and verifies it registered every task.
 * - A `*Deps` wiring-view interface whose methods mirror the task methods:
 *   injectable parameters ([Client],
 *   [Context]) are dropped, data parameters become [Arg]-typed inputs, and the
 *   return value becomes a [TaskRef]. Calling one registers the task with its
 *   explicitly-written `@Airflow.Task` attributes lowered into `TaskDef.config`
 *   calls; passing one call's handle to another wires the dependency edge and
 *   feeds the upstream's return-value XCom into the downstream's parameter,
 *   type-checked by javac through the [Arg] / [TaskRef] generics.
 *
 * Each method that carries an `@Airflow.On...Callback` annotation is handed, as a lambda that calls it, to the
 * [DagDef] or the [TaskDef] that the annotation names, in the order the methods are declared in the class.
 *
 * In the generated `execute` bodies, a task's data parameters resolve against
 * the arg bindings the supervisor delivered for the run: flat parameters
 * through [TaskArgs], by their position among the data parameters, and
 * [TaskInput] fields through [ArgValues], by argument name. A task's generated class implements
 * [ValueTask]: it returns the method's result and the runner pushes it, `null` included, and only a
 * `void` method has none; `doXcomPush = false` makes the runner push nothing. For a task with an [Airflow.OnKill] method, the processor
 * generates a [StoppableTask], which calls that method on the object that runs the task
 * method.
 */
@SupportedAnnotationTypes(
  "org.apache.airflow.sdk.Airflow.Dag",
  "org.apache.airflow.sdk.Airflow.Schedule",
  "org.apache.airflow.sdk.Airflow.Task",
  "org.apache.airflow.sdk.Airflow.Setup",
  "org.apache.airflow.sdk.Airflow.Teardown",
  "org.apache.airflow.sdk.Airflow.If",
  "org.apache.airflow.sdk.Airflow.Switch",
  "org.apache.airflow.sdk.Airflow.TaskGroup",
  "org.apache.airflow.sdk.Airflow.Loop",
  "org.apache.airflow.sdk.Airflow.Until",
  "org.apache.airflow.sdk.Airflow.Mapped",
  "org.apache.airflow.sdk.Airflow.TaskHandler",
  "org.apache.airflow.sdk.Airflow.Task.Sensor",
  "org.apache.airflow.sdk.Airflow.TaskHandler.Sensor",
  "org.apache.airflow.sdk.Airflow.Deps",
  "org.apache.airflow.sdk.Airflow.OnKill",
  "org.apache.airflow.sdk.Airflow.OnSuccessCallback",
  "org.apache.airflow.sdk.Airflow.OnSuccessCallback.Container",
  "org.apache.airflow.sdk.Airflow.OnFailureCallback",
  "org.apache.airflow.sdk.Airflow.OnFailureCallback.Container",
  "org.apache.airflow.sdk.Airflow.OnExecuteCallback",
  "org.apache.airflow.sdk.Airflow.OnExecuteCallback.Container",
  "org.apache.airflow.sdk.Airflow.OnRetryCallback",
  "org.apache.airflow.sdk.Airflow.OnRetryCallback.Container",
  "org.apache.airflow.sdk.Airflow.OnSkippedCallback",
  "org.apache.airflow.sdk.Airflow.OnSkippedCallback.Container",
  "org.apache.airflow.sdk.Airflow.Param",
  "org.apache.airflow.sdk.provider.ProviderOperator",
)
class AirflowProcessor : AbstractProcessor() {
  // The source level the compiler runs at: a fixed RELEASE_11 makes javac warn under --release 17 and 21, which -Werror fails.
  override fun getSupportedSourceVersion(): SourceVersion = SourceVersion.latestSupported()

  override fun process(
    annotations: Set<TypeElement>,
    roundEnv: RoundEnvironment,
  ): Boolean {
    if (annotations.isEmpty()) return false
    roundEnv.getElementsAnnotatedWith(Airflow.Deps::class.java).forEach { el ->
      val owner = el.enclosingElement
      if (owner !is TypeElement || owner.getAnnotation(Airflow.Dag::class.java) == null) {
        processingEnv.messager.printMessage(
          Diagnostic.Kind.ERROR,
          "@Airflow.Deps class '${el.simpleName}' must be nested directly in an @Airflow.Dag class",
          el,
        )
      }
    }
    roundEnv.getElementsAnnotatedWith(Airflow.Schedule::class.java).forEach { el ->
      scheduleProblem(el)?.let { processingEnv.messager.printMessage(Diagnostic.Kind.ERROR, it, el) }
    }
    for ((annotation, spelling) in listOf(
      Airflow.TaskGroup::class.java to "@Airflow.TaskGroup",
      Airflow.Loop::class.java to "@Airflow.Loop",
    )) {
      roundEnv.getElementsAnnotatedWith(annotation).forEach { el ->
        val owner = el.enclosingElement
        val nested =
          owner is TypeElement &&
            (
              owner.getAnnotation(Airflow.Dag::class.java) != null ||
                owner.getAnnotation(Airflow.TaskGroup::class.java) != null ||
                owner.getAnnotation(Airflow.Loop::class.java) != null
            )
        if (!nested) {
          processingEnv.messager.printMessage(
            Diagnostic.Kind.ERROR,
            "$spelling class '${el.simpleName}' must be nested in an @Airflow.Dag class or in " +
              "an @Airflow.TaskGroup or @Airflow.Loop class",
            el,
          )
        }
      }
    }
    roundEnv.getElementsAnnotatedWith(Airflow.Until::class.java).forEach { el ->
      if ((el.enclosingElement as? TypeElement)?.getAnnotation(Airflow.Loop::class.java) == null) {
        processingEnv.messager.printMessage(
          Diagnostic.Kind.ERROR,
          "@Airflow.Until method '${el.simpleName}' must be declared directly in an @Airflow.Loop class, whose gate it is",
          el,
        )
      }
    }
    roundEnv.getElementsAnnotatedWith(Airflow.Mapped::class.java).forEach { el ->
      if (el.getAnnotation(Airflow.Task.Sensor::class.java) != null || el.getAnnotation(Airflow.TaskHandler.Sensor::class.java) != null) {
        processingEnv.messager.printMessage(
          Diagnostic.Kind.ERROR,
          "@Airflow.Mapped on '${el.simpleName}', which is a sensor; a sensor cannot be mapped",
          el,
        )
        return@forEach
      }
      val beside =
        listOf(
          Airflow.Setup::class.java,
          Airflow.Teardown::class.java,
          Airflow.If::class.java,
          Airflow.Switch::class.java,
          Airflow.Until::class.java,
          Airflow.TaskHandler::class.java,
        )
      if (el.getAnnotation(Airflow.Task::class.java) == null || beside.any { el.getAnnotation(it) != null }) {
        processingEnv.messager.printMessage(
          Diagnostic.Kind.ERROR,
          "@Airflow.Mapped on method '${el.simpleName}' must sit beside @Airflow.Task; a setup, a teardown, a condition, " +
            "a switch, a loop gate and a task handler cannot be mapped",
          el,
        )
      }
    }
    roundEnv.getElementsAnnotatedWith(Airflow.OnKill::class.java).filterIsInstance<ExecutableElement>().forEach { el ->
      runCatching { checkKillHook(el) }.onFailure { e ->
        processingEnv.messager.printMessage(Diagnostic.Kind.ERROR, e.message ?: "Unknown error", el)
      }
    }
    callbackMethods(annotations, roundEnv).forEach { el ->
      runCatching { checkCallbackMethod(el) }.onFailure { e ->
        processingEnv.messager.printMessage(Diagnostic.Kind.ERROR, e.message ?: "Unknown error", el)
      }
    }
    val bindingNames = mutableSetOf<String>()
    roundEnv.getElementsAnnotatedWith(ProviderOperator::class.java).forEach { el ->
      with(processingEnv) {
        runCatching {
          require(el is TypeElement && el.kind == ElementKind.CLASS) { "@ProviderOperator must annotate a class" }
          val binding = buildOperatorBinding(el)
          val packageName = elementUtils.getPackageOf(el).qualifiedName.toString()
          require(bindingNames.add("$packageName.${binding.name}")) {
            "@ProviderOperator name '${binding.name}' is used by two classes in package $packageName, so the processor " +
              "would generate the binding twice; rename one"
          }
          JavaFile.builder(packageName, binding).build().writeTo(filer)
        }.onFailure { e -> messager.printMessage(Diagnostic.Kind.ERROR, e.message ?: "Unknown error", el) }
      }
    }
    (
      roundEnv.getElementsAnnotatedWith(Airflow.TaskHandler::class.java) +
        roundEnv.getElementsAnnotatedWith(Airflow.TaskHandler.Sensor::class.java)
    ).mapNotNull { it.enclosingElement as? TypeElement }
      .distinct()
      .forEach { el ->
        with(processingEnv) {
          runCatching {
            JavaFile
              .builder(elementUtils.getPackageOf(el).qualifiedName.toString(), buildHandlers(el))
              .build()
              .writeTo(filer)
          }.onFailure { e -> messager.printMessage(Diagnostic.Kind.ERROR, e.message ?: "Unknown error", el) }
        }
      }
    roundEnv.getElementsAnnotatedWith(Airflow.Dag::class.java).filterIsInstance<TypeElement>().forEach { el ->
      with(processingEnv) {
        runCatching {
          val packageName = elementUtils.getPackageOf(el).qualifiedName.toString()
          val scope = collectScope(el, emptyList(), emptyList())
          checkIds(scope)
          val builderName =
            ClassName.get(
              packageName,
              generatedBuilderName(packageName, el.simpleName.toString(), dagAnnotation(el).to).substringAfterLast('.'),
            )
          val depsName = ClassName.get(packageName, "${el.simpleName}Deps")
          val deps = findDeps(el, depsName)
          checkViewNames(scope)
          JavaFile
            .builder(packageName, buildBuilder(el, scope, deps, builderName))
            .build()
            .writeTo(filer)
          JavaFile.builder(packageName, buildDeps(el, scope, builderName, depsName)).build().writeTo(filer)
        }.onFailure { e ->
          messager.printMessage(
            Diagnostic.Kind.ERROR,
            e.message ?: "Unknown error",
            el,
          )
        }
      }
    }
    return true
  }

  /**
   * Generates the registrar for a class of [Airflow.TaskHandler] methods: one
   * [Task] implementation per handler, and a `registerInto` that binds each to
   * the Dag and task the annotation names.
   *
   * There is no Dag to build here — the Python Dag file owns it — so this is a
   * registrar rather than a builder.
   */
  private fun buildHandlers(el: TypeElement): TypeSpec {
    require(el.enclosingElement !is TypeElement || Modifier.STATIC in el.modifiers) {
      "Nested class '${el.simpleName}' holding @Airflow.TaskHandler methods must be static"
    }
    val registrar =
      TypeSpec
        .classBuilder(registrarName(ClassName.get(el).reflectionName()).substringAfterLast('.'))
        .addModifiers(Modifier.PUBLIC, Modifier.FINAL)
        .addJavadoc(
          "Registers {@link \$T}'s task handlers against the Dags the Python file owns.\n",
          ClassName.get(el),
        )
    val registerInto =
      MethodSpec
        .methodBuilder("registerInto")
        .addModifiers(Modifier.PUBLIC, Modifier.STATIC)
        .addParameter(BUNDLE_TYPE, "bundle")

    val names = mutableSetOf<String>()
    for (inner in el.enclosedElements) {
      if (inner !is ExecutableElement) continue
      val handler = inner.getAnnotation(Airflow.TaskHandler::class.java)
      val sensorHandler = inner.getAnnotation(Airflow.TaskHandler.Sensor::class.java)
      if (handler == null && sensorHandler == null) continue
      require(handler == null || sensorHandler == null) {
        "Method '${inner.simpleName}' carries @Airflow.TaskHandler and @Airflow.TaskHandler.Sensor; a task is declared by one of " +
          "them alone"
      }
      if (inner.isVarArgs) {
        throw IllegalArgumentException("Cannot create task from vararg function ${inner.simpleName}")
      }
      val spelling = if (sensorHandler != null) "@Airflow.TaskHandler.Sensor" else "@Airflow.TaskHandler"
      val dagId = handler?.dag ?: sensorHandler!!.dag
      require(dagId.isNotBlank()) {
        "$spelling on '${inner.simpleName}' must name the Dag the Python file declares"
      }
      val taskId = (handler?.task ?: sensorHandler!!.task).ifBlank { inner.simpleName.toString() }
      val decl =
        TaskDeclaration(
          inner,
          taskId,
          collectDataParams(inner),
          el,
          kind = if (sensorHandler != null) TaskKind.SENSOR else TaskKind.TASK,
          onKill = findKillHook(el, taskId),
        )
      if (sensorHandler != null) checkSensor(inner)
      require(names.add(inner.simpleName.toString())) {
        "Class ${el.simpleName} overloads task-handler method '${inner.simpleName}'; a method's name is " +
          "the name of its generated task class, so rename one and keep its task id with " +
          "@Airflow.TaskHandler(task = \"${decl.id}\")"
      }
      registrar.addType(buildTask(decl))
      registerInto.addStatement(
        $$"bundle.register($S, $S, $L.class)",
        dagId,
        decl.id,
        decl.className,
      )
    }
    return registrar.addMethod(registerInto.build()).build()
  }

  /**
   * Generates the binding of a `@ProviderOperator` class: a final class named by the annotation with a `builder()` that
   * has one method for each `@Airflow.Param` field, and a `build()` that returns the `OperatorTask`. What the generated file
   * could not compile is refused here, on the author's class or field.
   */
  private fun buildOperatorBinding(el: TypeElement): TypeSpec {
    val annotation = el.getAnnotation(ProviderOperator::class.java)
    val simpleName = el.simpleName.toString()
    require(Modifier.PUBLIC in el.modifiers && Modifier.ABSTRACT !in el.modifiers) {
      "@ProviderOperator class $simpleName must be public and concrete"
    }
    require(el.nestingKind == NestingKind.TOP_LEVEL || Modifier.STATIC in el.modifiers) {
      "@ProviderOperator class $simpleName must be public and concrete, and a nested class must be static"
    }
    val constructors = el.enclosedElements.filterIsInstance<ExecutableElement>().filter { it.kind == ElementKind.CONSTRUCTOR }
    require(constructors.isEmpty() || constructors.any { Modifier.PUBLIC in it.modifiers && it.parameters.isEmpty() }) {
      "@ProviderOperator class $simpleName needs a public no-argument constructor"
    }
    val result =
      with(processingEnv) { operatorResultType(el.asType()) }
        ?: throw IllegalArgumentException("@ProviderOperator class $simpleName must implement org.apache.airflow.sdk.provider.Operator")
    require(result.kind != TypeKind.TYPEVAR && result.kind != TypeKind.WILDCARD) {
      "@ProviderOperator class $simpleName leaves the result type of Operator open as $result; name a concrete type"
    }
    val name = annotation.name
    require(module(annotation.module)) { "@ProviderOperator on $simpleName needs a non-blank module" }
    require(name.isNotBlank()) { "@ProviderOperator on $simpleName needs a non-blank name" }
    require(OperatorNames.PYTHON_IDENTIFIER.matches(name)) {
      "@ProviderOperator name '$name' on $simpleName must be a Python class name: ASCII letters, digits and underscores, " +
        "not starting with a digit"
    }
    require(annotation.module.split('.').all { OperatorNames.PYTHON_IDENTIFIER.matches(it) }) {
      "@ProviderOperator module '${annotation.module}' on $simpleName must be a dotted Python module path of ASCII identifiers"
    }
    require(!SourceVersion.isKeyword(name)) {
      "@ProviderOperator name '$name' on $simpleName is a Java keyword, so the binding cannot be named so"
    }
    require(name != simpleName) {
      "@ProviderOperator name '$name' is also the class's simple name, so the processor cannot generate the binding; " +
        "rename the class, for example to '${name}Impl'"
    }
    val packageName =
      processingEnv.elementUtils
        .getPackageOf(el)
        .qualifiedName
        .toString()
    // The binding sits in the package of the class, so it hides every type of that name that the class names without
    // a package: java.lang's, an imported one, and the generated builder's own.
    require(name != "Builder" && processingEnv.elementUtils.getTypeElement("java.lang.$name") == null && name !in typeNamesUsedBy(el)) {
      "@ProviderOperator name '$name' is also the name of a type that $simpleName or the generated binding uses, which " +
        "the binding would hide in package $packageName; pick another name"
    }
    require(name !in identifiersOf(el)) {
      "@ProviderOperator name '$name' is also an identifier in the source of $simpleName, which the binding would hide in " +
        "package $packageName; pick another name"
    }
    val existing = processingEnv.elementUtils.getTypeElement(if (packageName.isEmpty()) name else "$packageName.$name")
    require(existing == null) {
      "@ProviderOperator name '$name' is already a class in package $packageName, so the binding cannot be generated; rename one"
    }

    val fields = parameterFields(el)
    val pythonNames = mutableMapOf<String, VariableElement>()
    for (field in fields) {
      require(Modifier.PUBLIC in field.modifiers && Modifier.STATIC !in field.modifiers && Modifier.FINAL !in field.modifiers) {
        "@Param field '${field.simpleName}' of ${(field.enclosingElement as TypeElement).simpleName} must be public, non-static and non-final"
      }
      require(field.simpleName.toString() !in FINAL_OBJECT_METHODS) {
        "@Param field '${field.simpleName}' of $simpleName has the name of a method of Object that the generated builder cannot declare; rename it"
      }
      val declared = field.getAnnotation(Airflow.Param::class.java).name
      val python = declared.ifEmpty { OperatorNames.snakeCase(field.simpleName.toString()) }
      require(OperatorNames.PYTHON_IDENTIFIER.matches(python)) {
        "@Param field '${field.simpleName}' of $simpleName has the Python name '$python', which is not a Python identifier"
      }
      pythonNames.put(python, field)?.let { first ->
        throw IllegalArgumentException(
          "@Param fields '${first.simpleName}' and '${field.simpleName}' of $simpleName both take the Python name '$python'",
        )
      }
    }
    val bindingName = ClassName.get(packageName, name)
    val resultName = TypeName.get(result).boxIfPossible()
    val taskType = ParameterizedTypeName.get(OPERATOR_TASK_TYPE, resultName)
    val builderType = bindingName.nestedClass("Builder")
    val delegateType = ParameterizedTypeName.get(ClassName.get(OperatorBuilder::class.java), resultName)
    val builder =
      TypeSpec
        .classBuilder("Builder")
        .addModifiers(Modifier.PUBLIC, Modifier.STATIC, Modifier.FINAL)
        .addField(
          com.squareup.javapoet.FieldSpec
            .builder(delegateType, "delegate", Modifier.PRIVATE, Modifier.FINAL)
            .initializer($$"$T.of($T.class, $S)", ClassName.get(OperatorBuilder::class.java), ClassName.get(el), name)
            .build(),
        )
    for (field in fields) {
      val fieldName = field.simpleName.toString()
      val type = TypeName.get(processingEnv.typeUtils.asMemberOf(el.asType() as DeclaredType, field))
      val memberType = processingEnv.typeUtils.asMemberOf(el.asType() as DeclaredType, field)
      require(!containsTypeVariable(memberType)) {
        "@Param field '$fieldName' of $simpleName has a type with a type variable, so the generated builder cannot name it"
      }
      inaccessibleType(memberType, packageName)?.let { hidden ->
        throw IllegalArgumentException(
          "@Param field '$fieldName' of $simpleName has the type $hidden, which the generated binding in package " +
            "$packageName cannot name; make the type public, or use another type",
        )
      }
      require(
        !field.getAnnotation(Airflow.Param::class.java).templated ||
          !(memberType is DeclaredType && (memberType.asElement() as TypeElement).qualifiedName.contentEquals(ARG_TYPE.canonicalName())),
      ) {
        "@Param field '$fieldName' of $simpleName is templated and has the type Arg, so its builder methods would clash; " +
          "name the type of the value it holds"
      }
      builder.addMethod(
        MethodSpec
          .methodBuilder(fieldName)
          .addModifiers(Modifier.PUBLIC)
          .returns(builderType)
          .addParameter(type, "value")
          .addStatement($$"delegate.literal($S, value)", fieldName)
          .addStatement("return this")
          .build(),
      )
      if (field.getAnnotation(Airflow.Param::class.java).templated) {
        builder.addMethod(
          MethodSpec
            .methodBuilder(fieldName)
            .addModifiers(Modifier.PUBLIC)
            .returns(builderType)
            .addParameter(ParameterizedTypeName.get(ARG_TYPE, WildcardTypeName.subtypeOf(type.boxIfPossible())), "value")
            .addStatement($$"delegate.resultOf($S, value)", fieldName)
            .addStatement("return this")
            .build(),
        )
      }
    }
    builder.addMethod(
      MethodSpec
        .methodBuilder("build")
        .addModifiers(Modifier.PUBLIC)
        .returns(taskType)
        .addStatement("return delegate.build()")
        .build(),
    )
    return TypeSpec
      .classBuilder(name)
      .addModifiers(Modifier.PUBLIC, Modifier.FINAL)
      // The operator class or the type of a field can be deprecated, and -Werror fails the build on a warning in this file.
      .addAnnotation(
        com.squareup.javapoet.AnnotationSpec
          .builder(SuppressWarnings::class.java)
          .addMember("value", $$"$S", "deprecation")
          .build(),
      ).addJavadoc("The binding of {@link \$T}: sets its arguments and builds the task that runs it.\n", ClassName.get(el))
      .addField(
        com.squareup.javapoet.FieldSpec
          .builder(String::class.java, "MODULE", Modifier.PUBLIC, Modifier.STATIC, Modifier.FINAL)
          .initializer($$"$S", annotation.module)
          .build(),
      ).addField(
        com.squareup.javapoet.FieldSpec
          .builder(String::class.java, "DESCRIPTION", Modifier.PUBLIC, Modifier.STATIC, Modifier.FINAL)
          .initializer($$"$S", annotation.description)
          .build(),
      ).addField(
        com.squareup.javapoet.FieldSpec
          .builder(TypeName.BOOLEAN, "CAN_SKIP_DOWNSTREAM", Modifier.PUBLIC, Modifier.STATIC, Modifier.FINAL)
          .initializer($$"$L", annotation.canSkipDownstream)
          .build(),
      ).addMethod(MethodSpec.constructorBuilder().addModifiers(Modifier.PRIVATE).build())
      .addMethod(
        MethodSpec
          .methodBuilder("builder")
          .addModifiers(Modifier.PUBLIC, Modifier.STATIC)
          .returns(builderType)
          .addStatement($$"return new $T()", builderType)
          .build(),
      ).addType(builder.build())
      .build()
  }

  private fun module(text: String) = text.isNotBlank()

  /**
   * Every identifier in the source of the class [el], which names a type or anything else the class's code reads. The binding sits in
   * the package of the class, so a type it hides would change what such a name means. Empty when the compiler gives no source,
   * where only the types of the signatures are checked.
   */
  private fun identifiersOf(el: TypeElement): Set<String> =
    try {
      val trees =
        com.sun.source.util.Trees
          .instance(processingEnv)
      val path = trees.getPath(el)
      val names = mutableSetOf<String>()
      object : com.sun.source.util.TreePathScanner<Unit, Unit>() {
        override fun visitIdentifier(
          node: com.sun.source.tree.IdentifierTree,
          p: Unit,
        ) {
          names += node.name.toString()
        }
      }.scan(path, Unit)
      names
    } catch (e: IllegalArgumentException) {
      emptySet()
    } catch (e: NullPointerException) {
      emptySet()
    }

  /** The first type in [type], or among its type arguments, that code in [packageName] cannot name, or null. */
  private fun inaccessibleType(
    type: TypeMirror,
    packageName: String,
  ): String? =
    when (type) {
      is DeclaredType -> {
        val element = type.asElement() as TypeElement
        val samePackage =
          processingEnv.elementUtils
            .getPackageOf(element)
            .qualifiedName
            .contentEquals(packageName)
        val hidden =
          Modifier.PRIVATE in element.modifiers ||
            (Modifier.PUBLIC !in element.modifiers && !samePackage) ||
            (element.enclosingElement as? TypeElement)?.let { Modifier.PRIVATE in it.modifiers } == true
        if (hidden) element.qualifiedName.toString() else type.typeArguments.firstNotNullOfOrNull { inaccessibleType(it, packageName) }
      }
      is javax.lang.model.type.ArrayType -> inaccessibleType(type.componentType, packageName)
      is WildcardType -> listOfNotNull(type.extendsBound, type.superBound).firstNotNullOfOrNull { inaccessibleType(it, packageName) }
      else -> null
    }

  /** The simple names of the types in the signatures of [el]: its supertypes, its fields, and the parameters and results of its methods. */
  private fun typeNamesUsedBy(el: TypeElement): Set<String> {
    val names = mutableSetOf<String>()

    fun collect(type: TypeMirror) {
      when (type) {
        is DeclaredType -> {
          names += type.asElement().simpleName.toString()
          type.typeArguments.forEach { collect(it) }
        }
        is javax.lang.model.type.ArrayType -> collect(type.componentType)
        is WildcardType -> listOfNotNull(type.extendsBound, type.superBound).forEach { collect(it) }
        else -> Unit
      }
    }
    generateSequence(el) { (it.superclass as? DeclaredType)?.asElement() as? TypeElement }.forEach { cls ->
      collect(cls.asType())
      cls.interfaces.forEach { collect(it) }
      collect(cls.superclass)
      cls.enclosedElements.forEach { member ->
        when (member) {
          is VariableElement -> collect(member.asType())
          is ExecutableElement -> {
            collect(member.returnType)
            member.parameters.forEach { collect(it.asType()) }
          }
        }
      }
    }
    return names
  }

  /** The `@Airflow.Param` fields of [el] and its superclasses, the superclasses' first, as the runtime lists them. */
  private fun parameterFields(el: TypeElement): List<VariableElement> {
    val chain = generateSequence(el) { (it.superclass as? DeclaredType)?.asElement() as? TypeElement }.toList().reversed()
    return chain.flatMap { cls ->
      cls.enclosedElements.filterIsInstance<VariableElement>().filter { it.getAnnotation(Airflow.Param::class.java) != null }
    }
  }

  /** The `R` that [type] gives `Operator<R>`, as javac sees it from [type], or null when it is not an `Operator`. */
  private fun ProcessingEnvironment.operatorResultType(type: TypeMirror): TypeMirror? {
    if (type is DeclaredType && (type.asElement() as TypeElement).qualifiedName.contentEquals(OPERATOR_TYPE.canonicalName())) {
      return type.typeArguments.singleOrNull()
    }
    return typeUtils.directSupertypes(type).firstNotNullOfOrNull { operatorResultType(it) }
  }

  private fun containsTypeVariable(type: TypeMirror): Boolean =
    when (type) {
      is javax.lang.model.type.TypeVariable -> true
      is DeclaredType -> type.typeArguments.any { containsTypeVariable(it) }
      is javax.lang.model.type.ArrayType -> containsTypeVariable(type.componentType)
      is WildcardType -> listOfNotNull(type.extendsBound, type.superBound).any { containsTypeVariable(it) }
      else -> false
    }

  /**
   * Why [el], a method marked [Airflow.Schedule], cannot be called from the generated builder, or null when it can.
   * The error is reported on the method, so it does not surface as a compile error in the generated file.
   */
  private fun scheduleProblem(el: Element): String? {
    val method = el as ExecutableElement
    val owner = method.enclosingElement as TypeElement
    if (owner.getAnnotation(Airflow.Dag::class.java) == null) {
      return "@Airflow.Schedule method '${method.simpleName}' must be in an @Airflow.Dag class"
    }
    // A schedule method runs when the Dag is built and returns the timetable, so it is no task: the task annotation beside
    // it would generate a task for the method and a call of it from the builder, which does not compile or runs it twice.
    declaredTaskAnnotation(method)?.let {
      return "@Airflow.Schedule method '${method.simpleName}' of ${owner.simpleName} also carries $it, which declares a task; " +
        "a schedule method only returns the Dag's timetable, so move the task to another method"
    }
    val reasons = mutableListOf<String>()
    if (Modifier.STATIC !in method.modifiers) reasons += "it is not static"
    if (Modifier.PRIVATE in method.modifiers) reasons += "it is private"
    if (method.parameters.isNotEmpty()) reasons += "it takes arguments"
    // A type variable that only a throws clause names is inferred as unchecked at the call, so it compiles.
    val thrownVariables =
      method.thrownTypes
        .filter { it.kind == TypeKind.TYPEVAR }
        .map { it.toString() }
        .toSet()
    if (method.typeParameters.any { it.simpleName.toString() !in thrownVariables }) reasons += "it is generic"
    val checked = method.thrownTypes.filter { it.kind != TypeKind.TYPEVAR }.filterNot { isUnchecked(it) }
    if (checked.isNotEmpty()) reasons += "it declares a checked exception: ${checked.joinToString()}"
    method.thrownTypes
      .filter { it.kind == TypeKind.TYPEVAR }
      .mapNotNull { checkedInference(it as TypeVariable) }
      .forEach { reasons += "it declares a checked exception: $it" }
    if (method.returnType.toString() != TIMETABLE_TYPE_NAME) reasons += "it returns ${method.returnType}"
    if (reasons.isNotEmpty()) {
      return "@Airflow.Schedule method '${method.simpleName}' of ${owner.simpleName} must be static, take no arguments and " +
        "return $TIMETABLE_TYPE_NAME; ${reasons.joinToString(", ")}"
    }
    if (scheduleMethods(owner).size > 1) return "${owner.simpleName} has more than one @Airflow.Schedule method"
    return null
  }

  /**
   * What javac infers for a type variable that only a throws clause names, when that is a checked exception, as a
   * description of the variable; otherwise null. javac infers `RuntimeException` when that satisfies every bound
   * (`Object`, `Throwable`, `Exception`, `Serializable`), which compiles, and the bound itself otherwise, so
   * `<E extends IOException>` does not.
   */
  private fun checkedInference(variable: TypeVariable): String? {
    val bounds = boundsOf(variable)
    val runtime = processingEnv.elementUtils.getTypeElement(RuntimeException::class.java.canonicalName).asType()
    if (bounds.all { processingEnv.typeUtils.isAssignable(runtime, it) } || bounds.any { isUnchecked(it) }) return null
    return "$variable is inferred as ${bounds.joinToString(" & ")}"
  }

  private fun boundsOf(type: TypeMirror): List<TypeMirror> =
    when (type) {
      is TypeVariable -> boundsOf(type.upperBound)
      is IntersectionType -> type.bounds.flatMap { boundsOf(it) }
      else -> listOf(type)
    }

  private fun scheduleMethods(owner: TypeElement): List<ExecutableElement> =
    owner.enclosedElements.filterIsInstance<ExecutableElement>().filter { it.getAnnotation(Airflow.Schedule::class.java) != null }

  /** The method that gives the Dag [el] its timetable, or null when it has none. */
  private fun scheduleMethod(
    el: TypeElement,
    setsAttribute: Boolean,
  ): ExecutableElement? {
    val methods = scheduleMethods(el)
    if (methods.isEmpty()) return null
    require(!setsAttribute) { "${el.simpleName} sets both @Airflow.Dag(schedule) and an @Airflow.Schedule method; set one" }
    require(methods.size == 1) { "${el.simpleName} has more than one @Airflow.Schedule method" }
    return methods.single().takeIf { scheduleProblem(it) == null }
  }

  private fun dagAnnotation(el: TypeElement): Airflow.Dag = el.getAnnotation(Airflow.Dag::class.java)!!

  private fun buildBuilder(
    el: TypeElement,
    scope: Scope,
    deps: TypeElement,
    builderName: ClassName,
  ): TypeSpec {
    val declarations = scope.allTasks()
    val ann = dagAnnotation(el)

    val builderClass =
      TypeSpec
        .classBuilder(builderName)
        .addModifiers(Modifier.PUBLIC, Modifier.FINAL)

    val buildMethod =
      MethodSpec
        .methodBuilder("build")
        .addModifiers(Modifier.PUBLIC, Modifier.STATIC)
        .returns(DAG_DEF_TYPE)
        .addStatement(
          $$"var dag = $T.declaredBy(new $T($S), $T.class)",
          DAG_SOURCE_TYPE,
          DAG_DEF_TYPE,
          ann.id.ifBlank { el.simpleName },
          ClassName.get(el),
        )
    val explicit = explicitConfig(el, DAG_ANNOTATION, DAG_STRUCTURAL_ATTRIBUTES, SchemaFields.DAG)
    explicit.forEach { (key, value) ->
      buildMethod.addStatement($$"dag.config($S, $L)", key, value)
    }
    scheduleMethod(el, explicit.any { it.first == "schedule" })?.let { method ->
      buildMethod.addStatement($$"dag.schedule($T.$L())", ClassName.get(el), method.simpleName.toString())
    }
    callbackCalls(el, "", emptySet()).forEach { (kind, lambda) -> buildMethod.addStatement($$"dag.$L($L)", kind.method, lambda) }
    val taskIds = CodeBlock.join(declarations.map { CodeBlock.of($$"$S", it.id) }, ", ")
    val groupIds = CodeBlock.join(scope.allGroups().map { CodeBlock.of($$"$S", it.fullId) }, ", ")
    val loops = scope.allGroups().filter { it.maxIterations != null }
    if (loops.isEmpty()) {
      buildMethod.addStatement(
        $$"return $T.record(dag, $T.of($L), $T.of($L), new $T()::depends)",
        REFS_TYPE,
        LIST_TYPE,
        taskIds,
        LIST_TYPE,
        groupIds,
        ClassName.get(deps),
      )
    } else {
      val entries = CodeBlock.join(loops.map { CodeBlock.of($$"$T.entry($S, $L)", MAP_TYPE, it.fullId, it.maxIterations) }, ", ")
      buildMethod.addStatement(
        $$"return $T.record(dag, $T.of($L), $T.of($L), $T.ofEntries($L), new $T()::depends)",
        REFS_TYPE,
        LIST_TYPE,
        taskIds,
        LIST_TYPE,
        groupIds,
        MAP_TYPE,
        entries,
        ClassName.get(deps),
      )
    }
    builderClass.addMethod(buildMethod.build())

    declarations.filterNot { it.kind.runsAtBuild }.forEach { builderClass.addType(buildTask(it)) }
    return builderClass.build()
  }

  /**
   * Generates the Dag's wiring view: one default method per task, with the
   * injected arguments stripped, each data argument lifted to [Arg] and the
   * return lifted to [TaskRef].
   *
   * It is an interface so the `@Airflow.Deps` class can *implement* it and
   * keep its own `extends` free, and so the Dag class's real task methods --
   * which differ only in their injected arguments -- do not clash with it.
   */
  private fun buildDeps(
    el: TypeElement,
    scope: Scope,
    builderName: ClassName,
    depsName: ClassName,
  ): TypeSpec {
    val view =
      TypeSpec
        .interfaceBuilder(depsName)
        .addModifiers(Modifier.PUBLIC)
        .addSuperinterface(DEPS_TYPE)
        .addJavadoc(
          "Wiring view of {@link \$T}'s task methods, for declaring its task graph.\n\n" +
            "<p>Calling one registers its task with the Dag being built; passing the handle it\n" +
            "returned into another call feeds the upstream's output into that task's parameter\n" +
            "and wires the data edge. {@code before} and {@code after} wire an ordering-only edge.\n" +
            "<p>A task group is reached by calling it, and stands at either end of an edge:\n" +
            "{@code staging().stage(rows)} and {@code extract().before(staging())}.\n",
          ClassName.get(el),
        )
    val loopResults =
      scope.allTasks().filter { it.inLoop && !it.mapped }.mapNotNull { loopResult(it) }
    dagHasMappedTask = scope.allTasks().any { it.mapped }
    addScope(view, scope, builderName, depsName, loopResults)
    return view.build()
  }

  /**
   * What a loop body task pushes for each iteration, which a later task can read as a sequence; null for one that pushes nothing: a
   * `void` task, and a sensor that is done with no value, which is a `boolean` one or one of `PokeResult<Void>`.
   */
  private fun loopResult(decl: TaskDeclaration): TypeMirror? =
    when (decl.kind) {
      TaskKind.TASK -> boxResult(decl.method.returnType)
      TaskKind.SENSOR ->
        (decl.method.returnType as? DeclaredType)
          ?.typeArguments
          ?.singleOrNull()
          ?.takeUnless { processingEnv.typeUtils.isSameType(it, processingEnv.elementUtils.getTypeElement("java.lang.Void").asType()) }
      else -> null
    }

  /** Whether the Dag being generated has an `@Airflow.Mapped` task, which is when a whole output can reach a parameter. */
  private var dagHasMappedTask = false

  /** Adds one scope's task methods, and a nested interface plus accessor per group it holds. */
  private fun addScope(
    view: TypeSpec.Builder,
    scope: Scope,
    builderName: ClassName,
    viewName: ClassName,
    loopResults: List<TypeMirror>,
    inGroup: Boolean = false,
  ) {
    scope.tasks.forEach { decl -> viewMethods(decl, builderName, inGroup, loopResults).forEach(view::addMethod) }
    for (group in scope.groups) {
      val nested = viewName.nestedClass(group.element.simpleName.toString())
      view.addMethod(
        MethodSpec
          .methodBuilder(group.accessor)
          .addModifiers(Modifier.PUBLIC, Modifier.DEFAULT)
          .returns(nested)
          .addJavadoc("The task group {@code \$L}, and everything declared in it.\n", group.fullId)
          .addStatement($$"return new $T() {}", nested)
          .build(),
      )
      val groupView =
        TypeSpec
          .interfaceBuilder(nested)
          .addModifiers(Modifier.PUBLIC, Modifier.STATIC)
          .addSuperinterface(GROUP_TYPE)
          .addJavadoc("Wiring view of the task group {@code \$L}.\n", group.fullId)
          .addMethod(
            MethodSpec
              .methodBuilder("groupId")
              .addAnnotation(Override::class.java)
              .addModifiers(Modifier.PUBLIC, Modifier.DEFAULT)
              .returns(String::class.java)
              .addStatement($$"return $S", group.fullId)
              .build(),
          )
      addScope(groupView, group.scope, builderName, nested, loopResults, inGroup = true)
      view.addType(groupView.build())
    }
  }

  /**
   * One task's methods on the wiring view: injected arguments stripped, inputs lifted to [Arg]. A task
   * with an [XComSequence] parameter gets a second method, which takes a loop body task's
   * [LoopTaskRef] there, so javac checks whichever reading the wiring declares. The second method is
   * generated only for a parameter that some loop body task of the Dag, returning one of
   * [loopResults], can feed, so the pair does not multiply where no loop task could be read.
   */
  private fun viewMethods(
    decl: TaskDeclaration,
    builderName: ClassName,
    inGroup: Boolean,
    loopResults: List<TypeMirror>,
  ): List<MethodSpec> {
    val sequences =
      decl.dataParams.filter { param ->
        with(processingEnv) { isSequence(param.type) } && loopResults.any { canFeedSequence(it, param.type) }
      }
    if (decl.mapped) return listOf(viewMethod(decl, builderName, inGroup) { mapInType(it.type) })
    val asArgs = viewMethod(decl, builderName, inGroup) { inType(it.type) }
    if (sequences.isEmpty()) return listOf(asArgs)
    val asLoopRefs =
      viewMethod(decl, builderName, inGroup) { param ->
        if (param in sequences) {
          ParameterizedTypeName.get(LOOP_TASK_REF_TYPE, WildcardTypeName.subtypeOf(getSequenceElement(param.type)))
        } else {
          inType(param.type)
        }
      }
    return listOf(asArgs, asLoopRefs)
  }

  private fun viewMethod(
    decl: TaskDeclaration,
    builderName: ClassName,
    inGroup: Boolean,
    paramType: (DataParam) -> TypeName,
  ): MethodSpec {
    // A sensor's handle is what the sensor pushes, which is the value of its PokeResult, and Void for a boolean.
    val returned = if (decl.kind == TaskKind.SENSOR) sensorResult(decl.method) else TypeName.get(decl.method.returnType).boxIfPossible()
    val method =
      MethodSpec
        .methodBuilder(decl.method.simpleName.toString())
        .addModifiers(Modifier.PUBLIC, Modifier.DEFAULT)
        .returns(
          when {
            decl.kind.refType != null -> decl.kind.refType
            decl.mapped -> ParameterizedTypeName.get(MAPPED_TASK_REF_TYPE, returned)
            decl.kind == TaskKind.OPERATOR -> ParameterizedTypeName.get(TASK_HANDLE_TYPE, operatorResult(decl.method.returnType))
            decl.kind == TaskKind.TRIGGER || decl.kind == TaskKind.UNTIL -> ParameterizedTypeName.get(TASK_HANDLE_TYPE, VOID_TYPE)
            decl.inLoop -> ParameterizedTypeName.get(LOOP_TASK_REF_TYPE, returned)
            else -> ParameterizedTypeName.get(TASK_HANDLE_TYPE, returned)
          },
        )
    decl.dataParams.forEach { method.addParameter(paramType(it), it.name) }
    val def = taskDefCode(decl, CodeBlock.of($$"$T.$L", builderName, decl.className))
    // The view knows the group it belongs to, so the recorder is told where
    // the task goes instead of deriving it from the task's ID.
    val group = if (inGroup) CodeBlock.of("groupId()") else CodeBlock.of($$"$S", "")
    val loopTask = (decl.kind == TaskKind.TASK || decl.kind == TaskKind.SENSOR) && decl.inLoop
    val wrap = { call: CodeBlock ->
      when {
        decl.kind.refType != null -> CodeBlock.of($$"$T.of($L)", decl.kind.refType, call)
        loopTask -> CodeBlock.of($$"$T.of($L)", LOOP_TASK_REF_TYPE, call)
        else -> call
      }
    }
    if (decl.mapped) {
      // The parameter names ride along so the serialized Dag can name each parameter, in the order the method declares them.
      method.addStatement(
        $$"return $T.callMapped($L, $L, $T.of($L), $L)",
        REFS_TYPE,
        group,
        def,
        LIST_TYPE,
        CodeBlock.join(decl.dataParams.map { CodeBlock.of($$"$S", it.name) }, ", "),
        decl.dataParams.joinToString { it.name },
      )
    } else if (decl.kind == TaskKind.UNTIL) {
      method.addStatement(
        $$"return $T.gate($L, $L, $T.of($L)$L)",
        REFS_TYPE,
        group,
        def,
        LIST_TYPE,
        CodeBlock.join(decl.dataParams.map { CodeBlock.of($$"$S", it.name) }, ", "),
        decl.dataParams.joinToString("") { ", ${it.name}" },
      )
    } else if (decl.dataParams.isEmpty()) {
      // A loop body task's handle is wrapped, so the call names the type javac would infer from the return.
      val node =
        if (loopTask) {
          CodeBlock.of($$"$T.<$T>node($L, $L)", REFS_TYPE, returned, group, def)
        } else {
          CodeBlock.of($$"$T.node($L, $L)", REFS_TYPE, group, def)
        }
      method.addStatement($$"return $L", wrap(node))
    } else {
      // The parameter names ride along so the serialized Dag can name each
      // argument, as the binding spec ADR-0007 defines requires.
      val callee = if (loopTask) CodeBlock.of($$"$T.<$T>call", REFS_TYPE, returned) else CodeBlock.of($$"$T.call", REFS_TYPE)
      method.addStatement(
        $$"return $L",
        wrap(
          CodeBlock.of(
            $$"$L($L, $L, $T.of($L), $L)",
            callee,
            group,
            def,
            LIST_TYPE,
            CodeBlock.join(decl.dataParams.map { CodeBlock.of($$"$S", it.name) }, ", "),
            decl.dataParams.joinToString { it.name },
          ),
        ),
      )
    }
    return method.build()
  }

  /**
   * Emits `new TaskDef(id, <classRef>.class)` with the explicitly-written
   * `@Airflow.Task` attributes lowered into chained `.config` calls.
   */
  private fun taskDefCode(
    decl: TaskDeclaration,
    classRef: CodeBlock,
  ): CodeBlock {
    val taskDef =
      CodeBlock
        .builder()
        .apply {
          if (decl.kind.runsAtBuild && decl.role != null) {
            add(
              $$"$T.$L($S, new $T().$L())",
              TASK_DEF_TYPE,
              decl.role.factory,
              decl.id,
              ClassName.get(decl.owner),
              decl.method.simpleName,
            )
          } else if (decl.kind.runsAtBuild) {
            add($$"new $T($S, new $T().$L())", TASK_DEF_TYPE, decl.id, ClassName.get(decl.owner), decl.method.simpleName)
          } else if (decl.kind == TaskKind.SETUP || decl.kind == TaskKind.TEARDOWN) {
            add($$"$T.$L($S, $L.class)", TASK_DEF_TYPE, decl.kind.factory, decl.id, classRef)
          } else if (decl.kind == TaskKind.SENSOR) {
            add($$"$T.sensor($S, $L.class)", TASK_DEF_TYPE, decl.id, classRef)
          } else {
            add($$"new $T($S, $L.class)", TASK_DEF_TYPE, decl.id, classRef)
          }
        }
    // A teardown also takes on_failure_fail_dagrun, which the generated task table leaves out. A
    // trigger declared as a setup or teardown reads the settings of the annotation it carries.
    val declared = decl.role ?: decl.kind
    val table =
      if (declared == TaskKind.TEARDOWN) {
        SchemaFields.TASK + (SchemaFields.ON_FAILURE_FAIL_DAGRUN.key to SchemaFields.ON_FAILURE_FAIL_DAGRUN)
      } else {
        SchemaFields.TASK
      }
    // A sensor's own settings are not schema keys: Python serializes none of them, and the generated class says them in settings().
    val structural = if (decl.kind == TaskKind.SENSOR) TASK_STRUCTURAL_ATTRIBUTES + SENSOR_ATTRIBUTES else TASK_STRUCTURAL_ATTRIBUTES
    // A task that runs at build may be an operator that Python implements, which refuses these settings when the Dag is
    // built. The refusal names the annotation the author wrote, and not the method called here.
    explicitConfig(decl.method, declared.annotation, structural, table).forEach { (key, value) ->
      if (decl.kind.runsAtBuild && key in PYTHON_REFUSED_SETTINGS) {
        taskDef.add($$".viaAnnotation($S)", "${declared.spelling}(${table.getValue(key).attribute})")
      }
      taskDef.add($$".config($S, $L)", key, value)
    }
    callbackCalls(decl.owner, decl.localId, decl.dataParams.mapTo(mutableSetOf()) { it.name }).forEach { (kind, lambda) ->
      if (decl.kind.runsAtBuild) taskDef.add($$".viaAnnotation($S)", kind.spelling)
      taskDef.add($$".$L($L)", kind.method, lambda)
    }
    var code = taskDef.build()
    val sequences = decl.dataParams.filter { with(processingEnv) { isSequence(it.type) } }
    if (sequences.isNotEmpty()) {
      code =
        CodeBlock.of(
          $$"$T.readsSequences($L, $T.of($L))",
          REFS_TYPE,
          code,
          LIST_TYPE,
          CodeBlock.join(sequences.map { CodeBlock.of($$"$S", it.name) }, ", "),
        )
    }
    if (decl.mapped) {
      val primitives =
        decl.dataParams
          .filter { it.type.kind.isPrimitive }
          .map { CodeBlock.of($$"$T.entry($S, $S)", MAP_TYPE, it.name, it.type.toString()) }
      val returnsPrimitive = decl.method.returnType.let { it.kind.isPrimitive || it.kind == TypeKind.VOID }
      code =
        CodeBlock.of(
          $$"$T.mappedTypes($L, $S, $L, $L)",
          REFS_TYPE,
          code,
          getRawTypeName(decl.method.returnType).toString().substringAfterLast('.'),
          returnsPrimitive,
          // Map.of takes ten pairs at most, and a method may have more primitive parameters.
          if (primitives.isEmpty()) {
            CodeBlock.of($$"$T.of()", MAP_TYPE)
          } else {
            CodeBlock.of($$"$T.ofEntries($L)", MAP_TYPE, CodeBlock.join(primitives, ", "))
          },
        )
    }
    val lookalikes =
      decl.dataParams.filter { with(processingEnv) { !isSequence(it.type) && !it.isTaskInput && sequenceLookalike(it.type) } }
    if (dagHasMappedTask && !decl.kind.runsAtBuild && lookalikes.isNotEmpty()) {
      code =
        CodeBlock.of(
          $$"$T.sequenceLookalikes($L, $L)",
          REFS_TYPE,
          code,
          CodeBlock.join(
            lookalikes.flatMap {
              listOf(
                CodeBlock.of($$"$S", it.name),
                CodeBlock.of($$"$S", it.type.toString().substringBefore(" ")),
                CodeBlock.of(
                  $$"$S",
                  (it.type as? DeclaredType)
                    ?.typeArguments
                    ?.singleOrNull()
                    ?.toString()
                    ?.substringAfterLast('.') ?: "",
                ),
              )
            },
            ", ",
          ),
        )
    }
    // Registration checks a Loop<T> against what the loop's terminal task returns.
    if (decl.inLoop && !decl.kind.runsAtBuild) {
      val loopParam = decl.method.parameters.firstOrNull { with(processingEnv) { isLoop(it.asType()) } }
      val loopValue =
        loopParam?.let { getLoopValueType(it.asType()) }?.let { CodeBlock.of($$"$T.class", getRawTypeName(it)) } ?: CodeBlock.of("null")
      code =
        CodeBlock.of(
          $$"$T.loopTypes($L, $T.class, $L)",
          REFS_TYPE,
          code,
          if (decl.kind ==
            TaskKind.SENSOR
          ) {
            sensorResult(decl.method).let { if (it is ParameterizedTypeName) it.rawType else it }
          } else {
            getRawTypeName(decl.method.returnType)
          },
          loopValue,
        )
    }
    return code
  }

  /** The `R` of an `OperatorTask<R>` return type, boxed; `Object` for a raw one. */
  private fun operatorResult(returned: TypeMirror): TypeName =
    ((returned as? DeclaredType)?.typeArguments?.singleOrNull()?.takeIf { it.kind != TypeKind.WILDCARD })
      ?.let { TypeName.get(it).boxIfPossible() } ?: TypeName.OBJECT

  /** [type], boxed, or null for `void`, whose task has no result to read. */
  private fun boxResult(type: TypeMirror): TypeMirror? =
    when {
      type.kind == TypeKind.VOID -> null
      type.kind.isPrimitive -> processingEnv.typeUtils.boxedClass(type as PrimitiveType).asType()
      else -> type
    }

  /** Whether a loop task returning [result] can feed [sequence], an `XComSequence<E>` parameter. */
  private fun canFeedSequence(
    result: TypeMirror,
    sequence: TypeMirror,
  ): Boolean {
    val element = (sequence as? DeclaredType)?.typeArguments?.singleOrNull() ?: return true
    if (element.kind == TypeKind.WILDCARD) return true
    return processingEnv.typeUtils.isAssignable(result, element)
  }

  /** The class of [type] without its type arguments, boxed, as a `.class` literal names it. */
  private fun getRawTypeName(type: TypeMirror): TypeName =
    if (type.kind == TypeKind.VOID) VOID_TYPE else TypeName.get(processingEnv.typeUtils.erasure(type)).boxIfPossible()

  /** What a mapped task's parameter takes: an [Arg] as an unmapped task's does, or a source to run once for each element of. */
  private fun mapInType(paramType: TypeMirror): TypeName =
    ParameterizedTypeName.get(MAP_INPUT_TYPE, WildcardTypeName.subtypeOf(TypeName.get(paramType).boxIfPossible()))

  /** Whether javac lets a mapped task's whole output, an `XComSequence`, reach a parameter of [type] that is not one. */
  private fun sequenceLookalike(type: TypeMirror): Boolean {
    val sequence = processingEnv.typeUtils.erasure(processingEnv.elementUtils.getTypeElement(XCOM_SEQUENCE_TYPE.canonicalName()).asType())
    return processingEnv.typeUtils.isAssignable(sequence, processingEnv.typeUtils.erasure(type))
  }

  /**
   * Maps a data parameter's declared type to its wiring-view input type,
   * `Arg<? extends T>` of the boxed type. A numeric parameter therefore takes
   * only its own type, so javac rejects wiring that could lose a value, such
   * as a `double` upstream into a `long` parameter. An `Object` parameter
   * takes any upstream, including a `void` task's handle, whose value is null.
   */
  private fun inType(paramType: TypeMirror): TypeName =
    ParameterizedTypeName.get(ARG_TYPE, WildcardTypeName.subtypeOf(TypeName.get(paramType).boxIfPossible()))

  /** The Dag's tasks and task groups, read from the class tree the author wrote. */
  private fun collectScope(
    el: TypeElement,
    path: List<String>,
    classPath: List<String>,
    inLoop: Boolean = false,
  ): Scope {
    val tasks = mutableListOf<TaskDeclaration>()
    for (inner in el.enclosedElements) {
      if (inner !is ExecutableElement) continue
      val declared =
        TaskKind.declaring.filter { kind -> inner.annotationMirrors.any { it.names(kind.annotation) } }
      if (declared.isEmpty()) continue
      val declaredKind =
        declared.singleOrNull()
          ?: throw IllegalArgumentException(
            "Method '${inner.simpleName}' carries ${declared.joinToString { it.spelling }}; a task is " +
              "declared by one of them alone",
          )
      // A task, setup or teardown method that hands back a TriggerDagRun declares what to trigger
      // rather than a body to run, so it is read when the Dag is built. A setup or teardown keeps
      // its role, as Python's as_setup and as_teardown give one to a TriggerDagRunOperator.
      val role = declaredKind.takeIf { it == TaskKind.SETUP || it == TaskKind.TEARDOWN }
      val triggers =
        (declaredKind == TaskKind.TASK || role != null) && with(processingEnv) { isType(inner.returnType, TRIGGER_TYPE) }
      val operates =
        (declaredKind == TaskKind.TASK || role != null) && with(processingEnv) { isErasure(inner.returnType, OPERATOR_TASK_TYPE) }
      val kind =
        when {
          triggers -> TaskKind.TRIGGER
          operates -> TaskKind.OPERATOR
          else -> declaredKind
        }
      require(kind != TaskKind.UNTIL || el.getAnnotation(Airflow.Loop::class.java) != null) {
        "@Airflow.Until method '${inner.simpleName}' must be declared directly in an @Airflow.Loop class, whose gate it is"
      }
      require(kind != TaskKind.UNTIL || tasks.none { it.kind == TaskKind.UNTIL }) {
        "Loop class ${el.simpleName} declares more than one @Airflow.Until method; a loop has one gate"
      }
      require(inLoop || inner.parameters.none { with(processingEnv) { isLoop(it.asType()) } }) {
        "Task method '${inner.simpleName}' declares a Loop parameter, but it is not in an @Airflow.Loop class"
      }
      val annotated = declaredId(inner, declaredKind)
      if (inner.isVarArgs) throw IllegalArgumentException("Cannot create task from vararg function ${inner.simpleName}")
      checkDeciderReturn(kind, inner)
      if (kind == TaskKind.SENSOR) checkSensor(inner)
      if (kind == TaskKind.TRIGGER) {
        require(inner.parameters.isEmpty()) {
          "${declaredKind.spelling} method '${inner.simpleName}' returns a TriggerDagRun, so it runs when the Dag " +
            "is built rather than when the task runs; it takes no parameters"
        }
        val checked = inner.thrownTypes.filterNot { isUnchecked(it) }
        require(checked.isEmpty()) {
          "${declaredKind.spelling} method '${inner.simpleName}' returns a TriggerDagRun, so it runs when the Dag " +
            "is built, where a checked exception cannot be thrown; it must not throw: ${checked.joinToString()}"
        }
      }
      if (kind == TaskKind.OPERATOR) {
        require(inner.parameters.isEmpty()) {
          "${declaredKind.spelling} method '${inner.simpleName}' returns an OperatorTask, so it runs when the Dag " +
            "is built rather than when the task runs; it takes no parameters"
        }
        val checked = inner.thrownTypes.filterNot { isUnchecked(it) }
        require(checked.isEmpty()) {
          "${declaredKind.spelling} method '${inner.simpleName}' returns an OperatorTask, so it runs when the Dag " +
            "is built, where a checked exception cannot be thrown; it must not throw: ${checked.joinToString()}"
        }
        require(inner.getAnnotation(Airflow.Mapped::class.java) == null) {
          "@Airflow.Mapped method '${inner.simpleName}' returns an OperatorTask, which takes no arguments to expand"
        }
        require(inner.typeParameters.isEmpty()) {
          "${declaredKind.spelling} method '${inner.simpleName}' returns an OperatorTask and is generic, so the generated " +
            "wiring view cannot name its type variable; return an OperatorTask of a concrete type"
        }
      }
      val mapped =
        inner.getAnnotation(Airflow.Mapped::class.java) != null && declaredKind == TaskKind.TASK && !triggers && !operates
      if (inner.getAnnotation(Airflow.Mapped::class.java) != null && declaredKind == TaskKind.TASK) {
        require(!triggers) {
          "@Airflow.Mapped method '${inner.simpleName}' returns a TriggerDagRun, which takes no arguments to expand"
        }
        require(collectDataParams(inner).isNotEmpty()) {
          "@Airflow.Mapped method '${inner.simpleName}' declares no data parameter, so it has nothing to expand"
        }
      }
      val localId = annotated.ifBlank { inner.simpleName.toString() }
      require(tasks.none { it.method.simpleName.contentEquals(inner.simpleName) }) {
        "Class ${el.simpleName} overloads task method '${inner.simpleName}'; a method's name is the " +
          "name of its generated task class and of its wiring-view method, so rename one and keep its " +
          "task id with ${declaredKind.spelling}(id = \"$localId\")"
      }
      tasks +=
        TaskDeclaration(
          inner,
          (path + localId).joinToString("."),
          collectDataParams(inner),
          el,
          classPath,
          kind,
          findKillHook(el, localId),
          role,
          inLoop,
          mapped,
          localId,
        )
    }

    val groups = mutableListOf<GroupDeclaration>()
    for (inner in el.enclosedElements.filterIsInstance<TypeElement>()) {
      val groupAnn = inner.getAnnotation(Airflow.TaskGroup::class.java)
      val loopAnn = inner.getAnnotation(Airflow.Loop::class.java)
      if (groupAnn == null && loopAnn == null) continue
      require(groupAnn == null || loopAnn == null) {
        "Class ${inner.simpleName} carries both @Airflow.TaskGroup and @Airflow.Loop; a loop is a task group already"
      }
      require(loopAnn == null || !inLoop) {
        "@Airflow.Loop class ${inner.simpleName} is inside another loop, and loops do not nest"
      }
      require(loopAnn == null || loopAnn.maxIterations >= 1) {
        "@Airflow.Loop class ${inner.simpleName} has maxIterations ${loopAnn?.maxIterations}; a loop runs at least once"
      }
      val spelling = if (loopAnn != null) "@Airflow.Loop" else "@Airflow.TaskGroup"
      val localId = checkGroupClass(inner, loopAnn?.id ?: groupAnn!!.id, spelling)
      require(groups.none { it.id == localId }) {
        "Class ${el.simpleName} declares more than one task group '$localId'"
      }
      val scope = collectScope(inner, path + localId, classPath + inner.simpleName.toString(), inLoop || loopAnn != null)
      groups += GroupDeclaration(inner, localId, (path + localId).joinToString("."), scope, loopAnn?.maxIterations)
    }
    return Scope(tasks, groups)
  }

  /** Checks that `new <group class>()` compiles and names a valid group, and returns its local ID. */
  private fun checkGroupClass(
    el: TypeElement,
    annotatedId: String,
    spelling: String,
  ): String {
    val name = el.simpleName
    require(el.kind == ElementKind.CLASS && Modifier.ABSTRACT !in el.modifiers) {
      "$spelling '$name' must be a concrete class"
    }
    require(Modifier.STATIC in el.modifiers && Modifier.PRIVATE !in el.modifiers) {
      "$spelling class '$name' must be static and non-private"
    }
    require(
      el.enclosedElements
        .filterIsInstance<ExecutableElement>()
        .any { it.kind == ElementKind.CONSTRUCTOR && it.parameters.isEmpty() && Modifier.PRIVATE !in it.modifiers },
    ) {
      "$spelling class '$name' needs a non-private no-argument constructor"
    }
    val id = annotatedId.ifBlank { name.toString() }
    require(GROUP_ID.matches(id)) {
      "Task group ID '$id' must contain only ASCII letters, digits, underscores, or dashes"
    }
    return id
  }

  /**
   * Finds and validates the class's `@Airflow.Deps` wiring class, which
   * declares the Dag's task graph and is what makes it a Dag Java owns.
   *
   * The generated builder runs `new Wiring()::depends`, so everything that
   * expression needs is checked here, where the error can name the class.
   */
  private fun findDeps(
    el: TypeElement,
    view: ClassName,
  ): TypeElement {
    val classes =
      el.enclosedElements
        .filterIsInstance<TypeElement>()
        .filter { it.getAnnotation(Airflow.Deps::class.java) != null }
    require(classes.isNotEmpty()) {
      "Dag class ${el.simpleName} must declare an @Airflow.Deps class implementing ${view.simpleName()} " +
        "to declare its task graph; a class of task bodies for a Dag the Python file owns carries " +
        "@Airflow.TaskHandler instead"
    }
    val deps =
      classes.singleOrNull()
        ?: throw IllegalArgumentException(
          "Dag class ${el.simpleName} declares more than one @Airflow.Deps class: " +
            classes.joinToString { it.simpleName.toString() },
        )
    val name = deps.simpleName
    require(deps.kind == ElementKind.CLASS && Modifier.ABSTRACT !in deps.modifiers) {
      "@Airflow.Deps '$name' must be a concrete class"
    }
    require(Modifier.STATIC in deps.modifiers && Modifier.PRIVATE !in deps.modifiers) {
      "@Airflow.Deps class '$name' must be static and non-private"
    }
    require(deps.interfaces.any { it.isView(view) }) {
      "@Airflow.Deps class '$name' must implement ${view.simpleName()}, the wiring view of ${el.simpleName}"
    }
    require(
      deps.enclosedElements
        .filterIsInstance<ExecutableElement>()
        .any { it.kind == ElementKind.CONSTRUCTOR && it.parameters.isEmpty() && Modifier.PRIVATE !in it.modifiers },
    ) {
      "@Airflow.Deps class '$name' needs a non-private no-argument constructor"
    }
    val depends =
      processingEnv.elementUtils
        .getAllMembers(deps)
        .filterIsInstance<ExecutableElement>()
        .firstOrNull { it.isNoArgDepends() }
        ?: throw IllegalArgumentException(
          "@Airflow.Deps class '$name' must have a non-private, no-argument depends() method",
        )
    val checked = depends.thrownTypes.filterNot { isUnchecked(it) }
    require(checked.isEmpty()) {
      "depends() of @Airflow.Deps class '$name' must not throw checked exceptions: ${checked.joinToString()}"
    }
    return deps
  }

  /**
   * Rejects two tasks of the Dag sharing an ID, a task and a task group
   * sharing one, and two task methods whose generated classes would collide.
   * Also rejects a task or task group that takes the ID of a group's join
   * node.
   */
  private fun checkIds(scope: Scope) {
    val declarations = scope.allTasks()
    val taskIds = mutableSetOf<String>()
    declarations.forEach { decl ->
      require(taskIds.add(decl.id)) { "Tasks in Dag have duplicate ID: ${decl.id}" }
    }
    val groups = scope.allGroups()
    val groupIds = groups.mapTo(mutableSetOf()) { it.fullId }
    groups.forEach { group ->
      require(group.fullId !in taskIds) {
        "Dag has both a task and a task group with ID '${group.fullId}'; rename one"
      }
      deriveJoinNodeIds(group.fullId).forEach { joinId ->
        require(joinId !in taskIds) {
          "Task '$joinId' has the ID of a join node of task group '${group.fullId}'; rename the task"
        }
        require(joinId !in groupIds) {
          "Task group '$joinId' has the ID of a join node of task group '${group.fullId}'; rename the nested group"
        }
      }
    }
    val byClassName = mutableMapOf<String, TaskDeclaration>()
    // A task that triggers a Dag run has no generated class to collide with.
    declarations.filterNot { it.kind.runsAtBuild }.forEach { decl ->
      byClassName.put(decl.className, decl)?.let { first ->
        throw IllegalArgumentException(
          "Task methods '${first.id}' and '${decl.id}' both generate the task class " +
            "'${decl.className}'; rename one of them or an enclosing @Airflow.TaskGroup class",
        )
      }
    }
  }

  /**
   * Rejects a task method or task group whose wiring-view twin would clash
   * with a member the view already has: `depends`, `lit`, a method of
   * `Object`, or, inside a group, one of `Deps.TaskGroup`'s own. Names scope to their
   * own group, so only one scope is compared.
   */
  private fun checkViewNames(
    scope: Scope,
    inGroup: Boolean = false,
  ) {
    val reserved = if (inGroup) RESERVED_VIEW_NAMES + RESERVED_GROUP_VIEW_NAMES else RESERVED_VIEW_NAMES
    scope.tasks.forEach { decl ->
      val name = decl.method.simpleName.toString()
      require(name !in reserved) {
        "Task method '$name' clashes with a member of the wiring view; rename the method and keep " +
          "the task id with ${decl.kind.spelling}(id = \"${decl.id.substringAfterLast('.')}\")"
      }
    }
    val accessors = mutableMapOf<String, GroupDeclaration>()
    scope.groups.forEach { group ->
      require(group.accessor !in reserved) {
        "Task group class '${group.element.simpleName}' clashes with a member of the wiring view; " +
          "rename the class and keep the group id with @Airflow.TaskGroup(id = \"${group.id}\")"
      }
      require(scope.tasks.none { it.method.simpleName.contentEquals(group.accessor) }) {
        "Task group class '${group.element.simpleName}' and task method '${group.accessor}' would both " +
          "be '${group.accessor}()' on the wiring view; rename one"
      }
      accessors[group.accessor]?.let { first ->
        throw IllegalArgumentException(
          "Task group classes '${first.element.simpleName}' and '${group.element.simpleName}' would both " +
            "be '${group.accessor}()' on the wiring view; rename one",
        )
      }
      accessors[group.accessor] = group
      checkViewNames(group.scope, inGroup = true)
    }
  }

  /**
   * Matches the view by the name the class wrote: the view is generated in
   * this same round, so javac may not have resolved it yet.
   */
  private fun TypeMirror.isView(view: ClassName): Boolean = toString().let { it == view.canonicalName() || it == view.simpleName() }

  private fun isUnchecked(type: TypeMirror): Boolean =
    with(processingEnv) {
      listOf(RuntimeException::class.java, Error::class.java).any {
        typeUtils.isAssignable(type, elementUtils.getTypeElement(it.canonicalName).asType())
      }
    }

  private fun ExecutableElement.isNoArgDepends(): Boolean =
    simpleName.contentEquals("depends") &&
      parameters.isEmpty() &&
      Modifier.PRIVATE !in modifiers &&
      Modifier.STATIC !in modifiers

  /**
   * Lowers the explicitly-written configuration attributes of [element]'s
   * [annotationName] annotation into (schema key, value code) pairs. Only
   * attributes present at the use site are lowered, so annotation defaults
   * never override the schema's own defaults.
   */
  private fun explicitConfig(
    element: Element,
    annotationName: String,
    structural: Set<String>,
    table: Map<String, Field>,
  ): List<Pair<String, CodeBlock>> {
    val mirror =
      element.annotationMirrors.firstOrNull {
        (it.annotationType.asElement() as TypeElement).qualifiedName.contentEquals(annotationName)
      } ?: return emptyList()
    val byAttribute = table.values.associateBy { it.attribute }
    return mirror.elementValues.mapNotNull { (attr, value) ->
      val name = attr.simpleName.toString()
      if (name in structural) return@mapNotNull null
      val field =
        requireNotNull(byAttribute[name]) {
          "Annotation attribute '$name' has no Dag serialization schema key"
        }
      if (field.key == "map_index_template") {
        // javac stays silent about a deprecated annotation attribute, and the value is dropped, so say so here.
        processingEnv.messager.printMessage(
          Diagnostic.Kind.WARNING,
          "mapIndexTemplate of task '${element.simpleName}' is deprecated and ignored, because nothing renders its " +
            "Jinja template; label an instance with client.setRenderedMapIndex(label)",
          element,
        )
      }
      field.key to configValueCode(field, value)
    }
  }

  private fun configValueCode(
    field: Field,
    value: AnnotationValue,
  ): CodeBlock =
    when (field.type) {
      FieldType.STRING -> {
        val text = value.value as String
        field.checkString(text) { "Annotation attribute '${field.attribute}'" }
        CodeBlock.of($$"$S", text)
      }
      FieldType.BOOLEAN, FieldType.INTEGER, FieldType.NUMBER -> CodeBlock.of($$"$L", value.value)
      FieldType.STRING_ARRAY -> {
        @Suppress("UNCHECKED_CAST")
        val items = value.value as List<AnnotationValue>
        CodeBlock.of(
          $$"$T.of($L)",
          ClassName.get(List::class.java),
          CodeBlock.join(items.map { CodeBlock.of($$"$S", it.value) }, ", "),
        )
      }
      FieldType.TIMEDELTA -> {
        val text = value.value as String
        parseTemporal(field, text) { Duration.parse(text) }
        CodeBlock.of($$"$T.parse($S)", ClassName.get(Duration::class.java), text)
      }
      FieldType.DATETIME -> {
        val text = value.value as String
        parseTemporal(field, text) { OffsetDateTime.parse(text) }
        CodeBlock.of($$"$T.parse($S)", ClassName.get(OffsetDateTime::class.java), text)
      }
      FieldType.DAG_RUN_STATES, FieldType.JSON_OBJECT ->
        error("Field '${field.key}' is not an annotation attribute")
    }

  private fun parseTemporal(
    field: Field,
    text: String,
    parse: () -> Any,
  ) {
    try {
      parse()
    } catch (e: DateTimeParseException) {
      throw IllegalArgumentException("Annotation attribute '${field.attribute}' is not valid ISO-8601: '$text'")
    }
  }

  /**
   * Checks what a decider hands back, which is what the SDK reads its decision
   * from. A plain task may return anything, including nothing.
   */
  private fun checkDeciderReturn(
    kind: TaskKind,
    method: ExecutableElement,
  ) {
    val returns = method.returnType
    when (kind) {
      TaskKind.TASK, TaskKind.SENSOR, TaskKind.SETUP, TaskKind.TEARDOWN, TaskKind.TRIGGER, TaskKind.OPERATOR -> return
      TaskKind.CONDITION ->
        require(returns.kind == TypeKind.BOOLEAN || with(processingEnv) { isType(returns, BOXED_BOOLEAN_TYPE) }) {
          "@Airflow.If method '${method.simpleName}' returns $returns, but a condition returns boolean: " +
            "true runs the task named by Then, false the one named by Else"
        }
      TaskKind.UNTIL ->
        require(
          returns.kind == TypeKind.BOOLEAN ||
            with(processingEnv) { isType(returns, BOXED_BOOLEAN_TYPE) || isType(returns, LOOP_DECISION_TYPE) },
        ) {
          "@Airflow.Until method '${method.simpleName}' returns $returns, but a loop's gate returns a LoopDecision, " +
            "or a boolean for a decision with no reason"
        }
      TaskKind.SWITCH ->
        require(returnsTaskClass(returns)) {
          "@Airflow.Switch method '${method.simpleName}' returns $returns, but a switch returns the " +
            "class of the task it chose, as Class<? extends Task>"
        }
    }
  }

  /** Whether [type] is `Class<T>` or `Class<? extends T>` for a [Task] type `T`. */
  private fun returnsTaskClass(type: TypeMirror): Boolean {
    val declared = type as? DeclaredType ?: return false
    if (!(declared.asElement() as TypeElement).qualifiedName.contentEquals("java.lang.Class")) return false
    val argument = declared.typeArguments.singleOrNull() ?: return false
    val bound = if (argument is WildcardType) argument.extendsBound else argument
    return bound != null &&
      with(processingEnv) { typeUtils.isAssignable(bound, elementUtils.getTypeElement(TASK_TYPE.canonicalName()).asType()) }
  }

  /** Every method of the round that carries a callback annotation, once whether the annotation is repeated or not. */
  private fun callbackMethods(
    annotations: Set<TypeElement>,
    roundEnv: RoundEnvironment,
  ): List<ExecutableElement> =
    annotations
      .filter { it.qualifiedName.toString() in CALLBACK_ANNOTATION_NAMES }
      .flatMap { roundEnv.getElementsAnnotatedWith(it) }
      .filterIsInstance<ExecutableElement>()
      .distinct()

  /**
   * Rejects a callback method that is private or abstract, that takes other parameters than a [CallbackContext] and a
   * [Client], or whose annotation names no task the class declares, or names a task that takes no callbacks, or sits
   * outside the Dag class without naming a task.
   */
  private fun checkCallbackMethod(method: ExecutableElement) {
    val owner = method.enclosingElement as TypeElement
    val declared = callbacksOf(method)
    val name = method.simpleName
    val spelling = declared.first().kind.spelling
    require(method.modifiers.none { it == Modifier.PRIVATE || it == Modifier.ABSTRACT }) {
      "$spelling method '$name' must not be private or abstract"
    }
    require(
      method.parameters.size == 2 &&
        with(processingEnv) {
          isType(method.parameters[0].asType(), CALLBACK_CONTEXT_TYPE) &&
            isType(method.parameters[1].asType(), CLIENT_TYPE)
        },
    ) {
      "$spelling method '$name' must take a CallbackContext and a Client, as Callback.call does"
    }
    declared.forEach { callback ->
      val callbackSpelling = callback.kind.spelling
      if (callback.task.isEmpty()) {
        require(
          callback.kind.takesDag,
        ) { "$callbackSpelling method '$name' must name a task, since a Dag has no ${callback.kind.pythonName}" }
        require(owner.getAnnotation(Airflow.Dag::class.java) != null) {
          "$callbackSpelling method '$name' has no task, so it is a Dag callback, and a Dag callback must be in the @Airflow.Dag class"
        }
        return@forEach
      }
      val task =
        owner.enclosedElements.filterIsInstance<ExecutableElement>().firstOrNull { findLocalTaskId(it) == callback.task }
          ?: throw IllegalArgumentException(
            "$callbackSpelling method '$name' names task '${callback.task}', but class ${owner.simpleName} declares no such " +
              "task; the method must be in the class that declares the task",
          )
      require(
        task.getAnnotation(Airflow.TaskHandler::class.java) == null && task.getAnnotation(Airflow.TaskHandler.Sensor::class.java) == null,
      ) {
        "$callbackSpelling method '$name' names task '${callback.task}', which is an @Airflow.TaskHandler; a task of a Python Dag gets " +
          "no task callbacks"
      }
      require(task.getAnnotation(Airflow.Until::class.java) == null) {
        "$callbackSpelling method '$name' names task '${callback.task}', which is the gate of an @Airflow.Loop class; a loop gate takes " +
          "no callbacks"
      }
    }
  }

  /** The callbacks that [method] is annotated with, in the order of [CallbackKind] and then of the annotations. */
  private fun callbacksOf(method: ExecutableElement): List<DeclaredCallback> =
    CallbackKind.entries.flatMap { kind -> kind.tasksOf(method).map { DeclaredCallback(kind, it) } }

  /**
   * The calls that hand the callbacks of [owner] for the task [taskId] to a [DagDef] or a [TaskDef], in the order the
   * methods are declared. An empty [taskId] is the Dag's own. [taken] holds the names the generated code already
   * declares where the calls go, which are the task's data parameters on its wiring view.
   */
  private fun callbackCalls(
    owner: TypeElement,
    taskId: String,
    taken: Set<String>,
  ): List<Pair<CallbackKind, CodeBlock>> {
    val contextLocal = generateSequence(CALLBACK_CONTEXT_LOCAL) { "${it}_" }.first { it !in taken }
    val clientLocal = generateSequence(CALLBACK_CLIENT_LOCAL) { "${it}_" }.first { it !in taken && it != contextLocal }
    return owner.enclosedElements.filterIsInstance<ExecutableElement>().flatMap { method ->
      callbacksOf(method).filter { it.task == taskId }.map { it.kind to callbackLambda(owner, method, contextLocal, clientLocal) }
    }
  }

  /**
   * A lambda for a [Callback] that calls [method], whose parameters are [contextLocal] and [clientLocal]. A method that
   * is not static is called on an instance made with the class's no-argument constructor, as the methods of a task are.
   */
  private fun callbackLambda(
    owner: TypeElement,
    method: ExecutableElement,
    contextLocal: String,
    clientLocal: String,
  ): CodeBlock =
    if (Modifier.STATIC in method.modifiers) {
      CodeBlock.of(
        $$"($L, $L) -> $T.$L($L, $L)",
        contextLocal,
        clientLocal,
        ClassName.get(owner),
        method.simpleName,
        contextLocal,
        clientLocal,
      )
    } else {
      CodeBlock.of(
        $$"($L, $L) -> new $T().$L($L, $L)",
        contextLocal,
        clientLocal,
        ClassName.get(owner),
        method.simpleName,
        contextLocal,
        clientLocal,
      )
    }

  /** Returns [owner]'s [Airflow.OnKill] method for the task that [owner] declares as [taskId], if [owner] has such a method. */
  private fun findKillHook(
    owner: TypeElement,
    taskId: String,
  ): ExecutableElement? =
    owner.enclosedElements
      .filterIsInstance<ExecutableElement>()
      .firstOrNull { it.getAnnotation(Airflow.OnKill::class.java)?.task == taskId }

  /**
   * Rejects an [Airflow.OnKill] method that is private, static or abstract, that takes the wrong
   * parameters, or that does not name exactly one task with a body.
   */
  private fun checkKillHook(hook: ExecutableElement) {
    val name = hook.simpleName
    val owner = hook.enclosingElement as TypeElement
    val taskId = hook.getAnnotation(Airflow.OnKill::class.java).task
    val methods = owner.enclosedElements.filterIsInstance<ExecutableElement>()
    require(hook.modifiers.none { it == Modifier.PRIVATE || it == Modifier.STATIC || it == Modifier.ABSTRACT }) {
      "@Airflow.OnKill method '$name' must not be private, static or abstract"
    }
    require(hook.parameters.all { with(processingEnv) { isType(it.asType(), CONTEXT_TYPE) } } && hook.parameters.size <= 1) {
      "@Airflow.OnKill method '$name' can take a Context and no other parameter"
    }
    require(methods.count { it.getAnnotation(Airflow.OnKill::class.java)?.task == taskId } == 1) {
      "Class ${owner.simpleName} declares more than one @Airflow.OnKill method for task '$taskId'"
    }
    val tasks = methods.filter { findLocalTaskId(it) == taskId }
    require(tasks.isNotEmpty()) {
      "@Airflow.OnKill method '$name' names task '$taskId', but class ${owner.simpleName} declares no such " +
        "task; the method must be in the class that declares the task"
    }
    val task =
      tasks.singleOrNull()
        ?: throw IllegalArgumentException(
          "@Airflow.OnKill method '$name' names task '$taskId', but class ${owner.simpleName} declares more " +
            "than one such task; move the handlers into separate classes",
        )
    require(
      task.getAnnotation(Airflow.Task.Sensor::class.java) == null && task.getAnnotation(Airflow.TaskHandler.Sensor::class.java) == null,
    ) {
      "@Airflow.OnKill method '$name' names task '$taskId', which is a sensor; override onKill in a BaseSensor class instead"
    }
    val declaredAsTask =
      task.annotationMirrors.any { mirror ->
        listOf(TaskKind.TASK, TaskKind.SETUP, TaskKind.TEARDOWN).any { mirror.names(it.annotation) }
      }
    require(!declaredAsTask || !with(processingEnv) { isType(task.returnType, TRIGGER_TYPE) }) {
      "@Airflow.OnKill method '$name' names task '$taskId', which returns a TriggerDagRun; that task has no " +
        "body to stop"
    }
    require(!declaredAsTask || !with(processingEnv) { isErasure(task.returnType, OPERATOR_TASK_TYPE) }) {
      "@Airflow.OnKill method '$name' names task '$taskId', which returns an OperatorTask; that task has no onKill " +
        "hook of its own"
    }
  }

  /** Returns the ID under which [method] declares a task in its own class, or null if [method] does not declare a task. */
  private fun findLocalTaskId(method: ExecutableElement): String? {
    val kind = TaskKind.declaring.firstOrNull { kind -> method.annotationMirrors.any { it.names(kind.annotation) } }
    val declared =
      when {
        kind != null -> declaredId(method, kind)
        else ->
          method.getAnnotation(Airflow.TaskHandler::class.java)?.task
            ?: method.getAnnotation(Airflow.TaskHandler.Sensor::class.java)?.task
            ?: return null
      }
    return declared.ifBlank { method.simpleName.toString() }
  }

  /** The `id` the declaring annotation sets, empty when it leaves it out. */
  private fun declaredId(
    method: ExecutableElement,
    kind: TaskKind,
  ): String {
    val mirror = method.annotationMirrors.first { it.names(kind.annotation) }
    val id = mirror.elementValues.entries.firstOrNull { it.key.simpleName.contentEquals("id") }
    return id?.value?.value as String? ?: ""
  }

  private fun buildTask(decl: TaskDeclaration): TypeSpec {
    if (decl.kind == TaskKind.SENSOR) return buildSensor(decl)
    val executeSpec =
      MethodSpec
        .methodBuilder(decl.kind.bodyMethod)
        .addAnnotation(Override::class.java)
        .addModifiers(Modifier.PUBLIC)
        .returns(
          when (decl.kind) {
            TaskKind.TASK, TaskKind.SENSOR, TaskKind.SETUP, TaskKind.TEARDOWN -> TypeName.OBJECT
            TaskKind.TRIGGER, TaskKind.OPERATOR -> TypeName.VOID
            TaskKind.CONDITION -> TypeName.BOOLEAN
            TaskKind.SWITCH -> TASK_CLASS_TYPE
            TaskKind.UNTIL -> LOOP_DECISION_TYPE
          },
        ).addParameter(CONTEXT_TYPE, "context")
        .addParameter(CLIENT_TYPE, "client")
        .addException(Exception::class.java)

    val inner = decl.method
    val dataByName = decl.dataParams.associateBy { it.name }
    val innerArgs =
      with(processingEnv) {
        inner.parameters.joinToString { param ->
          val type = param.asType()
          when {
            isType(type, CLIENT_TYPE) -> "client"
            isType(type, CONTEXT_TYPE) -> "context"
            isLoop(type) -> LOOP_LOCAL
            else -> dataByName.getValue(param.simpleName.toString()).local
          }
        }
      }

    inner.parameters.firstOrNull { with(processingEnv) { isLoop(it.asType()) } }?.let { param ->
      val value = getLoopValueType(param.asType())
      val target =
        when (value) {
          null -> CodeBlock.of($$"$T.class", TypeName.OBJECT)
          is DeclaredType ->
            if (value.typeArguments.isEmpty()) {
              CodeBlock.of(
                $$"$T.class",
                TypeName.get(value),
              )
            } else {
              CodeBlock.of($$"new $T<$T>() {}", TYPE_REF_TYPE, TypeName.get(value))
            }
          else -> CodeBlock.of($$"new $T<$T>() {}", TYPE_REF_TYPE, TypeName.get(value))
        }
      executeSpec.addStatement($$"$T $L = $T.of(context, $L)", TypeName.get(param.asType()), LOOP_LOCAL, LOOPS_TYPE, target)
    }
    val taken = decl.dataParams.mapTo(mutableSetOf()) { it.local }
    val argsLocal = generateSequence("args") { "${it}_" }.first { it !in taken }
    val flatParams = decl.dataParams.filterNot { it.isTaskInput }
    if (flatParams.isNotEmpty()) {
      executeSpec.addStatement(
        $$"$T $L = $T.of(context, client, $L)",
        TASK_ARGS_TYPE,
        argsLocal,
        TASK_ARGS_TYPE,
        flatParams.size,
      )
    }
    decl.dataParams.forEach { param ->
      val paramType = TypeName.get(param.type)
      if (param.isTaskInput) {
        executeSpec.addStatement(
          $$"$T $L = $T.bindInput(context, client, $T.class)",
          paramType,
          param.local,
          ARG_VALUES_TYPE,
          paramType,
        )
      } else {
        executeSpec.addStatement($$"$T $L = $L", paramType, param.local, positionalAccess(argsLocal, param))
      }
    }

    val owner = ClassName.get(decl.owner)
    val hook = decl.onKill
    if (hook != null) {
      // The instance is made here rather than in a field initializer. If the constructor throws, the task
      // fails and its retries apply, as they do for a task without a hook.
      executeSpec
        .addStatement($$"this.instance = new $T()", owner)
        // If the stop request came before this point, the hook had no instance to call, so the hook could
        // not stop the task method.
        .beginControlFlow("if (context.isCancelled())")
        .addStatement($$"throw new $T($S)", IllegalStateException::class.java, "Airflow asked the task to stop before it started")
        .endControlFlow()
    }
    val target = if (hook == null) CodeBlock.of($$"new $T()", owner) else CodeBlock.of("this.instance")
    when {
      // A boolean is a decision with no reason.
      decl.kind == TaskKind.UNTIL && !with(processingEnv) { isType(inner.returnType, LOOP_DECISION_TYPE) } ->
        $$"return new $${LOOP_DECISION_TYPE.canonicalName()}($L.$L($L))"
      // The SDK pushes a decider's choice itself, after it has skipped what the choice rules out, and
      // a gate's decision once it has told Airflow.
      decl.kind.refType != null || decl.kind == TaskKind.UNTIL -> $$"return $L.$L($L)"
      // The runner pushes what call returns; a void method has no result, which returnsValue says.
      inner.returnType.kind == TypeKind.VOID -> $$"$L.$L($L)"
      else -> $$"return $L.$L($L)"
    }.also {
      executeSpec.addStatement(
        it,
        target,
        inner.simpleName,
        innerArgs,
      )
    }

    val returnsNothing = inner.returnType.kind == TypeKind.VOID && decl.kind.taskInterface == VALUE_TASK_TYPE
    if (returnsNothing) executeSpec.addStatement("return null")
    val task =
      TypeSpec
        .classBuilder(decl.className)
        .addModifiers(Modifier.PUBLIC, Modifier.FINAL, Modifier.STATIC)
        .addMethod(executeSpec.build())
        .addSuperinterface(decl.kind.taskInterface)
    if (returnsNothing) {
      task.addMethod(
        MethodSpec
          .methodBuilder("returnsValue")
          .addAnnotation(Override::class.java)
          .addModifiers(Modifier.PUBLIC)
          .returns(TypeName.BOOLEAN)
          .addStatement("return false")
          .build(),
      )
    }
    if (hook != null) {
      task
        .addSuperinterface(STOPPABLE_TASK_TYPE)
        .addField(owner, "instance", Modifier.PRIVATE, Modifier.VOLATILE)
        .addMethod(buildKillMethod(owner, hook))
    }
    return task.build()
  }

  /** The spelling of the annotation that makes [method] a task, or null when it carries none. */
  private fun declaredTaskAnnotation(method: ExecutableElement): String? {
    val handlers =
      mapOf(
        "org.apache.airflow.sdk.Airflow.TaskHandler" to "@Airflow.TaskHandler",
        "org.apache.airflow.sdk.Airflow.TaskHandler.Sensor" to "@Airflow.TaskHandler.Sensor",
      )
    return method.annotationMirrors.firstNotNullOfOrNull { mirror ->
      TaskKind.declaring.firstOrNull { mirror.names(it.annotation) }?.spelling
        ?: handlers.entries.firstOrNull { mirror.names(it.key) }?.value
    }
  }

  /** The sensor annotation a method carries, which is the declaring one for `@Airflow.Task.Sensor` and the handler's for a stub. */
  private fun sensorMirror(method: ExecutableElement): AnnotationMirror =
    method.annotationMirrors.first {
      it.names(TaskKind.SENSOR.annotation) || it.names("org.apache.airflow.sdk.Airflow.TaskHandler.Sensor")
    }

  private fun sensorSpelling(method: ExecutableElement): String =
    if (sensorMirror(method).names(TaskKind.SENSOR.annotation)) TaskKind.SENSOR.spelling else "@Airflow.TaskHandler.Sensor"

  /**
   * What a sensor method pushes, as the type of its task handle: `Void` for a `boolean` method, and the `T` of a `PokeResult<T>`.
   * What the generated class could not compile is refused here, on the author's method: any other return type, a raw
   * `PokeResult`, and a `T` that is a wildcard or holds a type variable, which a class cannot extend.
   */
  private fun sensorResult(method: ExecutableElement): TypeName {
    val spelling = sensorSpelling(method)
    val returns = method.returnType
    if (returns.kind == TypeKind.BOOLEAN) return VOID_TYPE
    require(returns.kind == TypeKind.DECLARED && with(processingEnv) { isErasure(returns, POKE_RESULT_TYPE) }) {
      "$spelling method '${method.simpleName}' returns $returns; a sensor method returns boolean or PokeResult<T>"
    }
    val argument =
      (returns as DeclaredType).typeArguments.singleOrNull()
        ?: throw IllegalArgumentException(
          "$spelling method '${method.simpleName}' returns a raw PokeResult; give it a type argument, as PokeResult<String>",
        )
    require(argument.kind != TypeKind.WILDCARD && !containsTypeVariable(argument)) {
      "$spelling method '${method.simpleName}' returns $returns; the generated class extends BaseSensor of that type, so give " +
        "PokeResult a concrete type argument, as PokeResult<String>"
    }
    return TypeName.get(argument).boxIfPossible()
  }

  /**
   * Rejects what the generated sensor could not compile or would refuse at run time: a method that does not return `boolean` or
   * `PokeResult<T>`, a duration that is not ISO-8601, is negative or is longer than 86399999999999 seconds, and both flags on.
   */
  private fun checkSensor(method: ExecutableElement) {
    val spelling = sensorSpelling(method)
    sensorResult(method)
    val written = sensorMirror(method).elementValues.entries.associate { it.key.simpleName.toString() to it.value.value }
    for (name in listOf("pokeInterval", "timeout", "maxWait")) {
      val text = written[name] as String? ?: continue
      // An empty timeout or maxWait is the attribute's own default: Airflow's, and no limit.
      if (text.isEmpty() && name != "pokeInterval") continue
      val duration =
        try {
          Duration.parse(text)
        } catch (e: DateTimeParseException) {
          // Duration.parse gives a cause only for a number it cannot hold, which is valid ISO-8601 and too long.
          require(e.cause == null) { "Annotation attribute '$name' must be at most $MAX_SENSOR_SECONDS_ANNOTATION seconds: '$text'" }
          throw IllegalArgumentException("Annotation attribute '$name' is not valid ISO-8601: '$text'")
        }
      require(!duration.isNegative) { "Annotation attribute '$name' must not be negative: '$text'" }
      require(duration <= Duration.ofSeconds(MAX_SENSOR_SECONDS_ANNOTATION)) {
        "Annotation attribute '$name' must be at most $MAX_SENSOR_SECONDS_ANNOTATION seconds: '$text'"
      }
    }
    require(!(written["softFail"] == true && written["neverFail"] == true)) {
      "$spelling on '${method.simpleName}' sets softFail and neverFail to true, which are mutually exclusive; set only one"
    }
  }

  /**
   * The `settings()` of a generated sensor: the settings the author wrote on the annotation, and none of the ones left out, so
   * that what stays unset takes Python's default.
   */
  private fun sensorSettingsMethod(method: ExecutableElement): MethodSpec? {
    val written = sensorMirror(method).elementValues.entries.associate { it.key.simpleName.toString() to it.value.value }
    val chain = CodeBlock.builder().add($$"return $T.defaults()", SENSOR_SETTINGS_TYPE)
    var any = false
    for (name in listOf("mode", "pokeInterval", "timeout", "maxWait", "exponentialBackoff", "softFail", "neverFail", "silentFail")) {
      val value = written[name] ?: continue
      any = true
      when (name) {
        "mode" -> chain.add($$".mode($T.$L)", SENSOR_MODE_TYPE, (value as VariableElement).simpleName)
        "pokeInterval", "timeout", "maxWait" -> {
          val text = value as String
          if (text.isNotEmpty() || name == "pokeInterval") chain.add($$".$L($T.parse($S))", name, ClassName.get(Duration::class.java), text)
        }
        else -> chain.add($$".$L($L)", name, value)
      }
    }
    if (!any) return null
    return MethodSpec
      .methodBuilder("settings")
      .addAnnotation(Override::class.java)
      .addModifiers(Modifier.PUBLIC)
      .returns(SENSOR_SETTINGS_TYPE)
      .addStatement($$"$L", chain.build())
      .build()
  }

  /**
   * Generates a sensor: a `BaseSensor` whose `poke` calls the author's method. Its `bind`, which the runner calls once for the run
   * before anything else, reads the data parameters and makes the one object of the declaring class that every poke is on, so a
   * failure to do either fails the task at once and is not a poke failure that `silentFail` or `neverFail` would handle. A
   * `boolean` method is done with no value.
   */
  private fun buildSensor(decl: TaskDeclaration): TypeSpec {
    val inner = decl.method
    val result = sensorResult(inner)
    val owner = ClassName.get(decl.owner)
    val taken = decl.dataParams.mapTo(mutableSetOf("context", "client", LOOP_LOCAL)) { it.local }
    val argsLocal = generateSequence("args") { "${it}_" }.first { it !in taken }
    val ownerField = generateSequence("owner") { "${it}_" }.first { it !in taken }
    val dataByName = decl.dataParams.associateBy { it.name }
    val innerArgs =
      with(processingEnv) {
        inner.parameters.joinToString { param ->
          val type = param.asType()
          when {
            isType(type, CLIENT_TYPE) -> "client"
            isType(type, CONTEXT_TYPE) -> "context"
            isLoop(type) -> LOOP_LOCAL
            else -> "this.${dataByName.getValue(param.simpleName.toString()).local}"
          }
        }
      }
    val poke =
      MethodSpec
        .methodBuilder("poke")
        .addAnnotation(Override::class.java)
        .addModifiers(Modifier.PUBLIC)
        .returns(ParameterizedTypeName.get(POKE_RESULT_TYPE, result))
        .addParameter(CONTEXT_TYPE, "context")
        .addParameter(CLIENT_TYPE, "client")
        .addException(Exception::class.java)
    inner.parameters.firstOrNull { with(processingEnv) { isLoop(it.asType()) } }?.let { param ->
      val value = getLoopValueType(param.asType())
      val target =
        when (value) {
          null -> CodeBlock.of($$"$T.class", TypeName.OBJECT)
          is DeclaredType ->
            if (value.typeArguments.isEmpty()) {
              CodeBlock.of(
                $$"$T.class",
                TypeName.get(value),
              )
            } else {
              CodeBlock.of($$"new $T<$T>() {}", TYPE_REF_TYPE, TypeName.get(value))
            }
          else -> CodeBlock.of($$"new $T<$T>() {}", TYPE_REF_TYPE, TypeName.get(value))
        }
      poke.addStatement($$"$T $L = $T.of(context, $L)", TypeName.get(param.asType()), LOOP_LOCAL, LOOPS_TYPE, target)
    }
    if (inner.returnType.kind == TypeKind.BOOLEAN) {
      poke.addStatement(
        $$"return this.$L.$L($L) ? $T.<$T>done(null) : $T.<$T>notDone()",
        ownerField,
        inner.simpleName,
        innerArgs,
        POKE_RESULT_TYPE,
        VOID_TYPE,
        POKE_RESULT_TYPE,
        VOID_TYPE,
      )
    } else {
      poke.addStatement($$"return this.$L.$L($L)", ownerField, inner.simpleName, innerArgs)
    }
    // The binding is a step of the run, before preExecute and outside the loop, so that a failure to read an argument or to make the
    // object fails the task and is retried, which a poke's failure handling (silentFail, neverFail) must not decide.
    val bind =
      MethodSpec
        .methodBuilder("bind")
        .addAnnotation(Override::class.java)
        .addModifiers(Modifier.PUBLIC)
        .addParameter(CONTEXT_TYPE, "context")
        .addParameter(CLIENT_TYPE, "client")
        .addException(Exception::class.java)
    val flatParams = decl.dataParams.filterNot { it.isTaskInput }
    if (flatParams.isNotEmpty()) {
      bind.addStatement($$"$T $L = $T.of(context, client, $L)", TASK_ARGS_TYPE, argsLocal, TASK_ARGS_TYPE, flatParams.size)
    }
    decl.dataParams.forEach { param ->
      val paramType = TypeName.get(param.type)
      if (param.isTaskInput) {
        bind.addStatement($$"this.$L = $T.bindInput(context, client, $T.class)", param.local, ARG_VALUES_TYPE, paramType)
      } else {
        bind.addStatement($$"this.$L = $L", param.local, positionalAccess(argsLocal, param))
      }
    }
    bind.addStatement($$"this.$L = new $T()", ownerField, owner)
    val sensor =
      TypeSpec
        .classBuilder(decl.className)
        .addModifiers(Modifier.PUBLIC, Modifier.FINAL, Modifier.STATIC)
        .superclass(ParameterizedTypeName.get(BASE_SENSOR_TYPE, result))
        .addSuperinterface(BOUND_SENSOR_TYPE)
        .addField(owner, ownerField, Modifier.PRIVATE)
    decl.dataParams.forEach { sensor.addField(TypeName.get(it.type), it.local, Modifier.PRIVATE) }
    sensor.addMethod(bind.build())
    sensor.addMethod(poke.build())
    sensorSettingsMethod(inner)?.let { sensor.addMethod(it) }
    return sensor.build()
  }

  /** The generated `onKill`, which calls [hook] on the object that runs the task method, once that object exists. */
  private fun buildKillMethod(
    owner: ClassName,
    hook: ExecutableElement,
  ): MethodSpec =
    MethodSpec
      .methodBuilder("onKill")
      .addAnnotation(Override::class.java)
      .addModifiers(Modifier.PUBLIC)
      .addParameter(CONTEXT_TYPE, "context")
      .addException(Exception::class.java)
      .addStatement($$"$T target = this.instance", owner)
      .beginControlFlow("if (target != null)")
      .addStatement($$"target.$L($L)", hook.simpleName, if (hook.parameters.isEmpty()) "" else "context")
      .endControlFlow()
      .build()

  /**
   * Collects the task method's data parameters — every parameter the SDK does
   * not inject — in declaration order. A parameter's index in the returned
   * list is the position it binds at: Java parameter names are not API, so
   * renaming one must never rebind an input.
   *
   * Each gets the local the generated body reads it into, which is its own
   * name unless that is one the body already uses: `execute`'s injected
   * `context` and `client` are in scope for the whole method, so a data
   * parameter sharing a name with one binds through a suffixed local instead.
   */
  private fun collectDataParams(method: ExecutableElement): List<DataParam> {
    val params = mutableListOf<DataParam>()
    val taken = mutableSetOf("context", "client", LOOP_LOCAL)
    with(processingEnv) {
      require(method.parameters.count { isLoop(it.asType()) } <= 1) {
        "Task method '${method.simpleName}' declares more than one Loop parameter"
      }
      for (param in method.parameters) {
        val type = param.asType()
        if (isType(type, CLIENT_TYPE) || isType(type, CONTEXT_TYPE) || isLoop(type)) continue
        val declaresTaskInput = isTaskInput(type)
        if (declaresTaskInput) validateTaskInput(method, param)
        val name = param.simpleName.toString()
        val local = generateSequence(name) { "${it}_" }.first { it !in taken }
        taken += local
        params += DataParam(type, name, local, params.size, declaresTaskInput)
      }
    }
    val inputs = params.filter { it.isTaskInput }
    require(inputs.size <= 1) {
      "Task method '${method.simpleName}' declares more than one TaskInput parameter: " +
        inputs.joinToString { "'${it.name}'" }
    }
    inputs.singleOrNull()?.let { input ->
      require(params.size == 1) {
        "Task method '${method.simpleName}' declares TaskInput parameter '${input.name}' and other data " +
          "parameters; a TaskInput owns the whole named-argument surface, so it must be the only one"
      }
    }
    return params
  }

  private fun ProcessingEnvironment.isTaskInput(type: TypeMirror): Boolean {
    val marker = elementUtils.getTypeElement(TASK_INPUT_TYPE.canonicalName()) ?: return false
    return !type.kind.isPrimitive && typeUtils.isAssignable(type, marker.asType())
  }

  /**
   * Checks at compile time that a [TaskInput] class can be populated at
   * runtime: [ArgValues.bindInput] assigns each public non-static non-final
   * field the argument it claims, by its [ArgName] value or by its own name
   * folded. Two fields whose names fold alike are rejected here rather than
   * at run time, since neither could be reached.
   */
  private fun ProcessingEnvironment.validateTaskInput(
    method: ExecutableElement,
    param: VariableElement,
  ) {
    val inputType =
      typeUtils.asElement(param.asType()) as? TypeElement
        ?: throw IllegalArgumentException(
          "TaskInput parameter '${param.simpleName}' of task method '${method.simpleName}' has no class type",
        )
    val hasNoArgConstructor =
      inputType.enclosedElements
        .filterIsInstance<ExecutableElement>()
        .any { it.kind == ElementKind.CONSTRUCTOR && it.parameters.isEmpty() && Modifier.PUBLIC in it.modifiers }
    require(hasNoArgConstructor) {
      "TaskInput class ${inputType.simpleName} needs a public no-argument constructor"
    }
    val claimed = mutableMapOf<String, String>()
    instanceFields(inputType).forEach { field ->
      require(Modifier.PUBLIC in field.modifiers && Modifier.FINAL !in field.modifiers) {
        "TaskInput field ${inputType.simpleName}.${field.simpleName} must be public and non-final " +
          "so the SDK can assign its binding"
      }
      val argName = field.getAnnotation(ArgName::class.java)?.value ?: field.simpleName.toString()
      val previous = claimed.put(foldArgName(argName), field.simpleName.toString())
      require(previous == null) {
        "TaskInput fields ${inputType.simpleName}.$previous and ${inputType.simpleName}.${field.simpleName} " +
          "claim argument names that differ only in case or underscores, which the fold cannot tell " +
          "apart; rename one of them"
      }
    }
  }

  /**
   * Every instance field [ArgValues.bindInput] will reach, subclass first —
   * the same walk up the superclass chain the runtime makes. Declared members
   * alone would miss an inherited field, and a private one would then surface
   * mid-run as the very failure the build-time check exists to prevent.
   */
  private fun ProcessingEnvironment.instanceFields(inputType: TypeElement): List<VariableElement> {
    val fields = mutableListOf<VariableElement>()
    var current: TypeElement? = inputType
    while (current != null && !current.qualifiedName.contentEquals("java.lang.Object")) {
      fields +=
        current.enclosedElements
          .filterIsInstance<VariableElement>()
          .filter { it.kind == ElementKind.FIELD && Modifier.STATIC !in it.modifiers }
      current = typeUtils.asElement(current.superclass) as? TypeElement
    }
    return fields
  }
}

/** The tasks and task groups one class declares. */
private class Scope(
  val tasks: List<TaskDeclaration>,
  val groups: List<GroupDeclaration>,
) {
  /** Every task of this scope and the groups beneath it, outermost first. */
  fun allTasks(): List<TaskDeclaration> = tasks + groups.flatMap { it.scope.allTasks() }

  /** Every group beneath this scope, parents before the groups nested in them. */
  fun allGroups(): List<GroupDeclaration> = groups.flatMap { listOf(it) + it.scope.allGroups() }
}

/** One `@Airflow.TaskGroup` class, and what it declares. */
private class GroupDeclaration(
  val element: TypeElement,
  val id: String,
  val fullId: String,
  val scope: Scope,
  /** The bound of an `@Airflow.Loop` class, and null for a plain task group. */
  val maxIterations: Int? = null,
) {
  /** The view method that reaches this group, named after the class it is declared as. */
  val accessor: String = element.simpleName.toString().replaceFirstChar(Char::lowercase)
}

/**
 * One [Airflow.Task]-annotated method with its resolved id and data parameters.
 * [owner] is the class that declares the task, and the generated body instantiates
 * that class. [classPath] lists the task-group classes that enclose the task. [onKill]
 * is the method of [owner] that stops the task.
 */
private class TaskDeclaration(
  val method: ExecutableElement,
  val id: String,
  val dataParams: List<DataParam>,
  val owner: TypeElement,
  val classPath: List<String> = emptyList(),
  val kind: TaskKind = TaskKind.TASK,
  val onKill: ExecutableElement? = null,
  /** SETUP or TEARDOWN for a method under that annotation, a trigger included; null otherwise. */
  val role: TaskKind? = null,
  /** Whether a loop holds the task, so its wiring-view method hands back a [LoopTaskRef]. */
  val inLoop: Boolean = false,
  /** Whether the task is `@Airflow.Mapped`, so its wiring-view method takes `MapInput`s and hands back a [MappedTaskRef]. */
  val mapped: Boolean = false,
  /**
   * The id the class declares the task under, without the group prefix, which an `@Airflow.On...Callback` names it by.
   */
  val localId: String = "",
) {
  val className: String =
    (classPath + method.simpleName.toString().replaceFirstChar(Char::uppercase)).joinToString("_")
}

/**
 * One data parameter of a task method, positioned among its peers, read into
 * [local] by the generated body. [isTaskInput] marks a [TaskInput] parameter,
 * which binds by field name instead.
 */
private class DataParam(
  val type: TypeMirror,
  val name: String,
  val local: String,
  val position: Int,
  val isTaskInput: Boolean,
)

private val OPERATOR_TYPE = ClassName.get(Operator::class.java)
private val BASE_SENSOR_TYPE = ClassName.get(BaseSensor::class.java)
private val POKE_RESULT_TYPE = ClassName.get(PokeResult::class.java)
private val SENSOR_SETTINGS_TYPE = ClassName.get(SensorSettings::class.java)
private val SENSOR_MODE_TYPE = ClassName.get(SensorMode::class.java)
private val FINAL_OBJECT_METHODS = setOf("wait", "notify", "notifyAll", "getClass", "equals")
private val DAG_DEF_TYPE = ClassName.get(DagDef::class.java)
private val TASK_DEF_TYPE = ClassName.get(TaskDef::class.java)
private val BUNDLE_TYPE = ClassName.get(Bundle::class.java)
private val CLIENT_TYPE = ClassName.get(Client::class.java)
private val CONTEXT_TYPE = ClassName.get(Context::class.java)
private val TASK_INPUT_TYPE = ClassName.get(TaskInput::class.java)
private val TASK_ARGS_TYPE = ClassName.get(TaskArgs::class.java)
private val TYPE_REF_TYPE = ClassName.get(TypeRef::class.java)
private val ARG_VALUES_TYPE = ClassName.get(ArgValues::class.java)
private val DAG_SOURCE_TYPE = ClassName.get(DagSource::class.java)
private val REFS_TYPE = ClassName.get(Refs::class.java)
private val ARG_TYPE = ClassName.get(Arg::class.java)
private val MAP_INPUT_TYPE = ClassName.get(MapInput::class.java)
private val MAPPED_TASK_REF_TYPE = ClassName.get(MappedTaskRef::class.java)
private val TASK_HANDLE_TYPE = ClassName.get(TaskRef::class.java)
private val TASK_TYPE = ClassName.get(Task::class.java)
private val VALUE_TASK_TYPE = ClassName.get(ValueTask::class.java)
private val BOUND_SENSOR_TYPE = ClassName.get(BoundSensor::class.java)
private val STOPPABLE_TASK_TYPE = ClassName.get(StoppableTask::class.java)
private val CONDITION_TASK_TYPE = ClassName.get(ConditionTask::class.java)
private val CONDITION_REF_TYPE = ClassName.get(ConditionRef::class.java)
private val SWITCH_TASK_TYPE = ClassName.get(SwitchTask::class.java)
private val SWITCH_REF_TYPE = ClassName.get(SwitchRef::class.java)
private val TASK_CLASS_TYPE =
  ParameterizedTypeName.get(ClassName.get(Class::class.java), WildcardTypeName.subtypeOf(TASK_TYPE))
private val TRIGGER_TYPE = ClassName.get(TriggerDagRun::class.java)
private val OPERATOR_TASK_TYPE = ClassName.get(OperatorTask::class.java)
private val VOID_TYPE = ClassName.get("java.lang", "Void")
private val BOXED_BOOLEAN_TYPE = ClassName.get("java.lang", "Boolean")
private val DEPS_TYPE = ClassName.get(Deps::class.java)
private val GROUP_TYPE = DEPS_TYPE.nestedClass("TaskGroup")
private val LIST_TYPE = ClassName.get(List::class.java)
private val MAP_TYPE = ClassName.get(Map::class.java)
private val LOOP_TYPE = ClassName.get(Loop::class.java)
private val LOOPS_TYPE = ClassName.get(Loops::class.java)
private val LOOP_DECISION_TYPE = ClassName.get(LoopDecision::class.java)
private val LOOP_TASK_REF_TYPE = ClassName.get(LoopTaskRef::class.java)
private val UNTIL_TASK_TYPE = ClassName.get(UntilTask::class.java)
private val XCOM_SEQUENCE_TYPE = ClassName.get(XComSequence::class.java)

private val CALLBACK_CONTEXT_TYPE = ClassName.get(CallbackContext::class.java)

/** The names of the parameters of the lambda that hands a callback method to the SDK, unless a data parameter has one. */
private const val CALLBACK_CONTEXT_LOCAL = "airflowContext"
private const val CALLBACK_CLIENT_LOCAL = "airflowClient"

/**
 * The settings that a task which runs an operator that Python implements refuses when the Dag is built, which the SDK
 * lists as `PythonOperatorSettings.rejected`. Only the refusal's wording depends on this list, so a key missing here
 * is refused all the same, naming the method that the generated code calls.
 */
private val PYTHON_REFUSED_SETTINGS = setOf("do_xcom_push", "map_index_template", "email_on_failure", "email_on_retry")

private val CALLBACK_ANNOTATION_NAMES =
  setOf("OnSuccessCallback", "OnFailureCallback", "OnExecuteCallback", "OnRetryCallback", "OnSkippedCallback")
    .flatMap {
      listOf("org.apache.airflow.sdk.Airflow.$it", "org.apache.airflow.sdk.Airflow.$it.Container")
    }.toSet()

/** The callback annotations, with the method of a [DagDef] or a [TaskDef] that takes what they annotate. */
private enum class CallbackKind(
  val spelling: String,
  /** The method of [DagDef] and [TaskDef] that adds a callback of this kind. */
  val method: String,
  /** What Python calls the callback, which an error names when a Dag has none of the kind. */
  val pythonName: String,
  /** Whether a Dag has a callback of this kind, or only a task does. */
  val takesDag: Boolean,
  val tasksOf: (ExecutableElement) -> List<String>,
) {
  ON_EXECUTE(
    "@Airflow.OnExecuteCallback",
    "onExecuteCallback",
    "on_execute_callback",
    false,
    { m -> m.getAnnotationsByType(Airflow.OnExecuteCallback::class.java).map { it.task } },
  ),
  ON_SUCCESS(
    "@Airflow.OnSuccessCallback",
    "onSuccessCallback",
    "on_success_callback",
    true,
    { m -> m.getAnnotationsByType(Airflow.OnSuccessCallback::class.java).map { it.task } },
  ),
  ON_FAILURE(
    "@Airflow.OnFailureCallback",
    "onFailureCallback",
    "on_failure_callback",
    true,
    { m -> m.getAnnotationsByType(Airflow.OnFailureCallback::class.java).map { it.task } },
  ),
  ON_RETRY(
    "@Airflow.OnRetryCallback",
    "onRetryCallback",
    "on_retry_callback",
    false,
    { m -> m.getAnnotationsByType(Airflow.OnRetryCallback::class.java).map { it.task } },
  ),
  ON_SKIPPED(
    "@Airflow.OnSkippedCallback",
    "onSkippedCallback",
    "on_skipped_callback",
    false,
    { m -> m.getAnnotationsByType(Airflow.OnSkippedCallback::class.java).map { it.task } },
  ),
}

/** One callback annotation on a method, with the task it names, which is empty for the Dag's own. */
private class DeclaredCallback(
  val kind: CallbackKind,
  val task: String,
)

/** The local the generated body reads a task method's injected `Loop<T>` into. */
private const val LOOP_LOCAL = "airflowLoop"

/** The most seconds a sensor duration of an annotation holds, as `SensorSettings` limits it. */
private const val MAX_SENSOR_SECONDS_ANNOTATION = 86399999999999L

/** Whether [t] is `Loop` or `Loop<T>`. */
private fun ProcessingEnvironment.isLoop(t: TypeMirror): Boolean = isErasure(t, LOOP_TYPE)

/** Whether [t] is `XComSequence` or `XComSequence<E>`. */
private fun ProcessingEnvironment.isSequence(t: TypeMirror): Boolean = isErasure(t, XCOM_SEQUENCE_TYPE)

private fun ProcessingEnvironment.isErasure(
  t: TypeMirror,
  c: ClassName,
): Boolean =
  t.kind == TypeKind.DECLARED &&
    typeUtils.isSameType(typeUtils.erasure(t), typeUtils.erasure(elementUtils.getTypeElement(c.canonicalName()).asType()))

/** The `T` of a `Loop<T>`, or null for a raw `Loop` or `Loop<?>`. */
private fun getLoopValueType(t: TypeMirror): TypeMirror? =
  (t as? DeclaredType)?.typeArguments?.singleOrNull()?.takeIf { it.kind != TypeKind.WILDCARD }

/** The `E` of an `XComSequence<E>`, as the type a [LoopTaskRef] carries; `Object` for a raw one. */
private fun getSequenceElement(t: TypeMirror): TypeName =
  (t as? DeclaredType)?.typeArguments?.singleOrNull()?.let { TypeName.get(it).boxIfPossible() } ?: TypeName.OBJECT

private const val DAG_ANNOTATION = "org.apache.airflow.sdk.Airflow.Dag"
private const val TIMETABLE_TYPE_NAME = "org.apache.airflow.sdk.Timetable"

/**
 * What a declared task is, and the annotation that declares it. A decider
 * differs from a plain task in what it implements and in what its wiring-view
 * method hands back, but carries the same configuration attributes.
 */
private enum class TaskKind(
  val annotation: String,
  val spelling: String,
  /** Method the generated class implements, and the type its wiring view hands back. */
  val bodyMethod: String,
  val taskInterface: ClassName,
  val refType: ClassName?,
  /** The `TaskDef` factory that declares the task with its role, for a setup or a teardown. */
  val factory: String? = null,
) {
  TASK("org.apache.airflow.sdk.Airflow.Task", "@Airflow.Task", "call", VALUE_TASK_TYPE, null),
  SENSOR("org.apache.airflow.sdk.Airflow.Task.Sensor", "@Airflow.Task.Sensor", "poke", BASE_SENSOR_TYPE, null),
  SETUP("org.apache.airflow.sdk.Airflow.Setup", "@Airflow.Setup", "call", VALUE_TASK_TYPE, null, "setup"),
  TEARDOWN("org.apache.airflow.sdk.Airflow.Teardown", "@Airflow.Teardown", "call", VALUE_TASK_TYPE, null, "teardown"),
  TRIGGER("org.apache.airflow.sdk.Airflow.Task", "@Airflow.Task", "execute", TASK_TYPE, null),
  OPERATOR("org.apache.airflow.sdk.Airflow.Task", "@Airflow.Task", "execute", TASK_TYPE, null),
  CONDITION("org.apache.airflow.sdk.Airflow.If", "@Airflow.If", "decide", CONDITION_TASK_TYPE, CONDITION_REF_TYPE),
  SWITCH("org.apache.airflow.sdk.Airflow.Switch", "@Airflow.Switch", "choose", SWITCH_TASK_TYPE, SWITCH_REF_TYPE),
  UNTIL("org.apache.airflow.sdk.Airflow.Until", "@Airflow.Until", "check", UNTIL_TASK_TYPE, null),
  ;

  /** Whether the method runs when the Dag is built and hands back what to run, so the processor generates no task class for it. */
  val runsAtBuild: Boolean get() = this == TRIGGER || this == OPERATOR

  companion object {
    /**
     * The kinds an annotation declares. TRIGGER and OPERATOR are left out: it shares
     * [TASK]'s annotation and is told apart by the method's return type.
     */
    val declaring = listOf(TASK, SENSOR, SETUP, TEARDOWN, CONDITION, SWITCH, UNTIL)
  }
}

/** Whether this annotation is the one [name] qualifies. */
private fun AnnotationMirror.names(name: String): Boolean = (annotationType.asElement() as TypeElement).qualifiedName.contentEquals(name)

private val RESERVED_VIEW_NAMES =
  setOf(
    "depends",
    "lit",
    "expand",
    "expandEntries",
    "clone",
    "equals",
    "finalize",
    "getClass",
    "hashCode",
    "notify",
    "notifyAll",
    "toString",
    "wait",
  )

/**
 * What a group's view inherits from `Deps.TaskGroup`, on top of
 * [RESERVED_VIEW_NAMES]. Read from the interface so it cannot drift when a
 * member is added there.
 */
private val RESERVED_GROUP_VIEW_NAMES: Set<String> =
  Deps.TaskGroup::class.java
    .methods
    .filterNot { ReflectModifier.isStatic(it.modifiers) }
    .map { it.name }
    .toSet()

private val DAG_STRUCTURAL_ATTRIBUTES = setOf("id", "to")
private val TASK_STRUCTURAL_ATTRIBUTES = setOf("id")

/** The attributes of the sensor annotations that are Python's sensor settings. */
private val SENSOR_ATTRIBUTES =
  setOf("mode", "pokeInterval", "timeout", "maxWait", "exponentialBackoff", "softFail", "neverFail", "silentFail")

private fun TypeName.boxIfPossible(): TypeName = if (this == TypeName.VOID || isPrimitive) box() else this

private fun ProcessingEnvironment.isType(
  t: TypeMirror,
  c: ClassName,
): Boolean = typeUtils.isSameType(t, elementUtils.getTypeElement(c.canonicalName()).asType())

/**
 * Emits the read for one flat data parameter, bound at its position. A
 * primitive parameter cannot hold null, so `require` fails with a clear
 * [MissingXComException] when the binding resolves to nothing; boxed and
 * reference parameters take `get` and receive null instead.
 *
 * A parameter whose declared type has type arguments reads through [TypeRef]
 * so its element type survives the decode — a cast cannot express
 * `List<String>`, and erasure would let one succeed over a list of numbers
 * and fail much later at the first element read.
 */
private fun positionalAccess(
  argsLocal: String,
  param: DataParam,
): CodeBlock {
  val type = TypeName.get(param.type)
  val reader = if (type.isPrimitive) "require" else "get"
  val target =
    if (type is ParameterizedTypeName) {
      CodeBlock.of($$"new $T<$T>() {}", TYPE_REF_TYPE, type)
    } else {
      CodeBlock.of($$"$T.class", type.box())
    }
  return CodeBlock.of($$"$L.$L($L, $L)", argsLocal, reader, param.position, target)
}
