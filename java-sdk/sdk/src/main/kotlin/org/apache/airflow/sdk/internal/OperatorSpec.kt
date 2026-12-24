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

package org.apache.airflow.sdk.internal

import org.apache.airflow.sdk.Airflow
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.provider.Operator
import org.apache.airflow.sdk.provider.ProviderOperator
import java.lang.reflect.Field
import java.lang.reflect.Modifier
import java.lang.reflect.ParameterizedType
import java.lang.reflect.Type
import java.lang.reflect.TypeVariable
import java.lang.reflect.WildcardType
import java.time.Duration
import java.time.Instant
import java.time.OffsetDateTime
import java.util.concurrent.ConcurrentHashMap

/** The three Java types that JSON has no form for and that a [ParamField] of exactly that type converts. */
internal enum class ParamKind {
  DURATION,
  INSTANT,
  OFFSET_DATE_TIME,
  OTHER,
}

/**
 * One argument of an operator: an `@Airflow.Param` field of an operator class, or a parameter that a binding of a
 * Python operator names, which has no field.
 *
 * @property javaName The name a message and a binding's builder call the argument by: the field's name.
 * @property type The type the argument has in Java.
 * @property pythonName The argument's name in Python: the annotation's `name`, else the field's name in snake_case.
 * @property javaField The field, for an argument of an operator class; null for one of a binding.
 */
internal class ParamField(
  val javaName: String,
  val type: Type,
  val pythonName: String,
  val required: Boolean,
  val templated: Boolean,
  val javaField: Field?,
) {
  constructor(javaField: Field, pythonName: String, required: Boolean, templated: Boolean) :
    this(javaField.name, javaField.genericType, pythonName, required, templated, javaField)

  /** The class the argument's type erases to. */
  val rawType: Class<*> =
    when (type) {
      is Class<*> -> type
      is ParameterizedType -> type.rawType as Class<*>
      else -> Any::class.java
    }

  val kind: ParamKind =
    when (rawType) {
      Duration::class.java -> ParamKind.DURATION
      Instant::class.java -> ParamKind.INSTANT
      OffsetDateTime::class.java -> ParamKind.OFFSET_DATE_TIME
      else -> ParamKind.OTHER
    }

  /** How the argument is named in a message: `Class.field`, or the name alone for a binding's. */
  val label: String get() = javaField?.let { "${it.declaringClass.simpleName}.${it.name}" } ?: javaName

  /** The field, which only an argument of an operator class has; the runtime sets it. */
  val field: Field get() = checkNotNull(javaField) { "argument '$javaName' belongs to a binding, which has no field to set" }
}

/**
 * What the SDK knows about one operator class from reflection: its Python identity, its arguments, and which optional
 * methods it overrides. Computed once for each class.
 */
internal class OperatorSpec private constructor(
  val operatorClass: Class<*>,
  val provider: ProviderOperator,
  val params: List<ParamField>,
) {
  val module: String get() = provider.module
  val pythonClassName: String get() = provider.name

  /** The arguments that Airflow renders before `preExecute`. */
  val templatedParams: List<ParamField> get() = params.filter { it.templated }

  /** `R` of `Operator<R>`, as a class, or null when the class leaves it as a type variable. */
  val resultClass: Class<*>? = resultClassOf(operatorClass)

  /** Whether the task has a result to push: `Operator<Void>` has none. */
  val returnsValue: Boolean get() = resultClass != Void::class.java

  val hasPreExecute: Boolean = overrides("preExecute", Context::class.java, Client::class.java)
  val hasPostExecute: Boolean = overrides("postExecute", Context::class.java, Client::class.java, Any::class.java)
  val hasOnKill: Boolean = overrides("onKill", Context::class.java, Client::class.java)

  /** Methods that have the name of an optional one but another signature, so they override nothing. */
  val mistypedHooks: List<String> = findMistypedHooks()

  fun paramByPythonName(name: String): ParamField? = params.firstOrNull { it.pythonName == name }

  fun paramByFieldName(name: String): ParamField? = params.firstOrNull { it.javaName == name }

  /**
   * Whether the class overrides the optional method [name] of [Operator]: it declares a method with that signature that
   * is not a forwarding stub, or inherits one from a type that overrides it. Kotlin gives a class that overrides none a stub
   * that calls the interface's method, which is no override.
   */
  private fun overrides(
    name: String,
    vararg types: Class<*>,
  ): Boolean {
    val found =
      try {
        operatorClass.getMethod(name, *types)
      } catch (e: NoSuchMethodException) {
        return false
      }
    if (found.declaringClass == Operator::class.java) return false
    // A generic result gives the class a synthetic bridge and the method with its own type: the method is the one to look at.
    // Kotlin marks its forwarding stubs as bridges, which are not synthetic.
    val declared =
      generateSequence<Class<*>>(operatorClass) { it.superclass }
        .takeWhile { it != Any::class.java }
        .flatMap { it.declaredMethods.asSequence() }
        .firstOrNull { it.name == name && !it.isSynthetic && it.parameterCount == types.size && isOverride(it) }
    return declared == null || !ForwardingStubs.isStub(declared, Operator::class.java)
  }

  private fun findMistypedHooks(): List<String> {
    val hooks = setOf("preExecute", "postExecute", "onKill")
    val found = mutableListOf<String>()
    var current: Class<*>? = operatorClass
    while (current != null && current != Any::class.java) {
      current.declaredMethods
        .filter { it.name in hooks && !it.isSynthetic && !isOverride(it) }
        .forEach { found += "${it.name}(${it.parameterTypes.joinToString { type -> type.simpleName }})" }
      current = current.superclass
    }
    return found
  }

  /** Whether [method], which has the name of an optional one, has the signature that overrides it. */
  private fun isOverride(method: java.lang.reflect.Method): Boolean {
    val types = method.parameterTypes
    val shape =
      types.size == (if (method.name == "postExecute") 3 else 2) && types[0] == Context::class.java && types[1] == Client::class.java
    val result = method.name != "postExecute" || resultFits(method, types[2])
    return shape && result && Modifier.isPublic(method.modifiers) && !Modifier.isStatic(method.modifiers)
  }

  /**
   * Whether [type], the result parameter of a `postExecute` that [method] declares, is what the interface method has for this
   * class: `R` itself, or what a generic base class erases its own type variable to, which `R` is assignable to. A primitive
   * counts only for a Kotlin class, which gives `postExecute(..., Int)` a synthetic bridge to the `Object` signature; a Java
   * class with an `int` parameter has none, and overrides nothing.
   */
  private fun resultFits(
    method: java.lang.reflect.Method,
    type: Class<*>,
  ): Boolean {
    val result = resultClass
    if (type.isPrimitive) {
      val bridged =
        method.declaringClass.declaredMethods.any {
          it.isSynthetic && it.name == method.name && it.parameterCount == 3 && it.parameterTypes[2] == Any::class.java
        }
      return bridged && (result == null || type == result.kotlin.javaPrimitiveType)
    }
    return result?.let { type.isAssignableFrom(it) } ?: true
  }

  companion object {
    private val specs = ConcurrentHashMap<Class<*>, OperatorSpec>()

    /**
     * The spec of [operatorClass], which implements [Operator], carries [ProviderOperator], and has public,
     * non-static, non-final `@Airflow.Param` fields, its superclasses' first.
     *
     * @throws IllegalArgumentException if the class is none of these, or two fields take one Python name.
     */
    fun of(operatorClass: Class<*>): OperatorSpec = specs.computeIfAbsent(operatorClass) { build(it) }

    private fun build(operatorClass: Class<*>): OperatorSpec {
      require(Operator::class.java.isAssignableFrom(operatorClass)) {
        "${operatorClass.name} must implement org.apache.airflow.sdk.provider.Operator"
      }
      val provider =
        requireNotNull(operatorClass.getAnnotation(ProviderOperator::class.java)) {
          "${operatorClass.name} has no @ProviderOperator, which names the Python class it stands for"
        }
      val hierarchy = generateSequence<Class<*>>(operatorClass) { it.superclass }.takeWhile { it != Any::class.java }.toList().reversed()
      val params =
        hierarchy.flatMap { cls ->
          cls.declaredFields.filter { it.isAnnotationPresent(Airflow.Param::class.java) }.map { field ->
            require(Modifier.isPublic(field.modifiers) && !Modifier.isStatic(field.modifiers) && !Modifier.isFinal(field.modifiers)) {
              "@Param field '${field.name}' of ${cls.name} must be public, non-static and non-final"
            }
            field.isAccessible = true
            val annotation = field.getAnnotation(Airflow.Param::class.java)
            val pythonName = annotation.name.ifEmpty { OperatorNames.snakeCase(field.name) }
            require(OperatorNames.PYTHON_IDENTIFIER.matches(pythonName)) {
              "@Param field '${field.name}' of ${cls.name} has the Python name '$pythonName', which is not a Python identifier"
            }
            ParamField(field, pythonName, annotation.required, annotation.templated)
          }
        }
      params.groupBy { it.pythonName }.values.firstOrNull { it.size > 1 }?.let { clash ->
        throw IllegalArgumentException(
          "@Param fields '${clash[0].javaName}' and '${clash[1].javaName}' of ${operatorClass.name} both take the " +
            "Python name '${clash[0].pythonName}'",
        )
      }
      return OperatorSpec(operatorClass, provider, params)
    }

    /** `R` of the `Operator<R>` that [cls] implements, as a class, or null when it is not fixed to one. */
    private fun resultClassOf(cls: Class<*>): Class<*>? {
      val bound = mutableMapOf<TypeVariable<*>, Type>()

      fun resolve(type: Type?): Class<*>? =
        when (type) {
          is Class<*> -> type
          is ParameterizedType -> type.rawType as Class<*>
          is TypeVariable<*> -> bound[type]?.let { resolve(it) }
          is WildcardType -> resolve(type.upperBounds.firstOrNull())
          else -> null
        }

      fun walk(type: Type?): Class<*>? {
        val raw =
          when (type) {
            is Class<*> -> type
            is ParameterizedType -> {
              val rawClass = type.rawType as Class<*>
              rawClass.typeParameters.zip(type.actualTypeArguments).forEach { (variable, argument) ->
                bound[variable] = if (argument is TypeVariable<*>) bound[argument] ?: argument else argument
              }
              if (rawClass == Operator::class.java) return resolve(type.actualTypeArguments.single())
              rawClass
            }
            else -> return null
          }
        return (raw.genericInterfaces.asSequence() + sequenceOf(raw.genericSuperclass)).firstNotNullOfOrNull { walk(it) }
      }
      return walk(cls)
    }
  }
}

/**
 * @suppress
 *
 * How an operator's Python names are made and checked. Public so that the annotation processor checks them with the
 * rule the runtime uses; not user-facing API.
 */
object OperatorNames {
  /** A Python identifier in ASCII, which is what a Python argument name and class name are. */
  @JvmField
  val PYTHON_IDENTIFIER = Regex("[A-Za-z_][A-Za-z0-9_]*")

  /** `jobName` as `job_name`, and `HTTPServer` as `http_server`. */
  fun snakeCase(name: String): String =
    name
      .replace(Regex("([A-Z]+)([A-Z][a-z])"), "$1_$2")
      .replace(Regex("([a-z0-9])([A-Z])"), "$1_$2")
      .lowercase()
}
