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

import org.apache.airflow.sdk.provider.BaseSensor
import org.apache.airflow.sdk.provider.Operator
import java.lang.reflect.Modifier

/**
 * Whether this class overrides the optional method [name] of [Operator]: it declares a method with that signature that is not a
 * forwarding stub, or inherits one from a type that overrides it. The methods of [BaseSensor] itself are not overrides. Kotlin gives a class that overrides none a stub that calls the
 * interface's method, which is no override. [types] are the erased parameter types of the interface method.
 */
internal fun Class<*>.overridesOperatorHook(
  name: String,
  vararg types: Class<*>,
): Boolean {
  val found =
    try {
      getMethod(name, *types)
    } catch (e: NoSuchMethodException) {
      return false
    }
  // BaseSensor declares the three hooks itself, to keep a bridge out of the class that a Java subclass would override.
  if (found.declaringClass == Operator::class.java || found.declaringClass == BaseSensor::class.java) return false
  // A generic result gives the class a synthetic bridge and the method with its own type: the method is the one to look at.
  val declared =
    generateSequence<Class<*>>(this) { it.superclass }
      .takeWhile { it != Any::class.java }
      .flatMap { it.declaredMethods.asSequence() }
      .firstOrNull {
        it.name == name &&
          !it.isSynthetic &&
          it.parameterCount == types.size &&
          Modifier.isPublic(it.modifiers) &&
          !Modifier.isStatic(it.modifiers)
      }
  return declared == null || !ForwardingStubs.isStub(declared, Operator::class.java)
}
