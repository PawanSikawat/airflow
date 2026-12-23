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

import java.io.DataInputStream
import java.lang.invoke.MethodType
import java.lang.reflect.Method

/**
 * Tells a method the author wrote from the forwarding stub that Kotlin generates in a class that implements an interface
 * and overrides none of its default methods: the stub only calls the interface's own method, so the class does not
 * override it. `getMethod(...).declaringClass` names the class for such a stub, which would make every Kotlin operator
 * look like one that overrides `preExecute`, `postExecute` and `onKill`.
 *
 * The bytes of the class are read for this, because Java reflection does not mark a stub. A class whose bytes cannot be
 * read is taken to override what it declares.
 */
internal object ForwardingStubs {
  private const val BOX = 0xb8
  private const val INVOKESPECIAL = 0xb7
  private const val RETURN = 0xb1

  /** Whether [method] does nothing but call the method of [iface] with its own name and descriptor. */
  fun isStub(
    method: Method,
    iface: Class<*>,
  ): Boolean {
    val owner = method.declaringClass
    val resource = owner.name.replace('.', '/') + ".class"
    val bytes =
      (owner.classLoader?.getResourceAsStream(resource) ?: ClassLoader.getSystemResourceAsStream(resource))
        ?.use { it.readBytes() } ?: return false
    val descriptor = MethodType.methodType(method.returnType, method.parameterTypes).toMethodDescriptorString()
    // The stub of a generic result has its own type in its descriptor and calls the interface's erased one.
    val target = iface.methods.firstOrNull { it.name == method.name && it.parameterCount == method.parameterCount } ?: return false
    val targetDescriptor = MethodType.methodType(target.returnType, target.parameterTypes).toMethodDescriptorString()
    // The stub of a class that implements an interface between this one and the class calls that interface's method. It is
    // still no override when that method is the one the interface declares.
    val reachesInterface = { internalName: String ->
      try {
        Class
          .forName(
            internalName.replace('/', '.'),
            false,
            owner.classLoader,
          ).getMethod(method.name, *target.parameterTypes)
          .declaringClass ==
          iface
      } catch (e: ReflectiveOperationException) {
        false
      } catch (e: LinkageError) {
        false
      }
    }
    return try {
      callsOnlyTheInterface(bytes, method.name, descriptor, reachesInterface, targetDescriptor)
    } catch (e: java.io.IOException) {
      false
    } catch (e: IllegalStateException) {
      false
    }
  }

  private fun callsOnlyTheInterface(
    bytes: ByteArray,
    name: String,
    descriptor: String,
    reachesInterface: (String) -> Boolean,
    targetDescriptor: String,
  ): Boolean {
    val input = DataInputStream(bytes.inputStream())
    input.skipBytes(8)
    val count = input.readUnsignedShort()
    val utf8 = mutableMapOf<Int, String>()
    val classes = mutableMapOf<Int, Int>()
    val refs = mutableMapOf<Int, Pair<Int, Int>>()
    val nameAndTypes = mutableMapOf<Int, Pair<Int, Int>>()
    var index = 1
    while (index < count) {
      when (val tag = input.readUnsignedByte()) {
        1 -> utf8[index] = input.readUTF()
        3, 4 -> input.skipBytes(4)
        5, 6 -> {
          input.skipBytes(8)
          index++
        }
        7 -> classes[index] = input.readUnsignedShort()
        8, 16, 19, 20 -> input.skipBytes(2)
        9 -> input.skipBytes(4)
        10, 11 -> refs[index] = input.readUnsignedShort() to input.readUnsignedShort()
        12 -> nameAndTypes[index] = input.readUnsignedShort() to input.readUnsignedShort()
        15 -> input.skipBytes(3)
        17, 18 -> input.skipBytes(4)
        else -> error("Unknown constant pool tag $tag")
      }
      index++
    }
    input.skipBytes(6)
    repeat(input.readUnsignedShort()) { input.skipBytes(2) }
    repeat(input.readUnsignedShort()) { skipAttributedMember(input) }
    repeat(input.readUnsignedShort()) {
      input.skipBytes(2)
      val memberName = utf8[input.readUnsignedShort()]
      val memberDescriptor = utf8[input.readUnsignedShort()]
      repeat(input.readUnsignedShort()) {
        val attribute = utf8[input.readUnsignedShort()]
        val length = input.readInt()
        if (memberName == name && memberDescriptor == descriptor && attribute == "Code") {
          input.skipBytes(4)
          val code = ByteArray(input.readInt()).also { input.readFully(it) }
          input.skipBytes(length - 8 - code.size)
          return isForward(code, refs, classes, nameAndTypes, utf8, name, reachesInterface, targetDescriptor)
        }
        input.skipBytes(length)
      }
    }
    return false
  }

  private fun skipAttributedMember(input: DataInputStream) {
    input.skipBytes(6)
    repeat(input.readUnsignedShort()) {
      input.skipBytes(2)
      input.skipBytes(input.readInt())
    }
  }

  /**
   * Loads of `this` and the arguments, with `Integer.valueOf` and the like for a primitive argument that the interface
   * takes boxed, then `invokespecial` of [iface]'s method of the same name and descriptor, and a return. Nothing else.
   */
  private fun isForward(
    code: ByteArray,
    refs: Map<Int, Pair<Int, Int>>,
    classes: Map<Int, Int>,
    nameAndTypes: Map<Int, Pair<Int, Int>>,
    utf8: Map<Int, String>,
    name: String,
    reachesInterface: (String) -> Boolean,
    targetDescriptor: String,
  ): Boolean {
    fun op(i: Int) = code[i].toInt() and 0xff

    fun ref(i: Int) = refs[(op(i + 1) shl 8) or op(i + 2)]
    var i = 0
    while (i < code.size) {
      when (op(i)) {
        // aload_0 to aload_3, and iload_3, lload_3, fload_3 and dload_3.
        0x2a, 0x2b, 0x2c, 0x2d, 0x1d, 0x21, 0x25, 0x29 -> i += 1
        BOX -> {
          val owner = ref(i)?.let { utf8[classes[it.first]] }
          if (owner == null || !owner.startsWith("java/lang/")) return false
          i += 3
        }
        INVOKESPECIAL -> {
          val target = ref(i) ?: return false
          val called = nameAndTypes[target.second]?.let { utf8[it.first] to utf8[it.second] } ?: return false
          return utf8[classes[target.first]]?.let(reachesInterface) == true &&
            called.first == name &&
            called.second == targetDescriptor &&
            i + 3 == code.size - 1 &&
            op(code.size - 1) == RETURN
        }
        else -> return false
      }
    }
    return false
  }
}
