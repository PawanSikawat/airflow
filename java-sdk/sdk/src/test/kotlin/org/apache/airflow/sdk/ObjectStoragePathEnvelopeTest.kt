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

import com.fasterxml.jackson.core.type.TypeReference
import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.airflow.sdk.execution.Frame
import org.apache.airflow.sdk.execution.comm.SetXCom
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.comm.TIRunContext
import org.apache.airflow.sdk.execution.packAny
import org.apache.airflow.sdk.execution.unpackAny
import org.apache.airflow.sdk.internal.ArgValues
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.msgpack.core.MessagePack
import java.util.Optional
import org.apache.airflow.sdk.execution.comm.TaskInstance as CommTaskInstance

private const val CLASSNAME = "airflow.sdk.io.path.ObjectStoragePath"

private fun table(text: String): List<List<String>> = text.trim().lines().map { line -> line.split(" | ").map { it.trim() } }

// Each row is `URL | connection argument | storage options | path | conn_id | kwargs`, the last three as the envelope that
// Python's serde writes for ObjectStoragePath(URL, conn_id=..., **options), with the options in key order, run with
// apache-airflow-task-sdk on the core base. The connection argument of Python wins only when the URL has no connection, so
// no row has both.
private val envelopeRows =
  table(
    """
    s3://aws_default@bucket/key | - | {} | s3://aws_default@bucket/key | "aws_default" | {}
    s3://bucket | - | {} | s3://bucket/ | null | {}
    s3://b/a/b/ | - | {} | s3://b/a/b | null | {}
    s3://@b/k | - | {} | s3://b/k | null | {}
    s3://c@d@b/k | - | {} | s3://c@d@b/k | "c@d" | {}
    S3://B/K | - | {} | s3://B/K | null | {}
    gs://b/a/b/ | - | {} | gs://b/a/b/ | null | {}
    gs://c@b/a/b/ | - | {} | gs://c@b/a/b | "c" | {}
    memory://c@b/a/b/ | - | {} | memory://c@/b/a/b | "c" | {}
    abfs://c@acct/k | - | {} | abfs://c@acct/k | "c" | {}
    /tmp/x | - | {} | /tmp/x | null | {}
    /tmp/x/ | - | {} | /tmp/x | null | {}
    file:///tmp/z | - | {} | file:///tmp/z | null | {}
    local:///tmp/z | - | {} | local:///tmp/z | null | {}
    s3://b//a//b | - | {} | s3://b//a//b | null | {}
    s3://b/a b/ü | - | {} | s3://b/a b/ü | null | {}
    s3://b/a%20b | - | {} | s3://b/a%20b | null | {}
    s3://b/k | d | {} | s3://d@b/k | "d" | {}
    s3://b/k | - | {"anon":true} | s3://b/k | null | {"anon":true}
    s3://c@b/k | - | {"a":{"b":[1,"x",null,true]},"f":1.5,"i":5,"w":5.0,"big":9007199254740993,"neg":-7,"u":"é\"\\","z":[]} | s3://c@b/k | "c" | {"a":{"b":[1,"x",null,true]},"big":9007199254740993,"f":1.5,"i":5,"neg":-7,"u":"é\"\\","w":5.0,"z":[]}
    s3://b/k | - | {"e":{}} | s3://b/k | null | {"e":{}}
    """,
  )

private fun jsonOf(value: Any?) = ObjectMapper().writeValueAsString(value)

private fun fromRow(row: List<String>): ObjectStoragePath {
  val options = ObjectMapper().readValue(row[2], object : TypeReference<Map<String, Any?>>() {})
  return ObjectStoragePath.of(row[0], row[1].takeIf { it != "-" }, options)
}

private fun envelopeJson(row: List<String>) =
  """{"__classname__":"$CLASSNAME","__version__":1,"__data__":{"path":${jsonOf(row[3])},"conn_id":${row[4]},"kwargs":${row[5]}}}"""

private fun message(block: () -> Unit): String = assertThrows(IllegalArgumentException::class.java, block).message!!

private fun read(json: String): ObjectStoragePath? = ObjectMapper().readValue(json, ObjectStoragePath::class.java)

class ObjectStoragePathEnvelopeTest {
  @Test
  @DisplayName("a path is written as the bytes that Python's serde writes for it, kwargs always, in key order")
  fun bytesAreThoseOfPython() {
    for (row in envelopeRows) assertEquals(envelopeJson(row), jsonOf(fromRow(row)), row[0])
  }

  @Test
  @DisplayName("a path read back from its envelope is the path, with its connection and its storage options")
  fun roundTrip() {
    for (row in envelopeRows) {
      val path = fromRow(row)
      val back = read(envelopeJson(row))!!
      assertEquals(path, back, row[0])
      assertEquals(path.connId(), back.connId(), row[0])
      // An integer is an Int in the path that was built and a Long in the one that was read.
      assertEquals(jsonOf(path.storageOptions()), jsonOf(back.storageOptions()), row[0])
    }
  }

  @Test
  @DisplayName("a path that of or resolve returns reads back from its envelope as the same path, with its connection")
  fun resolveReadsBackFromItsEnvelope() {
    val bases =
      listOf(
        "s3://b",
        "s3://b/dir/",
        "gs://b/dir/",
        "http://h/a/",
        "abfss://b/dir",
        "memory://b/dir",
        "memory://c@/b",
        "file:///tmp/d",
        "/tmp/a",
      )
    val parts = listOf("", "a", "a/", "/x", "//x", "/x/y", "x//", "a b", "ü", "a?b", "a#b", "/", "//", "..")
    var read = 0
    for (base in bases) {
      for (connection in listOf(null, "c", "", "a@b", "a?b", "a\tb")) {
        for (part in parts) {
          val path =
            try {
              ObjectStoragePath.of(base, connection, mapOf("k" to listOf(1, "x"))).resolve(part)
            } catch (e: IllegalArgumentException) {
              continue
            }
          val back = read(jsonOf(path))!!
          val where = "$base with ${connection ?: "no connection"} / $part = $path"
          assertEquals(path, back, where)
          assertEquals(path.connId(), back.connId(), where)
          assertEquals(path.container(), back.container(), where)
          assertEquals(path.name(), back.name(), where)
          assertEquals(jsonOf(path), jsonOf(back), where)
          read++
        }
      }
    }
    assertTrue(read > 300, "$read paths")
  }

  @Test
  @DisplayName(
    "an empty conn_id is read as the connection of the path and written back, as Python does, and one that a URL cannot hold is refused",
  )
  fun emptyAndRefusedConnection() {
    val json = envelopeOf(data = """{"path":"s3://b/k","conn_id":"","kwargs":{}}""")
    assertEquals(Optional.of(""), read(json)!!.connId())
    assertEquals(json.replace(" ", ""), jsonOf(read(json)).replace(" ", ""))
    assertEquals(Optional.of(""), ObjectStoragePath.of("/tmp/x", "", null).connId())
    assertEquals(
      """{"__classname__":"$CLASSNAME","__version__":1,"__data__":{"path":"/tmp/x","conn_id":"","kwargs":{}}}""",
      jsonOf(ObjectStoragePath.of("/tmp/x", "", null)),
    )
    val refused =
      listOf(
        envelopeOf(data = """{"path":"s3://b/k","conn_id":"a?b"}""") to
          "ObjectStoragePath: the connection ID \"a?b\" has a \"?\" or \"#\", which the URL of a store cannot hold",
        envelopeOf(data = """{"path":"s3://b/k","conn_id":"a\tb"}""") to
          "ObjectStoragePath: \"a\\tb\" has a tab, a carriage return or a line feed, which Python drops without a word; remove it",
      )
    for ((bad, text) in refused) assertEquals(text, rootMessage { read(bad) }, bad)
    // A file path takes them, as the URL parser does.
    assertEquals(Optional.of("a?b"), read(envelopeOf(data = """{"path":"/tmp/x","conn_id":"a?b"}"""))!!.connId())
  }

  @Test
  @DisplayName("a float option stays a float and an integer option stays an integer, as Python writes them")
  fun numbersKeepTheirKind() {
    val path = ObjectStoragePath.of("s3://b/k", null, mapOf("w" to 5.0, "i" to 5, "big" to (1L shl 53) + 1, "f" to 1.5f))

    assertEquals(
      """{"big":9007199254740993,"f":1.5,"i":5,"w":5.0}""",
      jsonOf(
        path.toEnvelope()["__data__"].let {
          (it as Map<*, *>)["kwargs"]
        },
      ),
    )
    val back = read(jsonOf(path))!!
    assertEquals(mapOf("big" to (1L shl 53) + 1, "f" to 1.5, "i" to 5L, "w" to 5.0), back.storageOptions())
  }

  @Test
  @DisplayName("the envelope keeps its field order when a mapper orders map entries by key, as an operator's arguments do")
  fun orderOfFieldsInAnOperatorArgument() {
    val path = ObjectStoragePath.of("s3://c@b/k", null, mapOf("b" to 1, "a" to 2))

    val encoded = Frame.encodeOperatorValue(path) as Map<*, *>
    assertEquals(listOf("__classname__", "__version__", "__data__"), encoded.keys.toList())
    assertEquals(listOf("path", "conn_id", "kwargs"), (encoded["__data__"] as Map<*, *>).keys.toList())
    assertEquals(listOf("a", "b"), ((encoded["__data__"] as Map<*, *>)["kwargs"] as Map<*, *>).keys.toList())
  }

  @Test
  @DisplayName("a task's result and an XCom the task sets reach MessagePack as the envelope, and a path read from it is the path")
  fun throughTheWire() {
    val path = ObjectStoragePath.of("gs://c@b/a/b/", null, mapOf("n" to 1))
    val expected =
      mapOf(
        "__classname__" to CLASSNAME,
        "__version__" to 1L,
        "__data__" to mapOf("path" to "gs://c@b/a/b", "conn_id" to "c", "kwargs" to mapOf("n" to 1L)),
      )

    val request =
      SetXCom().also {
        it.key = "return_value"
        it.value = path
        it.dagId = "d"
        it.runId = "r"
        it.taskId = "t"
      }
    val raw =
      Frame.decodeRaw(
        org.msgpack.core.buffer.ArrayBufferInput(
          Frame
            .encodeRequest(1, request)
            .flatMap {
              it.toByteArray().toList()
            }.toByteArray(),
        ),
      )
    val body = raw.rawBody as Map<*, *>
    assertEquals(expected, body["value"])
    assertEquals(path, ArgValues.decode(body["value"], ObjectStoragePath::class.java))

    val packer = MessagePack.newDefaultBufferPacker()
    packer.packAny(Frame.encodeStateValue(path))
    assertEquals(expected, MessagePack.newDefaultUnpacker(packer.toByteArray()).unpackAny())
  }

  @Test
  @DisplayName("a path nested in a list, a map, a bean is written as an envelope, at any depth")
  fun nested() {
    val a = ObjectStoragePath.of("s3://c@b/a", null, mapOf("n" to 1))
    val b = ObjectStoragePath.of("/tmp/y")
    val one = envelope(a)
    val two = envelope(b)

    assertEquals(listOf(one, two), Frame.encodeStateValue(listOf(a, b)))
    assertEquals(
      mapOf("k" to one, "m" to mapOf("l" to listOf(two))),
      Frame.encodeStateValue(mapOf("k" to a, "m" to mapOf("l" to listOf(b)))),
    )
    assertEquals(mapOf("primary" to one, "missing" to null), Frame.encodeStateValue(Holder(a, null)))
  }

  /** A bean with public fields, which a task returns. */
  class Holder(
    @JvmField val primary: ObjectStoragePath?,
    @JvmField val missing: ObjectStoragePath?,
  )

  private fun envelope(path: ObjectStoragePath): Map<String, Any?> =
    ObjectMapper().readValue(jsonOf(path), object : TypeReference<Map<String, Any?>>() {})

  @Test
  @DisplayName("an envelope in a task argument, a list, a map or a field of a bean is read as a path")
  fun typedReads() {
    val a = ObjectStoragePath.of("s3://c@b/a", null, mapOf("n" to 1))
    val b = ObjectStoragePath.of("/tmp/y")
    val one = envelope(a)
    val two = envelope(b)

    assertEquals(a, ArgValues.decode(one, ObjectStoragePath::class.java))
    assertEquals(listOf(a, b), ArgValues.decode(listOf(one, two), object : TypeReference<List<ObjectStoragePath>>() {}.type))
    assertEquals(mapOf("k" to a), ArgValues.decode(mapOf("k" to one), object : TypeReference<Map<String, ObjectStoragePath>>() {}.type))
    val bean = ArgValues.decode(mapOf("primary" to one, "missing" to null), Fields::class.java) as Fields
    assertEquals(a, bean.primary)
    assertNull(bean.missing)
    assertNull(ArgValues.decode(null, ObjectStoragePath::class.java))
  }

  /** A bean with public fields, as a task takes for a TaskInput. */
  class Fields {
    @JvmField var primary: ObjectStoragePath? = null

    @JvmField var missing: ObjectStoragePath? = null
  }

  @Test
  @DisplayName("a value read with no type is the map, and Client.getXCom with the class reads the path")
  fun getXCom() {
    val value = envelope(ObjectStoragePath.of("s3://c@b/a"))
    val client = client(mapOf("t" to value))

    assertEquals(value, client.getXCom(taskId = "t"))
    assertEquals(ObjectStoragePath.of("s3://c@b/a"), client.getXCom(ObjectStoragePath::class.java, taskId = "t"))
    assertNull(client.getXCom(ObjectStoragePath::class.java, taskId = "missing"))
  }

  @Test
  @DisplayName("an XComSequence of paths reads each element, by offset, by slice and as a list")
  fun sequence() {
    val paths = listOf(ObjectStoragePath.of("s3://b/a"), ObjectStoragePath.of("/tmp/y"), ObjectStoragePath.of("gs://c@b/k"))
    val transport = LoopTransport(sequence = paths.map(::envelope))
    val sequence = Client(details(), transport).getXComSequence(ObjectStoragePath::class.java, taskId = "t")

    assertEquals(paths[1], sequence.get(1))
    assertEquals(paths.subList(0, 2), sequence.slice(0, 2))
    assertEquals(paths, sequence.toList())
  }

  private fun details() =
    StartupDetails().also { details ->
      details.ti =
        CommTaskInstance().also {
          it.dagId = "d"
          it.runId = "r"
          it.taskId = "t"
          it.tryNumber = 1
        }
      details.tiContext = TIRunContext()
    }

  private fun client(xcoms: Map<String, Any?>) = Client(details(), LoopTransport(xcoms = xcoms))

  @Test
  @DisplayName("null is read as null, and a bare string or a number is not an envelope")
  fun notEnvelopes() {
    assertNull(read("null"))
    for (json in listOf("\"s3://b/k\"", "5", "[]", "true")) {
      assertEquals("ObjectStoragePath: not an envelope of $CLASSNAME", message { read(json) }, json)
    }
  }

  private fun envelopeOf(
    version: String = "1",
    data: String = """{"path":"s3://b/k","conn_id":null,"kwargs":{}}""",
    classname: String = "\"$CLASSNAME\"",
  ) = """{"__classname__":$classname,"__version__":$version,"__data__":$data}"""

  @Test
  @DisplayName("an envelope that Python reads is read, and one that a typed value cannot hold is refused with the field")
  fun decodeRules() {
    val noVersion = "ObjectStoragePath: the envelope has no integer \"__version__\""
    val badVersion = { v: Int -> "ObjectStoragePath: cannot deserialize version $v with version 1" }
    val rows =
      listOf(
        envelopeOf(version = "-1") to "s3://b/k",
        envelopeOf(version = "0") to "s3://b/k",
        envelopeOf(version = "1") to "s3://b/k",
        // Python takes a missing or null kwargs since core accepts it, and ignores extra keys.
        envelopeOf(data = """{"path":"s3://b/k"}""") to "s3://b/k",
        envelopeOf(data = """{"path":"s3://b/k","conn_id":null,"kwargs":null}""") to "s3://b/k",
        envelopeOf(data = """{"path":"s3://b/k","extra":1}""") to "s3://b/k",
        envelopeOf(data = """{"path":"/tmp/x","conn_id":null,"kwargs":{}}""") to "/tmp/x",
        // The connection of the URL wins, an empty one too, and the field only when the URL has no "@".
        envelopeOf(data = """{"path":"s3://c@b/k","conn_id":"d","kwargs":{}}""") to "s3://c@b/k",
        envelopeOf(data = """{"path":"s3://@b/k","conn_id":"d","kwargs":{}}""") to "s3://b/k",
        envelopeOf(data = """{"path":"s3://b/k","conn_id":"d","kwargs":{}}""") to "s3://d@b/k",
        envelopeOf(data = """{"path":"s3://b/k","conn_id":"","kwargs":{}}""") to "s3://b/k",
      )
    for ((json, text) in rows) assertEquals(text, read(json).toString(), json)

    val refused =
      listOf(
        envelopeOf(version = "2") to badVersion(2),
        envelopeOf(version = "true") to noVersion,
        envelopeOf(version = "\"1\"") to noVersion,
        envelopeOf(version = "1.5") to noVersion,
        envelopeOf(version = "1.0") to noVersion,
        envelopeOf(version = "null") to noVersion,
        envelopeOf(version = "99999999999999999999") to noVersion,
        """{"__classname__":"$CLASSNAME","__data__":{"path":"s3://b/k"}}""" to noVersion,
        envelopeOf(classname = "\"other.Class\"") to "ObjectStoragePath: not an envelope of $CLASSNAME",
        """{"__version__":1,"__data__":{"path":"s3://b/k"}}""" to "ObjectStoragePath: not an envelope of $CLASSNAME",
        envelopeOf(data = "\"s3://b/k\"") to "ObjectStoragePath: the envelope has no object \"__data__\"",
        envelopeOf(data = "null") to "ObjectStoragePath: the envelope has no object \"__data__\"",
        envelopeOf(data = """{"conn_id":null}""") to "ObjectStoragePath: the envelope has no string \"path\"",
        envelopeOf(data = """{"path":5}""") to "ObjectStoragePath: the envelope has no string \"path\"",
        envelopeOf(data = """{"path":"a/b"}""") to
          "ObjectStoragePath: the envelope \"path\" is not a path: ObjectStoragePath.of: \"a/b\" is not an object storage URL; " +
          "use scheme://[conn_id@]container/key or an absolute path",
        envelopeOf(data = """{"path":"s3://b/k","conn_id":5}""") to "ObjectStoragePath: the envelope \"conn_id\" is not a string or null",
        envelopeOf(data = """{"path":"s3://b/k","conn_id":"a/b"}""") to "ObjectStoragePath: the envelope \"conn_id\" has a \"/\"",
        envelopeOf(data = """{"path":"s3://b/k","kwargs":[]}""") to "ObjectStoragePath: the envelope \"kwargs\" is not an object or null",
        envelopeOf(data = """{"path":"s3://b/k","kwargs":"x"}""") to "ObjectStoragePath: the envelope \"kwargs\" is not an object or null",
        envelopeOf(data = """{"path":"s3://b/k","kwargs":{"n":100000000000000000000}}""") to
          "ObjectStoragePath: the envelope \"kwargs\": storage options must be JSON: " +
          "storage options[\"n\"] holds a number MessagePack cannot hold",
        envelopeOf(data = """{"path":"s3://b/k","kwargs":{"conn_id":"x"}}""") to
          "ObjectStoragePath: the envelope \"kwargs\" has \"conn_id\", which Python's ObjectStoragePath refuses",
        envelopeOf(data = """{"path":"s3://b/k","kwargs":{"protocol":"s3"}}""") to
          "ObjectStoragePath: the envelope \"kwargs\" has \"protocol\", which Python's ObjectStoragePath refuses",
      )
    for ((json, text) in refused) assertEquals(text, rootMessage { read(json) }, json)
  }

  /** The text of the error that a read fails with, wherever Jackson wraps it. */
  private fun rootMessage(block: () -> Unit): String {
    val error = assertThrows(Exception::class.java, block)
    return generateSequence<Throwable>(error) { it.cause }
      .last()
      .message!!
      .lineSequence()
      .first()
  }

  @Test
  @DisplayName("kwargs with nested lists, whole floats and integers beyond 2^53 is read as typed, in key order")
  fun kwargsValues() {
    val path = read(envelopeOf(data = """{"path":"s3://b/k","kwargs":{"z":[1,[2,{"a":null}]],"a":5.0,"big":9007199254740993}}"""))!!

    assertEquals(mapOf("a" to 5.0, "big" to (1L shl 53) + 1, "z" to listOf(1L, listOf(2L, mapOf("a" to null)))), path.storageOptions())
    assertEquals(listOf("a", "big", "z"), path.storageOptions().keys.toList())
  }
}
