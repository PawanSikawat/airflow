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

package org.apache.airflow.sdk;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** The Java spellings of ObjectStoragePath, which the ADR's example compiles against. */
class ObjectStoragePathJavaTest {
  @Test
  @DisplayName(
      "of takes a URL, or a URL with a connection and storage options, and the accessors are methods")
  void ofAndAccessors() {
    ObjectStoragePath base = ObjectStoragePath.of("s3://aws_default@airflow-tutorial-data/");
    ObjectStoragePath path = base.resolve("air_quality.json");

    assertEquals("s3", path.protocol());
    assertEquals(Optional.of("aws_default"), path.connId());
    assertEquals("airflow-tutorial-data", path.container());
    assertEquals("air_quality.json", path.key());
    assertEquals("air_quality.json", path.name());
    assertEquals("s3://aws_default@airflow-tutorial-data/air_quality.json", path.toString());
    assertEquals(Optional.empty(), ObjectStoragePath.of("/tmp/x").connId());

    Map<String, Object> options = new HashMap<>();
    options.put("anon", true);
    assertEquals(options, ObjectStoragePath.of("s3://b/k", "other", options).storageOptions());
    assertEquals(Optional.of("other"), ObjectStoragePath.of("s3://b/k", "other", options).connId());
  }

  @Test
  @DisplayName(
      "resolve takes several parts, a null URL is refused, and a bad one says how to write it")
  void resolveAndRefusals() {
    assertEquals("s3://b/a/b/c", ObjectStoragePath.of("s3://b").resolve("a", "b", "c").toString());
    assertEquals(
        "ObjectStoragePath.of: url cannot be null",
        assertThrows(IllegalArgumentException.class, () -> ObjectStoragePath.of(null))
            .getMessage());
    assertEquals(
        "ObjectStoragePath.resolve: part 2 is null",
        assertThrows(
                IllegalArgumentException.class,
                () -> ObjectStoragePath.of("s3://b").resolve("a", null))
            .getMessage());
    // A null array is not a null part: the Kotlin runtime refuses it, as it does for every vararg
    // of this SDK.
    assertThrows(
        NullPointerException.class, () -> ObjectStoragePath.of("s3://b").resolve((String[]) null));
    assertEquals(
        "ObjectStoragePath.of: \"a/b\" is not an object storage URL;"
            + " use scheme://[conn_id@]container/key or an absolute path",
        assertThrows(IllegalArgumentException.class, () -> ObjectStoragePath.of("a/b"))
            .getMessage());
  }

  @Test
  @DisplayName("two paths with one protocol, connection and text are equal and hash alike")
  void equality() {
    ObjectStoragePath a = ObjectStoragePath.of("s3://c@b/a/b/");
    ObjectStoragePath b = ObjectStoragePath.of("s3://c@b/a/b");

    assertEquals(a, b);
    assertEquals(a.hashCode(), b.hashCode());
  }
}
