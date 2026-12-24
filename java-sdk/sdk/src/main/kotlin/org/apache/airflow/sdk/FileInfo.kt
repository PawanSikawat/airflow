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

import java.time.Instant
import java.util.Optional
import java.util.OptionalLong

/**
 * Describes one object or directory in a store, as [ObjectStoragePath.stat] returns it.
 *
 * @property path The path as the store names it: `container/key`, with no scheme and no connection, and with no slash
 *    at the end of a directory. The root of a container is `container/`. A file on the machine of the task is its
 *    absolute path.
 * @property size The length of an object in bytes, or empty for a directory.
 * @property isDir Whether this is a directory, which an object store may keep as a marker object.
 * @property lastModified The last time the object changed, or empty when the store has none.
 */
class FileInfo(
  private val path: String,
  private val size: OptionalLong,
  private val isDir: Boolean,
  private val lastModified: Optional<Instant>,
) {
  /** The path as the store names it. */
  fun path(): String = path

  /** The length of an object in bytes, or empty for a directory. */
  fun size(): OptionalLong = size

  /** Whether this is a directory. */
  fun isDir(): Boolean = isDir

  /** The last time the object changed, or empty when the store has none. */
  fun lastModified(): Optional<Instant> = lastModified

  override fun equals(other: Any?): Boolean =
    other is FileInfo && path == other.path && size == other.size && isDir == other.isDir && lastModified == other.lastModified

  override fun hashCode(): Int = listOf(path, size, isDir, lastModified).hashCode()

  override fun toString(): String = "FileInfo(path=$path, size=$size, isDir=$isDir, lastModified=$lastModified)"
}
