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

import org.apache.airflow.sdk.NoStorageBackendException

/**
 * A backend as the registry holds it. The schemes of one backend share one [RegisteredBackend], which is how a copy
 * tells that the two ends of it have the same backend: `s3` and `s3a` do, and `s3` and `gs` do not. The comparison is
 * by identity, so two backends that are equal as values stay two.
 */
internal class RegisteredBackend(
  val backend: StorageBackend,
)

/** Maps a scheme to the backend that serves it. */
internal class StorageRegistry(
  vararg backends: StorageBackend,
) {
  private val byScheme = HashMap<String, RegisteredBackend>()

  init {
    backends.forEach(::register)
  }

  /**
   * Adds [backend] under each of its schemes.
   *
   * @throws IllegalArgumentException for a backend with no scheme and for a scheme that another backend serves, since
   *    which one wins would depend on the order of registration.
   */
  @Synchronized
  fun register(backend: StorageBackend) {
    val schemes = backend.schemes().map { it.lowercase(java.util.Locale.ROOT) }
    require(schemes.isNotEmpty()) { "The storage backend ${backend.javaClass.name} serves no scheme" }
    schemes.firstOrNull { it in byScheme }?.let { taken ->
      throw IllegalArgumentException(
        "The storage scheme \"$taken\" of ${backend.javaClass.name} is already served by ${byScheme.getValue(
          taken,
        ).backend.javaClass.name}",
      )
    }
    val registered = RegisteredBackend(backend)
    schemes.forEach { byScheme[it] = registered }
  }

  /** Takes the schemes of a backend out again. Only the tests of the path methods use it, to remove a backend they added. */
  @Synchronized
  fun unregister(vararg schemes: String) {
    schemes.forEach { byScheme.remove(it) }
  }

  /** The backend that serves [scheme], or a [NoStorageBackendException]. */
  @Synchronized
  fun lookup(scheme: String): RegisteredBackend = byScheme[scheme] ?: throw NoStorageBackendException(scheme)

  companion object {
    /** The backends of this build. Only the file backend is in it, because nothing outside the SDK can register one. */
    val default = StorageRegistry(FileBackend)
  }
}
