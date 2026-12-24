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

import java.io.IOException

/**
 * Thrown by a read or a write of an [ObjectStoragePath] when no storage backend serves the scheme of the path. Test
 * for it with `catch` or [Class.isInstance]; [scheme] says which scheme it was.
 *
 * @property scheme The scheme that no backend serves, in lower case and without `://`.
 */
class NoStorageBackendException(
  private val scheme: String,
) : IOException("No storage backend for \"$scheme://\". This SDK build serves only the file and local schemes.") {
  /** The scheme that no backend serves, in lower case and without `://`. */
  fun scheme(): String = scheme

  private companion object {
    private const val serialVersionUID = 1L
  }
}
