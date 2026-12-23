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

import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.Task

/**
 * @suppress
 *
 * A [Task] that hands its result to the runner, which pushes it, instead of pushing it itself. Public so that
 * processor-generated classes can implement it; not user-facing API.
 */
interface ValueTask : Task {
  /** Runs the task and returns what it returned: `null` for a `void` method, and for a method that returned `null`. */
  @Throws(Exception::class)
  fun call(
    context: Context,
    client: Client,
  ): Any?

  @Throws(Exception::class)
  override fun execute(
    context: Context,
    client: Client,
  ) {
    call(context, client)
  }

  /**
   * Whether [call]'s result is the task's `return_value`. A `null` result is one, as in released 1.0.0, which pushed
   * `null` for every non-`void` method; only a `void` method has no result, and the generated class says so.
   */
  fun returnsValue(): Boolean = true
}
