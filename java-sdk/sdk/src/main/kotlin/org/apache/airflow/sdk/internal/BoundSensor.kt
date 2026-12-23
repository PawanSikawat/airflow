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

/**
 * @suppress
 *
 * A [org.apache.airflow.sdk.provider.BaseSensor] that has something to set up before it pokes: the generated sensor of an
 * annotated method reads its arguments and makes the object whose method it calls. The runner calls [bind] once for the run, with
 * the other construction steps, which is before `preExecute` and outside the loop and what `silentFail` and `neverFail` guard, so
 * a failure here fails the task at once, as Python's failing `render_templates` does, and is retried. Public so that
 * processor-generated classes can implement it; not user-facing API.
 */
interface BoundSensor {
  /** Reads what the sensor's pokes need and makes the object they run on. */
  @Throws(Exception::class)
  fun bind(
    context: Context,
    client: Client,
  )
}
