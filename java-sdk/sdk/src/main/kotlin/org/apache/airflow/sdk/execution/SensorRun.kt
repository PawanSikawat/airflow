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

package org.apache.airflow.sdk.execution

import java.time.OffsetDateTime

/**
 * What a sensor needs of the run it is in: how often this try has rescheduled, and when it first did. It is not on the public
 * [org.apache.airflow.sdk.Context], so a task cannot read the count (ADR-0013 decision 5).
 *
 * @property rescheduleCount `ti_context.task_reschedule_count`: the reschedules of this try.
 * @property firstStart `ti_context.first_task_reschedule_start_date`: the date of the try's first reschedule, which Airflow's API
 *    server records. It is `null` when the context has none.
 * @property fetchFirstStart Asks the supervisor for that date, for a context that has a count and no date. It returns `null`
 *    when the supervisor has none, and throws when it cannot answer.
 * @property getenv Reads the environment, for `AIRFLOW__SENSORS__DEFAULT_TIMEOUT`.
 */
internal class SensorRun(
  val rescheduleCount: Int = 0,
  val firstStart: OffsetDateTime? = null,
  val fetchFirstStart: (() -> OffsetDateTime?)? = null,
  val getenv: (String) -> String? = System::getenv,
)

/**
 * A sensor in reschedule mode that is not done: the run ends as `up_for_reschedule`, and Airflow runs the task again at [at].
 * It is Python's `AirflowRescheduleException`, and it is not a failure, so it carries no stack trace.
 */
internal class RescheduleException(
  val at: OffsetDateTime,
) : RuntimeException("the sensor asks to run again at $at", null, false, false)

/**
 * A sensor failure that Airflow does not retry: the sensor's own timeout, which is Python's `AirflowSensorTimeout` and ends the
 * task as failed whatever retries it has, and a misconfiguration that would fail the same way on every try.
 */
internal class SensorFailureException(
  message: String,
) : NonRetryableException(message)
