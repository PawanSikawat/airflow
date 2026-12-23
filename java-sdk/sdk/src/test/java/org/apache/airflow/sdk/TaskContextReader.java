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

import java.util.Arrays;
import java.util.List;

/** What a Java task reads from its context. It compiles only while the getters exist with these types. */
public final class TaskContextReader {
  private TaskContextReader() {}

  public static List<Object> read(Context context) {
    TaskInstance ti = context.ti;
    DagRun dagRun = ti.getDagRun();
    return Arrays.asList(
        ti.taskId,
        ti.mapIndex,
        ti.tryNumber,
        ti.getMaxTries(),
        ti.getStartDate(),
        dagRun.dagId,
        dagRun.runId,
        dagRun.getStartDate(),
        dagRun.getClearNumber(),
        dagRun.getPartitionKey(),
        dagRun.getPartitionDate(),
        dagRun.getTriggeringUserName(),
        dagRun.getNote());
  }
}
