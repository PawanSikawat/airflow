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

import java.io.Serializable;

/**
 * A function of a Dag for something that happens to it: a Dag run ends, a task starts or ends, or a deadline is
 * missed.
 *
 * <p>It takes the {@link CallbackContext} that says what happened and a {@link Client} to read Variables, Connections
 * and XComs with.
 *
 * <p>A callback is {@link Serializable} so that the SDK can read the method a method reference names. A lambda is
 * fine wherever a Dag or a task takes a callback. {@link DagDef#deadline(DeadlineAlert...)} refuses a {@link
 * DeadlineAlert} that holds a {@code Callback}, whatever it is: a worker runs it through a coordinator, and that
 * needs a callback queue this SDK does not take. A deadline alert takes a {@link PythonCallback} or a {@link
 * PythonAsyncCallback}.
 *
 * @see DagDef#onFailureCallback(Callback...)
 * @see TaskRef#onFailureCallback(Callback...)
 */
@FunctionalInterface
public interface Callback extends Serializable {
  /**
   * Runs the callback.
   *
   * @param context What the callback is about: the task instance, the Dag run, the error or the missed deadline,
   *     whichever applies.
   * @param client The task's own client for a callback of a task's own run. For a callback of a Dag run, of a task
   *     that Airflow ended or of a missed deadline, a client that reads Variables, Connections and XComs: every other
   *     method throws an {@link IllegalStateException} that says so.
   * @throws Exception when the callback fails. The failure is logged.
   */
  void call(CallbackContext context, Client client) throws Exception;
}
