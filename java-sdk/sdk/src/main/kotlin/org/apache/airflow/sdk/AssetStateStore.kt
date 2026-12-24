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

/**
 * Key-value state of one asset, shared by every task that reads or writes it and kept by Airflow across Dag runs, as
 * Python's `asset_state_store`. Get one with [Client.assetStateStore]. A value is JSON: a String, a Boolean, a finite
 * number, a List or a Map with String keys. The store goes through the `[workers] state_store_backend` that Airflow is
 * configured with, as it does for a Python task.
 */
interface AssetStateStore {
  /**
   * The value stored under [key], or `null` when there is none.
   *
   * @throws IllegalArgumentException if [key] holds a lone surrogate, which has no UTF-8 encoding.
   */
  fun get(key: String): Any?

  /**
   * Stores [value] under [key], replacing any value there.
   *
   * @throws IllegalArgumentException if [value] is `null`, which Airflow reads as no value, or is not JSON, or is a
   *    Map with the key `__airflow_state_ref__`, which Airflow reserves, or if [key] or a string in [value] holds a
   *    lone surrogate, which has no UTF-8 encoding.
   */
  fun set(
    key: String,
    value: Any?,
  )

  /**
   * Deletes the value under [key]. Nothing happens when there is none.
   *
   * @throws IllegalArgumentException if [key] holds a lone surrogate, which has no UTF-8 encoding.
   */
  fun delete(key: String)

  /** Deletes every key of the asset. */
  fun clear()
}
