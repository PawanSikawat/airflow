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
 * What a task writes about one of its outlets: the extra information of the event Airflow records when the task
 * succeeds, its partition keys, and, for an [AssetAlias], the assets the event is about. Get one with
 * [Context.outletEvents]. Nothing is sent before the task succeeds, and a task that fails reports no event.
 *
 * Getting the accessor of an outlet is enough to record its event, with empty extra information, as in Python.
 */
interface OutletEventAccessor {
  /**
   * Sets the extra information of the event, replacing what an earlier call set. An alias outlet has no event of its
   * own, so for one this has no effect.
   *
   * @param extra A JSON object: values are Strings, Booleans, `null`, finite numbers, Lists and Maps with String keys.
   *    The map is copied. `null` is an empty map.
   * @throws IllegalArgumentException if [extra] holds another type of value, or a string with a lone surrogate, which
   *    has no UTF-8 encoding.
   */
  fun setExtra(extra: Map<String, Any?>?)

  /**
   * Records one event for each of [keys], each with the extra information of [setExtra] and that partition key. A key
   * given twice, here or in an earlier call, is one event, and the events are sent in code point order of the keys.
   *
   * @param keys Partition keys: not empty, not only white space, and at most 250 characters.
   * @throws IllegalStateException if this is the accessor of an alias, which has no partition: a partition key
   *    belongs to a concrete asset.
   * @throws IllegalArgumentException if a key is `null`, empty or only white space, longer than 250 characters or holds
   *    a lone surrogate, which has no UTF-8 encoding. No key is recorded then.
   */
  fun addPartitions(vararg keys: String)

  /**
   * Records an event on the alias this accessor is for, saying that the task made an event for [asset]. Airflow
   * creates the asset if it does not exist. Only the accessor of an alias outlet takes it: on another accessor the
   * call logs an error and records nothing, where Python returns silently.
   *
   * @param asset The asset the alias event is about; its URI is normalized by Airflow when it is not one of the
   *    task's own.
   */
  fun add(asset: Asset?)

  /**
   * As [add], with [extra] as the extra information of the alias event.
   *
   * @param extra A JSON object, as for [setExtra].
   * @throws IllegalArgumentException if [extra] holds another type of value, or a string with a lone surrogate, which
   *    has no UTF-8 encoding.
   */
  fun add(
    asset: Asset?,
    extra: Map<String, Any?>?,
  )

  /**
   * As [add], for the asset [asset] points at, which Airflow looks up on the first use and the SDK keeps for the
   * task instance.
   *
   * @throws IllegalStateException if [asset] points at no asset.
   */
  fun add(asset: AssetRef?)

  /**
   * As [add], for a reference, with [extra] as the extra information of the alias event.
   *
   * @throws IllegalStateException if [asset] points at no asset.
   * @throws IllegalArgumentException if [extra] holds another type of value, or a string with a lone surrogate, which
   *    has no UTF-8 encoding.
   */
  fun add(
    asset: AssetRef?,
    extra: Map<String, Any?>?,
  )
}
