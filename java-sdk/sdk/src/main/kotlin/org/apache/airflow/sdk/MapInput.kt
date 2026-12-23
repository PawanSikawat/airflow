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
 * What a mapped task can be given for a parameter: everything an unmapped task takes, which is an [Arg], and a
 * [Source], which the task runs once for each element of.
 *
 * @param T The type of the value the parameter receives.
 */
sealed class MapInput<T>

/**
 * What a mapped task runs once for each element of, made by [Deps.expand] or [Deps.expandEntries]. Giving one to
 * an unmapped task, or using one as a value, does not compile: only a parameter of a mapped task takes a source.
 *
 * @param E The type each instance receives.
 */
sealed class Source<E>(
  internal val node: SourceNode,
) : MapInput<E>()

/** A source of a list: the elements of a task's list result, or the results of every instance of a mapped task. */
sealed class ListSource<E>(
  node: SourceNode,
) : Source<E>(node)

/** The elements of a task's list result, as [Deps.expand] makes it. */
class ExpandSource<E> internal constructor(
  node: SourceNode,
) : ListSource<E>(node)

/** The elements of an inline list, or the items of an inline map, as [Deps.expand] and [Deps.expandEntries] make it. */
class LiteralSource<E> internal constructor(
  node: SourceNode,
) : Source<E>(node)

/** The items of a task's map result, each a `Map.Entry`, as [Deps.expandEntries] makes it. */
class EntrySource<K, V> internal constructor(
  node: SourceNode,
) : Source<@JvmSuppressWildcards Map.Entry<K, V>>(node)
