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
 * When a Dag runs, as a value: what a Dag's `schedule` takes besides a cron expression or a preset. Build one with
 * [org.apache.airflow.sdk.schedule.Schedules], or with [org.apache.airflow.sdk.python.Python.timetableRef] for a
 * timetable Airflow or a plugin provides. The interface has no members: the SDK sends the value to Airflow, which
 * builds the timetable.
 */
interface Timetable

/**
 * Maps the partition key of an upstream asset's event to the key of the Dag run, as Python's `PartitionMapper`. Build
 * one with [org.apache.airflow.sdk.schedule.Mappers], or with
 * [org.apache.airflow.sdk.python.Python.partitionMapperRef] for a mapper a plugin provides.
 */
interface PartitionMapper

/**
 * A trigger that feeds an [AssetWatcher]. Build one with [org.apache.airflow.sdk.python.Python.triggerRef], since the
 * trigger is a Python class that Airflow's triggerer runs.
 */
interface Trigger
