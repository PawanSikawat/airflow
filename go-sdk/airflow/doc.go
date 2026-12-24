// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

/*
Package airflow is what a Dag author imports to write the Go body of a task, and the Dag that
holds it: its tasks, loops, mapped tasks, sensors, operators, assets, schedules and callbacks.

Every task handler takes a [Context] first.
Everything Airflow gives the task arrives as a method on it: the logger, the client for
Variables, Connections, XCom and the task state store, the identity of the task instance and its
Dag run, the iteration of a task in a loop, and the events of the assets that the task reads and
writes.

	func transform(actx airflow.Context, country string) error {
		actx.Logger().InfoContext(actx, "transforming", "country", country)

		threshold, err := actx.Client().GetVariable(actx, "etl_threshold")
		if err != nil {
			return err
		}
		return writeRows(actx, country, threshold)
	}

[Context] is a context.Context, so pass it to a client call or to http.NewRequestWithContext,
and select on actx.Done(), which fires when the supervisor asks the task to stop.
Cleanup that must outlive that cancellation runs under context.WithoutCancel(actx).
At the task's execution_timeout, actx.Done() fires with sdk.TaskTimeout as the cause of the
cancellation, and the task fails whatever it returns.

A helper typed as a plain context.Context recovers the same surface with [FromContext].

An operator, a struct that implements [Operator] and that package provider declares under a Python
class path, takes arguments that Airflow renders as templates, optional [PreExecuter] and
[PostExecuter] steps, and an optional [Killer] whose OnKill method runs when the task is stopped.

A job that a task starts in an external system, and that a retry of the task must find again instead of
starting a second one, implements [ResumableJob] and runs through [ExecuteResumable], which stores the job's ID in
the task state store. A job that implements [FailedJobResumer] is resumed when it failed.

An [ObjectStoragePathRef], built with [ObjectStoragePath], is a location such as s3://aws_default@bucket/key or a
file on the worker. A task reads and writes it with the methods that take its [Context], and returns it or passes it to
a task as the ObjectStoragePath that Python writes. This build serves the file and local schemes.

A sensor is a poke function that [DagRef.Sensor] adds to a Dag, or that [Sensor] makes the body of a
stub task. Its [SensorSpec] holds Python's settings: the mode, the interval, the timeout and what
to do with a failed poke. A provider sensor is a [BaseSensor] over a [Poker].
*/
package airflow
