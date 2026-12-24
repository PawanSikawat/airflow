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

package airflow

// Timetable is when a Dag runs. The builders of package schedule and [python.TimetableRef] return
// one, and a Dag takes it in DagSpec.Timetable.
type Timetable interface {
	// TimetableJSON returns the parse-time form of the timetable: a string, which Airflow turns into
	// a timetable as Python's DAG does for a schedule, or {"__type": path, "__kwargs": {...}}. It is
	// exported only because a type in another package cannot implement an unexported method.
	TimetableJSON() any
}

// PartitionMapper turns the partition key of an asset event into the key of the Dag run it
// triggers. The builders of package mapper and [python.PartitionMapperRef] return one.
type PartitionMapper interface {
	// PartitionMapperJSON returns {"__type": path, "__kwargs": {...}}. It is exported only because a
	// type in another package cannot implement an unexported method.
	PartitionMapperJSON() map[string]any
}
