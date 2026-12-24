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

// Package python builds the references to Python code that Airflow builds or calls for a Dag: a
// custom timetable, a custom partition mapper, the trigger of an asset watcher, a Python callback and
// a custom deadline reference. The code lives in a plugin or in Airflow, and the Dag names it by import
// path and gives it the arguments of its constructor or call, as Python code would.
//
// Airflow accepts only an import path that names one of its own timetable, partition mapper or
// trigger classes or one that a plugin registers; the check of the path here is of its syntax only.
package python

import (
	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/internal/timetabledef"
)

// Kwargs holds the arguments of a Python constructor by name. A value is a string, a number, a bool,
// nil, a slice or array of values, a map with string keys, a time.Time, a time.Duration or an
// [airflow.AssetExpression]. A map reaches Python as a dict, a time.Time as a datetime and a
// time.Duration as a timedelta. A number is an int, an int64 and the like, or a finite float.
//
// A reference with any other value, such as a struct or a channel, a NaN, a time outside the years 1
// to 9999, a map or slice that holds itself, a string or a key that is not valid UTF-8, or an asset
// that has watchers, makes [airflow.Dag] panic.
type Kwargs = map[string]any

// TriggerOptions are the optional arguments of [TriggerRef].
type TriggerOptions struct {
	// Queue is the triggerer queue that runs the trigger. An empty Queue leaves it to Airflow.
	Queue string
}

// TimetableRef refers to a Python timetable class by its import path, such as
// "my_plugin.timetables.Workday", with the arguments of its constructor.
func TimetableRef(path string, kwargs Kwargs) airflow.Timetable {
	const method = "python.TimetableRef"
	form, err := typeAndKwargs(method, path, "my_plugin.timetables.Workday", kwargs)
	if err != nil {
		return &timetabledef.Timetable{
			Wire: timetabledef.ErrorForm(err.Error()), Name: method + "(" + path + ")",
			CanBeScheduled: true,
		}
	}
	return &timetabledef.Timetable{
		Wire:           form,
		Name:           method + "(" + path + ")",
		CanBeScheduled: true,
	}
}

// PartitionMapperRef refers to a Python partition mapper class by its import path, such as
// "my_plugin.mappers.FiscalQuarter", with the arguments of its constructor.
func PartitionMapperRef(path string, kwargs Kwargs) airflow.PartitionMapper {
	const method = "python.PartitionMapperRef"
	form, err := typeAndKwargs(method, path, "my_plugin.mappers.FiscalQuarter", kwargs)
	if err != nil {
		return &timetabledef.Mapper{
			Wire: timetabledef.ErrorForm(err.Error()),
			Name: method + "(" + path + ")",
		}
	}
	return &timetabledef.Mapper{Wire: form, Name: method + "(" + path + ")"}
}

// TriggerRef refers to a Python trigger class by its import path, such as
// "my_plugin.triggers.OrdersQueueTrigger", with the arguments of its constructor. Give it to an
// [airflow.AssetWatcher]; the class has to be a BaseEventTrigger.
func TriggerRef(path string, kwargs Kwargs, opts ...TriggerOptions) airflow.Trigger {
	const method = "python.TriggerRef"
	if err := timetabledef.CheckImportPath(method, path, "my_plugin.triggers.OrdersQueueTrigger"); err != nil {
		return &timetabledef.Trigger{Wire: timetabledef.ErrorForm(err.Error())}
	}
	encoded, err := timetabledef.EncodeKwargs(method, kwargs)
	if err != nil {
		return &timetabledef.Trigger{Wire: timetabledef.ErrorForm(err.Error())}
	}
	wire := map[string]any{"classpath": path, "kwargs": encoded}
	for _, opt := range opts {
		if opt.Queue != "" {
			wire["queue"] = opt.Queue
		}
	}
	return &timetabledef.Trigger{Wire: wire}
}

func typeAndKwargs(method, path, example string, kwargs Kwargs) (map[string]any, error) {
	if err := timetabledef.CheckImportPath(method, path, example); err != nil {
		return nil, err
	}
	encoded, err := timetabledef.EncodeKwargs(method, kwargs)
	if err != nil {
		return nil, err
	}
	return map[string]any{"__type": path, "__kwargs": encoded}, nil
}
