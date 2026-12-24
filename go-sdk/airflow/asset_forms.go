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

import (
	"fmt"

	"github.com/apache/airflow/go-sdk/internal/timetabledef"
)

// taskAssets are the inlets and outlets of a task as the forms that Airflow stores in a task, each
// wrapped as {"__type": ..., "__var": {...}}. The method that adds the task freezes them before it
// takes the Dag's lock, because an author's AssetLike can run any code in its methods, including a
// call to the Dag.
type taskAssets struct{ inlets, outlets []any }

// taskAssetTypes are the values of "__type" that a task lists as an inlet or an outlet.
var taskAssetTypes = map[string]bool{"asset": true, "asset_alias": true, "asset_ref": true}

// firstTaskSpec returns the first TaskSpec among opts, as addTask applies it, and the zero TaskSpec
// when there is none. It reads only, and leaves every refusal to addTask.
func firstTaskSpec(opts []TaskOption) TaskSpec {
	for _, opt := range opts {
		switch opt := opt.(type) {
		case TaskSpec:
			return opt
		case *TaskSpec:
			if opt != nil {
				return *opt
			}
		}
	}
	return TaskSpec{}
}

// freezeTaskAssets returns the forms of the inlets and outlets of spec, or the first error that
// Python's constructors, or the shape of a form from another package, would raise.
func freezeTaskAssets(spec TaskSpec) (taskAssets, error) {
	var frozen taskAssets
	var err error
	if frozen.inlets, err = freezeAssetList("Inlets", spec.Inlets); err != nil {
		return taskAssets{}, err
	}
	if frozen.outlets, err = freezeAssetList("Outlets", spec.Outlets); err != nil {
		return taskAssets{}, err
	}
	return frozen, nil
}

func freezeAssetList(field string, items []AssetLike) ([]any, error) {
	if len(items) == 0 {
		return nil, nil
	}
	forms := make([]any, len(items))
	for i, item := range items {
		if isNil(item) {
			return nil, fmt.Errorf("airflow.TaskSpec.%s: item %d is nil", field, i+1)
		}
		form, err := expressionForm(item)
		if err != nil {
			return nil, fmt.Errorf("airflow.TaskSpec.%s: item %d: %w", field, i+1, err)
		}
		if message := timetabledef.FirstError(form); message != "" {
			return nil, fmt.Errorf("%s", message)
		}
		kind := form["__type"].(string)
		if !taskAssetTypes[kind] {
			return nil, fmt.Errorf(
				"airflow.TaskSpec.%s: item %d is a condition (%s); a task lists assets, references "+
					"and aliases, and a condition can only schedule a Dag",
				field,
				i+1,
				kind,
			)
		}
		delete(form, "__type")
		forms[i] = map[string]any{"__type": kind, "__var": form}
	}
	return forms, nil
}

// write sets the inlets and outlets of a task in data. Python writes the two lists for every task, and
// Airflow reads a missing one as empty, so only a list that has an item is written.
func (a taskAssets) write(data map[string]any) {
	if len(a.inlets) > 0 {
		data["inlets"] = copyJSON(a.inlets)
	}
	if len(a.outlets) > 0 {
		data["outlets"] = copyJSON(a.outlets)
	}
}
