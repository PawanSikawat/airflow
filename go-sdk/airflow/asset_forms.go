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
	"slices"

	"github.com/apache/airflow/go-sdk/internal/timetabledef"
	"github.com/apache/airflow/go-sdk/sdk"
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
		if err := checkFormShape(item, kind, form); err != nil {
			return nil, fmt.Errorf("airflow.TaskSpec.%s: item %d: %w", field, i+1, err)
		}
		delete(form, "__type")
		forms[i] = map[string]any{"__type": kind, "__var": form}
	}
	return forms, nil
}

// checkFormShape refuses the form of a reference or an alias that Python cannot build, which only a
// form from another package can be: [AssetRef] and [AssetAlias] refuse them themselves. Python's
// AssetRef takes exactly one of name and uri, and its AssetAlias has a name and a group but no uri.
// Airflow fails to load a Dag that lists such a form, and the runtime would read it as another kind
// of asset. source is the value that returned the form, for the error.
func checkFormShape(source any, kind string, form map[string]any) error {
	if problem := timetabledef.LeafShapeProblem(kind, form); problem != "" {
		return fmt.Errorf("%T returned %s", source, problem)
	}
	return nil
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

// keys returns the inlets and the outlets as the keys that the runtime reads, in the order they were
// declared.
func (a taskAssets) keys() (inlets, outlets []sdk.AssetKey) {
	return wrappedKeys(a.inlets), wrappedKeys(a.outlets)
}

// wrappedKeys reads the keys of forms that freezeAssetList made, each {"__type": ..., "__var": {...}}.
func wrappedKeys(forms []any) []sdk.AssetKey {
	keys := make([]sdk.AssetKey, 0, len(forms))
	for _, item := range forms {
		wrapped, _ := item.(map[string]any)
		kind, _ := wrapped["__type"].(string)
		fields, _ := wrapped["__var"].(map[string]any)
		if key, ok := formKey(kind, fields); ok {
			keys = append(keys, key)
		}
	}
	return keys
}

// formKey returns the key of the asset, reference or alias whose form has kind and fields. An asset
// that has only a name or only a URI has taken it for both, as Python's Asset does.
func formKey(kind string, fields map[string]any) (sdk.AssetKey, bool) {
	name, _ := fields["name"].(string)
	uri, _ := fields["uri"].(string)
	switch kind {
	case "asset":
		if name == "" {
			name = uri
		}
		if uri == "" {
			uri = name
		}
		return sdk.AssetKey{Name: name, URI: uri}, name != ""
	case "asset_ref":
		return sdk.AssetKey{Name: name, URI: uri}, name != "" || uri != ""
	case "asset_alias":
		return sdk.AssetKey{AliasName: name}, name != ""
	}
	return sdk.AssetKey{}, false
}

// scheduleAssetKeys returns the concrete assets that the stored form of a timetable schedules on, in
// the order they appear and without a repeat. References and aliases are left out, as Airflow leaves
// them out of the task's schedule assets.
func scheduleAssetKeys(timetable any) []sdk.AssetKey {
	form, _ := timetable.(map[string]any)
	kwargs, _ := form["__kwargs"].(map[string]any)
	var keys []sdk.AssetKey
	var walk func(condition any)
	walk = func(condition any) {
		fields, _ := condition.(map[string]any)
		switch fields["__type"] {
		case "asset":
			if key, ok := formKey("asset", fields); ok && !slices.Contains(keys, key) {
				keys = append(keys, key)
			}
		case "asset_all", "asset_any":
			objects, _ := fields["objects"].([]any)
			for _, object := range objects {
				walk(object)
			}
		}
	}
	walk(kwargs["assets"])
	return keys
}
