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

package timetabledef

import (
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
)

// Trigger is the value python.TriggerRef returns: {"classpath", "kwargs", "queue"?}.
type Trigger struct{ Wire map[string]any }

// TriggerJSON returns the form of the trigger.
func (t *Trigger) TriggerJSON() map[string]any { return t.Wire }

// Timetable is the value that the builders of package schedule and python.TimetableRef return, with
// what airflow.Dag has to know about a schedule to check a Dag as Python does.
type Timetable struct {
	// Wire is a string, as schedule.Literal sends it, or {"__type": path, "__kwargs": {...}}. It is
	// nil for schedule.None.
	Wire any
	// Name says how the author built it, such as schedule.Continuous(), for an error message.
	Name string
	// CanBeScheduled is false for a timetable that never creates a run on its own: none,
	// PartitionedAtRuntime, and an asset timetable around one of those.
	CanBeScheduled bool
	// ActiveRunsLimit is the most active Dag runs the timetable allows, or 0 for no limit.
	ActiveRunsLimit int
	// TakesAssets is true for a timetable that schedules on assets, which cannot be nested in
	// another that does.
	TakesAssets bool
	// IsNone is true for schedule.None.
	IsNone bool
	// IsLiteral is true for schedule.Literal, which cannot be nested in an asset timetable.
	IsLiteral bool
}

// TimetableJSON returns the form of the timetable.
func (t *Timetable) TimetableJSON() any { return t.Wire }

// Mapper is the value that the partition mapper builders return, with what the builders need to
// check a pairing.
type Mapper struct {
	Wire map[string]any
	// Name says how the author built it, such as mapper.StartOfDay, for an error message.
	Name string
	// ReadsDates is true for a mapper that reads a key as a date, false for one that reads it as
	// text, and nil for one whose kind is not known, such as a Python plugin's.
	ReadsDates *bool
	// IsRollup is true for mapper.Rollup, whose schedule needs batched asset events.
	IsRollup bool
}

// PartitionMapperJSON returns the form of the mapper.
func (m *Mapper) PartitionMapperJSON() map[string]any { return m.Wire }

type partitionMapper interface{ PartitionMapperJSON() map[string]any }

// MapperFrom returns the Mapper that value is, or a copy of its form as a Mapper of unknown kind
// when it is another type that implements the interface. It fails for a nil value and for a form
// that is not {"__type": string, "__kwargs": map}.
func MapperFrom(value partitionMapper) (*Mapper, error) {
	if m, ok := value.(*Mapper); ok && m != nil {
		return m, nil
	}
	if isNilValue(value) {
		return nil, fmt.Errorf("the partition mapper is nil")
	}
	copied, err := CopyJSON("form", value.PartitionMapperJSON())
	if err != nil {
		return nil, fmt.Errorf("%T: %w", value, err)
	}
	form, _ := copied.(map[string]any)
	if message := FirstError(form); message != "" {
		return &Mapper{Wire: form, Name: fmt.Sprintf("%T", value)}, nil
	}
	if !IsTypeAndKwargs(form) {
		return nil, fmt.Errorf(
			`%T returned a form that is not {"__type", "__kwargs"}; build it with the mapper or python package`,
			value,
		)
	}
	return &Mapper{Wire: form, Name: fmt.Sprintf("%T", value)}, nil
}

// IsTypeAndKwargs reports whether form is {"__type": string, "__kwargs": map} and nothing else.
func IsTypeAndKwargs(form map[string]any) bool {
	kind, _ := form["__type"].(string)
	_, ok := form["__kwargs"].(map[string]any)
	return kind != "" && ok && len(form) == 2
}

func isNilValue(v any) bool {
	if v == nil {
		return true
	}
	switch value := reflect.ValueOf(v); value.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan, reflect.Interface:
		return value.IsNil()
	}
	return false
}

// ErrorForm returns a form that carries message, for a builder that failed a check.
func ErrorForm(message string) map[string]any { return map[string]any{ErrorKey: Carry(message)} }

// RequiresBatching reports whether the form of an asset condition needs [scheduler]
// batch_asset_events to be true, as Python's requires_batching does: an all-condition with more than
// one item, or any condition under it that needs it. A single asset, a reference and an alias never do.
func RequiresBatching(form map[string]any) bool {
	objects, _ := form["objects"].([]any)
	if form["__type"] == "asset_all" && len(objects) > 1 {
		return true
	}
	for _, object := range objects {
		if child, ok := object.(map[string]any); ok && RequiresBatching(child) {
			return true
		}
	}
	return false
}

// ConditionForm returns a copy of the form of an asset condition, or an error when it is not a form
// Airflow reads. condition is the value the author passed to the builder of method.
func ConditionForm(
	method string,
	condition interface{ AssetExpressionJSON() map[string]any },
) (map[string]any, error) {
	if isNilValue(condition) {
		return nil, fmt.Errorf("%s: the condition is nil", method)
	}
	copied, err := CopyJSON("form", condition.AssetExpressionJSON())
	if err != nil {
		return nil, fmt.Errorf("%s: %T: %w", method, condition, err)
	}
	form, _ := copied.(map[string]any)
	switch form["__type"] {
	case "asset", "asset_alias", "asset_ref", "asset_all", "asset_any":
		if where, problem := FormShapeProblem(form); problem != "" {
			if where == "" {
				return nil, fmt.Errorf("%s: %T returned %s", method, condition, problem)
			}
			return nil, fmt.Errorf(
				"%s: %T returned a condition whose %s is %s", method, condition, where, problem,
			)
		}
		return form, nil
	}
	return nil, fmt.Errorf("%s: %T returned %s", method, condition, BadAssetType(form))
}

// AssetIdentity returns a key that is equal for two forms of an asset, a reference or an alias that
// Python's == takes for equal: the same kind and fields, an asset with only a name or a URI
// standing for one that has both the same, a boolean equal to 0 or 1, and an integer and a float of
// the same value one number. Only the names of the watchers of an asset count, as in Python, and the
// access control not at all.
func AssetIdentity(form map[string]any) string {
	kind, _ := form["__type"].(string)
	switch kind {
	case "asset":
		name, uri := form["name"], form["uri"]
		if name == nil {
			name = uri
		}
		if uri == nil {
			uri = name
		}
		var watchers []any
		if list, ok := form["watchers"].([]any); ok {
			for _, watcher := range list {
				if entry, ok := watcher.(map[string]any); ok {
					watchers = append(watchers, entry["name"])
				}
			}
		}
		return identityOf([]any{kind, name, uri, form["group"], form["extra"], watchers})
	case "asset_ref":
		return identityOf([]any{kind, form["name"], form["uri"]})
	}
	return identityOf([]any{kind, form["name"], form["group"]})
}

// identityOf writes a value so that two values Python compares equal are the same text.
func identityOf(value any) string {
	switch v := value.(type) {
	case nil:
		return "n"
	case bool:
		if v {
			return "1"
		}
		return "0"
	case int64:
		return strconv.FormatInt(v, 10)
	case uint64:
		return strconv.FormatUint(v, 10)
	case float64:
		if v == math.Trunc(v) && math.Abs(v) < 1<<63 {
			return strconv.FormatInt(int64(v), 10)
		}
		return strconv.FormatFloat(v, 'g', -1, 64)
	case string:
		return strconv.Quote(v)
	case []any:
		parts := make([]string, len(v))
		for i, item := range v {
			parts[i] = identityOf(item)
		}
		return "[" + strings.Join(parts, ",") + "]"
	case map[string]any:
		keys := SortedKeys(v)
		parts := make([]string, len(keys))
		for i, key := range keys {
			parts[i] = strconv.Quote(key) + ":" + identityOf(v[key])
		}
		return "{" + strings.Join(parts, ",") + "}"
	}
	return fmt.Sprintf("%T:%v", value, value)
}
