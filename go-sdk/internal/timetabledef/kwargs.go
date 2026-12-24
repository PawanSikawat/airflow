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
	"regexp"
	"time"
	"unicode/utf8"
)

const acceptedKwargs = "pass a string, a number, a bool, nil, a slice, a map[string]any, " +
	"a time.Time, a time.Duration or an airflow.AssetExpression"

type assetExpression interface{ AssetExpressionJSON() map[string]any }

var importPath = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)+$`)

// CheckImportPath returns an error unless path is shaped like the import path of a Python class. It
// is a check of syntax only; Airflow decides whether the class is one it can build.
func CheckImportPath(method, path, example string) error {
	if !importPath.MatchString(path) {
		return fmt.Errorf(
			"%s: path %q is not the import path of a Python class, such as %q",
			method,
			path,
			example,
		)
	}
	return nil
}

// EncodeKwargs returns the arguments of a Python constructor as Airflow's parse sidecar reads them.
// A string, a bool, nil and a finite number are themselves, an integer staying an integer and a
// float staying a float; a slice or an array is encoded element by element; a map is
// {"__type": "dict", "__var": {...}}; a time.Time is {"__type": "datetime", "__var": seconds since the
// epoch}; a time.Duration is {"__type": "timedelta", "__var": seconds}; and an asset expression is
// its form, unless it holds a watcher. method names the caller in an error.
func EncodeKwargs(method string, kwargs map[string]any) (map[string]any, error) {
	open := map[cycleKey]bool{}
	encoded := make(map[string]any, len(kwargs))
	for _, key := range SortedKeys(kwargs) {
		if !utf8.ValidString(key) {
			return nil, fmt.Errorf("%s: kwargs has a name that is not valid UTF-8: %q", method, key)
		}
		item, err := encodeKwarg(
			method, fmt.Sprintf("kwargs[%q]", key), reflect.ValueOf(kwargs[key]), open)
		if err != nil {
			return nil, err
		}
		encoded[key] = item
	}
	return encoded, nil
}

var (
	timeType     = reflect.TypeFor[time.Time]()
	durationType = reflect.TypeFor[time.Duration]()
	assetType    = reflect.TypeFor[assetExpression]()
)

func encodeKwarg(method, label string, v reflect.Value, open map[cycleKey]bool) (any, error) {
	fail := func(format string, args ...any) (any, error) {
		return nil, fmt.Errorf("%s: %s %s", method, label, fmt.Sprintf(format, args...))
	}
	for v.IsValid() && (v.Kind() == reflect.Interface || v.Kind() == reflect.Pointer) {
		if v.IsNil() {
			return nil, nil
		}
		if v.Type().Implements(assetType) || v.Type() == reflect.PointerTo(timeType) {
			break
		}
		v = v.Elem()
	}
	if !v.IsValid() {
		return nil, nil
	}
	switch {
	case v.Type() == timeType:
		t := v.Interface().(time.Time)
		if year := t.UTC().Year(); year < 1 || year > 9999 {
			return fail("holds a time in the year %d, but Python takes the years 1 to 9999", year)
		}
		return map[string]any{
			"__type": "datetime", "__var": float64(t.Unix()) + float64(t.Nanosecond())/1e9,
		}, nil
	case v.Type() == reflect.PointerTo(timeType):
		return encodeKwarg(method, label, v.Elem(), open)
	case v.Type() == durationType:
		return map[string]any{"__type": "timedelta", "__var": time.Duration(v.Int()).Seconds()}, nil
	case v.Type().Implements(assetType):
		expression := v.Interface().(assetExpression)
		copied, err := CopyJSON(label, expression.AssetExpressionJSON())
		if err != nil {
			return fail("%s", err)
		}
		form, _ := copied.(map[string]any)
		if where, problem := FormShapeProblem(form); problem != "" {
			if where == "" {
				return fail("is %T, which returned %s", expression, problem)
			}
			return fail(
				"is %T, which returned a condition whose %s is %s",
				expression,
				where,
				problem,
			)
		}
		if hasWatchers(copied) {
			return fail("is an asset with watchers; declare watchers on the asset a Dag uses")
		}
		return copied, nil
	}
	switch v.Kind() {
	case reflect.String:
		if v.Type().PkgPath() == "encoding/json" {
			return fail("holds a json.Number, which a Python reference cannot take exactly; " +
				"pass an int, an int64, a float64 or a string to keep the digits")
		}
		if !utf8.ValidString(v.String()) {
			return fail("holds a string that is not valid UTF-8")
		}
		return v.String(), nil
	case reflect.Bool:
		return v.Bool(), nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return v.Int(), nil
	case reflect.Uint,
		reflect.Uint8,
		reflect.Uint16,
		reflect.Uint32,
		reflect.Uint64,
		reflect.Uintptr:
		if u := v.Uint(); u > math.MaxInt64 {
			return u, nil
		}
		return int64(v.Uint()), nil
	case reflect.Float32, reflect.Float64:
		f := v.Float()
		if math.IsNaN(f) {
			return fail("is NaN; Python references take finite numbers")
		}
		if math.IsInf(f, 0) {
			return fail("is an infinite number; Python references take finite numbers")
		}
		return f, nil
	case reflect.Map:
		if v.IsNil() {
			return nil, nil
		}
		if v.Type().Key().Kind() != reflect.String {
			return fail("has a key of type %s; keys must be strings", v.Type().Key())
		}
		key := cycleKey{v.Pointer(), v.Len(), reflect.Map}
		if open[key] {
			return fail("refers back to itself, so it cannot be sent")
		}
		open[key] = true
		defer delete(open, key)
		items := make(map[string]any, v.Len())
		for _, entry := range sortedEntries(v) {
			if !utf8.ValidString(entry.name) {
				return fail("has a key that is not valid UTF-8: %q", entry.name)
			}
			item, err := encodeKwarg(
				method, fmt.Sprintf("%s[%q]", label, entry.name), entry.value, open)
			if err != nil {
				return nil, err
			}
			items[entry.name] = item
		}
		return map[string]any{"__type": "dict", "__var": items}, nil
	case reflect.Slice, reflect.Array:
		if v.Kind() == reflect.Slice && v.IsNil() {
			return nil, nil
		}
		if v.Type().Elem().Kind() == reflect.Uint8 {
			return fail(
				"holds %s, which a Python reference cannot take; pass a string, or a slice of ints",
				v.Type(),
			)
		}
		if v.Kind() == reflect.Slice {
			key := cycleKey{v.Pointer(), v.Len(), reflect.Slice}
			if open[key] {
				return fail("refers back to itself, so it cannot be sent")
			}
			open[key] = true
			defer delete(open, key)
		}
		items := make([]any, v.Len())
		for i := range items {
			item, err := encodeKwarg(method, fmt.Sprintf("%s[%d]", label, i), v.Index(i), open)
			if err != nil {
				return nil, err
			}
			items[i] = item
		}
		return items, nil
	}
	return fail("holds %s, which a Python reference cannot take; %s", v.Type(), acceptedKwargs)
}

// hasWatchers reports whether a form of an asset expression holds an asset with a watcher.
func hasWatchers(form any) bool {
	switch form := form.(type) {
	case map[string]any:
		if _, ok := form["watchers"]; ok && form["__type"] == "asset" {
			return true
		}
		for _, item := range form {
			if hasWatchers(item) {
				return true
			}
		}
	case []any:
		for _, item := range form {
			if hasWatchers(item) {
				return true
			}
		}
	}
	return false
}
