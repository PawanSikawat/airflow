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
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

// MaxIdentifierLength is the longest name, URI or group of an asset, counted in characters, which
// Airflow's identifier check allows.
const MaxIdentifierLength = 1500

// ErrorKey is the key under which a value that failed a check carries its message in the form it
// would have been sent as. A form is plain data, so the check cannot return an error from the
// method that builds it. airflow.Dag walks every form it takes with [FirstError] and panics with the
// message, so a form that carries one is never sent.
//
// The value under the key is made by [Carry], of a type this package does not export. An author's
// data, such as an extra or the kwargs of a trigger, can only hold JSON values, so a key of the same
// name in it is data and never an error.
const ErrorKey = "__error"

// carried is the message of a failed check, as the value under [ErrorKey].
type carried struct{ message string }

// Carry returns the value to put under [ErrorKey] to make a form carry message.
func Carry(message string) any { return carried{message} }

// IsPythonSpace reports whether Python's str.isspace is true for r: the characters Go counts as white
// space, and the four separators U+001C to U+001F, which Go does not.
func IsPythonSpace(r rune) bool {
	return unicode.IsSpace(r) || (r >= 0x1c && r <= 0x1f)
}

// IsBlank reports whether s is empty or only Python white space, as Python's not s.strip().
func IsBlank(s string) bool {
	return strings.IndexFunc(s, func(r rune) bool { return !IsPythonSpace(r) }) < 0
}

// CheckUTF8 returns an error unless value is valid UTF-8. Airflow reads what the SDK sends with a
// MessagePack decoder that refuses a string that is not, so the Dag processor would fail on the
// whole bundle. field names the value in the message, as the author spells it.
func CheckUTF8(owner, field, value string) error {
	if !utf8.ValidString(value) {
		return fmt.Errorf("%s: %s is not valid UTF-8", owner, field)
	}
	return nil
}

// CheckIdentifier returns the error of Airflow's identifier check for a name, URI or group, which
// Python raises as a ValueError: it cannot be empty, only white space, or more than
// [MaxIdentifierLength] characters. field names the value in the message.
func CheckIdentifier(owner, field, value string) error {
	if err := CheckUTF8(owner, field, value); err != nil {
		return err
	}
	switch {
	case value == "":
		return fmt.Errorf("%s: %s cannot be empty", owner, field)
	case IsBlank(value):
		return fmt.Errorf("%s: %s cannot be just whitespace", owner, field)
	case len([]rune(value)) > MaxIdentifierLength:
		return fmt.Errorf("%s: %s cannot exceed %d characters", owner, field, MaxIdentifierLength)
	}
	return nil
}

// BadAssetType describes the "__type" of a form that is not one of an asset, an alias, a reference or
// a condition, for the end of an error that starts with what returned the form.
func BadAssetType(form map[string]any) string {
	const kinds = "asset, asset_alias, asset_all, asset_any, asset_ref"
	if kind, ok := form["__type"].(string); ok {
		return fmt.Sprintf("a form with __type %q, which is none of %s", kind, kinds)
	}
	return "a form without a __type string; __type has to be one of " + kinds
}

// FormShapeProblem describes a form that Python's AssetRef or AssetAlias cannot build, which only a
// form from another package can be, because the types of this SDK refuse them themselves. It looks
// at the items of a condition too, and says where the first one is: "" for the form itself, and
// otherwise a path such as objects[1].objects[0]. It returns "" for a form that is fine, and for one
// whose type it does not know, which the caller reports as it sees fit. Python's AssetRef takes
// exactly one of name and uri, and its AssetAlias has a name and a group but no uri.
func FormShapeProblem(form map[string]any) (where, problem string) {
	kind, _ := form["__type"].(string)
	switch kind {
	case "asset_ref", "asset_alias":
		return "", LeafShapeProblem(kind, form)
	case "asset_all", "asset_any":
		objects, _ := form["objects"].([]any)
		for i, object := range objects {
			child, _ := object.(map[string]any)
			if inner, problem := FormShapeProblem(child); problem != "" {
				path := fmt.Sprintf("objects[%d]", i)
				if inner != "" {
					path += "." + inner
				}
				return path, problem
			}
		}
	}
	return "", ""
}

// LeafShapeProblem describes why the form of a reference or an alias, with the given "__type", is one
// that Python cannot build, or returns "".
func LeafShapeProblem(kind string, form map[string]any) string {
	name, _ := form["name"].(string)
	uri, _ := form["uri"].(string)
	_, hasURI := form["uri"]
	switch {
	case kind == "asset_ref" && name != "" && uri != "":
		return "an asset_ref form with both a name and a uri; Python's AssetRef takes exactly one"
	case kind == "asset_alias" && hasURI:
		return "an asset_alias form with a uri; Python's AssetAlias has a name and a group only"
	}
	return ""
}

// SortedKeys returns the keys of m in code point order, which is the order of their UTF-8 bytes.
func SortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

// FirstError returns the message of the first form under v that carries an [ErrorKey], looking at map
// keys in order, or "" when none does.
func FirstError(v any) string {
	switch v := v.(type) {
	case map[string]any:
		if err, ok := v[ErrorKey].(carried); ok {
			return err.message
		}
		for _, key := range SortedKeys(v) {
			if message := FirstError(v[key]); message != "" {
				return message
			}
		}
	case []any:
		for _, item := range v {
			if message := FirstError(item); message != "" {
				return message
			}
		}
	}
	return ""
}

// CopyJSON copies a value an author gave for a JSON value, such as the Extra of an asset, into maps
// of type map[string]any, slices of type []any and the scalars a Go JSON value holds, so the caller
// cannot change it afterwards.
//
// It takes what JSON holds: a string, a bool, nil, a finite number, a slice or an array, and a map
// with string keys, each of those or a pointer to it, under any type name. An integer becomes an
// int64, or a uint64 above the largest int64, and a float stays a float64, so 2.0 does not become
// 2. Anything else is refused rather than converted, as Python's serializer refuses a Decimal: a
// struct, including time.Time and a type with its own MarshalJSON, a byte slice, a json.Number and a
// math/big number, which JSON would write as text or round.
//
// label names the value in an error, such as Extra.
func CopyJSON(label string, value any) (any, error) {
	return copyJSON(label, reflect.ValueOf(value), map[cycleKey]bool{})
}

type mapEntry struct {
	name  string
	value reflect.Value
}

// sortedEntries returns the entries of a map with string keys in key order, so that a map with more
// than one bad value always reports the same one.
func sortedEntries(m reflect.Value) []mapEntry {
	entries := make([]mapEntry, 0, m.Len())
	for iter := m.MapRange(); iter.Next(); {
		entries = append(entries, mapEntry{iter.Key().String(), iter.Value()})
	}
	slices.SortFunc(entries, func(a, b mapEntry) int { return strings.Compare(a.name, b.name) })
	return entries
}

type cycleKey struct {
	pointer uintptr
	length  int
	kind    reflect.Kind
}

func copyJSON(label string, v reflect.Value, open map[cycleKey]bool) (any, error) {
	// A pointer can lead back to itself, as in p = &p with p an any, or to an array that holds it.
	// Each pointer stays open while what it points at is copied, as a map or a slice does, so a
	// pointer met again below itself is a cycle, and one met again beside itself is shared.
	for v.IsValid() && (v.Kind() == reflect.Interface || v.Kind() == reflect.Pointer) {
		if v.IsNil() {
			return nil, nil
		}
		if v.Kind() == reflect.Pointer {
			if v.Elem().Kind() == reflect.Struct {
				break
			}
			key := cycleKey{v.Pointer(), 0, reflect.Pointer}
			if open[key] {
				return nil, fmt.Errorf("%s refers back to itself, so it cannot be sent", label)
			}
			open[key] = true
			defer delete(open, key)
		}
		v = v.Elem()
	}
	if !v.IsValid() {
		return nil, nil
	}
	if v.Type() == reflect.TypeFor[carried]() {
		// A form from this SDK that carries an error, which the caller finds with [FirstError].
		return v.Interface(), nil
	}
	switch v.Kind() {
	case reflect.String:
		if v.Type().PkgPath() == "encoding/json" {
			return nil, fmt.Errorf(
				"%s holds a json.Number, which JSON cannot hold exactly; use an int, an int64, "+
					"a float64 or a string to keep the digits", label)
		}
		if !utf8.ValidString(v.String()) {
			return nil, fmt.Errorf("%s holds a string that is not valid UTF-8", label)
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
		} else {
			return int64(u), nil
		}
	case reflect.Float32, reflect.Float64:
		f := v.Float()
		if math.IsNaN(f) {
			return nil, fmt.Errorf("%s holds NaN, which JSON cannot hold", label)
		}
		if math.IsInf(f, 0) {
			return nil, fmt.Errorf("%s holds an infinite number, which JSON cannot hold", label)
		}
		return f, nil
	case reflect.Map:
		if v.IsNil() {
			return nil, nil
		}
		if v.Type().Key().Kind() != reflect.String {
			return nil, fmt.Errorf(
				"%s has a key of type %s; keys must be strings",
				label,
				v.Type().Key(),
			)
		}
		key := cycleKey{v.Pointer(), v.Len(), reflect.Map}
		if open[key] {
			return nil, fmt.Errorf("%s refers back to itself, so it cannot be sent", label)
		}
		open[key] = true
		defer delete(open, key)
		out := make(map[string]any, v.Len())
		for _, entry := range sortedEntries(v) {
			if !utf8.ValidString(entry.name) {
				return nil, fmt.Errorf(
					"%s has a key that is not valid UTF-8: %q",
					label,
					entry.name,
				)
			}
			item, err := copyJSON(fmt.Sprintf("%s[%q]", label, entry.name), entry.value, open)
			if err != nil {
				return nil, err
			}
			out[entry.name] = item
		}
		return out, nil
	case reflect.Slice, reflect.Array:
		if v.Kind() == reflect.Slice && v.IsNil() {
			return nil, nil
		}
		if v.Type().Elem().Kind() == reflect.Uint8 {
			return nil, fmt.Errorf(
				"%s holds %s, which JSON cannot hold; use a string, or a slice of ints",
				label,
				v.Type(),
			)
		}
		if v.Kind() == reflect.Slice {
			key := cycleKey{v.Pointer(), v.Len(), reflect.Slice}
			if open[key] {
				return nil, fmt.Errorf("%s refers back to itself, so it cannot be sent", label)
			}
			open[key] = true
			defer delete(open, key)
		}
		out := make([]any, v.Len())
		for i := range out {
			item, err := copyJSON(fmt.Sprintf("%s[%d]", label, i), v.Index(i), open)
			if err != nil {
				return nil, err
			}
			out[i] = item
		}
		return out, nil
	}
	hint := ""
	if v.Type().PkgPath() == "math/big" ||
		(v.Kind() == reflect.Pointer && v.Type().Elem().PkgPath() == "math/big") {
		hint = " exactly; use an int, an int64, a float64 or a string to keep the digits"
	} else {
		hint = "; use a string, a number, a bool, nil, a slice or a map with string keys"
	}
	return nil, fmt.Errorf("%s holds %s, which JSON cannot hold%s", label, v.Type(), hint)
}

// HasReservedScheme reports whether uri has the scheme "airflow", in any letter case, as Python's
// urlsplit reads the scheme. urlsplit first strips leading control characters and spaces and
// removes tabs and line breaks anywhere, and takes a scheme only when it begins with a letter and
// holds letters, digits and + - . before the first colon.
func HasReservedScheme(uri string) bool {
	url := strings.TrimLeftFunc(uri, func(r rune) bool { return r <= 0x20 })
	url = strings.Map(func(r rune) rune {
		if r == '\t' || r == '\r' || r == '\n' {
			return -1
		}
		return r
	}, url)
	end := strings.IndexByte(url, ':')
	if end <= 0 {
		return false
	}
	scheme := url[:end]
	for i, r := range scheme {
		letter := r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z'
		if !letter && (i == 0 || !(r >= '0' && r <= '9' || r == '+' || r == '-' || r == '.')) {
			return false
		}
	}
	return strings.EqualFold(scheme, "airflow")
}
