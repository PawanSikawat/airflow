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
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/apache/airflow/go-sdk/internal/operatorargs"
)

const (
	// objectStorageClassname and objectStorageVersion are what Python's serde writes for an
	// ObjectStoragePath, and what it reads back.
	objectStorageClassname = "airflow.sdk.io.path.ObjectStoragePath"
	objectStorageVersion   = 1
)

// objectStorageEnvelope is the JSON that Python's serde writes for a path, in its order.
type objectStorageEnvelope struct {
	Classname string            `json:"__classname__"`
	Version   int               `json:"__version__"`
	Data      objectStorageData `json:"__data__"`
}

type objectStorageData struct {
	Path   string         `json:"path"`
	ConnID *string        `json:"conn_id"`
	Kwargs map[string]any `json:"kwargs"`
}

// MarshalJSON writes the path as Python's serde writes an ObjectStoragePath, so that a task of
// any language reads it back as a path: the class name, the version, the path as a URL, the
// connection or null, and the storage options. kwargs is always written, as Python's serde writes
// it, so that the bytes of a path are the ones Python writes for it.
//
// The receiver is a pointer, so encoding/json calls MarshalJSON only for a path it can take the
// address of. A path held by value in a struct field, a map or an array is written as {} and no
// error says so. [ObjectStoragePath] returns a pointer, and a field or an element should be one
// too. A task whose result type holds an ObjectStoragePathRef by value, at any depth, and a
// [Literal] that holds one, are refused for that reason, so the trap is caught when the Dag is
// built. A path held in an interface, such as an any, cannot be checked before it is written.
func (p *ObjectStoragePathRef) MarshalJSON() ([]byte, error) {
	if !p.valid {
		return nil, errors.New(zeroObjectStoragePath)
	}
	envelope := objectStorageEnvelope{
		Classname: objectStorageClassname,
		Version:   objectStorageVersion,
		Data:      objectStorageData{Path: p.String(), Kwargs: p.options},
	}
	if p.hasConnID {
		envelope.Data.ConnID = &p.connID
	}
	return json.Marshal(envelope)
}

// UnmarshalJSON reads what Python's serde writes for an ObjectStoragePath, so that a path that
// another task returned binds to a parameter of type *ObjectStoragePathRef.
//
// It reads what Python reads: a version of 1 or less, a missing or null kwargs, and a connection
// that the URL gives, which wins over the conn_id field, as in Python. It refuses what a typed
// value cannot hold: a bare string, an envelope of another class, one with no version, a path that
// [ObjectStoragePath] would panic on, and a field of the wrong type. null leaves the path as it
// is. A value that fails to read is left as it was.
func (p *ObjectStoragePathRef) UnmarshalJSON(b []byte) error {
	if bytes.Equal(bytes.TrimSpace(b), []byte("null")) {
		return nil
	}
	read, err := readObjectStorageEnvelope(b)
	if err != nil {
		return err
	}
	*p = *read
	return nil
}

func readObjectStorageEnvelope(b []byte) (*ObjectStoragePathRef, error) {
	if err := checkKwargsUTF8(b); err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var top any
	if err := dec.Decode(&top); err != nil {
		return nil, fmt.Errorf("ObjectStoragePath: %w", err)
	}
	envelope, _ := top.(map[string]any)
	if classname, _ := envelope["__classname__"].(string); classname != objectStorageClassname {
		return nil, fmt.Errorf("ObjectStoragePath: not an envelope of %s", objectStorageClassname)
	}
	version, isInt := envelope["__version__"].(json.Number)
	if isInt {
		v, err := version.Int64()
		if err != nil {
			isInt = false
		} else if v > objectStorageVersion {
			return nil, fmt.Errorf(
				"ObjectStoragePath: cannot deserialize version %d with version %d",
				v, objectStorageVersion)
		}
	}
	if !isInt {
		return nil, errors.New(`ObjectStoragePath: the envelope has no integer "__version__"`)
	}
	data, isObject := envelope["__data__"].(map[string]any)
	if !isObject {
		return nil, errors.New(`ObjectStoragePath: the envelope has no object "__data__"`)
	}
	raw, isString := data["path"].(string)
	if !isString {
		return nil, errors.New(`ObjectStoragePath: the envelope has no string "path"`)
	}
	p, hasUserinfo, err := parseObjectStoragePath(raw)
	if err != nil {
		return nil, fmt.Errorf(`ObjectStoragePath: the envelope "path" is not a path: %w`, err)
	}
	switch connID := data["conn_id"].(type) {
	case nil:
	case string:
		// Python takes the connection of the URL, an empty one too, and the field only when the
		// URL has no "@". The field is held to what WithConnID is held to, and only when it is used.
		if strings.Contains(connID, "/") {
			return nil, errors.New(`ObjectStoragePath: the envelope "conn_id" has a "/"`)
		}
		if !hasUserinfo {
			if err := checkConnID(connID, p.protocol); err != nil {
				return nil, errors.New(strings.TrimPrefix(err.Error(), "airflow."))
			}
			p.connID, p.hasConnID = connID, true
		}
	default:
		return nil, errors.New(`ObjectStoragePath: the envelope "conn_id" is not a string or null`)
	}
	switch kwargs := data["kwargs"].(type) {
	case nil:
	case map[string]any:
		if reserved := reservedOption(kwargs); reserved != "" {
			// Python builds the path as ObjectStoragePath(path, conn_id=..., **kwargs), so a key of
			// the same name is a TypeError there, and it would be a second connection here.
			return nil, fmt.Errorf(
				`ObjectStoragePath: the envelope "kwargs" has %q, which Python's ObjectStoragePath refuses`,
				reserved)
		}
		options, err := copyStorageOptions(kwargs)
		if err != nil {
			return nil, fmt.Errorf(`ObjectStoragePath: the envelope "kwargs": %w`,
				fmt.Errorf("storage options must be JSON: %w", err))
		}
		p.options = options
	default:
		return nil, errors.New(`ObjectStoragePath: the envelope "kwargs" is not an object or null`)
	}
	return p, nil
}

// checkKwargsUTF8 refuses an envelope whose "kwargs" is not valid UTF-8, which decoding would replace with
// U+FFFD, so that the path would hold other options than the envelope wrote. The text of the options is
// decoded already when they are read, so the bytes are checked here, option by option.
func checkKwargsUTF8(b []byte) error {
	var envelope struct {
		Data struct {
			Kwargs json.RawMessage `json:"kwargs"`
		} `json:"__data__"`
	}
	if json.Unmarshal(b, &envelope) != nil || utf8.Valid(envelope.Data.Kwargs) {
		return nil
	}
	var options map[string]json.RawMessage
	if json.Unmarshal(envelope.Data.Kwargs, &options) != nil {
		return errors.New(`ObjectStoragePath: the envelope "kwargs" is not valid UTF-8`)
	}
	keys := slices.Sorted(maps.Keys(options))
	for _, key := range keys {
		if !utf8.Valid(options[key]) {
			return fmt.Errorf(
				`ObjectStoragePath: the envelope "kwargs" option %q is not valid UTF-8`,
				key,
			)
		}
	}
	return errors.New(
		`ObjectStoragePath: the envelope "kwargs" has an option name that is not valid UTF-8`,
	)
}

var objectStoragePathType = reflect.TypeFor[ObjectStoragePathRef]()

// jsonField reports whether encoding/json looks at a struct field: an exported one, and an
// unexported one that embeds a struct, whose exported fields json promotes, unless its tag is "-".
func jsonField(field reflect.StructField) bool {
	if field.Tag.Get("json") == "-" {
		return false
	}
	if field.IsExported() {
		return true
	}
	embedded := field.Type
	if embedded.Kind() == reflect.Pointer {
		embedded = embedded.Elem()
	}
	return field.Anonymous && embedded.Kind() == reflect.Struct
}

// writesItself reports whether encoding/json calls a method of t to write it, with MarshalJSON or
// MarshalText. It calls a method with a pointer receiver only for a value it can take the address
// of, so addressable says whether it can. The path is the one type that is looked for, and not
// looked past.
func writesItself(t reflect.Type, addressable bool) bool {
	if t == objectStoragePathType {
		return false
	}
	for _, marshaler := range []reflect.Type{jsonMarshalerType, textMarshalerType} {
		if t.Implements(marshaler) ||
			addressable && t.Kind() != reflect.Pointer &&
				reflect.PointerTo(t).Implements(marshaler) {
			return true
		}
	}
	return false
}

// pathVisit is a type that holdsPathByValue has entered, as a value that json can or cannot address.
type pathVisit struct {
	typ         reflect.Type
	addressable bool
}

// holdsPathByValue reports whether a value of type t is or holds an ObjectStoragePathRef by value,
// at any depth, which encoding/json writes as {} where it cannot take the address, because
// MarshalJSON has a pointer receiver. It refuses a path by value wherever it finds one, also where
// json could address it, so that a type is no trap in one place and fine in another. It looks into
// what json looks into, and tells a type that writes itself as json does, by addressable: the value
// that is written is not addressable, what a pointer points at and an element of a slice are, an
// element of an array is when the array is, a field when its struct is, and a map value is not. It
// does not look into a field that json skips, nor into a type that writes itself, and not into an
// interface, whose type is not known before the value is.
func holdsPathByValue(t reflect.Type, addressable bool, seen map[pathVisit]bool) bool {
	if t == objectStoragePathType {
		return true
	}
	visit := pathVisit{t, addressable}
	if seen[visit] || writesItself(t, addressable) {
		return false
	}
	seen[visit] = true
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice:
		return holdsPathByValue(t.Elem(), true, seen)
	case reflect.Array:
		return holdsPathByValue(t.Elem(), addressable, seen)
	case reflect.Map:
		return holdsPathByValue(t.Elem(), false, seen)
	case reflect.Struct:
		for i := range t.NumField() {
			field := t.Field(i)
			if jsonField(field) && holdsPathByValue(field.Type, addressable, seen) {
				return true
			}
		}
	}
	return false
}

// pathByValueHint is what the error of a path held by value tells the author to do.
const pathByValueHint = "which encoding/json writes as {} where it cannot take its address, and no error says so; " +
	"hold it as a *airflow.ObjectStoragePathRef"

func init() {
	operatorargs.RegisterPathByValue(func(v reflect.Value) bool {
		_, found := findPathByValue(v, "value", map[uintptr]bool{})
		return found
	})
}

// findPathByValue returns the place of the first ObjectStoragePathRef that v holds by value, as
// encoding/json would meet it: in an exported struct field, an element or a map value. reflect
// reports the addressability that encoding/json sees, when v comes from the value that is written.
func findPathByValue(v reflect.Value, path string, seen map[uintptr]bool) (string, bool) {
	if !v.IsValid() {
		return "", false
	}
	if v.Type() == objectStoragePathType {
		return path, true
	}
	if writesItself(v.Type(), v.CanAddr()) {
		return "", false
	}
	switch v.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice:
		if v.IsNil() || seen[v.Pointer()] {
			return "", false
		}
		seen[v.Pointer()] = true
	}
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		return findPathByValue(v.Elem(), path, seen)
	case reflect.Slice, reflect.Array:
		for i := range v.Len() {
			if found, ok := findPathByValue(v.Index(i), fmt.Sprintf("%s[%d]", path, i), seen); ok {
				return found, true
			}
		}
	case reflect.Map:
		for _, key := range v.MapKeys() {
			name := fmt.Sprintf("%s[%v]", path, key)
			if found, ok := findPathByValue(v.MapIndex(key), name, seen); ok {
				return found, true
			}
		}
	case reflect.Struct:
		for i := range v.NumField() {
			if field := v.Type().Field(i); jsonField(field) {
				if found, ok := findPathByValue(v.Field(i), path+"."+field.Name, seen); ok {
					return found, true
				}
			}
		}
	}
	return "", false
}
