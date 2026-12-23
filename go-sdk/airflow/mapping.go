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
	"reflect"

	"github.com/apache/airflow/go-sdk/pkg/binding"
)

// Entry is one key and its value, from a map that a task expands over. It decodes from the
// two-item [key, value] array that Airflow gives each instance of a dict expansion, so a handler
// reads entry.Key and entry.Value instead of indexing the pair. A map with a named string key
// type still expands, and its key arrives as a string.
//
// Entry only decodes: a task cannot return one, because an XCom is written as encoding/json
// writes it, and the pair would be pushed as an object.
type Entry[V any] struct {
	Key   string
	Value V
}

// UnmarshalJSON decodes a [key, value] array. It leaves e as it was when the data is anything
// else, or when the value does not decode into V.
func (e *Entry[V]) UnmarshalJSON(data []byte) error {
	var pair []json.RawMessage
	if err := json.Unmarshal(data, &pair); err != nil {
		return fmt.Errorf("airflow.Entry: want a [key, value] array: %w", err)
	}
	if len(pair) != 2 {
		return fmt.Errorf(
			"airflow.Entry: want a two-item [key, value] array, got %d item(s)", len(pair),
		)
	}
	var key string
	// encoding/json decodes null into a string without error, and a null key is not a key.
	if err := json.Unmarshal(pair[0], &key); err != nil || bytes.Equal(pair[0], []byte("null")) {
		if err == nil {
			err = errors.New("got null")
		}
		return fmt.Errorf("airflow.Entry: the key must be a string: %w", err)
	}
	var value V
	dec := json.NewDecoder(bytes.NewReader(pair[1]))
	// A struct value is checked as an argument is: a key it does not name is an error.
	dec.DisallowUnknownFields()
	if err := dec.Decode(&value); err != nil {
		return fmt.Errorf("airflow.Entry: the value of %q: %w", key, err)
	}
	*e = Entry[V]{Key: key, Value: value}
	return nil
}

// entryValue is what makes a type an Entry for this package and for the runtime, which cannot
// name the generic type: only an Entry instantiation implements it.
type entryValue interface {
	entryValueType() reflect.Type
}

func (Entry[V]) entryValueType() reflect.Type { return reflect.TypeFor[V]() }

// isEntryType reports whether t is an Entry instantiation, or a pointer to one.
func isEntryType(t reflect.Type) bool {
	return t.Implements(reflect.TypeFor[entryValue]()) ||
		(t.Kind() != reflect.Pointer && reflect.PointerTo(t).Implements(reflect.TypeFor[entryValue]()))
}

// entryValueType returns V of an Entry[V] type, or of a pointer to one.
func entryValueType(t reflect.Type) reflect.Type {
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return reflect.Zero(t).Interface().(entryValue).entryValueType()
}

// The runtime binds a task handler's lone Entry parameter as one value, which pkg/binding cannot
// tell without naming the type.
func init() { binding.RegisterEntryTest(isEntryType) }
