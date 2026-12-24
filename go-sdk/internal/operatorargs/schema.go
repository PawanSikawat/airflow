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

package operatorargs

import (
	"bytes"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/apache/airflow/go-sdk/internal/jsonvalue"
	"github.com/apache/airflow/go-sdk/pkg/binding"
)

var (
	durationType = reflect.TypeFor[time.Duration]()
	timeType     = reflect.TypeFor[time.Time]()

	pythonName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

// The value_schema of the two types that JSON has no form for, as Python's provider operator
// converts them (ADR-0025).
var (
	durationSchema = map[string]any{"type": "number", "format": "duration-seconds"}
	dateTimeSchema = map[string]any{"type": "string", "format": "date-time"}
)

// Field is one argument of an operator, read from a field of its argument struct.
type Field struct {
	// Index is the path to the field, through embedded structs.
	Index []int
	// GoName is the name of the Go field, for messages.
	GoName string
	// PyName is the name of the Python argument, from the airflow tag.
	PyName    string
	Required  bool
	Templated bool
	// Type is the type of the value: T for a Templated[T], the type of the field otherwise.
	Type reflect.Type
}

// Schema describes the argument struct of one operator.
type Schema struct {
	// Struct is the struct type, and Pointer says that the operator takes a pointer to it.
	Struct  reflect.Type
	Pointer bool
	Fields  []Field
	// Owner names the operator in messages.
	Owner string
}

// Analyze reads the argument type of the operator that owner names. The errors are the build
// errors of provider.Define, without its prefix.
func Analyze(owner string, args reflect.Type) (*Schema, error) {
	s := &Schema{Struct: args, Owner: owner}
	if args.Kind() == reflect.Pointer {
		s.Pointer = true
		s.Struct = args.Elem()
	}
	if s.Struct.Kind() != reflect.Struct {
		return nil, fmt.Errorf("%s: the arguments type must be a struct, not %s", owner, args)
	}
	if err := s.collect(s.Struct, nil); err != nil {
		return nil, err
	}
	seen := map[string]Field{}
	for _, f := range s.Fields {
		if first, dup := seen[f.PyName]; dup {
			return nil, fmt.Errorf("%s.%s and %s.%s both take the Python name %q",
				s.Struct.Name(), first.GoName, s.Struct.Name(), f.GoName, f.PyName)
		}
		seen[f.PyName] = f
	}
	return s, nil
}

func (s *Schema) collect(t reflect.Type, prefix []int) error {
	for i := range t.NumField() {
		sf := t.Field(i)
		index := append(append([]int(nil), prefix...), i)
		tag, tagged := sf.Tag.Lookup("airflow")
		if sf.Anonymous && !tagged && sf.Type.Kind() == reflect.Struct && !isTemplated(sf.Type) {
			if err := s.collect(sf.Type, index); err != nil {
				return err
			}
			continue
		}
		if sf.Anonymous && !sf.IsExported() && sf.Type.Kind() == reflect.Pointer &&
			sf.Type.Elem().Kind() == reflect.Struct {
			return fmt.Errorf(
				"%s.%s is an unexported embedded pointer, and its fields are skipped; "+
					"embed the struct by value, or export its type",
				s.Struct.Name(), sf.Name)
		}
		if !sf.IsExported() {
			continue
		}
		if !tagged {
			return fmt.Errorf(
				"%s.%s has no airflow tag; name its Python argument as airflow:\"python_name[,required]\"",
				s.Struct.Name(),
				sf.Name,
			)
		}
		f, err := s.field(sf, tag)
		if err != nil {
			return err
		}
		f.Index = index
		s.Fields = append(s.Fields, f)
	}
	return nil
}

func (s *Schema) field(sf reflect.StructField, tag string) (Field, error) {
	parts := strings.Split(tag, ",")
	f := Field{GoName: sf.Name, PyName: parts[0], Type: sf.Type}
	where := s.Struct.Name() + "." + sf.Name
	if f.PyName == "" {
		return f, fmt.Errorf("%s: the airflow tag names no Python argument", where)
	}
	if !pythonName.MatchString(f.PyName) {
		return f, fmt.Errorf("%s: %q is not a Python argument name", where, f.PyName)
	}
	for _, option := range parts[1:] {
		if option != "required" {
			return f, fmt.Errorf(
				"%s: the airflow tag has the unknown option %q; the only option is \"required\"",
				where, option)
		}
		f.Required = true
	}
	if field, ok := reflect.New(sf.Type).Interface().(templatedField); ok {
		f.Templated = true
		f.Type = field.valueType()
		if !f.Required {
			return f, fmt.Errorf(
				"%s is an optional airflow.Templated, which is not supported; add \",required\" to its tag",
				where,
			)
		}
		return f, nil
	}
	if !f.Required && !canBeNil(sf.Type) {
		return f, fmt.Errorf(
			"%s is optional (the tag has no \"required\"), so its type must be a pointer, a slice or a map, not %s",
			where,
			sf.Type,
		)
	}
	return f, nil
}

func canBeNil(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Map:
		return true
	}
	return false
}

// TemplateFields returns the Python names of the Templated fields, in field order.
func (s *Schema) TemplateFields() []string {
	names := []string{}
	for _, f := range s.Fields {
		if f.Templated {
			names = append(names, f.PyName)
		}
	}
	return names
}

// Argument is one argument that the call of an operator passed, as a binding of a serialized Dag.
type Argument struct {
	Name string
	// Kind is "literal", or "xcom" for the result of another task.
	Kind string
	// Value is the JSON-compatible literal.
	Value any
	// ValueSchema is set for a time.Duration or a time.Time.
	ValueSchema map[string]any
	// TaskID and Ref name the task of an "xcom" argument. Ref is the *airflow.TaskRef.
	TaskID string
	Ref    any
	// Type is the type that the argument decodes into.
	Type reflect.Type
	// Err is why the argument cannot be written.
	Err error
}

// Snapshot reads the arguments of args, which is a value of the argument type. It copies every
// literal through JSON, so a later change to the caller's maps does not reach the Dag, and it runs
// the author's MarshalJSON methods: call it outside any lock.
func (s *Schema) Snapshot(args any) []Argument {
	holder := reflect.New(s.Struct).Elem()
	if v := reflect.ValueOf(args); s.Pointer {
		if !v.IsNil() {
			holder.Set(v.Elem())
		}
	} else {
		holder.Set(v)
	}
	var out []Argument
	for _, f := range s.Fields {
		fv := holder.FieldByIndex(f.Index)
		arg := Argument{Name: f.PyName, Type: f.Type}
		switch {
		case f.Templated:
			kind, value, ref, taskID := fv.Addr().Interface().(templatedField).state()
			switch kind {
			case notSet:
				arg.Err = errors.New(
					"it is a required template field that was not set; use airflow.Of or airflow.ResultOf",
				)
			case resultKind:
				arg.Kind, arg.TaskID, arg.Ref = "xcom", taskID, ref
			default:
				arg.Kind = "literal"
				arg.Value, arg.ValueSchema, arg.Err = encode(value)
			}
		case !f.Required && fv.IsNil():
			continue
		case f.Required && fv.Kind() == reflect.Pointer && fv.IsNil() && isTimeOrDuration(fv.Type().Elem()):
			arg.Err = errors.New("it is required, and it is nil")
		default:
			arg.Kind = "literal"
			arg.Value, arg.ValueSchema, arg.Err = encode(fv)
		}
		if arg.Err != nil {
			arg.Err = fmt.Errorf("argument %q: %w", f.PyName, arg.Err)
		}
		out = append(out, arg)
	}
	return out
}

// encode writes a literal as the JSON-compatible value of a binding. A time.Duration is a number
// of seconds and a time.Time an RFC 3339 string in UTC, each with the value_schema that tells the
// worker to convert it back. Anywhere else in a value JSON would write them as nanoseconds or
// as a string without a schema, so a value that holds one is refused.
func encode(v reflect.Value) (any, map[string]any, error) {
	for v.Kind() == reflect.Pointer && !v.IsNil() && isTimeOrDuration(v.Type().Elem()) {
		v = v.Elem()
	}
	switch v.Type() {
	case durationType:
		return float64(v.Int()) / float64(time.Second), durationSchema, nil
	case timeType:
		return v.Interface().(time.Time).UTC().Format(time.RFC3339Nano), dateTimeSchema, nil
	}
	if kind := findTimeValue(v, map[visit]bool{}, false, 0); kind != "" {
		return nil, nil, fmt.Errorf(
			"%s holds a %s, which only a field of exactly that type can carry; "+
				"pass seconds as a number or a time as an RFC 3339 string",
			v.Type(), kind)
	}
	if hasInvalidUTF8(v, map[visit]bool{}, false, 0) {
		return nil, nil, fmt.Errorf(
			"%s holds a string that is not valid UTF-8, which JSON cannot carry", v.Type())
	}
	// json.Marshal gets a copy, which is not addressable, so a path held by value meets no
	// MarshalJSON and is written as {} unless a pointer or a slice sits above it. The check
	// refuses it wherever it is, as package airflow does, so that a type is no trap in one
	// place and fine in another.
	if pathByValue != nil && pathByValue(reflect.ValueOf(v.Interface())) {
		return nil, nil, fmt.Errorf(
			"%s holds an airflow.ObjectStoragePathRef by value, which encoding/json writes as {} "+
				"where it cannot take its address; hold it as a *airflow.ObjectStoragePathRef", v.Type())
	}
	data, err := json.Marshal(v.Interface())
	if err != nil {
		return nil, nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var copied any
	if err := dec.Decode(&copied); err != nil {
		return nil, nil, err
	}
	resolved, err := jsonvalue.ResolveNumbers(copied, "value")
	return resolved, nil, err
}

// pathByValue reports whether a value holds an airflow.ObjectStoragePathRef by value. Package
// airflow, which has the type, registers it.
var pathByValue func(reflect.Value) bool

// RegisterPathByValue sets the test of a path held by value that encode applies to every literal.
func RegisterPathByValue(test func(reflect.Value) bool) { pathByValue = test }

// Encode writes a literal that a caller passed as an any, as encode writes a field: a nil is
// JSON null, a time.Duration a number of seconds and a time.Time an RFC 3339 string in UTC, each
// with its value_schema. Call it outside any lock, as it runs the author's MarshalJSON methods.
func Encode(value any) (any, map[string]any, error) {
	if value == nil {
		return nil, nil, nil
	}
	return encode(reflect.ValueOf(value))
}

func isTimeOrDuration(t reflect.Type) bool { return t == durationType || t == timeType }

var (
	jsonMarshalerType = reflect.TypeFor[json.Marshaler]()
	textMarshalerType = reflect.TypeFor[encoding.TextMarshaler]()
)

// maxTimeWalkDepth bounds the walk of findTimeValue. A value nested deeper than encoding/json
// writes fails there, with an error of its own.
const maxTimeWalkDepth = 200

// visit identifies a pointer, slice or map that the walk has entered: its address, its length and
// its type, so that a longer slice over the same array is a different visit.
type visit struct {
	ptr uintptr
	n   int
	typ reflect.Type
}

// findTimeValue returns "time.Duration" or "time.Time" when v holds a value of that type that
// encoding/json would write inside it, found in the value itself, so an any holding one is found
// too. It follows what encoding/json writes: it skips an unexported field and one tagged json:"-",
// and does not look inside a value that writes itself with MarshalJSON or MarshalText, a pointer
// receiver included where json would use it, which is for an addressable value. addressable says
// whether json would find v addressable. seen guards a pointer, slice or map that holds itself, and
// the depth is bounded as a backstop; a value that is too deep or cyclic reaches json.Marshal,
// which refuses it.
func findTimeValue(v reflect.Value, seen map[visit]bool, addressable bool, depth int) string {
	if !v.IsValid() || depth > maxTimeWalkDepth {
		return ""
	}
	switch v.Type() {
	case durationType:
		return "time.Duration"
	case timeType:
		return "time.Time"
	}
	if writesItself(v.Type(), addressable) {
		return ""
	}
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if v.IsNil() {
			return ""
		}
		if v.Kind() == reflect.Pointer {
			if entered(seen, visit{v.Pointer(), 0, v.Type()}) {
				return ""
			}
		}
		return findTimeValue(v.Elem(), seen, v.Kind() == reflect.Pointer, depth+1)
	case reflect.Slice, reflect.Array:
		if isScalar(v.Type().Elem()) {
			return ""
		}
		if v.Kind() == reflect.Slice && v.Pointer() != 0 &&
			entered(seen, visit{v.Pointer(), v.Len(), v.Type()}) {
			return ""
		}
		for i := range v.Len() {
			if kind := findTimeValue(v.Index(i), seen, addressable || v.Kind() == reflect.Slice, depth+1); kind != "" {
				return kind
			}
		}
	case reflect.Map:
		if isScalar(v.Type().Elem()) || entered(seen, visit{v.Pointer(), v.Len(), v.Type()}) {
			return ""
		}
		for _, key := range v.MapKeys() {
			if kind := findTimeValue(v.MapIndex(key), seen, false, depth+1); kind != "" {
				return kind
			}
		}
	case reflect.Struct:
		for i := range v.NumField() {
			field := v.Type().Field(i)
			if !field.IsExported() || field.Tag.Get("json") == "-" {
				continue
			}
			if kind := findTimeValue(v.Field(i), seen, addressable, depth+1); kind != "" {
				return kind
			}
		}
	}
	return ""
}

// hasInvalidUTF8 reports whether v holds a string, or a map key, that is not valid UTF-8, anywhere
// that encoding/json would write it. encoding/json writes such a string with U+FFFD in place of
// each bad byte, so the value that reaches Airflow would not be the one the author wrote. It
// follows the same rules as findTimeValue.
func hasInvalidUTF8(v reflect.Value, seen map[visit]bool, addressable bool, depth int) bool {
	if !v.IsValid() || depth > maxTimeWalkDepth {
		return false
	}
	if writesItself(v.Type(), addressable) {
		return false
	}
	switch v.Kind() {
	case reflect.String:
		return !utf8.ValidString(v.String())
	case reflect.Pointer, reflect.Interface:
		if v.IsNil() {
			return false
		}
		if v.Kind() == reflect.Pointer && entered(seen, visit{v.Pointer(), 0, v.Type()}) {
			return false
		}
		return hasInvalidUTF8(v.Elem(), seen, v.Kind() == reflect.Pointer, depth+1)
	case reflect.Slice, reflect.Array:
		if v.Kind() == reflect.Slice && v.Pointer() != 0 &&
			entered(seen, visit{v.Pointer(), v.Len(), v.Type()}) {
			return false
		}
		for i := range v.Len() {
			if hasInvalidUTF8(v.Index(i), seen, addressable || v.Kind() == reflect.Slice, depth+1) {
				return true
			}
		}
	case reflect.Map:
		if entered(seen, visit{v.Pointer(), v.Len(), v.Type()}) {
			return false
		}
		iter := v.MapRange()
		for iter.Next() {
			if v.Type().Key().Kind() == reflect.String && !utf8.ValidString(iter.Key().String()) ||
				hasInvalidUTF8(iter.Value(), seen, false, depth+1) {
				return true
			}
		}
	case reflect.Struct:
		for i := range v.NumField() {
			field := v.Type().Field(i)
			if !field.IsExported() || field.Tag.Get("json") == "-" {
				continue
			}
			if hasInvalidUTF8(v.Field(i), seen, addressable, depth+1) {
				return true
			}
		}
	}
	return false
}

// entered records visit and reports whether it was already recorded.
func entered(seen map[visit]bool, v visit) bool {
	if seen[v] {
		return true
	}
	seen[v] = true
	return false
}

// writesItself reports whether encoding/json writes a value of type t with a method of its own.
func writesItself(t reflect.Type, addressable bool) bool {
	for _, marshaler := range []reflect.Type{jsonMarshalerType, textMarshalerType} {
		if t.Implements(marshaler) || addressable && reflect.PointerTo(t).Implements(marshaler) {
			return true
		}
	}
	return false
}

// isScalar reports whether a value of type t cannot hold a time value.
func isScalar(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
		reflect.Float32, reflect.Float64, reflect.String:
		return t != durationType
	}
	return false
}

// NewArgs returns a new, addressable value of the argument struct.
func (s *Schema) NewArgs() reflect.Value { return reflect.New(s.Struct).Elem() }

// Args returns the argument value to hand to the operator: the struct, or a pointer to it.
func (s *Schema) Args(holder reflect.Value) any {
	if s.Pointer {
		return holder.Addr().Interface()
	}
	return holder.Interface()
}

// Fill sets the fields of holder from the bindings of a run. It returns the template fields that
// the call passed as a literal, by Python name, with the raw value to send for rendering. pull
// reads the return_value XCom of a task. Fill runs the author's UnmarshalJSON methods and pull, so
// call it outside any lock.
func (s *Schema) Fill(
	holder reflect.Value,
	args []binding.Arg,
	pull func(taskID string) (any, error),
) (map[string]any, error) {
	byName := map[string]Field{}
	for _, f := range s.Fields {
		byName[f.PyName] = f
	}
	literals := map[string]any{}
	passed := map[string]bool{}
	for _, arg := range args {
		f, ok := byName[arg.ArgName()]
		if !ok {
			return nil, fmt.Errorf(
				"the call passed %q, which operator %s does not take; it takes %s",
				arg.ArgName(),
				s.Owner,
				s.names(),
			)
		}
		var raw any
		switch a := arg.(type) {
		case binding.LiteralArg:
			raw = a.Value
		case binding.XComArg:
			if !f.Templated {
				return nil, fmt.Errorf(
					"argument %q (%s.%s): only an airflow.Templated field takes another task's result",
					f.PyName, s.Struct.Name(), f.GoName)
			}
			var err error
			if raw, err = pull(a.TaskID); err != nil {
				return nil, fmt.Errorf("argument %q (%s.%s): pulling the result of task %q: %w",
					f.PyName, s.Struct.Name(), f.GoName, a.TaskID, err)
			}
		default:
			return nil, fmt.Errorf("argument %q (%s.%s): the binding %T is not a literal or an XCom",
				f.PyName, s.Struct.Name(), f.GoName, arg)
		}
		value, err := decode(raw, f.Type)
		if err != nil {
			return nil, fmt.Errorf(
				"argument %q (%s.%s): %w",
				f.PyName,
				s.Struct.Name(),
				f.GoName,
				err,
			)
		}
		fv := holder.FieldByIndex(f.Index)
		if f.Templated {
			fv.Addr().Interface().(templatedField).assign(value)
			if _, isLiteral := arg.(binding.LiteralArg); isLiteral {
				literals[f.PyName] = raw
			}
		} else {
			fv.Set(value)
		}
		passed[f.PyName] = true
	}
	for _, f := range s.Fields {
		if f.Required && f.Templated && !passed[f.PyName] {
			return nil, fmt.Errorf("required argument %q (%s.%s) was not passed to this task",
				f.PyName, s.Struct.Name(), f.GoName)
		}
	}
	return literals, nil
}

func (s *Schema) names() string {
	names := make([]string, len(s.Fields))
	for i, f := range s.Fields {
		names[i] = f.PyName
	}
	return strings.Join(names, ", ")
}

// SetRendered replaces the value of the template field that the Python name names with the
// rendered one.
func (s *Schema) SetRendered(holder reflect.Value, name string, rendered any) error {
	for _, f := range s.Fields {
		if f.Templated && f.PyName == name {
			value, err := decode(rendered, f.Type)
			if err != nil {
				return fmt.Errorf(
					"template field %q (%s): cannot decode the rendered value into %s: %w",
					name, f.GoName, f.Type, err)
			}
			holder.FieldByIndex(f.Index).Addr().Interface().(templatedField).assign(value)
			return nil
		}
	}
	return fmt.Errorf("%s has no template field %q", s.Owner, name)
}

// decode decodes a binding's value into a value of type t. A time.Duration is read as a number of
// seconds, as encode writes it.
func decode(raw any, t reflect.Type) (reflect.Value, error) {
	elem := t
	if t.Kind() == reflect.Pointer {
		elem = t.Elem()
	}
	if elem != durationType || raw == nil {
		return binding.DecodeLiteral(raw, t)
	}
	seconds, ok := number(raw)
	if !ok {
		return reflect.Value{}, fmt.Errorf("a time.Duration is a number of seconds, not %T", raw)
	}
	nanos := math.Round(seconds * float64(time.Second))
	if math.IsNaN(nanos) || math.IsInf(nanos, 0) || nanos >= math.MaxInt64 ||
		nanos <= math.MinInt64 {
		return reflect.Value{}, fmt.Errorf("%v seconds does not fit a time.Duration", raw)
	}
	d := reflect.ValueOf(time.Duration(nanos))
	if t.Kind() == reflect.Pointer {
		p := reflect.New(durationType)
		p.Elem().Set(d)
		return p, nil
	}
	return d, nil
}

func number(raw any) (float64, bool) {
	switch n := raw.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int8:
		return float64(n), true
	case int16:
		return float64(n), true
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	case uint:
		return float64(n), true
	case uint8:
		return float64(n), true
	case uint16:
		return float64(n), true
	case uint32:
		return float64(n), true
	case uint64:
		return float64(n), true
	}
	return 0, false
}
