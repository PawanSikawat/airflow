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
	"encoding"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/pkg/binding"
)

var (
	jsonMarshalerType = reflect.TypeFor[json.Marshaler]()
	textMarshalerType = reflect.TypeFor[encoding.TextMarshaler]()
	stringType        = reflect.TypeFor[string]()
)

func implementsMarshaler(t reflect.Type) bool {
	for _, candidate := range []reflect.Type{t, reflect.PointerTo(t)} {
		if candidate.Implements(jsonMarshalerType) || candidate.Implements(textMarshalerType) {
			return true
		}
	}
	return false
}

// derefOnce returns the type a pointer points at, and t for anything else.
func derefOnce(t reflect.Type) reflect.Type {
	if t.Kind() == reflect.Pointer {
		return t.Elem()
	}
	return t
}

// isBytes reports a slice or array of bytes that encoding/json writes as a string.
func isBytes(t reflect.Type) bool {
	if t.Kind() != reflect.Slice && t.Kind() != reflect.Array {
		return false
	}
	elem := t.Elem()
	return elem.Kind() == reflect.Uint8 && !implementsMarshaler(elem)
}

func article(t reflect.Type) string {
	name := t.String()
	if strings.ContainsRune("aeiouAEIOU", rune(name[0])) {
		return "an " + name
	}
	return "a " + name
}

// canPushNull reports whether a task of result type t can push null.
func canPushNull(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.Interface:
		return true
	}
	return implementsMarshaler(t)
}

// holdsEntry returns the first airflow.Entry that a value of type t is or holds, which encoding/json
// would write as an object.
func holdsEntry(t reflect.Type, seen map[reflect.Type]bool) (reflect.Type, bool) {
	if seen[t] {
		return nil, false
	}
	seen[t] = true
	if isEntryType(t) && t.Kind() != reflect.Pointer {
		return t, true
	}
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Array:
		return holdsEntry(t.Elem(), seen)
	case reflect.Map:
		return holdsEntry(t.Elem(), seen)
	case reflect.Struct:
		for i := range t.NumField() {
			if field := t.Field(i); field.IsExported() {
				if found, ok := holdsEntry(field.Type, seen); ok {
					return found, true
				}
			}
		}
	}
	return nil, false
}

// checkResultType panics for a task whose result is or holds an airflow.Entry, which only decodes.
func (d *DagRef) checkResultType(method, taskID string, result reflect.Type) {
	if result == nil {
		return
	}
	if entry, ok := holdsEntry(result, map[reflect.Type]bool{}); ok {
		panic(fmt.Sprintf(
			"%s: task %q of Dag %q returns %s, which only decodes: an XCom is written as "+
				"encoding/json writes it, so the pair would be pushed as an object; return a "+
				"slice of structs or a map[string]V",
			method, taskID, d.dagID, entry,
		))
	}
}

func jsonKind(v any) string {
	switch v.(type) {
	case string:
		return "a string"
	case bool:
		return "a bool"
	case nil:
		return "null"
	}
	return "a number"
}

// checkExpandInput panics unless every instance of a mapped task can receive the element of the
// source in the parameter of type paramType. param counts from 1, after the Context.
func (d *DagRef) checkExpandInput(
	method, taskID string, param int, paramType reflect.Type, src *source, pre decodeResults,
) {
	prefix := fmt.Sprintf("%s: task %q of Dag %q: ", method, taskID, d.dagID)
	switch src.kind {
	case sourceLiteral:
		d.checkExpandLiteral(prefix, param, paramType, src, pre)
	case sourceRef:
		d.checkExpandRef(method, taskID, prefix, param, paramType, src.ref)
	}
}

func (d *DagRef) checkExpandRef(
	method, taskID, prefix string, param int, paramType reflect.Type, upstream *TaskRef,
) {
	switch {
	case upstream.triggerDagRun != nil:
		panic(fmt.Sprintf(
			"%s: task %q of Dag %q takes parameter %d from task %q, "+
				"but that task comes from airflow.TriggerDagRun and returns no result",
			method, taskID, d.dagID, param, upstream.taskID,
		))
	case upstream.resultType == nil:
		panic(fmt.Sprintf(
			"%s: task %q of Dag %q takes parameter %d from task %q, "+
				"but that task returns only an error",
			method, taskID, d.dagID, param, upstream.taskID,
		))
	case upstream.mapped:
		result := upstream.resultType
		if canPushNull(result) && !binding.CanHoldNil(paramType) {
			panic(fmt.Sprintf(
				"%sparameter %d is %s and cannot hold nil, but task %q is mapped and returns %s, "+
					"which can push null; declare the parameter as %s or an interface",
				prefix, param, paramType, upstream.taskID, result, pointerTo(paramType),
			))
		}
		if !result.AssignableTo(paramType) {
			panic(fmt.Sprintf(
				"%sparameter %d takes %s from each instance of task %q, which returns %s, "+
					"so each element is %s and cannot be assigned to %s",
				prefix, param, paramType, upstream.taskID, result, article(result), paramType,
			))
		}
		return
	}
	result := upstream.resultType
	notExpandable := func() {
		panic(fmt.Sprintf(
			"%sparameter %d expands over task %q, which returns %s; airflow.Expand reads a "+
				"slice, an array or a map[string]T, so return one of them or declare any",
			prefix, param, upstream.taskID, result,
		))
	}
	if implementsMarshaler(result) {
		notExpandable()
	}
	listed := derefOnce(result)
	switch {
	case isBytes(listed):
		notExpandable()
	case listed.Kind() == reflect.Slice || listed.Kind() == reflect.Array:
		// An element of any is checked when the instance runs.
		elem := listed.Elem()
		if !(elem.Kind() == reflect.Interface && elem.NumMethod() == 0) &&
			!elem.AssignableTo(paramType) {
			panic(fmt.Sprintf(
				"%sparameter %d takes %s from each element of task %q, which returns %s, "+
					"so each element is %s and cannot be assigned to %s",
				prefix, param, paramType, upstream.taskID, result, article(listed.Elem()),
				paramType,
			))
		}
	case listed.Kind() == reflect.Map && listed.Key().Kind() == reflect.String:
		if !pairAccepts(paramType, listed.Elem()) {
			panic(fmt.Sprintf(
				"%sparameter %d takes %s from each entry of task %q, which returns %s, so each "+
					"element is an airflow.Entry holding a string and %s, and %s cannot hold "+
					"it; declare an airflow.Entry[%s], a [2]any or a []any",
				prefix, param, paramType, upstream.taskID, result, article(listed.Elem()),
				paramType, listed.Elem(),
			))
		}
	case listed.Kind() == reflect.Interface && listed.NumMethod() == 0:
		// Checked when the task runs: the supervisor fails a value that is not a list or a dict.
	default:
		notExpandable()
	}
}

func pointerTo(t reflect.Type) reflect.Type { return reflect.PointerTo(t) }

// pairAccepts reports whether a parameter of type param can take the [key, value] pair of a map
// whose values have type value: an Entry whose V takes the value, a two-item array or a slice, or
// any.
func pairAccepts(param, value reflect.Type) bool {
	switch {
	case param.Kind() == reflect.Interface && param.NumMethod() == 0:
		return true
	case isEntryType(param):
		return value.AssignableTo(entryValueType(param))
	case param.Kind() == reflect.Slice || (param.Kind() == reflect.Array && param.Len() == 2):
		return stringType.AssignableTo(param.Elem()) && value.AssignableTo(param.Elem())
	}
	return false
}

func (d *DagRef) checkExpandLiteral(
	prefix string, param int, paramType reflect.Type, src *source, pre decodeResults,
) {
	lit := src.literal
	if lit.err != nil {
		panic(fmt.Sprintf(
			"%sthe airflow.Literal for parameter %d is not valid: %v", prefix, param, lit.err,
		))
	}
	if lit.typ != nil {
		t := derefOnce(lit.typ)
		isWrongShape := isBytes(t) || t.Kind() == reflect.Struct || implementsMarshaler(lit.typ) ||
			(t.Kind() == reflect.Map && t.Key().Kind() != reflect.String)
		if isWrongShape {
			panic(fmt.Sprintf(
				"%sthe airflow.Literal for parameter %d has the type %s, which encoding/json "+
					"does not write as a list or a dict; expand a slice or a map[string]T",
				prefix, param, lit.typ,
			))
		}
	}
	switch value := src.value.(type) {
	case []any:
		for i := range value {
			if err := pre.err(param, partItem, i, ""); err != nil {
				panic(fmt.Sprintf(
					"%sparameter %d: item %d of the airflow.Literal cannot be decoded into %s: %v",
					prefix, param, i, paramType, err,
				))
			}
		}
	case map[string]any:
		keys := make([]string, 0, len(value))
		for key := range value {
			keys = append(keys, key)
		}
		slices.Sort(keys)
		for _, key := range keys {
			if err := pre.err(param, partEntry, 0, key); err != nil {
				panic(fmt.Sprintf(
					"%sparameter %d: entry %q of the airflow.Literal cannot be decoded into %s: %v",
					prefix, param, key, paramType, err,
				))
			}
		}
	default:
		panic(fmt.Sprintf(
			"%sthe airflow.Literal for parameter %d is %s, but airflow.Expand takes a slice, an "+
				"array or a map with string keys; Python's expand() takes a list, a dict or a "+
				"task's output",
			prefix, param, jsonKind(src.value),
		))
	}
}

// expandRefusal returns the message of the panic for an airflow.Expand among the inputs of a task
// that cannot be mapped, or "" when the task is mapped or has no Expand.
func (d *DagRef) expandRefusal(
	method, taskID string,
	group *TaskGroupRef,
	decider decider,
	isSetup, isTeardown, mapped bool,
	inputs []Input,
) string {
	hasExpand := slices.ContainsFunc(inputs, func(in Input) bool {
		_, ok := in.(*ExpandRef)
		return ok
	})
	if mapped || !hasExpand {
		return ""
	}
	prefix := fmt.Sprintf(
		"%s: task %q of Dag %q has an airflow.Expand among its inputs, ",
		method,
		taskID,
		d.dagID,
	)
	switch decider.(type) {
	case *LoopRef:
		return fmt.Sprintf(
			"%s: task group %q of Dag %q: the function of airflow.Until has an airflow.Expand "+
				"among its inputs, but the gate of a loop cannot be mapped",
			method, group.groupID, d.dagID,
		)
	case *IfRef:
		return prefix + "but a condition cannot be mapped"
	case *SwitchRef:
		return prefix + "but a switch cannot be mapped"
	}
	switch {
	case isSetup:
		return prefix + "but a setup task cannot be mapped"
	case isTeardown:
		return prefix + "but a teardown task cannot be mapped"
	}
	return prefix + "so it is a mapped task; add it with " + strings.TrimSuffix(
		method,
		"Task",
	) + "MappedTask"
}

// checkMappedSpec panics for the settings of a mapped task that Python refuses.
func (d *DagRef) checkMappedSpec(method, taskID string, spec TaskSpec, inputs []taskInput) {
	if spec.TriggerRule != TriggerRuleAlways {
		return
	}
	for _, input := range inputs {
		if input.expand == nil {
			continue
		}
		if refs := input.expand.refs(); len(refs) > 0 {
			panic(fmt.Sprintf(
				"%s: task %q of Dag %q expands over the output of task %q, which "+
					"airflow.TriggerRuleAlways does not allow: the task would run even when %q "+
					"failed and left nothing to expand over",
				method, taskID, d.dagID, refs[0].taskID, refs[0].taskID,
			))
		}
	}
}

// newMappedTask wraps the task of a mapped task with what the runtime needs to resolve an
// instance: the type each Expand fills.
func newMappedTask(task bundle.Task, inputs []taskInput) *bundle.MappedTask {
	expanded := map[string]reflect.Type{}
	for i, input := range inputs {
		if input.expand != nil {
			expanded[argName(i)] = input.paramType
		}
	}
	return &bundle.MappedTask{Task: task, Expanded: expanded}
}

// The parts of an input that decode, which decodeResults keys tell apart.
const (
	partLiteral = 'l' // a plain literal
	partItem    = 'i' // an item of an expanded literal list
	partEntry   = 'e' // an entry of an expanded literal map
)

type decodeKey struct {
	param int
	part  byte
	index int
	key   string
}

// decodeResults holds what decoding each literal of a task's inputs into its parameter gave. The
// decode runs the author's UnmarshalJSON, which may call the Dag, so addTask decodes before it takes
// d.mu and the checks under the lock only read the results. A part that was not decoded has no
// result and no error.
type decodeResults map[decodeKey]error

func (r decodeResults) err(param int, part byte, index int, key string) error {
	return r[decodeKey{param, part, index, key}]
}

// prepassDecode decodes the literals that the inputs in opts pass to fn, with no lock held. It
// reads the same things the checks do, against the parameter types of fn, and leaves out whatever
// the checks refuse before they decode, such as an input count that does not match.
func prepassDecode(fn any, opts []TaskOption) decodeResults {
	v := reflect.ValueOf(fn)
	if v.Kind() != reflect.Func || v.IsNil() {
		return nil
	}
	fnType := v.Type()
	results := decodeResults{}
	for _, opt := range opts {
		in, ok := opt.(inputs)
		if !ok {
			continue
		}
		for i, input := range in {
			param := i + 1
			if param >= fnType.NumIn() {
				continue
			}
			paramType := fnType.In(param)
			switch input := input.(type) {
			case literal:
				if input.err == nil && paramType != xcomSequenceType {
					results.decode(decodeKey{param: param, part: partLiteral}, input.value, paramType)
				}
			case *ExpandRef:
				if input != nil && input.src != nil {
					results.prepassSource(param, paramType, input.src)
				}
			}
		}
	}
	return results
}

func (r decodeResults) decode(key decodeKey, raw any, t reflect.Type) {
	_, err := binding.DecodeLiteral(raw, t)
	r[key] = err
}

func (r decodeResults) prepassSource(param int, paramType reflect.Type, src *source) {
	switch src.kind {
	case sourceLiteral:
		if src.literal == nil || src.literal.err != nil {
			return
		}
		switch value := src.value.(type) {
		case []any:
			for i, item := range value {
				r.decode(decodeKey{param: param, part: partItem, index: i}, item, paramType)
			}
		case map[string]any:
			for key, item := range value {
				r.decode(decodeKey{param: param, part: partEntry, key: key}, []any{key, item}, paramType)
			}
		}
	}
}
