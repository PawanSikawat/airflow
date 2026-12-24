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
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"time"

	"github.com/apache/airflow/go-sdk/internal/pyref"
	"github.com/apache/airflow/go-sdk/internal/timetabledef"
)

// DeadlineReference is what a [DeadlineAlert] counts its interval from. Build one with the deadline
// package, or with python.DeadlineReferenceRef for a reference that a Python plugin registers.
//
// Like [Callback], it is sealed by what [Dag] accepts: a value of another type is refused.
type DeadlineReference interface {
	// DeadlineReferenceJSON returns the form of the reference.
	DeadlineReferenceJSON() map[string]any
}

// DeadlineAlert asks Airflow to call Callback when a Dag run is still running Interval after
// Reference. It is declared in the Deadline field of a [DagSpec].
type DeadlineAlert struct {
	// Name is how the alert appears in the Airflow UI. It is optional.
	Name string
	// Reference is what Interval counts from, built by the deadline package or
	// python.DeadlineReferenceRef.
	Reference DeadlineReference
	// Interval is how long after Reference the deadline falls. Python takes a negative one, which
	// is before the reference, but Airflow's Dag processor does not accept it for a Lang SDK Dag, so
	// [Dag] refuses it.
	Interval time.Duration
	// Callback is what Airflow calls when the deadline is missed: a top-level [CallbackFunc],
	// python.CallbackRef or python.AsyncCallbackRef.
	Callback Callback
}

// sdkFunctionAlerts says whether a deadline alert may take a [CallbackFunc]. Airflow runs one on a
// worker through a coordinator, which it finds by the callback queue of the alert, and the Go Dag
// has no setting for one that its ADR accepts, so an alert with a CallbackFunc is refused for now
// and the author is told to pass a Python callback. One switch decides, and the function-name rule
// below is what it lets through.
const sdkFunctionAlerts = false

// checkDeadlineAlert checks one alert and returns its form as the Dag carries it, or an error that
// starts with where names the alert, such as airflow.DagSpec.Deadline[0]. It never runs author
// code: a value of a type from another package is refused unread.
func checkDeadlineAlert(where string, alert DeadlineAlert) (map[string]any, error) {
	if err := timetabledef.CheckUTF8(where, "Name", alert.Name); err != nil {
		return nil, err
	}
	reference, err := alertReference(where, alert.Reference)
	if err != nil {
		return nil, err
	}
	if alert.Interval < 0 {
		return nil, fmt.Errorf(
			"%s.Interval is %s, which is before the reference. Python allows it, but Airflow's Dag "+
				"processor does not accept it for a Lang SDK Dag; use an Interval that is not negative",
			where,
			alert.Interval,
		)
	}
	callback, err := alertCallback(where, alert.Callback)
	if err != nil {
		return nil, err
	}
	form := map[string]any{}
	if alert.Name != "" {
		form["name"] = alert.Name
	}
	form["reference"] = reference
	form["interval"] = encodeDuration(alert.Interval)
	form["callback"] = callback
	return form, nil
}

func alertReference(where string, reference DeadlineReference) (map[string]any, error) {
	switch reference := reference.(type) {
	case nil:
	case *pyref.DeadlineReference:
		if reference == nil {
			break
		}
		if reference.Err != nil {
			return nil, fmt.Errorf("%s.Reference: %w", where, reference.Err)
		}
		return reference.DeadlineReferenceJSON(), nil
	default:
		if value := reflect.ValueOf(reference); !isNilable(value.Kind()) || !value.IsNil() {
			return nil, fmt.Errorf(
				"%s.Reference has type %s, which is not a reference from the deadline package or "+
					"python.DeadlineReferenceRef",
				where, typeOf(reference))
		}
	}
	return nil, fmt.Errorf(
		"%s.Reference is nil; use the deadline package or python.DeadlineReferenceRef", where)
}

func alertCallback(where string, callback Callback) (map[string]any, error) {
	kind, python := classifyCallback(callback)
	switch kind {
	case callbackNil:
		return nil, fmt.Errorf("%s.Callback is nil", where)
	case callbackForeign:
		return nil, fmt.Errorf(
			"%s.Callback has type %s, which is not an airflow.CallbackFunc, a python.CallbackRef or "+
				"a python.AsyncCallbackRef",
			where,
			typeOf(callback),
		)
	case callbackNilFunc, callbackFunction:
		return alertFunction(where, callback.(CallbackFunc))
	}
	if python.Err != nil {
		return nil, fmt.Errorf("%s.Callback: %w", where, python.Err)
	}
	return python.CallbackJSON(), nil
}

// alertFunction refuses a CallbackFunc while sdkFunctionAlerts is false, with one message whatever
// the function is, so that the author is not sent to fix its name and then refused. Once an alert
// may take one it is found by its name, which the function-name rule reads.
func alertFunction(where string, fn CallbackFunc) (map[string]any, error) {
	if !sdkFunctionAlerts {
		return nil, fmt.Errorf(
			"%s.Callback is an airflow.CallbackFunc, which a worker runs through a coordinator, and "+
				"that needs a callback queue this SDK does not take. Pass a python.CallbackRef or a "+
				"python.AsyncCallbackRef",
			where,
		)
	}
	name, err := callbackFunctionName(fn)
	if err != nil {
		return nil, fmt.Errorf("%s.Callback %w", where, err)
	}
	return map[string]any{"kind": "sdk_function", "path": name}, nil
}

// callbackFunctionName returns the name the runtime finds fn by, which is the text of its qualified
// name after the last slash, such as rep.Escalate for example.com/app/rep.Escalate. Only a top-level
// function has a name that is one package element, a dot and one identifier: a closure
// (main.main.func1), a method value (main.T.M-fm), a method expression (main.T.M), a pointer
// method (main.(*T).P), a generic instance (main.Gen[...]) and a function that reflect.MakeFunc
// makes all have more, or a character that no top-level name has.
func callbackFunctionName(fn CallbackFunc) (string, error) {
	function := runtime.FuncForPC(reflect.ValueOf(fn).Pointer())
	if function == nil {
		return "", errors.New("is a nil airflow.CallbackFunc")
	}
	return callbackNameOf(function.Name())
}

// callbackNameOf applies the name rule to the qualified name that runtime gives a function.
func callbackNameOf(full string) (string, error) {
	name := full[strings.LastIndex(full, "/")+1:]
	owner, _, _ := strings.Cut(name, ".")
	if strings.Count(name, ".") != 1 || strings.ContainsAny(name, "()[-") || owner == "reflect" {
		return "", fmt.Errorf(
			"is the function %q, which is not a top-level function. The runtime finds the function by "+
				"its name, so declare it with a name, as in func escalate(ctx airflow.CallbackContext) "+
				"error {...}, and pass escalate",
			full,
		)
	}
	return name, nil
}
