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

// Package pyref holds the callbacks and deadline references that refer to Python, which package python
// and package deadline build and package airflow reads. Their types live here so that only this
// module can make one: a value that merely has the method of airflow.Callback or
// airflow.DeadlineReference is not one, and airflow.Dag refuses it.
package pyref

import (
	"fmt"
	"maps"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/apache/airflow/go-sdk/internal/timetabledef"
)

// Callback is the value python.CallbackRef and python.AsyncCallbackRef return: a Python function or
// class that Airflow imports and calls with the keyword arguments. A value that failed a check
// carries it in Err, which airflow.Dag reports with the place where the author used it, since the
// builder has no error to return.
type Callback struct {
	// Method names the builder, such as python.CallbackRef, for an error.
	Method string
	// Async is true for python.AsyncCallbackRef, whose callback runs in the triggerer.
	Async bool
	// Path is the import path, stripped.
	Path string
	// Kwargs are the encoded keyword arguments, a copy that nobody else holds.
	Kwargs map[string]any
	// Executor is the executor of a synchronous callback, or "" for the default.
	Executor string
	// Queue is the queue of an asynchronous callback, or "" for the default.
	Queue string
	// Err is the first check that failed, or nil.
	Err error
}

// CallbackJSON returns the form this callback takes in callback_defs or in a deadline alert. It
// returns a copy, so changing it changes nothing that is sent.
func (c *Callback) CallbackJSON() map[string]any {
	if c == nil || c.Err != nil {
		return nil
	}
	kind := "python_sync"
	if c.Async {
		kind = "python_async"
	}
	kwargs, _ := timetabledef.CopyJSON("kwargs", c.Kwargs)
	form := map[string]any{"kind": kind, "path": c.Path, "kwargs": kwargs}
	if c.Executor != "" {
		form["executor"] = c.Executor
	}
	if c.Queue != "" {
		form["queue"] = c.Queue
	}
	return form
}

// DeadlineReference is the value the deadline package and python.DeadlineReferenceRef return: what a
// deadline alert counts its interval from. Err is the first check that failed, or nil.
type DeadlineReference struct {
	// Form is {"kind": ..., ...}, as the Dag carries it.
	Form map[string]any
	Err  error
}

// DeadlineReferenceJSON returns a copy of the form of the reference.
func (r *DeadlineReference) DeadlineReferenceJSON() map[string]any {
	if r == nil || r.Err != nil {
		return nil
	}
	copied := maps.Clone(r.Form)
	if kwargs, ok := r.Form["kwargs"]; ok {
		copied["kwargs"], _ = timetabledef.CopyJSON("kwargs", kwargs)
	}
	return copied
}

// callbackPath is what Python takes as the dotted path of a callback: names joined by dots, where a
// single name is a path too (shared/module_loading's import_string check, which callback.py applies
// to a string).
var callbackPath = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$`)

// CheckPath strips path as Python does and returns it, or an error unless it is names joined by
// dots. method names the builder; what says what the path names, such as "a Python callback"; and
// example is a path that would pass.
func CheckPath(method, path, what, example string) (string, error) {
	stripped := strings.TrimFunc(path, timetabledef.IsPythonSpace)
	if !callbackPath.MatchString(stripped) {
		return "", fmt.Errorf(
			"%s needs the import path of %s, such as %q, not %q", method, what, example, path)
	}
	return stripped, nil
}

// CheckName returns an error when value, the executor or queue of a callback, is blank or not valid
// UTF-8. An empty value is "not set" and passes. what names it, such as "Executor".
func CheckName(method, what, value string) error {
	switch {
	case value == "":
		return nil
	case !utf8.ValidString(value):
		return fmt.Errorf("%s %s is not valid UTF-8", method, what)
	case timetabledef.IsBlank(value):
		return fmt.Errorf("%s %s must not be blank", method, what)
	}
	return nil
}

// CheckKwargs encodes the keyword arguments of a callback. A callback gets the Airflow context as
// "context", so reserveContext refuses that name at the top level, as Python's Callback does; a
// nested one is data.
func CheckKwargs(
	method string,
	kwargs map[string]any,
	reserveContext bool,
) (map[string]any, error) {
	if _, ok := kwargs["context"]; ok && reserveContext {
		return nil, fmt.Errorf(
			"%s arguments cannot use the name \"context\", which Airflow passes the context in",
			method,
		)
	}
	return timetabledef.EncodeKwargs(method, kwargs)
}
