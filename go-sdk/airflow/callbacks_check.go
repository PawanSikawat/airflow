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
	"log/slog"
)

// callbackList is one list of callbacks of a Dag or a task. key is the name Airflow gives the type,
// as has_ and callback_defs use it, and field is the field of the spec that holds the list.
type callbackList struct {
	key   string
	field string
	list  []Callback
}

// dagCallbackLists returns the callback lists of spec, in the order Airflow lists the types.
func dagCallbackLists(spec DagSpec) []callbackList {
	return []callbackList{
		{"on_success_callback", "OnSuccessCallback", spec.OnSuccessCallback},
		{"on_failure_callback", "OnFailureCallback", spec.OnFailureCallback},
	}
}

// taskCallbackLists returns the callback lists of spec, in the order Airflow lists the types.
func taskCallbackLists(spec TaskSpec) []callbackList {
	return []callbackList{
		{"on_execute_callback", "OnExecuteCallback", spec.OnExecuteCallback},
		{"on_success_callback", "OnSuccessCallback", spec.OnSuccessCallback},
		{"on_failure_callback", "OnFailureCallback", spec.OnFailureCallback},
		{"on_retry_callback", "OnRetryCallback", spec.OnRetryCallback},
		{"on_skipped_callback", "OnSkippedCallback", spec.OnSkippedCallback},
	}
}

// checkCallbackLists checks every list, and returns the first error. owner is the spec type, such
// as airflow.DagSpec, which the error names with the field and the position.
func checkCallbackLists(owner string, lists []callbackList) error {
	for _, l := range lists {
		for i, callback := range l.list {
			if err := checkListedCallback(
				fmt.Sprintf("%s.%s[%d]", owner, l.field, i), callback,
			); err != nil {
				return err
			}
		}
	}
	return nil
}

// checkListedCallback checks one callback of a list. It never calls a method of a value of a type
// from another package, which is author code.
func checkListedCallback(where string, callback Callback) error {
	kind, python := classifyCallback(callback)
	switch kind {
	case callbackNil:
		return fmt.Errorf(
			"%s is nil, which is not a callback; use an airflow.CallbackFunc or a python.CallbackRef",
			where,
		)
	case callbackNilFunc:
		return fmt.Errorf("%s is a nil airflow.CallbackFunc", where)
	case callbackForeign:
		return fmt.Errorf(
			"%s has type %s, which is not an airflow.CallbackFunc or a python.CallbackRef",
			where, typeOf(callback))
	case callbackPython:
		switch {
		case python.Async:
			return fmt.Errorf(
				"%s is a python.AsyncCallbackRef, which only a deadline alert takes", where)
		case python.Err != nil:
			return fmt.Errorf("%s: %w", where, python.Err)
		case python.Executor != "":
			return fmt.Errorf(
				"%s is a python.CallbackRef with an Executor, which only the callback of a deadline "+
					"alert takes",
				where,
			)
		}
	}
	return nil
}

// checkDeadlineAlerts checks each alert of a Dag and returns the forms the Dag carries, which are
// nil for none.
func checkDeadlineAlerts(alerts []DeadlineAlert) ([]any, error) {
	if len(alerts) == 0 {
		return nil, nil
	}
	forms := make([]any, len(alerts))
	for i, alert := range alerts {
		form, err := checkDeadlineAlert(fmt.Sprintf("airflow.DagSpec.Deadline[%d]", i), alert)
		if err != nil {
			return nil, err
		}
		forms[i] = form
	}
	return forms, nil
}

// writeCallbacks writes into data what Airflow reads of the callbacks of a Dag or a task: the
// has_on_*_callback flag of each type that has a callback, which Airflow checks before it runs one,
// and callback_defs with the Python references of each type in the order they were listed. A
// function of this SDK has no form, so its flag is all that is written. Python writes the flag of a
// Dag for an empty list too, which asks for no callback, so an empty list writes nothing here.
func writeCallbacks(data map[string]any, lists []callbackList) {
	defs := map[string]any{}
	for _, l := range lists {
		if len(l.list) == 0 {
			continue
		}
		data["has_"+l.key] = true
		var references []any
		for _, callback := range l.list {
			if kind, python := classifyCallback(callback); kind == callbackPython {
				references = append(references, python.CallbackJSON())
			}
		}
		if references != nil {
			defs[l.key] = references
		}
	}
	if len(defs) > 0 {
		data["callback_defs"] = defs
	}
}

// findGateCallbackField returns the name of the first callback list of spec that is not empty, or
// "" when it sets none. Airflow's own loop gate carries no callback.
func findGateCallbackField(spec *TaskSpec) string {
	if spec == nil {
		return ""
	}
	for _, l := range taskCallbackLists(*spec) {
		if len(l.list) > 0 {
			return l.field
		}
	}
	return ""
}

// warnEmailFields warns for each of EmailOnFailure and EmailOnRetry that spec sets to true. A task
// that Go runs sends no email, and Python writes the two flags only for a task with an email
// recipient, which a TaskSpec cannot set. The warning names the callback that does send one.
func warnEmailFields(method, taskID, dagID string, spec TaskSpec) {
	for _, field := range []struct {
		name     string
		set      *bool
		callback string
	}{
		{"EmailOnFailure", spec.EmailOnFailure, "OnFailureCallback"},
		{"EmailOnRetry", spec.EmailOnRetry, "OnRetryCallback"},
	} {
		if field.set != nil && *field.set {
			slog.Warn(fmt.Sprintf(
				"%s: task %q of Dag %q: TaskSpec.%s is deprecated and has no effect; a Lang SDK task "+
					"sends no email. Send one from %s, as python.CallbackRef("+
					"\"airflow.providers.smtp.notifications.smtp.SmtpNotifier\", ...)",
				method,
				taskID,
				dagID,
				field.name,
				field.callback,
			))
		}
	}
}
