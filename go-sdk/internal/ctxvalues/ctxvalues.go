/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

// Package ctxvalues holds how airflow.Context and its stand-in, contexttest.Context, store the task
// instance and the Dag run, so the two cannot differ.
package ctxvalues

import (
	"fmt"
	"reflect"

	"github.com/apache/airflow/go-sdk/sdk"
)

// Stored returns the one task instance that a Context stores for ti and dagRun, with a Dag run of
// its own that nobody else holds a pointer to. who names the constructor in a panic message.
//
// A task instance without DagRun is what a go-sdk v1.0.0 caller passes. It is stored as it is, with
// dagRun nested, and nothing is checked or filled across, so such a caller sees exactly what it
// passed. A task instance with DagRun is the new style, which must agree with itself: Stored
// panics, naming the field, when its DagRun differs from a non-zero dagRun, or when its flat DagID
// or RunID differ from the ones in its DagRun. A zero dagRun leaves the nested Dag run as it is.
func Stored(who string, ti sdk.TaskInstance, dagRun sdk.DagRun) sdk.TaskInstance {
	if ti.DagRun == nil {
		ti.DagRun = &dagRun
		return ti
	}
	nested := *ti.DagRun
	if !reflect.DeepEqual(dagRun, sdk.DagRun{}) {
		if field, ok := firstDifference(nested, dagRun); ok {
			panic(fmt.Sprintf("%s: ti.DagRun.%s %s and dagRun.%s %s differ",
				who, field.name, field.nested, field.name, field.passed))
		}
	}
	for _, id := range []struct{ name, flat, inDagRun string }{
		{"DagID", ti.DagID, nested.DagID},
		{"RunID", ti.RunID, nested.RunID},
	} {
		if id.flat != "" && id.inDagRun != "" && id.flat != id.inDagRun {
			panic(fmt.Sprintf("%s: ti.%s %q and ti.DagRun.%s %q disagree",
				who, id.name, id.flat, id.name, id.inDagRun))
		}
	}
	ti.DagRun = &nested
	return ti
}

// OwnDagRun returns ti with DagRun pointing at a fresh copy of the Dag run, or nil if it was nil.
func OwnDagRun(ti sdk.TaskInstance) sdk.TaskInstance {
	if ti.DagRun != nil {
		own := *ti.DagRun
		ti.DagRun = &own
	}
	return ti
}

type difference struct{ name, nested, passed string }

func firstDifference(nested, passed sdk.DagRun) (difference, bool) {
	n, p := reflect.ValueOf(nested), reflect.ValueOf(passed)
	for i := range n.NumField() {
		if !reflect.DeepEqual(n.Field(i).Interface(), p.Field(i).Interface()) {
			return difference{
				name:   n.Type().Field(i).Name,
				nested: format(n.Field(i)),
				passed: format(p.Field(i)),
			}, true
		}
	}
	return difference{}, false
}

// format spells a field value for a message: strings quoted, pointers followed, nil as nil.
func format(v reflect.Value) string {
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return "nil"
		}
		v = v.Elem()
	}
	if v.Kind() == reflect.String {
		return fmt.Sprintf("%q", v.String())
	}
	return fmt.Sprintf("%v", v.Interface())
}
