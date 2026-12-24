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

// Package snapshottest checks the forms the builders write against the snapshot of the parameters
// Airflow accepts for each built-in timetable and partition mapper class. A builder that sends a name
// Airflow does not know fails at once, and a new parameter in a class fails the test of its builders
// until one of them sends it.
package snapshottest

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Class is the parameters Airflow accepts for one class.
type Class struct {
	Params []Param `json:"params"`
}

// Param is one constructor parameter of a class.
type Param struct {
	Name     string `json:"name"`
	Kind     string `json:"kind"`
	Required bool   `json:"required"`
	// Sent is false for a parameter that no builder sends, because the SDK does what it stands for
	// itself. An absent Sent means true.
	Sent *bool `json:"sent"`
}

// Snapshot holds every built-in class by import path.
type Snapshot map[string]Class

// Load reads the vendored snapshot.
func Load(t *testing.T) Snapshot {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	require.True(t, ok)
	raw, err := os.ReadFile(
		filepath.Join(filepath.Dir(file), "../../../schema/timetable-params.json"),
	)
	require.NoError(t, err)
	var snapshot Snapshot
	require.NoError(t, json.Unmarshal(raw, &snapshot))
	return snapshot
}

// RequireKnownParameters walks form and checks every {"__type": path, "__kwargs": {...}} in it that
// names a class of the snapshot: each keyword is a parameter of the class, and each required
// parameter is there. A class that is not in the snapshot, such as a plugin's, fails unless its path
// is listed in plugins.
func RequireKnownParameters(t *testing.T, snapshot Snapshot, form any, plugins ...string) {
	t.Helper()
	switch form := form.(type) {
	case map[string]any:
		path, _ := form["__type"].(string)
		kwargs, hasKwargs := form["__kwargs"].(map[string]any)
		if hasKwargs && strings.HasPrefix(path, "airflow.") {
			class, known := snapshot[path]
			if !known {
				t.Errorf("%s is not a class of the snapshot", path)
			} else {
				names := map[string]Param{}
				for _, param := range class.Params {
					names[param.Name] = param
					if _, given := kwargs[param.Name]; param.Required && !given {
						t.Errorf("%s: required parameter %q is not sent", path, param.Name)
					}
				}
				for name := range kwargs {
					assert.Contains(t, names, name, "%s is sent a parameter it does not have", path)
				}
			}
		}
		for _, item := range form {
			RequireKnownParameters(t, snapshot, item, plugins...)
		}
	case []any:
		for _, item := range form {
			RequireKnownParameters(t, snapshot, item, plugins...)
		}
	}
}

// RequireEveryParameterSent walks the forms, which together use every option of every builder, and
// checks that each class of the snapshot whose path starts with prefix and that some form names is sent
// every parameter it has, except the ones the snapshot marks as not sent. Without it a parameter that
// Airflow adds to a class passes unnoticed, because no builder sends it. Every class of the snapshot
// whose path starts with prefix has to be named by a form, except the ones in unbuilt, which no builder
// writes: a class that no form names has no check, and a builder that is gone or unreachable must not
// leave the test green.
func RequireEveryParameterSent(
	t *testing.T, snapshot Snapshot, prefix string, unbuilt []string, forms ...any,
) {
	t.Helper()
	sent := map[string]map[string]bool{}
	var walk func(form any)
	walk = func(form any) {
		switch form := form.(type) {
		case map[string]any:
			path, _ := form["__type"].(string)
			if kwargs, ok := form["__kwargs"].(map[string]any); ok && strings.HasPrefix(path, prefix) {
				if sent[path] == nil {
					sent[path] = map[string]bool{}
				}
				for name := range kwargs {
					sent[path][name] = true
				}
			}
			for _, item := range form {
				walk(item)
			}
		case []any:
			for _, item := range form {
				walk(item)
			}
		}
	}
	for _, form := range forms {
		walk(form)
	}

	require.NotEmpty(t, sent, "no form names a class that starts with %s", prefix)
	for path := range snapshot {
		if strings.HasPrefix(path, prefix) && !slices.Contains(unbuilt, path) {
			assert.Contains(t, sent, path,
				"no form names %s; add its builder to the forms, or list it as unbuilt", path)
		}
	}
	paths := make([]string, 0, len(sent))
	for path := range sent {
		paths = append(paths, path)
	}
	slices.Sort(paths)
	for _, path := range paths {
		for _, param := range snapshot[path].Params {
			if param.Sent != nil && !*param.Sent {
				continue
			}
			assert.True(t, sent[path][param.Name],
				"no builder sends the parameter %q of %s; add it to the builder, or mark it "+
					`"sent": false in the snapshot when the SDK does what it stands for`, param.Name, path)
		}
	}
}
