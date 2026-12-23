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
	"context"
	"log/slog"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/pkg/binding"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/pkg/sdkcontext"
	"github.com/apache/airflow/go-sdk/sdk"
)

// pathValue is an envelope as the supervisor hands it to the runtime: decoded from msgpack, so a
// number is an int64.
func pathValue(path string, connID any, kwargs map[string]any) map[string]any {
	return map[string]any{
		"__classname__": "airflow.sdk.io.path.ObjectStoragePath",
		"__version__":   int64(1),
		"__data__": map[string]any{
			"path": path, "conn_id": connID, "kwargs": kwargs,
		},
	}
}

var (
	samePath    = pathValue("s3://c@b/a/b", "c", map[string]any{"n": int64(5)})
	samePathStr = "s3://c@b/a/b"
)

func TestObjectStoragePathBindsToAParameter(t *testing.T) {
	check := func(t *testing.T, got *ObjectStoragePathRef) {
		t.Helper()
		require.NotNil(t, got)
		assert.Equal(t, samePathStr, got.String())
		assert.Equal(t, map[string]any{"n": int64(5)}, got.StorageOptions())
	}

	// Each handler is checked with the result of an upstream task and with a literal.
	var got *ObjectStoragePathRef
	var gotList []*ObjectStoragePathRef
	var gotAny any
	var gotText string
	pointerResult := func(Context) (*ObjectStoragePathRef, error) { return nil, nil }
	handlers := map[string]struct {
		fn    any
		up    any // the task that the handler's input comes from, which sets the result type
		value any
		check func(t *testing.T)
	}{
		"pointer": {
			fn:    func(_ Context, p *ObjectStoragePathRef) error { got = p; return nil },
			up:    pointerResult,
			value: samePath,
			check: func(t *testing.T) { check(t, got) },
		},
		"a path and another parameter": {
			fn: func(_ Context, p *ObjectStoragePathRef, s string) error {
				got, gotText = p, s
				return nil
			},
			up:    pointerResult,
			value: samePath,
			check: func(t *testing.T) { check(t, got); assert.Equal(t, "x", gotText) },
		},
		"a list of paths": {
			fn:    func(_ Context, p []*ObjectStoragePathRef) error { gotList = p; return nil },
			up:    func(Context) ([]*ObjectStoragePathRef, error) { return nil, nil },
			value: []any{samePath, pathValue("/tmp/x", nil, map[string]any{})},
			check: func(t *testing.T) {
				require.Len(t, gotList, 2)
				check(t, gotList[0])
				assert.Equal(t, "/tmp/x", gotList[1].String())
			},
		},
		"a map of paths": {
			fn: func(_ Context, p map[string]*ObjectStoragePathRef) error {
				gotList = []*ObjectStoragePathRef{p["k"]}
				return nil
			},
			up:    func(Context) (map[string]*ObjectStoragePathRef, error) { return nil, nil },
			value: map[string]any{"k": samePath},
			check: func(t *testing.T) {
				require.Len(t, gotList, 1)
				check(t, gotList[0])
			},
		},
		"any is the map": {
			fn:    func(_ Context, v any) error { gotAny = v; return nil },
			up:    func(Context) (any, error) { return nil, nil },
			value: samePath,
			check: func(t *testing.T) {
				envelope, ok := gotAny.(map[string]any)
				require.True(t, ok, "%T", gotAny)
				assert.Equal(t, "airflow.sdk.io.path.ObjectStoragePath", envelope["__classname__"])
				assert.Equal(t, float64(1), envelope["__version__"])
			},
		},
	}
	for name, h := range handlers {
		t.Run(name, func(t *testing.T) {
			got, gotList, gotAny, gotText = nil, nil, nil, ""
			dag := Dag("etl")
			upstream := dag.Task(h.up, TaskSpec{TaskID: "up"})
			inputs := []Input{upstream}
			results := map[string]any{"up": h.value}
			if name == "a path and another parameter" {
				inputs = append(inputs, dag.Task(
					func(Context) (string, error) { return "", nil }, TaskSpec{TaskID: "text"}))
				results["text"] = "x"
			}
			task := dag.Task(h.fn, Inputs(inputs...), TaskSpec{TaskID: "down"})

			runWithInputs(t, task, results, []string{"arg0", "arg1"}[:len(inputs)]...)
			h.check(t)

			got, gotList, gotAny, gotText = nil, nil, nil, ""
			literals := []Input{Literal(h.value)}
			if name == "a path and another parameter" {
				literals = append(literals, Literal("x"))
			}
			// A literal holds the value as JSON, so a number is a float64 or an int the Dag
			// resolved; what the runtime hands the handler is the same either way.
			literalTask := dag.Task(h.fn, Inputs(literals...), TaskSpec{TaskID: "literal"})
			runLiteral(t, literalTask)
			h.check(t)
		})
	}
}

// A task cannot return a path by value: encoding/json would write {} and the next task would fail
// on it. The Dag refuses it when it is built, so a path by value never reaches a parameter from a
// task. The parameter itself may be by value, and the test below binds it from a literal.
func TestObjectStoragePathByValueResultIsRefusedWhereItUsedToPushAnEmptyObject(t *testing.T) {
	assert.PanicsWithValue(t,
		"airflow.DagRef.Task: task \"up\" of Dag \"etl\" returns airflow.ObjectStoragePathRef, "+
			"which is or holds an airflow.ObjectStoragePathRef by value, which encoding/json writes "+
			"as {} where it cannot take its address, and no error says so; "+
			"hold it as a *airflow.ObjectStoragePathRef",
		func() {
			Dag("etl").Task(
				func(Context) (ObjectStoragePathRef, error) { return ObjectStoragePathRef{}, nil },
				TaskSpec{TaskID: "up"},
			)
		})
}

// runLiteral runs task, whose inputs are all literals, as the runtime runs it.
func runLiteral(t *testing.T, task *TaskRef) {
	t.Helper()
	args := make([]binding.Arg, len(task.inputs))
	for i, input := range task.inputs {
		args[i] = binding.LiteralArg{Kind: "literal", Name: argName(i), Value: input.value}
	}
	ctx := context.WithValue(
		context.Background(), sdkcontext.SdkClientContextKey, sdk.Client(resultsByTask{}),
	)
	require.NoError(t, task.task.Execute(ctx, discardLogger(), args, bundle.NoExecutionTimeout))
}

type pathFanIn struct {
	Source *ObjectStoragePathRef `arg:"src"`
	Name   string                `arg:"name"`
}

type pathOnly struct {
	Source *ObjectStoragePathRef
}

// A stub task of a Python Dag gets each argument by name. A path is one value, and not a struct
// whose fields the runtime binds.
func TestObjectStoragePathBindsToAStubParameter(t *testing.T) {
	envelope := samePath
	named := func(name string, value any) binding.Arg {
		return binding.LiteralArg{Kind: "literal", Name: name, Value: value}
	}
	resolve := func(t *testing.T, fn any, args ...binding.Arg) ([]reflect.Value, error) {
		t.Helper()
		plan, err := binding.Analyze(reflect.TypeOf(fn), "stub")
		require.NoError(t, err)
		return plan.Resolve(context.Background(), slog.Default(), &fakeClient{}, args)
	}

	t.Run("the only parameter, by pointer", func(t *testing.T) {
		values, err := resolve(t, func(Context, *ObjectStoragePathRef) error { return nil },
			named("src", envelope))
		require.NoError(t, err)
		assert.Equal(t, samePathStr, values[1].Interface().(*ObjectStoragePathRef).String())
	})
	t.Run("the only parameter, by value", func(t *testing.T) {
		values, err := resolve(t, func(Context, ObjectStoragePathRef) error { return nil },
			named("src", envelope))
		require.NoError(t, err)
		p := values[1].Interface().(ObjectStoragePathRef)
		assert.Equal(t, samePathStr, p.String())
	})
	t.Run("one of two parameters", func(t *testing.T) {
		values, err := resolve(t,
			func(Context, *ObjectStoragePathRef, string) error { return nil },
			named("src", envelope), named("name", "x"))
		require.NoError(t, err)
		assert.Equal(t, samePathStr, values[1].Interface().(*ObjectStoragePathRef).String())
		assert.Equal(t, "x", values[2].Interface())
	})
	t.Run("a field of the only struct", func(t *testing.T) {
		values, err := resolve(t, func(Context, pathFanIn) error { return nil },
			named("src", envelope), named("name", "x"))
		require.NoError(t, err)
		got := values[1].Interface().(pathFanIn)
		assert.Equal(t, samePathStr, got.Source.String())
		assert.Equal(t, "x", got.Name)
	})
	t.Run("a field of the only struct, with no tag", func(t *testing.T) {
		values, err := resolve(t, func(Context, pathOnly) error { return nil },
			named("source", envelope))
		require.NoError(t, err)
		assert.Equal(t, samePathStr, values[1].Interface().(pathOnly).Source.String())
	})
	t.Run("null is no path", func(t *testing.T) {
		values, err := resolve(t, func(Context, *ObjectStoragePathRef) error { return nil },
			named("src", nil))
		require.NoError(t, err)
		assert.True(t, values[1].IsNil())
	})
	t.Run("a value that is not an envelope", func(t *testing.T) {
		_, err := resolve(t, func(Context, *ObjectStoragePathRef) error { return nil },
			named("src", "s3://b/k"))
		assert.ErrorContains(t, err, "decoding literal value into *airflow.ObjectStoragePathRef: "+
			"ObjectStoragePath: not an envelope of airflow.sdk.io.path.ObjectStoragePath")
	})
	t.Run("an envelope of a newer version", func(t *testing.T) {
		newer := pathValue("s3://b/k", nil, map[string]any{})
		newer["__version__"] = int64(2)
		_, err := resolve(t, func(Context, *ObjectStoragePathRef) error { return nil },
			named("src", newer))
		assert.ErrorContains(t, err,
			"ObjectStoragePath: cannot deserialize version 2 with version 1")
	})
	t.Run("a schema of an object", func(t *testing.T) {
		schema := genmodels.ArgValueSchema{"type": "object"}
		_, err := resolve(t, func(Context, *ObjectStoragePathRef) error { return nil },
			binding.LiteralArg{
				Kind: "literal", Name: "src", Value: envelope, ValueSchema: &schema,
			})
		require.NoError(t, err)
	})
}

// A literal path of a Go Dag is the envelope in the serialized task, which Airflow keeps in
// _arg_bindings and sends to the runtime, where it decodes into the parameter.
func TestObjectStoragePathLiteralIsSerializedAsTheEnvelope(t *testing.T) {
	path := ObjectStoragePath("s3://c@b/a/b", WithStorageOptions(map[string]any{"n": 5}))
	dag := Dag("etl")
	dag.Task(func(Context, *ObjectStoragePathRef) error { return nil },
		Inputs(Literal(path)), TaskSpec{TaskID: "use"})

	task := serializedTask(t, serializedDag(t, dag), "use")
	bindings := task["_arg_bindings"].([]any)
	require.Len(t, bindings, 1)
	literal := bindings[0].(map[string]any)
	assert.Equal(t, "literal", literal["kind"])
	want := map[string]any{
		"__classname__": "airflow.sdk.io.path.ObjectStoragePath",
		"__version__":   float64(1),
		"__data__": map[string]any{
			"path": "s3://c@b/a/b", "conn_id": "c", "kwargs": map[string]any{"n": float64(5)},
		},
	}
	assert.Equal(t, want, literal["value"])

	decoded, err := binding.DecodeLiteral(
		literal["value"],
		reflect.TypeFor[*ObjectStoragePathRef](),
	)
	require.NoError(t, err)
	assert.Equal(t, "s3://c@b/a/b", decoded.Interface().(*ObjectStoragePathRef).String())
}

func TestObjectStoragePathLiteralMustBeAPathForAPathParameter(t *testing.T) {
	dag := Dag("etl")
	msg := panicMessage(t, func() {
		dag.Task(func(Context, *ObjectStoragePathRef) error { return nil },
			Inputs(Literal("s3://b/k")), TaskSpec{TaskID: "use"})
	})
	assert.Contains(
		t,
		msg,
		"ObjectStoragePath: not an envelope of airflow.sdk.io.path.ObjectStoragePath",
	)
}

// A path held by value in a struct that a Literal copies is the trap of MarshalJSON's receiver:
// the literal would hold {}. A pointer is the value that works.
func TestObjectStoragePathInALiteralStruct(t *testing.T) {
	type payload struct {
		Source *ObjectStoragePathRef `json:"source"`
	}
	lit := Literal(payload{Source: ObjectStoragePath("s3://b/k")}).(literal)
	require.NoError(t, lit.err)
	source := lit.value.(map[string]any)["source"].(map[string]any)
	assert.Equal(t, "airflow.sdk.io.path.ObjectStoragePath", source["__classname__"])
}

// A task that returns a path is checked against the downstream parameter as any other result.
func TestObjectStoragePathResultFeedsAPathParameter(t *testing.T) {
	dag := Dag("etl")
	produce := dag.Task(func(Context) (*ObjectStoragePathRef, error) {
		return ObjectStoragePath("s3://b/k"), nil
	}, TaskSpec{TaskID: "produce"})
	assert.NotPanics(t, func() {
		dag.Task(func(Context, *ObjectStoragePathRef) error { return nil },
			Inputs(produce), TaskSpec{TaskID: "consume"})
	})
}
