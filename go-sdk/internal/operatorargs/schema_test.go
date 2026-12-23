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

package operatorargs_test

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/operatorargs"
	"github.com/apache/airflow/go-sdk/pkg/binding"
)

type args struct {
	Command  operatorargs.Templated[string]            `airflow:"command,required"`
	Env      operatorargs.Templated[map[string]string] `airflow:"env,required"`
	Retries  int                                       `airflow:"retries,required"`
	Tags     []string                                  `airflow:"tags"`
	Name     *string                                   `airflow:"name"`
	Wait     time.Duration                             `airflow:"wait,required"`
	Pause    *time.Duration                            `airflow:"pause"`
	Since    time.Time                                 `airflow:"since,required"`
	Settings map[string]any                            `airflow:"settings"`
}

func analyze(t *testing.T, v any) *operatorargs.Schema {
	t.Helper()
	schema, err := operatorargs.Analyze("m.Op", reflect.TypeOf(v))
	require.NoError(t, err)
	return schema
}

func TestAnalyzeRejectsWhatAnOperatorCannotTake(t *testing.T) {
	type noTag struct{ A string }
	type optionalString struct {
		A string `airflow:"a"`
	}
	type optionalTemplated struct {
		A operatorargs.Templated[string] `airflow:"a"`
	}
	type twice struct {
		A string `airflow:"x,required"`
		B string `airflow:"x,required"`
	}
	type unknownOption struct {
		A string `airflow:"a,optional"`
	}
	type emptyName struct {
		A string `airflow:",required"`
	}
	type spaced struct {
		A string `airflow:"two words,required"`
	}
	tests := []struct {
		name string
		typ  reflect.Type
		want string
	}{
		{
			"not a struct", reflect.TypeFor[string](),
			"m.Op: the arguments type must be a struct, not string",
		},
		{
			"pointer to a non-struct", reflect.TypeFor[*int](),
			"m.Op: the arguments type must be a struct, not *int",
		},
		{
			"no tag", reflect.TypeFor[noTag](),
			`noTag.A has no airflow tag; name its Python argument as airflow:"python_name[,required]"`,
		},
		{
			"optional non-nilable", reflect.TypeFor[optionalString](),
			`optionalString.A is optional (the tag has no "required"), so its type must be a pointer, a slice or a map, not string`,
		},
		{
			"optional templated", reflect.TypeFor[optionalTemplated](),
			`optionalTemplated.A is an optional airflow.Templated, which is not supported; add ",required" to its tag`,
		},
		{
			"duplicate name", reflect.TypeFor[twice](),
			`twice.A and twice.B both take the Python name "x"`,
		},
		{
			"unknown option", reflect.TypeFor[unknownOption](),
			`unknownOption.A: the airflow tag has the unknown option "optional"; the only option is "required"`,
		},
		{
			"empty name", reflect.TypeFor[emptyName](),
			"emptyName.A: the airflow tag names no Python argument",
		},
		{
			"name with a space", reflect.TypeFor[spaced](),
			`spaced.A: "two words" is not a Python argument name`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := operatorargs.Analyze("m.Op", tt.typ)

			assert.EqualError(t, err, tt.want)
		})
	}
}

func TestAnalyzeReadsEmbeddedStructsPointersAndSkipsUnexportedFields(t *testing.T) {
	type base struct {
		Base string `airflow:"base,required"`
	}
	type outer struct {
		base
		Own    string `airflow:"own,required"`
		hidden string
	}
	_ = outer{}.hidden

	schema, err := operatorargs.Analyze("m.Op", reflect.TypeFor[*outer]())

	require.NoError(t, err)
	assert.True(t, schema.Pointer)
	names := []string{}
	for _, f := range schema.Fields {
		names = append(names, f.PyName)
	}
	assert.Equal(t, []string{"base", "own"}, names)
}

func TestTemplateFieldsAreInFieldOrder(t *testing.T) {
	assert.Equal(t, []string{"command", "env"}, analyze(t, args{}).TemplateFields())
}

func TestSnapshotWritesEveryKindOfArgument(t *testing.T) {
	name := "n"
	pause := 250 * time.Millisecond
	original := map[string]any{"k": []any{1, "x"}}
	in := args{
		Command:  operatorargs.Of("echo {{ ds }}"),
		Env:      operatorargs.ResultOf[map[string]string](struct{}{}, "up"),
		Retries:  3,
		Tags:     []string{"a"},
		Name:     &name,
		Wait:     1500 * time.Millisecond,
		Pause:    &pause,
		Since:    time.Date(2026, 12, 1, 9, 30, 0, 5, time.FixedZone("x", 3600)),
		Settings: original,
	}

	got := analyze(t, args{}).Snapshot(in)

	durationSchema := map[string]any{"type": "number", "format": "duration-seconds"}
	dateTimeSchema := map[string]any{"type": "string", "format": "date-time"}
	want := []operatorargs.Argument{
		{Name: "command", Kind: "literal", Value: "echo {{ ds }}", Type: reflect.TypeFor[string]()},
		{
			Name: "env", Kind: "xcom", TaskID: "up", Ref: struct{}{},
			Type: reflect.TypeFor[map[string]string](),
		},
		{Name: "retries", Kind: "literal", Value: int64(3), Type: reflect.TypeFor[int]()},
		{Name: "tags", Kind: "literal", Value: []any{"a"}, Type: reflect.TypeFor[[]string]()},
		{Name: "name", Kind: "literal", Value: "n", Type: reflect.TypeFor[*string]()},
		{
			Name: "wait", Kind: "literal", Value: 1.5, ValueSchema: durationSchema,
			Type: reflect.TypeFor[time.Duration](),
		},
		{
			Name: "pause", Kind: "literal", Value: 0.25, ValueSchema: durationSchema,
			Type: reflect.TypeFor[*time.Duration](),
		},
		{
			Name: "since", Kind: "literal", Value: "2026-12-01T08:30:00.000000005Z",
			ValueSchema: dateTimeSchema, Type: reflect.TypeFor[time.Time](),
		},
		{
			Name: "settings", Kind: "literal", Value: map[string]any{"k": []any{int64(1), "x"}},
			Type: reflect.TypeFor[map[string]any](),
		},
	}
	assert.Equal(t, want, got)

	original["k"].([]any)[0] = 99
	assert.Equal(t, int64(1), got[8].Value.(map[string]any)["k"].([]any)[0],
		"a later change to the caller's map does not reach the arguments")
}

func TestSnapshotLeavesOutAnOptionalArgumentThatIsNil(t *testing.T) {
	in := args{Command: operatorargs.Of("c"), Env: operatorargs.Of(map[string]string(nil))}

	got := analyze(t, args{}).Snapshot(in)

	names := []string{}
	for _, a := range got {
		names = append(names, a.Name)
	}
	assert.Equal(t, []string{"command", "env", "retries", "wait", "since"}, names)
	assert.Nil(t, got[1].Value, "a nil map is passed as null")
}

func TestSnapshotReportsWhatItCannotWrite(t *testing.T) {
	type holder struct {
		Wait map[string]time.Duration       `airflow:"wait,required"`
		Fn   func()                         `airflow:"fn,required"`
		Cmd  operatorargs.Templated[string] `airflow:"cmd,required"`
	}
	got := analyze(t, holder{}).Snapshot(holder{Wait: map[string]time.Duration{"a": 1}})

	require.Len(t, got, 3)
	assert.EqualError(t, got[0].Err, "argument \"wait\": map[string]time.Duration holds a "+
		"time.Duration, which only a field of exactly that type can carry; "+
		"pass seconds as a number or a time as an RFC 3339 string")
	assert.ErrorContains(t, got[1].Err, `argument "fn": json: unsupported type: func()`)
	assert.EqualError(t, got[2].Err, `argument "cmd": it is a required template field that was `+
		`not set; use airflow.Of or airflow.ResultOf`)
}

func TestSnapshotOfAPointerToTheArguments(t *testing.T) {
	type ptrArgs struct {
		A string `airflow:"a,required"`
	}
	schema := analyze(t, &ptrArgs{})

	assert.Equal(t, "x", schema.Snapshot(&ptrArgs{A: "x"})[0].Value)
	assert.Equal(t, "", schema.Snapshot((*ptrArgs)(nil))[0].Value)
}

func literal(name string, value any) binding.Arg {
	return binding.LiteralArg{Kind: "literal", Name: name, Value: value}
}

func TestFillSetsEveryFieldAndReturnsTheTemplateLiterals(t *testing.T) {
	schema := analyze(t, args{})
	holder := schema.NewArgs()
	pulled := []string{}

	literals, err := schema.Fill(holder, []binding.Arg{
		literal("command", "echo {{ ds }}"),
		binding.XComArg{Kind: "xcom", Name: "env", TaskID: "up"},
		literal("retries", int64(3)),
		literal("wait", 1.5),
		literal("pause", int64(2)),
		literal("since", "2026-12-01T09:30:00+01:00"),
		literal("tags", []any{"a", "b"}),
	}, func(taskID string) (any, error) {
		pulled = append(pulled, taskID)
		return map[string]any{"A": "b"}, nil
	})

	require.NoError(t, err)
	got := schema.Args(holder).(args)
	assert.Equal(t, "echo {{ ds }}", got.Command.Value())
	assert.Equal(t, map[string]string{"A": "b"}, got.Env.Value())
	assert.Equal(t, 3, got.Retries)
	assert.Equal(t, 1500*time.Millisecond, got.Wait)
	require.NotNil(t, got.Pause)
	assert.Equal(t, 2*time.Second, *got.Pause)
	assert.True(t, got.Since.Equal(time.Date(2026, 12, 1, 8, 30, 0, 0, time.UTC)))
	assert.Equal(t, []string{"a", "b"}, got.Tags)
	assert.Nil(t, got.Name)
	assert.Equal(t, []string{"up"}, pulled)
	assert.Equal(t, map[string]any{"command": "echo {{ ds }}"}, literals,
		"an upstream result is not a literal to render")
}

func TestFillErrors(t *testing.T) {
	required := []binding.Arg{
		literal("command", "c"), literal("env", map[string]any{}), literal("retries", 1),
		literal("wait", 1), literal("since", "2026-12-01T00:00:00Z"),
	}
	tests := []struct {
		name string
		args []binding.Arg
		pull func(string) (any, error)
		want string
	}{
		{
			"a required template field is missing", required[1:], nil,
			`required argument "command" (args.Command) was not passed to this task`,
		},
		{
			"an unknown argument", append([]binding.Arg{literal("nope", 1)}, required...), nil,
			`the call passed "nope", which operator m.Op does not take; it takes command, env, retries, tags, name, wait, pause, since, settings`,
		},
		{
			"a literal that does not decode", append([]binding.Arg{literal("retries", "x")}, required...), nil,
			`argument "retries" (args.Retries): json: cannot unmarshal string into Go value of type int`,
		},
		{
			"a duration that is not a number", append([]binding.Arg{literal("wait", "x")}, required...), nil,
			`argument "wait" (args.Wait): a time.Duration is a number of seconds, not string`,
		},
		{
			"a duration beyond int64", append([]binding.Arg{literal("wait", 1e12)}, required...), nil,
			`argument "wait" (args.Wait): 1e+12 seconds does not fit a time.Duration`,
		},
		{
			"an upstream result into a plain field",
			append(
				[]binding.Arg{binding.XComArg{Kind: "xcom", Name: "retries", TaskID: "up"}},
				required...), nil,
			`argument "retries" (args.Retries): only an airflow.Templated field takes another task's result`,
		},
		{
			"the pull fails",
			append(
				[]binding.Arg{binding.XComArg{Kind: "xcom", Name: "env", TaskID: "up"}},
				required[:1]...),
			func(string) (any, error) { return nil, errors.New("gone") },
			`argument "env" (args.Env): pulling the result of task "up": gone`,
		},
		{
			"a sequence binding",
			[]binding.Arg{binding.SequenceArg{Kind: "sequence", Name: "env", TaskID: "up"}},
			nil,
			`argument "env" (args.Env): the binding binding.SequenceArg is not a literal or an XCom`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			schema := analyze(t, args{})
			pull := tt.pull
			if pull == nil {
				pull = func(string) (any, error) { return nil, nil }
			}

			_, err := schema.Fill(schema.NewArgs(), tt.args, pull)

			assert.EqualError(t, err, tt.want)
		})
	}
}

func TestSetRenderedReplacesTheValue(t *testing.T) {
	schema := analyze(t, args{})
	holder := schema.NewArgs()
	_, err := schema.Fill(holder, []binding.Arg{
		literal("command", "echo {{ ds }}"), literal("env", map[string]any{"a": "{{ ds }}"}),
		literal("retries", 1), literal("wait", 1), literal("since", "2026-12-01T00:00:00Z"),
	}, func(string) (any, error) { return nil, nil })
	require.NoError(t, err)

	require.NoError(t, schema.SetRendered(holder, "command", "echo 2026-12-23"))
	require.NoError(t, schema.SetRendered(holder, "env", map[string]any{"a": "2026-12-23"}))

	got := schema.Args(holder).(args)
	assert.Equal(t, "echo 2026-12-23", got.Command.Value())
	assert.Equal(t, map[string]string{"a": "2026-12-23"}, got.Env.Value())
	assert.EqualError(t, schema.SetRendered(holder, "command", 5),
		`template field "command" (Command): cannot decode the rendered value into string: `+
			`json: cannot unmarshal number into Go value of type string`)
	assert.EqualError(t, schema.SetRendered(holder, "retries", 5),
		`m.Op has no template field "retries"`)
}

type selfWriting struct{ D time.Duration }

func (s selfWriting) MarshalJSON() ([]byte, error) { return []byte(`"own form"`), nil }

type nestedArgs struct {
	Any    any                      `airflow:"any,required"`
	List   []any                    `airflow:"list,required"`
	Struct struct{ T time.Time }    `airflow:"strct,required"`
	Writes selfWriting              `airflow:"writes,required"`
	NilMap map[string]time.Duration `airflow:"nil_map,required"`
	Pause  *time.Duration           `airflow:"pause,required"`
}

func TestSnapshotFindsATimeValueInsideWhatItWrites(t *testing.T) {
	schema := analyze(t, nestedArgs{})
	byName := func(args []operatorargs.Argument) map[string]operatorargs.Argument {
		out := map[string]operatorargs.Argument{}
		for _, a := range args {
			out[a.Name] = a
		}
		return out
	}
	const holds = "only a field of exactly that type can carry; pass seconds as a number or a time as an RFC 3339 string"

	got := byName(schema.Snapshot(nestedArgs{
		Any:    time.Second,
		List:   []any{"x", time.Now()},
		Struct: struct{ T time.Time }{time.Now()},
		Writes: selfWriting{D: time.Second},
	}))

	assert.EqualError(
		t,
		got["any"].Err,
		"argument \"any\": interface {} holds a time.Duration, which "+holds,
	)
	assert.EqualError(
		t,
		got["list"].Err,
		"argument \"list\": []interface {} holds a time.Time, which "+holds,
	)
	assert.ErrorContains(t, got["strct"].Err, "holds a time.Time")
	require.NoError(t, got["writes"].Err, "a value that writes itself is not looked into")
	assert.Equal(t, "own form", got["writes"].Value)
	require.NoError(t, got["nil_map"].Err, "a nil map holds no value")
	assert.EqualError(t, got["pause"].Err, `argument "pause": it is required, and it is nil`)
}

func TestAnalyzeRefusesAnUnexportedEmbeddedPointer(t *testing.T) {
	type base struct {
		Base string `airflow:"base,required"`
	}
	type outer struct {
		*base
		Own string `airflow:"own,required"`
	}

	_, err := operatorargs.Analyze("m.Op", reflect.TypeFor[outer]())

	assert.EqualError(t, err, "outer.base is an unexported embedded pointer, and its fields are "+
		"skipped; embed the struct by value, or export its type")
}

type cycleArgs struct {
	V any `airflow:"v,required"`
}

func TestSnapshotGivesACleanErrorForAValueThatContainsItself(t *testing.T) {
	self := map[string]any{}
	self["self"] = self
	a, b := map[string]any{}, map[string]any{}
	a["b"], b["a"] = b, a
	list := []any{nil}
	list[0] = list
	type node struct{ Next *node }
	loop := &node{}
	loop.Next = loop
	schema := analyze(t, cycleArgs{})
	tests := map[string]any{
		"a map that holds itself":       self,
		"two maps that hold each other": a,
		"a slice that holds itself":     list,
		"a struct pointer cycle":        loop,
	}
	for name, value := range tests {
		t.Run(name, func(t *testing.T) {
			var got []operatorargs.Argument
			require.NotPanics(t, func() { got = schema.Snapshot(cycleArgs{V: value}) })

			require.Len(t, got, 1)
			assert.ErrorContains(t, got[0].Err, `argument "v": json: unsupported value`)
		})
	}
}

type sliceArgs struct {
	V any `airflow:"v,required"`
}

func TestSnapshotFindsATimeValueBeyondTheFirstElementsOfASharedArray(t *testing.T) {
	backing := []any{"a", "b", time.Second}
	short := backing[:2]
	pair := []any{short, backing}

	got := analyze(t, sliceArgs{}).Snapshot(sliceArgs{V: pair})

	assert.ErrorContains(t, got[0].Err, "holds a time.Duration",
		"a longer slice over the same array is walked, not skipped")
}

type jsonShapes struct {
	Hidden   time.Duration `json:"-"`
	Shown    string        `json:"shown"`
	Dash     string        `json:"-,"`
	NotWrit  textWriter
	PtrWrite ptrWriter
}

type textWriter struct{ D time.Duration }

func (textWriter) MarshalText() ([]byte, error) { return []byte("text form"), nil }

type ptrWriter struct{ D time.Duration }

func (*ptrWriter) MarshalJSON() ([]byte, error) { return []byte(`"pointer form"`), nil }

func TestSnapshotFollowsWhatEncodingJSONWrites(t *testing.T) {
	type args struct {
		V any `airflow:"v,required"`
	}
	schema := analyze(t, args{})

	tests := []struct {
		name  string
		value any
		want  string
	}{
		{"a field tagged json:\"-\" is not written", struct {
			Hidden time.Duration `json:"-"`
			Name   string
		}{Name: "n"}, ""},
		{"a TextMarshaler writes itself", textWriter{D: time.Second}, ""},
		{
			"a slice element with a pointer MarshalJSON writes itself",
			[]ptrWriter{{D: time.Second}},
			"",
		},
		{
			"a map value with a pointer MarshalJSON does not, as it is not addressable",
			map[string]ptrWriter{"k": {D: time.Second}},
			"time.Duration",
		},
		{"a field that is written", struct{ D time.Duration }{time.Second}, "time.Duration"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := schema.Snapshot(args{V: tt.value})

			if tt.want == "" {
				require.NoError(t, got[0].Err)
			} else {
				assert.ErrorContains(t, got[0].Err, "holds a "+tt.want)
			}
		})
	}
}
