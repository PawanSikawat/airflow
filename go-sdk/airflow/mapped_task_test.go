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
	"encoding/json"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/bundle"
)

type regionName string

type rowStruct struct{ A int }

func listStrings(Context) ([]string, error)                     { return nil, nil }
func listThree(Context) ([3]string, error)                      { return [3]string{}, nil }
func listPtr(Context) (*[]string, error)                        { return nil, nil }
func listRows(Context) ([]rowStruct, error)                     { return nil, nil }
func listAny(Context) ([]any, error)                            { return nil, nil }
func resultAny(Context) (any, error)                            { return nil, nil }
func countInt(Context) (int, error)                             { return 0, nil }
func ownersMap(Context) (map[string]int, error)                 { return nil, nil }
func namedKeyMap(Context) (map[regionName]int, error)           { return nil, nil }
func intKeyMap(Context) (map[int]string, error)                 { return nil, nil }
func rawBytes(Context) ([]byte, error)                          { return nil, nil }
func rawJSON(Context) (json.RawMessage, error)                  { return nil, nil }
func onlyError(Context) error                                   { return nil }
func ptrFromString(Context, string) (*int, error)               { return nil, nil }
func ptrResult(Context) (*int, error)                           { return nil, nil }
func sliceFromString(Context, string) ([]int, error)            { return nil, nil }
func sliceResult(Context) ([]int, error)                        { return nil, nil }
func entryResult(Context) (Entry[string], error)                { return Entry[string]{}, nil }
func entrySliceResult(Context, string) ([]Entry[string], error) { return nil, nil }

func takeStringArg(Context, string) (int, error)          { return 0, nil }
func takeIntArg(Context, int) (int, error)                { return 0, nil }
func takeAnyArg(Context, any) (int, error)                { return 0, nil }
func takePtrStringArg(Context, *string) (int, error)      { return 0, nil }
func takeIntPtrArg(Context, *int) (int, error)            { return 0, nil }
func takeRowArg(Context, rowStruct) (int, error)          { return 0, nil }
func takeEntryInt(Context, Entry[int]) (int, error)       { return 0, nil }
func takeEntryString(Context, Entry[string]) (int, error) { return 0, nil }
func takePairAny(Context, [2]any) (int, error)            { return 0, nil }
func takePairSlice(Context, []any) (int, error)           { return 0, nil }
func takeIntSlice(Context, []int) (int, error)            { return 0, nil }
func takeSequence(Context, XComSequence) error            { return nil }
func takeStringAndInt(Context, string, int) (int, error)  { return 0, nil }

func TestMappedTaskTakesTheElementsThatItsParametersCanHold(t *testing.T) {
	tests := []struct {
		name     string
		producer any
		handler  any
	}{
		{"[]string into string", listStrings, takeStringArg},
		{"[]string into any", listStrings, takeAnyArg},
		{"[3]string into string", listThree, takeStringArg},
		{"*[]string into string", listPtr, takeStringArg},
		{"[]struct into struct", listRows, takeRowArg},
		{"[]any into string, checked at run", listAny, takeStringArg},
		{"any into int, checked at run", resultAny, takeIntArg},
		{"map into Entry[int]", ownersMap, takeEntryInt},
		{"map into [2]any", ownersMap, takePairAny},
		{"map into []any", ownersMap, takePairSlice},
		{"map into any", ownersMap, takeAnyArg},
		{"map with a named string key into Entry[int]", namedKeyMap, takeEntryInt},
		{"mapped int into int", takeStringArg, takeIntArg},
		{"mapped int into any", takeStringArg, takeAnyArg},
		{"mapped *int into *int", ptrFromString, takeIntPtrArg},
		{"mapped *int into any", ptrFromString, takeAnyArg},
		{"mapped []int into []int", sliceFromString, takeIntSlice},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dag := Dag("mapped")
			var producer *TaskRef
			if tt.name[:6] != "mapped" {
				producer = dag.Task(tt.producer, TaskSpec{TaskID: "producer"})
			} else {
				// A mapped producer: it expands over a list, and the task under test expands over it.
				list := dag.Task(listStrings, TaskSpec{TaskID: "list"})
				producer = dag.MappedTask(
					tt.producer,
					Inputs(Expand(list)),
					TaskSpec{TaskID: "producer"},
				)
			}

			assert.NotPanics(t, func() {
				dag.MappedTask(tt.handler, Inputs(Expand(producer)), TaskSpec{TaskID: "under_test"})
			})
		})
	}
}

func TestMappedTaskRejectsWhatItCannotExpand(t *testing.T) {
	const where = `airflow.DagRef.MappedTask: task "x" of Dag "d": `
	tests := []struct {
		name string
		add  func(d *DagRef)
		want string
	}{
		{
			"G1 Task with an Expand", func(d *DagRef) { d.Task(takeStringArg, Inputs(Expand(d.Task(listStrings))), TaskSpec{TaskID: "x"}) },
			`airflow.DagRef.Task: task "x" of Dag "d" has an airflow.Expand among its inputs, so it is a mapped task; add it with airflow.DagRef.MappedTask`,
		},
		{
			"G2 MappedTask without Expand", func(d *DagRef) { d.MappedTask(takeStringArg, Inputs(Literal("a")), TaskSpec{TaskID: "x"}) },
			`airflow.DagRef.MappedTask: task "x" of Dag "d" has no airflow.Expand among its inputs, so nothing varies per instance; mark an input with airflow.Expand, or add the task with airflow.DagRef.Task`,
		},
		{"G4 TriggerDagRun", func(d *DagRef) {
			d.MappedTask(TriggerDagRun(TriggerDagRunSpec{DagID: "o"}), TaskSpec{TaskID: "x"})
		}, `airflow.DagRef.MappedTask: task "x" of Dag "d" comes from airflow.TriggerDagRun and takes no airflow.Inputs, so it cannot be mapped`},
		{
			"G5 string literal", func(d *DagRef) { d.MappedTask(takeStringArg, Inputs(Expand(Literal("abc"))), TaskSpec{TaskID: "x"}) },
			where + `the airflow.Literal for parameter 1 is a string, but airflow.Expand takes a slice, an array or a map with string keys; Python's expand() takes a list, a dict or a task's output`,
		},
		{
			"G5 number literal", func(d *DagRef) { d.MappedTask(takeIntArg, Inputs(Expand(Literal(42))), TaskSpec{TaskID: "x"}) },
			where + `the airflow.Literal for parameter 1 is a number, but`,
		},
		{
			"G5 bool literal", func(d *DagRef) { d.MappedTask(takeAnyArg, Inputs(Expand(Literal(true))), TaskSpec{TaskID: "x"}) },
			where + `the airflow.Literal for parameter 1 is a bool, but`,
		},
		{
			"G5 nil literal", func(d *DagRef) { d.MappedTask(takeAnyArg, Inputs(Expand(Literal(nil))), TaskSpec{TaskID: "x"}) },
			where + `the airflow.Literal for parameter 1 is null, but`,
		},
		{
			"G6 []byte literal", func(d *DagRef) { d.MappedTask(takeAnyArg, Inputs(Expand(Literal([]byte{1}))), TaskSpec{TaskID: "x"}) },
			where + `the airflow.Literal for parameter 1 has the type []uint8, which encoding/json does not write as a list or a dict; expand a slice or a map[string]T`,
		},
		{
			"G6 struct literal", func(d *DagRef) { d.MappedTask(takeAnyArg, Inputs(Expand(Literal(rowStruct{}))), TaskSpec{TaskID: "x"}) },
			where + `the airflow.Literal for parameter 1 has the type airflow.rowStruct, which`,
		},
		{
			"G6 map with int keys", func(d *DagRef) {
				d.MappedTask(
					takeAnyArg,
					Inputs(Expand(Literal(map[int]string{}))),
					TaskSpec{TaskID: "x"},
				)
			},
			where + `the airflow.Literal for parameter 1 has the type map[int]string, which`,
		},
		{
			"G7 count mismatch", func(d *DagRef) {
				d.MappedTask(
					takeStringAndInt,
					Inputs(Expand(Literal([]string{"a"}))),
					TaskSpec{TaskID: "x"},
				)
			},
			`airflow.DagRef.MappedTask: task "x" of Dag "d" has 2 parameter(s) after airflow.Context, but airflow.Inputs passes 1 input(s): an airflow.Expand`,
		},
		{
			"G8 element does not fit", func(d *DagRef) { d.MappedTask(takeIntArg, Inputs(Expand(d.Task(listStrings))), TaskSpec{TaskID: "x"}) },
			where + `parameter 1 takes int from each element of task "listStrings", which returns []string, so each element is a string and cannot be assigned to int`,
		},
		{
			"G8 pointer to the element", func(d *DagRef) {
				d.MappedTask(
					takePtrStringArg,
					Inputs(Expand(d.Task(listStrings))),
					TaskSpec{TaskID: "x"},
				)
			},
			where + `parameter 1 takes *string from each element of task "listStrings"`,
		},
		{
			"G8 int result", func(d *DagRef) { d.MappedTask(takeIntArg, Inputs(Expand(d.Task(countInt))), TaskSpec{TaskID: "x"}) },
			where + `parameter 1 expands over task "countInt", which returns int; airflow.Expand reads a slice, an array or a map[string]T, so return one of them or declare any`,
		},
		{
			"G8 []byte result", func(d *DagRef) { d.MappedTask(takeAnyArg, Inputs(Expand(d.Task(rawBytes))), TaskSpec{TaskID: "x"}) },
			where + `parameter 1 expands over task "rawBytes", which returns []uint8;`,
		},
		{
			"G8 Marshaler result", func(d *DagRef) { d.MappedTask(takeAnyArg, Inputs(Expand(d.Task(rawJSON))), TaskSpec{TaskID: "x"}) },
			where + `parameter 1 expands over task "rawJSON", which returns`,
		},
		{
			"G8 map with int keys", func(d *DagRef) { d.MappedTask(takeAnyArg, Inputs(Expand(d.Task(intKeyMap))), TaskSpec{TaskID: "x"}) },
			where + `parameter 1 expands over task "intKeyMap", which returns map[int]string;`,
		},
		{
			"G8 wrong Entry", func(d *DagRef) {
				d.MappedTask(
					takeEntryString,
					Inputs(Expand(d.Task(ownersMap))),
					TaskSpec{TaskID: "x"},
				)
			},
			where + `parameter 1 takes airflow.Entry[string] from each entry of task "ownersMap"`,
		},
		{
			"G8 error-only producer", func(d *DagRef) { d.MappedTask(takeAnyArg, Inputs(Expand(d.Task(onlyError))), TaskSpec{TaskID: "x"}) },
			`airflow.DagRef.MappedTask: task "x" of Dag "d" takes parameter 1 from task "onlyError", but that task returns only an error`,
		},
		{"G8 mapped int into string", func(d *DagRef) {
			m := d.MappedTask(
				takeStringArg,
				Inputs(Expand(d.Task(listStrings))),
				TaskSpec{TaskID: "m"},
			)
			d.MappedTask(takeStringArg, Inputs(Expand(m)), TaskSpec{TaskID: "x"})
		}, where + `parameter 1 takes string from each instance of task "m", which returns int, so each element is an int and cannot be assigned to string`},
		{"G9 mapped *int into int", func(d *DagRef) {
			m := d.MappedTask(
				ptrFromString,
				Inputs(Expand(d.Task(listStrings))),
				TaskSpec{TaskID: "m"},
			)
			d.MappedTask(takeIntArg, Inputs(Expand(m)), TaskSpec{TaskID: "x"})
		}, where + `parameter 1 is int and cannot hold nil, but task "m" is mapped and returns *int, which can push null; declare the parameter as *int or an interface`},
		{
			"G10 Entry result", func(d *DagRef) { d.Task(entryResult, TaskSpec{TaskID: "x"}) },
			`airflow.DagRef.Task: task "x" of Dag "d" returns airflow.Entry[string], which only decodes: an XCom is written as encoding/json writes it, so the pair would be pushed as an object; return a slice of structs or a map[string]V`,
		},
		{
			"G10 slice of Entry result", func(d *DagRef) {
				d.MappedTask(
					entrySliceResult,
					Inputs(Expand(Literal([]string{"a"}))),
					TaskSpec{TaskID: "x"},
				)
			},
			`returns airflow.Entry[string], which only decodes`,
		},
		{"G11 mapped task into a non-sequence", func(d *DagRef) {
			m := d.MappedTask(
				takeStringArg,
				Inputs(Expand(d.Task(listStrings))),
				TaskSpec{TaskID: "sizes"},
			)
			d.Task(takeIntArg, Inputs(m), TaskSpec{TaskID: "x"})
		}, `airflow.DagRef.Task: task "x" of Dag "d": parameter 1 is int, but task "sizes" is mapped, so airflow.Inputs passes it as the results of every instance; declare the parameter as airflow.XComSequence, or pass airflow.Expand(sizes) to run once per instance`},
		{"G17 trigger rule always", func(d *DagRef) {
			d.MappedTask(
				takeStringArg,
				Inputs(Expand(d.Task(listStrings))),
				TaskSpec{TaskID: "x", TriggerRule: TriggerRuleAlways},
			)
		}, `airflow.DagRef.MappedTask: task "x" of Dag "d" expands over the output of task "listStrings", which airflow.TriggerRuleAlways does not allow: the task would run even when "listStrings" failed and left nothing to expand over`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			msg := panicMessage(t, func() { tt.add(Dag("d")) })
			assert.Contains(t, msg, tt.want)
		})
	}
}

func TestMappedTaskTriggerRuleOnlyRefusesAnOutputToExpand(t *testing.T) {
	for _, rule := range []TriggerRule{
		TriggerRuleAllSuccess, TriggerRuleAllFailed, TriggerRuleAllDone, TriggerRuleOneSuccess,
		TriggerRuleNoneFailed, TriggerRuleNoneSkipped, TriggerRuleAlways,
	} {
		t.Run(string(rule), func(t *testing.T) {
			dag := Dag("d")
			expandLiteral := func() {
				dag.MappedTask(takeStringArg, Inputs(Expand(Literal([]string{"a"}))),
					TaskSpec{TaskID: "lit_" + string(rule), TriggerRule: rule})
			}
			partialOnly := func() {
				up := dag.Task(countInt, TaskSpec{TaskID: "up_" + string(rule)})
				dag.MappedTask(takeStringAndInt, Inputs(Expand(Literal([]string{"a"})), up),
					TaskSpec{TaskID: "partial_" + string(rule), TriggerRule: rule})
			}
			assert.NotPanics(t, expandLiteral)
			assert.NotPanics(t, partialOnly)
			expandTask := func() {
				dag.MappedTask(
					takeStringArg,
					Inputs(Expand(dag.Task(listStrings, TaskSpec{TaskID: "l_" + string(rule)}))),
					TaskSpec{TaskID: "t_" + string(rule), TriggerRule: rule},
				)
			}
			if rule == TriggerRuleAlways {
				assert.Panics(t, expandTask)
			} else {
				assert.NotPanics(t, expandTask)
			}
		})
	}
}

func TestSetupTeardownAndDecidersRefuseAnExpand(t *testing.T) {
	const prefix = `: task "x" of Dag "d" has an airflow.Expand among its inputs, but `
	tests := []struct {
		name string
		add  func(d *DagRef)
		want string
	}{
		{
			"setup", func(d *DagRef) { d.Setup(takeStringArg, Inputs(Expand(Literal([]string{"a"}))), TaskSpec{TaskID: "x"}) },
			"airflow.DagRef.Setup" + prefix + "a setup task cannot be mapped",
		},
		{
			"teardown", func(d *DagRef) {
				d.Teardown(
					takeStringArg,
					Inputs(Expand(Literal([]string{"a"}))),
					TaskSpec{TaskID: "x"},
				)
			},
			"airflow.DagRef.Teardown" + prefix + "a teardown task cannot be mapped",
		},
		{
			"group setup", func(d *DagRef) {
				d.TaskGroup("g").
					Setup(takeStringArg, Inputs(Expand(Literal([]string{"a"}))), TaskSpec{TaskID: "x"})
			},
			"airflow.TaskGroupRef.Setup",
		},
		{
			"group task", func(d *DagRef) {
				d.TaskGroup("g").
					Task(takeStringArg, Inputs(Expand(Literal([]string{"a"}))), TaskSpec{TaskID: "x"})
			},
			"airflow.TaskGroupRef.Task" + ": task \"g.x\" of Dag \"d\" has an airflow.Expand among its inputs, so it is a mapped task; add it with airflow.TaskGroupRef.MappedTask",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Contains(t, panicMessage(t, func() { tt.add(Dag("d")) }), tt.want)
		})
	}
}

func TestMappedTaskInAGroupAndTheReduce(t *testing.T) {
	dag := Dag("d")
	group := dag.TaskGroup("prep")
	files := group.Task(listStrings)
	sizes := group.MappedTask(takeStringArg, Inputs(Expand(files)))
	summary := dag.Task(takeSequence, Inputs(sizes))

	got := serializedDag(t, dag)

	assert.Equal(t, true, serializedTask(t, got, "prep.takeStringArg")["_needs_expansion"])
	assert.Equal(
		t,
		[]any{"prep.takeStringArg"},
		serializedTask(t, got, "prep.listStrings")["downstream_task_ids"],
	)
	assertJSON(t, `[{"name": "arg0", "kind": "sequence", "task_id": "prep.takeStringArg"}]`,
		serializedTask(t, got, summary.taskID)["_arg_bindings"])
}

func TestAMappedTaskIsABranchTargetAndHasEdges(t *testing.T) {
	dag := Dag("d")
	files := dag.Task(listStrings)
	chosen := dag.MappedTask(takeStringArg, Inputs(Expand(files)), TaskSpec{TaskID: "chosen"})
	other := dag.MappedTask(takeStringArg, Inputs(Expand(files)), TaskSpec{TaskID: "other"})
	cond := dag.If(func(Context) (bool, error) { return true, nil }, TaskSpec{TaskID: "cond"})
	cond.Then(chosen)
	cond.Else(other)
	after := dag.Task(listStrings, TaskSpec{TaskID: "after"})
	chosen.Before(after)
	sw := dag.Switch(func(Context) (*TaskRef, error) { return nil, nil }, TaskSpec{TaskID: "sw"})
	sw.Case(dag.MappedTask(takeStringArg, Inputs(Expand(files)), TaskSpec{TaskID: "case_a"}))

	got := serializedDag(t, dag)

	assert.Equal(t, []any{"chosen", "other"}, serializedTask(t, got, "cond")["downstream_task_ids"])
	assert.Equal(t, []any{"after"}, serializedTask(t, got, "chosen")["downstream_task_ids"])
	assert.Equal(t, []any{"case_a"}, serializedTask(t, got, "sw")["downstream_task_ids"])
	assert.Equal(t, true, serializedTask(t, got, "case_a")["_is_mapped"])
}

func TestMappedTaskSharesNothingWithTheLiteralTheAuthorKeeps(t *testing.T) {
	items := []string{"a", "b"}
	dag := Dag("d")
	dag.MappedTask(takeStringArg, Inputs(Expand(Literal(items))), TaskSpec{TaskID: "x"})
	items[0] = "changed"

	task := serializedTask(t, serializedDag(t, dag), "x")

	assertJSON(
		t,
		`{"type": "dict-of-lists", "value": {"__type": "dict", "__var": {"arg0": ["a", "b"]}}}`,
		task["op_kwargs_expand_input"],
	)
}

func TestMappedTaskDropsMapIndexTemplate(t *testing.T) {
	dag := Dag("d")
	dag.MappedTask(takeStringArg, Inputs(Expand(Literal([]string{"a"}))),
		TaskSpec{TaskID: "x", MapIndexTemplate: "{{ task.x }}"})

	task := serializedTask(t, serializedDag(t, dag), "x")

	require.NotContains(t, task["partial_kwargs"], "map_index_template")
	assert.NotContains(t, task, "map_index_template")
}

func TestAMappedTaskIsReadThroughASequenceInAndOutsideALoop(t *testing.T) {
	dag := Dag("d")
	body := dag.TaskGroup("body")
	files := body.Task(listStrings)
	sizes := body.MappedTask(takeStringArg, Inputs(Expand(files)))
	reduceIn := body.Task(takeSequenceResult, Inputs(sizes))
	body.Loop(2)
	dag.Task(takeSequenceResult, Inputs(reduceIn), TaskSpec{TaskID: "outside_reader"})

	assert.NotPanics(t, func() { Bundle().Register(dag) })
}

func takeSequenceResult(Context, XComSequence) (int, error) { return 0, nil }

func TestConditionsSwitchesAndLoopGatesRefuseAnExpand(t *testing.T) {
	expand := Inputs(Expand(Literal([]bool{true})))
	cond := func(Context, bool) (bool, error) { return true, nil }
	pick := func(Context, bool) (*TaskRef, error) { return nil, nil }
	until := func(Context, bool) (bool, error) { return true, nil }
	tests := []struct {
		name string
		add  func(d *DagRef)
		want string
	}{
		{
			"If", func(d *DagRef) { d.If(cond, expand, TaskSpec{TaskID: "x"}) },
			`airflow.DagRef.If: task "x" of Dag "d" has an airflow.Expand among its inputs, but a condition cannot be mapped`,
		},
		{
			"Switch", func(d *DagRef) { d.Switch(pick, expand, TaskSpec{TaskID: "x"}) },
			`airflow.DagRef.Switch: task "x" of Dag "d" has an airflow.Expand among its inputs, but a switch cannot be mapped`,
		},
		{"Until", func(d *DagRef) {
			g := d.TaskGroup("g")
			g.Task(listStrings)
			g.Loop(3, Until(until, expand, TaskSpec{TaskID: "gate"}))
		}, `airflow.TaskGroupRef.Loop: task group "g" of Dag "d": the function of airflow.Until has an airflow.Expand among its inputs, but the gate of a loop cannot be mapped`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Contains(t, panicMessage(t, func() { tt.add(Dag("d")) }), tt.want)
		})
	}
}

func TestTheBundleHandsTheRuntimeAMappedTaskForAMappedTask(t *testing.T) {
	dag := Dag("d")
	files := dag.Task(listStrings)
	dag.MappedTask(
		takeStringAndInt,
		Inputs(Literal("a"), Expand(Literal([]int{1}))),
		TaskSpec{TaskID: "m"},
	)
	dag.MappedTask(takeStringArg, Inputs(Expand(files)), TaskSpec{TaskID: "n"})
	b := Bundle()
	b.Register(dag)
	source := coordinatorSource{&b.taskHandlers, &b.dags}

	m, ok := source.LookupTask("d", "m")
	require.True(t, ok)
	mapped, isMapped := m.(*bundle.MappedTask)
	require.True(t, isMapped, "got %T", m)
	assert.Equal(t, map[string]reflect.Type{"arg1": reflect.TypeFor[int]()}, mapped.Expanded)
	plain, _ := source.LookupTask("d", "listStrings")
	_, isMapped = plain.(*bundle.MappedTask)
	assert.False(t, isMapped)
}
