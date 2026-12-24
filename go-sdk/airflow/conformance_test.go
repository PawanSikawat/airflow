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

package airflow_test

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/deadline"
	"github.com/apache/airflow/go-sdk/provider"
	"github.com/apache/airflow/go-sdk/python"
)

// TestSerializeConformanceDags builds the Dags of scripts/ci/lang_sdk_serialization/test_dags.yaml
// with this SDK, serializes them, and writes them to a JSON file keyed by dag_id.
// serialize_python.py in the same directory does the same with Airflow's own serializer. compare.py
// there runs this test as the serializer of the Go SDK for check_go_sdk.py, and passes the two
// paths after -args:
//
//	go -C go-sdk test ./airflow -count=1 -run '^TestSerializeConformanceDags$' -args <test_dags.yaml> <output.json>
//
// A plain go test run passes no paths, so the test skips.
//
// The Airflow core tests load airflow-core/tests/unit/dag_processing/lang_sdk_fixtures/go_native.json
// to check that Airflow still loads what this SDK writes. After a change to the serializer or to
// test_dags.yaml, rewrite that file from the repository root with
//
//	uv run --project airflow-core python scripts/ci/lang_sdk_serialization/write_go_native.py
//
// which runs this test, turns each schedule string into the timetable that Airflow builds from it,
// and leaves out the Dags that Airflow reads in steps the core tests skip.
func TestSerializeConformanceDags(t *testing.T) {
	args := flag.Args()
	if len(args) != 2 {
		t.Skip(
			"compare.py runs this with the paths of test_dags.yaml and of the output after -args",
		)
	}
	raw, err := os.ReadFile(args[0])
	require.NoError(t, err)
	var doc yaml.Node
	require.NoError(t, yaml.Unmarshal(raw, &doc))
	var file struct {
		Dags []conformanceDag `yaml:"dags"`
	}
	require.NoError(t, doc.Decode(&file))

	bundle := airflow.Bundle()
	serialized := make(map[string]any, len(file.Dags))
	for _, dagCase := range file.Dags {
		dag := buildConformanceDag(t, dagCase)
		bundle.Register(dag)
		// compare.py does not compare fileloc, which names the file that declares a Dag, so any path
		// works here. Airflow still needs a fileloc to load the Dag.
		serialized[dagCase.DagID] = airflow.SerializeDag(dag, "/bundles/app/etl", "etl")
	}
	out, err := json.MarshalIndent(serialized, "", "  ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(args[1], append(out, '\n'), 0o644))
}

// conformanceDag is one Dag of test_dags.yaml. A spec maps the snake_case keys of the serialization
// schema to values. The tag !datetime marks a value that is a moment, and !timedelta marks a number
// of seconds.
type conformanceDag struct {
	DagID      string             `yaml:"dag_id"`
	Spec       yaml.Node          `yaml:"spec"`
	Groups     []conformanceGroup `yaml:"groups"`
	Loops      []conformanceLoop  `yaml:"loops"`
	Tasks      []conformanceTask  `yaml:"tasks"`
	OrderEdges [][]string         `yaml:"order_edges"`
	// Assets maps a key to an asset, written with the keywords of Python's Asset, or to an alias as
	// {alias: <name>, group: <group>}. A task's inlets and outlets list them by key.
	Assets yaml.Node `yaml:"assets"`
}

// conformanceAssets builds the assets of a Dag of test_dags.yaml by key.
func conformanceAssets(t *testing.T, node yaml.Node, label string) map[string]airflow.AssetLike {
	t.Helper()
	assets := map[string]airflow.AssetLike{}
	if node.Kind == 0 {
		return assets
	}
	require.Equal(t, yaml.MappingNode, node.Kind, "%s: assets is not a mapping", label)
	for i := 0; i < len(node.Content); i += 2 {
		key := node.Content[i].Value
		var def struct {
			Alias    string             `yaml:"alias"`
			Name     string             `yaml:"name"`
			URI      string             `yaml:"uri"`
			Group    string             `yaml:"group"`
			Extra    map[string]any     `yaml:"extra"`
			Watchers []conformanceWatch `yaml:"watchers"`
		}
		require.NoError(t, node.Content[i+1].Decode(&def), "%s: asset %q", label, key)
		if def.Alias != "" {
			assets[key] = airflow.AssetAlias{Name: def.Alias, Group: def.Group}
			continue
		}
		asset := airflow.Asset{Name: def.Name, URI: def.URI, Group: def.Group, Extra: def.Extra}
		for _, watch := range def.Watchers {
			asset.Watchers = append(asset.Watchers, airflow.AssetWatcher{
				Name: watch.Name, Trigger: python.TriggerRef(watch.Trigger.Classpath, watch.Trigger.Kwargs),
			})
		}
		assets[key] = asset
	}
	return assets
}

// conformanceWatch is the watcher of an asset: the Python class of a trigger and its arguments.
type conformanceWatch struct {
	Name    string `yaml:"name"`
	Trigger struct {
		Classpath string         `yaml:"classpath"`
		Kwargs    map[string]any `yaml:"kwargs"`
	} `yaml:"trigger"`
}

// conformanceAssetList reads the keys of a task's inlets or outlets.
func conformanceAssetList(
	t *testing.T, node *yaml.Node, assets map[string]airflow.AssetLike, label string,
) []airflow.AssetLike {
	t.Helper()
	var keys []string
	require.NoError(t, node.Decode(&keys), label)
	items := make([]airflow.AssetLike, len(keys))
	for i, key := range keys {
		item, ok := assets[key]
		require.True(t, ok, "%s: no asset %q in the Dag's assets", label, key)
		items[i] = item
	}
	return items
}

// conformanceLoop makes a group a task loop. Until names the gate's function, which takes no input.
// Without it the loop runs a fixed count.
type conformanceLoop struct {
	Group         string `yaml:"group"`
	MaxIterations int    `yaml:"max_iterations"`
	Until         string `yaml:"until"`
}

// conformanceGroup is a task group of a Dag. test_dags.yaml writes a group with no options as its
// id, and a group with options as a mapping.
type conformanceGroup struct {
	ID   string    `yaml:"id"`
	Spec yaml.Node `yaml:"spec"`
}

func (g *conformanceGroup) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind == yaml.ScalarNode {
		g.ID = node.Value
		return nil
	}
	type plain conformanceGroup
	return node.Decode((*plain)(g))
}

type conformanceTask struct {
	TaskID        string             `yaml:"task_id"`
	Group         string             `yaml:"group"`
	Upstream      []string           `yaml:"upstream"`
	Literals      []any              `yaml:"literals"`
	Branch        *conformanceBranch `yaml:"branch"`
	TriggerDagRun yaml.Node          `yaml:"trigger_dag_run"`
	// Sensor makes the task a sensor, and its keys are the settings of Python's BaseSensorOperator.
	Sensor yaml.Node `yaml:"sensor"`
	// ProviderOperator makes the task a binding of a Python operator, and UseOperator an operator that
	// the SDK adds by its class path.
	ProviderOperator yaml.Node `yaml:"provider_operator"`
	UseOperator      yaml.Node `yaml:"use_operator"`
	Spec             yaml.Node `yaml:"spec"`
	// IsSetup is set for a task that Setup adds, and IsTeardown for one that Teardown adds.
	IsSetup    bool `yaml:"is_setup"`
	IsTeardown bool `yaml:"is_teardown"`
}

// conformanceBranch makes a task a condition, when it has Then, or a switch, when it has Cases.
type conformanceBranch struct {
	Then  string   `yaml:"then"`
	Else  string   `yaml:"else"`
	Cases []string `yaml:"cases"`
}

// conformanceDecider is a condition or a switch that buildConformanceDag has added, and the ids of
// the tasks it chooses between. They are named after the tasks exist, because a Dag file gives a
// decider before the tasks it chooses.
type conformanceDecider struct {
	ifRef     *airflow.IfRef
	switchRef *airflow.SwitchRef
	branch    conformanceBranch
}

func buildConformanceDag(t *testing.T, dagCase conformanceDag) *airflow.DagRef {
	t.Helper()
	assets := conformanceAssets(t, dagCase.Assets, dagCase.DagID)
	var spec airflow.DagSpec
	setConformanceSpec(t, &spec, dagCase.Spec, dagCase.DagID, assets)
	dag := airflow.Dag(dagCase.DagID, spec)

	// test_dags.yaml gives the full group_id, so the parent of a group is what comes before the last
	// dot. A parent comes before the groups it holds.
	groups := make(map[string]*airflow.TaskGroupRef)
	for _, group := range dagCase.Groups {
		var groupSpec airflow.TaskGroupSpec
		setConformanceSpec(t, &groupSpec, group.Spec, dagCase.DagID+"."+group.ID, assets)
		cut := strings.LastIndex(group.ID, ".")
		if cut < 0 {
			groups[group.ID] = dag.TaskGroup(group.ID, groupSpec)
			continue
		}
		parent, ok := groups[group.ID[:cut]]
		require.True(t, ok, "%s: group %q comes before its parent", dagCase.DagID, group.ID)
		groups[group.ID] = parent.TaskGroup(group.ID[cut+1:], groupSpec)
	}

	// loopOf returns the loop group that holds the group with the given id, or "" for none.
	loopOf := func(groupID string) string {
		for _, loop := range dagCase.Loops {
			if groupID == loop.Group || strings.HasPrefix(groupID, loop.Group+".") {
				return loop.Group
			}
		}
		return ""
	}

	// A task is named by its group and its own id in test_dags.yaml, even when its group leaves the
	// group id off the id that the task gets.
	tasks := make(map[string]*airflow.TaskRef)
	taskGroups := make(map[string]string)
	var deciders []conformanceDecider
	for _, task := range dagCase.Tasks {
		var taskSpec airflow.TaskSpec
		label := dagCase.DagID + "." + task.TaskID
		setConformanceSpec(t, &taskSpec, task.Spec, label, assets)
		taskSpec.TaskID = task.TaskID
		// Each upstream task passes its result to a parameter of the task, which gives the task the edge
		// that test_dags.yaml asks for. A literal fills a parameter after those.
		// A task outside a loop reads every iteration of a task in it, as an XComSequence.
		var inputs []airflow.Input
		var params []reflect.Type
		for _, upstreamID := range task.Upstream {
			upstream, ok := tasks[upstreamID]
			require.True(t, ok, "%s: upstream %q comes after the task", label, upstreamID)
			inputs = append(inputs, upstream)
			param := reflect.TypeFor[any]()
			if producer := loopOf(taskGroups[upstreamID]); producer != "" &&
				producer != loopOf(task.Group) {
				param = reflect.TypeFor[airflow.XComSequence]()
			}
			params = append(params, param)
		}
		for _, value := range task.Literals {
			inputs = append(inputs, airflow.Literal(value))
			params = append(params, reflect.TypeFor[any]())
		}
		opts := []airflow.TaskOption{taskSpec, airflow.Inputs(inputs...)}

		fullID := task.TaskID
		var adder conformanceAdder = dag
		if task.Group != "" {
			group, ok := groups[task.Group]
			require.True(t, ok, "%s: no group %q", label, task.Group)
			adder = group
			fullID = task.Group + "." + task.TaskID
		}
		taskGroups[fullID] = task.Group
		require.False(t, task.IsSetup && task.IsTeardown,
			"%s: is_setup and is_teardown cannot both be set", label)
		if task.IsSetup || task.IsTeardown {
			require.Nil(
				t,
				task.Branch,
				"%s: a setup or a teardown cannot be combined with branch",
				label,
			)
		}
		add := func(fn any, opts ...airflow.TaskOption) *airflow.TaskRef {
			switch {
			case task.IsSetup:
				return adder.Setup(fn, opts...)
			case task.IsTeardown:
				return adder.Teardown(fn, opts...)
			}
			return adder.Task(fn, opts...)
		}
		if task.ProviderOperator.Kind != 0 || task.UseOperator.Kind != 0 {
			require.False(
				t,
				task.IsSetup || task.IsTeardown || task.Branch != nil || task.Sensor.Kind != 0 ||
					task.TriggerDagRun.Kind != 0 || len(task.Upstream) > 0 || len(task.Literals) > 0,
				"%s: a provider operator takes its edges from result_of and order_edges",
				label,
			)
			tasks[fullID] = adder.Task(
				conformanceProviderOperator(t, task, tasks, label), taskSpec,
			)
			continue
		}
		if task.Sensor.Kind != 0 {
			require.False(t, task.IsSetup || task.IsTeardown || task.Branch != nil,
				"%s: a sensor cannot be combined with is_setup, is_teardown or branch", label)
			sensor := conformanceSensorSpec(t, task.Sensor, label)
			tasks[fullID] = adder.Sensor(
				conformancePokeFunction(params), append(opts, sensor)...,
			)
			continue
		}
		switch {
		case task.TriggerDagRun.Kind != 0:
			// A task that triggers a Dag takes no Inputs.
			trigger := conformanceTriggerDagRun(t, task.TriggerDagRun, label)
			tasks[fullID] = add(airflow.TriggerDagRun(trigger), taskSpec)
		case task.Branch != nil && len(task.Branch.Cases) > 0:
			fn := conformanceTaskFunction(params, reflect.TypeFor[*airflow.TaskRef]())
			deciders = append(deciders, conformanceDecider{
				switchRef: adder.Switch(fn, opts...), branch: *task.Branch,
			})
		case task.Branch != nil:
			fn := conformanceTaskFunction(params, reflect.TypeFor[bool]())
			deciders = append(deciders, conformanceDecider{
				ifRef: adder.If(fn, opts...), branch: *task.Branch,
			})
		default:
			fn := conformanceTaskFunction(params, reflect.TypeFor[any]())
			tasks[fullID] = add(fn, opts...)
		}
	}

	node := func(id string) airflow.Node {
		if group, ok := groups[id]; ok {
			return group
		}
		task, ok := tasks[id]
		require.True(t, ok, "%s: no task or group %q", dagCase.DagID, id)
		return task
	}
	for _, decider := range deciders {
		task := func(id string) *airflow.TaskRef {
			chosen, ok := tasks[id]
			require.True(
				t,
				ok,
				"%s: the decider chooses %q, which is not a task",
				dagCase.DagID,
				id,
			)
			return chosen
		}
		if decider.ifRef != nil {
			decider.ifRef.Then(task(decider.branch.Then))
			if decider.branch.Else != "" {
				decider.ifRef.Else(task(decider.branch.Else))
			}
			continue
		}
		for _, id := range decider.branch.Cases {
			decider.switchRef.Case(task(id))
		}
	}
	// test_dags.yaml makes a loop after the tasks and their upstream edges, and before the
	// order_edges.
	for _, loop := range dagCase.Loops {
		group, ok := groups[loop.Group]
		require.True(t, ok, "%s: no group %q for a loop", dagCase.DagID, loop.Group)
		var opts []airflow.LoopOption
		if loop.Until != "" {
			until, ok := conformanceUntil[loop.Until]
			require.True(t, ok, "%s: no until function named %q", dagCase.DagID, loop.Until)
			opts = append(opts, airflow.Until(until))
		}
		group.Loop(loop.MaxIterations, opts...)
	}
	for _, edge := range dagCase.OrderEdges {
		downstream := node(edge[1])
		if len(edge) == 3 {
			downstream = airflow.Label(edge[2]).On(downstream)
		}
		node(edge[0]).Before(downstream)
	}
	return dag
}

// conformanceAdder is what a Dag and a task group both offer for adding a task.
type conformanceAdder interface {
	Task(fn any, opts ...airflow.TaskOption) *airflow.TaskRef
	Setup(fn any, opts ...airflow.TaskOption) *airflow.TaskRef
	Teardown(fn any, opts ...airflow.TaskOption) *airflow.TaskRef
	Sensor(poke any, opts ...airflow.TaskOption) *airflow.TaskRef
	If(fn any, opts ...airflow.TaskOption) *airflow.IfRef
	Switch(fn any, opts ...airflow.TaskOption) *airflow.SwitchRef
}

// conformanceTriggerDagRun reads the template fields of a TriggerDagRunOperator from a task of
// test_dags.yaml.
func conformanceTriggerDagRun(
	t *testing.T, node yaml.Node, label string,
) airflow.TriggerDagRunSpec {
	t.Helper()
	require.Equal(t, yaml.MappingNode, node.Kind, "%s: trigger_dag_run is not a mapping", label)
	var spec airflow.TriggerDagRunSpec
	for i := 0; i < len(node.Content); i += 2 {
		key, value := node.Content[i].Value, node.Content[i+1]
		var target any
		switch key {
		case "trigger_dag_id":
			target = &spec.DagID
		case "trigger_run_id":
			target = &spec.RunID
		case "conf":
			target = &spec.Conf
		case "logical_date":
			target = &spec.LogicalDate
		case "wait_for_completion":
			target = &spec.WaitForCompletion
		case "skip_when_already_exists":
			target = &spec.SkipWhenAlreadyExists
		default:
			require.Failf(
				t,
				"unknown key",
				"%s: %q is not a template field of the trigger",
				label,
				key,
			)
		}
		if moment, ok := target.(*time.Time); ok {
			// The value is spelled as Python's str(datetime), such as "2026-09-30 00:00:00+00:00".
			parsed, err := time.Parse("2006-01-02 15:04:05Z07:00", value.Value)
			require.NoError(t, err, "%s: %s", label, key)
			*moment = parsed
			continue
		}
		require.NoError(t, value.Decode(target), "%s: %s", label, key)
	}
	return spec
}

// conformanceTaskFunction returns a task function that takes parameters of the given types after
// the Context and returns a result of the given type with an error. With parameters of type any,
// any task can pass its result to any other, and a literal of any kind fills any parameter.
// conformanceUntil holds the until functions of the loops of test_dags.yaml by name. A gate takes
// the name of its function, as in Python, and only that name is numbered when a task of the loop
// already has it, so the gate cannot get it from a TaskSpec.
var conformanceUntil = map[string]any{
	"accurate_enough": conformanceGates{}.accurate_enough,
	"check":           conformanceGates{}.check,
}

type conformanceGates struct{}

//lint:ignore ST1003 named as the gate it stands for in test_dags.yaml
func (conformanceGates) accurate_enough(airflow.Context) (bool, error) { return true, nil }

func (conformanceGates) check(airflow.Context) (bool, error) { return true, nil }

func conformanceTaskFunction(params []reflect.Type, result reflect.Type) any {
	in := append([]reflect.Type{reflect.TypeFor[airflow.Context]()}, params...)
	out := []reflect.Type{result, reflect.TypeFor[error]()}
	fnType := reflect.FuncOf(in, out, false)
	return reflect.MakeFunc(fnType, func([]reflect.Value) []reflect.Value {
		return []reflect.Value{reflect.Zero(out[0]), reflect.Zero(out[1])}
	}).Interface()
}

// conformancePokeFunction is a poke that takes the given parameters after its Context. It returns
// a value, so a task after the sensor can take its result, as the upstream tasks of the Dag do.
func conformancePokeFunction(params []reflect.Type) any {
	in := append([]reflect.Type{reflect.TypeFor[airflow.Context]()}, params...)
	out := []reflect.Type{
		reflect.TypeFor[any](), reflect.TypeFor[bool](), reflect.TypeFor[error](),
	}
	return reflect.MakeFunc(reflect.FuncOf(in, out, false), func([]reflect.Value) []reflect.Value {
		return []reflect.Value{reflect.Zero(out[0]), reflect.ValueOf(true), reflect.Zero(out[2])}
	}).Interface()
}

// conformanceSensorSpec reads the `sensor` key of a task of test_dags.yaml, whose keys are the
// snake_case names of the arguments of Python's BaseSensorOperator.
func conformanceSensorSpec(t *testing.T, node yaml.Node, label string) airflow.SensorSpec {
	t.Helper()
	require.Equal(t, yaml.MappingNode, node.Kind, "%s: sensor is not a mapping", label)
	fields := map[string]string{
		"mode": "Mode", "poke_interval": "PokeInterval", "timeout": "Timeout", "max_wait": "MaxWait",
		"exponential_backoff": "ExponentialBackoff", "soft_fail": "SoftFail", "never_fail": "NeverFail",
		"silent_fail": "SilentFail",
	}
	var spec airflow.SensorSpec
	value := reflect.ValueOf(&spec).Elem()
	for i := 0; i < len(node.Content); i += 2 {
		key := node.Content[i].Value
		name, ok := fields[key]
		require.True(t, ok, "%s: %q is not a sensor setting the Go SDK sets", label, key)
		setConformanceField(t, value.FieldByName(name), node.Content[i+1], label+": sensor."+key)
	}
	return spec
}

// setConformanceSpec sets fields of the struct that target points to, from a spec in
// test_dags.yaml. It finds the field for each key of the spec in the generated field table.
func setConformanceSpec(
	t *testing.T, target any, spec yaml.Node, label string, assets map[string]airflow.AssetLike,
) {
	t.Helper()
	if spec.Kind == 0 {
		return
	}
	require.Equal(t, yaml.MappingNode, spec.Kind, "%s: spec is not a mapping", label)
	byKey := airflow.SpecFieldNames(reflect.ValueOf(target).Elem().Interface())
	value := reflect.ValueOf(target).Elem()
	for i := 0; i < len(spec.Content); i += 2 {
		key, node := spec.Content[i].Value, spec.Content[i+1]
		name, ok := byKey[key]
		require.True(t, ok, "%s: %q is not a key the Go SDK sets", label, key)
		field := fmt.Sprintf("%s: %s", label, key)
		if key == "schedule" && node.Kind == yaml.MappingNode {
			value.FieldByName("Timetable").Set(
				reflect.ValueOf(conformanceTimetable(t, node, assets, label)))
			continue
		}
		if key == "schedule" && node.Tag == "!!null" {
			continue
		}
		if strings.HasPrefix(key, "on_") && strings.HasSuffix(key, "_callback") {
			// The case says only that the type has a callback, and each side builds one of its own.
			require.Equal(t, "true", node.Value, "%s: a callback is the value true", field)
			value.FieldByName(name).
				Set(reflect.ValueOf([]airflow.Callback{airflow.CallbackFunc(conformanceCallback)}))
			continue
		}
		if key == "deadline" {
			value.FieldByName(name).Set(reflect.ValueOf(conformanceDeadlines(t, node, field)))
			continue
		}
		if key == "inlets" || key == "outlets" {
			value.FieldByName(name).
				Set(reflect.ValueOf(conformanceAssetList(t, node, assets, field)))
			continue
		}
		setConformanceField(t, value.FieldByName(name), node, field)
	}
}

// conformanceCallback is the function of this SDK that a case's `true` callback stands for.
func conformanceCallback(airflow.CallbackContext) error { return nil }

// conformanceDeadlines builds the alerts of the `deadline` of a Dag of test_dags.yaml. The callback of
// an alert is the Python function the case names.
func conformanceDeadlines(t *testing.T, node *yaml.Node, label string) []airflow.DeadlineAlert {
	t.Helper()
	var cases []struct {
		Name      string    `yaml:"name"`
		Reference yaml.Node `yaml:"reference"`
		Interval  yaml.Node `yaml:"interval"`
		Callback  struct {
			Path   string         `yaml:"path"`
			Kwargs map[string]any `yaml:"kwargs"`
		} `yaml:"callback"`
	}
	require.NoError(t, node.Decode(&cases), label)
	alerts := make([]airflow.DeadlineAlert, len(cases))
	for i, c := range cases {
		var reference struct {
			Kind    string    `yaml:"kind"`
			At      yaml.Node `yaml:"at"`
			MaxRuns int       `yaml:"max_runs"`
			MinRuns int       `yaml:"min_runs"`
		}
		require.NoError(t, c.Reference.Decode(&reference), label)
		alerts[i].Name = c.Name
		switch reference.Kind {
		case "dag_run_logical_date":
			alerts[i].Reference = deadline.DagRunLogicalDate()
		case "dag_run_queued_at":
			alerts[i].Reference = deadline.DagRunQueuedAt()
		case "fixed_datetime":
			at, err := time.Parse(time.RFC3339, reference.At.Value)
			require.NoError(t, err, label)
			alerts[i].Reference = deadline.FixedDatetime(at)
		case "average_runtime":
			alerts[i].Reference = deadline.AverageRuntime(
				deadline.AverageRuntimeOptions{
					MaxRuns: reference.MaxRuns,
					MinRuns: reference.MinRuns,
				},
			)
		default:
			require.Failf(t, label, "the Go SDK builds no reference of kind %q", reference.Kind)
		}
		seconds, err := strconv.ParseFloat(c.Interval.Value, 64)
		require.NoError(t, err, label)
		alerts[i].Interval = time.Duration(seconds * float64(time.Second))
		alerts[i].Callback = python.CallbackRef(c.Callback.Path, c.Callback.Kwargs)
	}
	return alerts
}

func setConformanceField(t *testing.T, field reflect.Value, node *yaml.Node, label string) {
	t.Helper()
	if field.Kind() == reflect.Pointer {
		field.Set(reflect.New(field.Type().Elem()))
		field = field.Elem()
	}
	switch {
	case node.Tag == "!datetime":
		moment, err := time.Parse(time.RFC3339, node.Value)
		require.NoError(t, err, label)
		field.Set(reflect.ValueOf(moment))
	case node.Tag == "!timedelta":
		seconds, err := strconv.ParseFloat(node.Value, 64)
		require.NoError(t, err, label)
		field.Set(reflect.ValueOf(time.Duration(seconds * float64(time.Second))))
	default:
		// yaml decodes into the Go type of the field, such as a TriggerRule or a []string.
		require.NoError(t, node.Decode(field.Addr().Interface()), label)
	}
}

// conformancePutArgs are the arguments of the binding that test_dags.yaml names
// example.provider.operators.PutObject, in the order of its params.
type conformancePutArgs struct {
	Bucket  string                    `airflow:"bucket,required"`
	Key     airflow.Templated[string] `airflow:"key,required"`
	Body    airflow.Templated[any]    `airflow:"body,required"`
	Size    *int64                    `airflow:"size"`
	Ratio   *float64                  `airflow:"ratio"`
	Replace *bool                     `airflow:"replace"`
	Timeout *time.Duration            `airflow:"timeout"`
	Tags    map[string]string         `airflow:"tags"`
	Parts   []int                     `airflow:"parts"`
}

var conformancePutObject = provider.Define[conformancePutArgs, any](
	provider.Meta{Module: "example.provider.operators", ClassName: "PutObject"}, nil,
)

const conformancePutObjectClass = "example.provider.operators.PutObject"

// conformanceProviderOperator builds the `provider_operator` or the `use_operator` of a task of
// test_dags.yaml. The binding is the one class above, with the params the entry lists; UseOperator
// takes any class path and its arguments.
func conformanceProviderOperator(
	t *testing.T, task conformanceTask, tasks map[string]*airflow.TaskRef, label string,
) airflow.OperatorTask {
	t.Helper()
	node := task.ProviderOperator
	if task.UseOperator.Kind != 0 {
		node = task.UseOperator
	}
	var entry struct {
		Class     string    `yaml:"class"`
		Arguments yaml.Node `yaml:"arguments"`
	}
	require.NoError(t, node.Decode(&entry), label)
	require.Equal(
		t,
		yaml.MappingNode,
		entry.Arguments.Kind,
		"%s: arguments is not a mapping",
		label,
	)
	arguments := map[string]any{}
	for i := 0; i < len(entry.Arguments.Content); i += 2 {
		name, value := entry.Arguments.Content[i].Value, entry.Arguments.Content[i+1]
		arguments[name] = conformanceArgument(t, value, tasks, label+": "+name)
	}
	if task.UseOperator.Kind != 0 {
		return airflow.UseOperator(entry.Class, arguments)
	}
	require.Equal(t, conformancePutObjectClass, entry.Class,
		"%s: the Go conformance test has one binding", label)
	var args conformancePutArgs
	for name, value := range arguments {
		switch name {
		case "bucket":
			args.Bucket = value.(string)
		case "key":
			args.Key = conformanceTemplated[string](value)
		case "body":
			args.Body = conformanceTemplated[any](value)
		case "size":
			args.Size = pointerOf(int64(value.(int)))
		case "ratio":
			args.Ratio = pointerOf(value.(float64))
		case "replace":
			args.Replace = pointerOf(value.(bool))
		case "timeout":
			args.Timeout = pointerOf(value.(time.Duration))
		case "tags":
			args.Tags = map[string]string{}
			for k, v := range value.(map[string]any) {
				args.Tags[k] = v.(string)
			}
		case "parts":
			for _, v := range value.([]any) {
				args.Parts = append(args.Parts, v.(int))
			}
		default:
			require.Failf(t, "unknown argument", "%s: the binding has no argument %q", label, name)
		}
	}
	return conformancePutObject(args)
}

func pointerOf[T any](v T) *T { return &v }

// conformanceArgument reads one argument of a provider operator: `{result_of: <task>}` is the result
// of an earlier task, `!timedelta` a time.Duration, and anything else a JSON value.
func conformanceArgument(
	t *testing.T, node *yaml.Node, tasks map[string]*airflow.TaskRef, label string,
) any {
	t.Helper()
	switch {
	case node.Tag == "!timedelta":
		seconds, err := strconv.ParseFloat(node.Value, 64)
		require.NoError(t, err, label)
		return time.Duration(seconds * float64(time.Second))
	case node.Kind == yaml.MappingNode && len(node.Content) == 2 && node.Content[0].Value == "result_of":
		ref, ok := tasks[node.Content[1].Value]
		require.True(t, ok, "%s: result_of %q comes after the task", label, node.Content[1].Value)
		return ref
	}
	var value any
	require.NoError(t, node.Decode(&value), label)
	return value
}

// conformanceTemplated makes the template field that conformanceArgument read: a result or a literal.
func conformanceTemplated[T any](value any) airflow.Templated[T] {
	if ref, ok := value.(*airflow.TaskRef); ok {
		return airflow.ResultOf[T](ref)
	}
	return airflow.Of(value.(T))
}
