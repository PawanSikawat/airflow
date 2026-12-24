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

	"github.com/apache/airflow/go-sdk/internal/timetabledef"
	"github.com/apache/airflow/go-sdk/sdk"
)

// AssetExtra is the extra of an asset: a JSON object. It is an alias of map[string]any, so a plain
// map literal fits. A value is a string, a bool, nil, a finite number, a slice or a map with string
// keys; Airflow refuses a Dag whose asset holds anything else, as Python's serializer refuses a
// Decimal.
type AssetExtra = sdk.AssetExtra

// AssetExpression is an asset, an asset alias, an asset reference or a condition over them, which
// is what a Dag can be scheduled on. [Asset], [AssetRef], [AssetAlias], [AllOf] and [AnyOf] are
// the values the SDK sends.
type AssetExpression interface {
	// AssetExpressionJSON returns the parse-time JSON of the expression, as Airflow's Dag
	// processor reads it. It is exported only because a type in another package cannot implement an
	// unexported method.
	AssetExpressionJSON() map[string]any
}

// AssetLike is an [Asset], an [AssetRef] or an [AssetAlias]: what a task lists as an inlet or an
// outlet. A condition made with [AllOf] or [AnyOf] is not one.
type AssetLike interface {
	AssetExpression
	// AssetKey names the asset to the runtime, which cannot import this package.
	AssetKey() sdk.AssetKey
}

// Asset is a data asset that a task can list in its Inlets or Outlets and a Dag can be scheduled
// on. Set Name, URI or both; one that is left out takes the other, as in Python's Asset. Airflow
// normalizes the URI when it parses the Dag, so the URI it stores can differ from the one written
// here.
//
// An invalid Asset, such as one with neither a Name nor a URI or one with a string that is not valid
// UTF-8, makes [Dag] or [DagRef.Task] panic when it is passed there, or the builder of a schedule
// that takes it.
type Asset struct {
	// Name is the name of the asset, of at most 1500 characters that are not all white space. The
	// names "self" and "context" are reserved.
	Name string
	// URI is the URI of the asset, with the same limits as Name. A URI with the scheme "airflow"
	// is reserved.
	URI string
	// Group is the group of the asset, such as "sales". An empty Group is "asset", which Python's
	// Asset uses unless it is told otherwise. Go cannot tell an empty Group from an unset one, so it
	// cannot send the empty group that Python's Asset(group="") would.
	Group string
	// Extra is a JSON object that Airflow stores with the asset.
	Extra AssetExtra
	// Watchers are the triggers that create an event for the asset when they fire.
	Watchers []AssetWatcher
	// AccessControl limits who can produce or consume the asset. nil takes Python's defaults.
	AccessControl *AssetAccessControl
}

// AssetAccessControl says which teams can produce and consume an asset, as Python's
// AssetAccessControl does.
type AssetAccessControl struct {
	// ProducerTeams are the teams that can produce the asset. Each is a non-blank string.
	ProducerTeams []string
	// ConsumerTeams are the teams that can consume it. nil means unset, and an empty slice sends an
	// empty list.
	ConsumerTeams []string
	// AllowGlobal says whether a Dag outside the teams can use the asset. nil means true.
	AllowGlobal *bool
}

// AssetRef points at an asset that another Dag declares, by exactly one of Name and URI. A Dag can
// schedule on a reference, and a task can list it.
type AssetRef struct{ Name, URI string }

// AssetAlias is a name that stands for assets, as Python's AssetAlias is. A Dag can schedule on an
// alias, and a task can list it.
type AssetAlias struct {
	Name string
	// Group is the group of the alias. An empty Group is "asset".
	Group string
}

// AssetWatcher makes an asset fire when its Trigger does.
type AssetWatcher struct {
	// Name names the watcher, and is required.
	Name string
	// Trigger is built with [python.TriggerRef] and has to name a BaseEventTrigger.
	Trigger Trigger
}

// Trigger is a trigger that Airflow builds from a Python class. [python.TriggerRef] returns one.
type Trigger interface {
	// TriggerJSON returns {"classpath": string, "kwargs": map, "queue"?: string}. It is exported only
	// because a type in another package cannot implement an unexported method.
	TriggerJSON() map[string]any
}

// AllOf is the condition that holds when every item holds. It takes no item, as Python's AssetAll
// does, and any number of nested conditions. A nil item makes [Dag] panic.
func AllOf(items ...AssetExpression) AssetExpression {
	return assetCondition{all: true, items: append([]AssetExpression(nil), items...)}
}

// AnyOf is the condition that holds when one of its items holds, as [AllOf] is for every item.
func AnyOf(items ...AssetExpression) AssetExpression {
	return assetCondition{items: append([]AssetExpression(nil), items...)}
}

type assetCondition struct {
	all   bool
	items []AssetExpression
}

func (c assetCondition) name() string {
	if c.all {
		return "AllOf"
	}
	return "AnyOf"
}

// AssetExpressionJSON returns {"__type": "asset_all" | "asset_any", "objects": [...]}.
func (c assetCondition) AssetExpressionJSON() map[string]any {
	kind := "asset_any"
	if c.all {
		kind = "asset_all"
	}
	objects := make([]any, len(c.items))
	for i, item := range c.items {
		if isNil(item) {
			return map[string]any{
				"__type": kind,
				timetabledef.ErrorKey: timetabledef.Carry(
					fmt.Sprintf("airflow.%s: item %d is nil", c.name(), i+1),
				),
			}
		}
		objects[i] = item.AssetExpressionJSON()
	}
	return map[string]any{"__type": kind, "objects": objects}
}

// isNil reports whether v is nil or holds a nil pointer, map, slice, function or channel, which a
// method call on it would panic on or misread.
func isNil(v any) bool {
	if v == nil {
		return true
	}
	switch value := reflect.ValueOf(v); value.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan, reflect.Interface:
		return value.IsNil()
	}
	return false
}

// AssetKey returns the name and URI of the asset, the one that is left out filled from the other.
func (a Asset) AssetKey() sdk.AssetKey {
	name, uri := a.Name, a.URI
	if name == "" {
		name = uri
	}
	if uri == "" {
		uri = name
	}
	return sdk.AssetKey{Name: name, URI: uri}
}

// check returns the first error of Python's Asset constructor that needs no Python.
func (a Asset) check() error {
	const owner = "airflow.Asset"
	if a.Name == "" && a.URI == "" {
		return errors.New("airflow.Asset: set Name or URI")
	}
	// An asset with one of them takes the other, so each check applies to both and Python's message
	// names the field the author set.
	nameField, uriField := "Name", "URI"
	name, uri := a.Name, a.URI
	switch {
	case name == "":
		name, nameField = uri, "URI"
	case uri == "":
		uri, uriField = name, "Name"
	}
	if err := timetabledef.CheckIdentifier(owner, nameField, name); err != nil {
		return err
	}
	if name == "self" || name == "context" {
		return fmt.Errorf("%s: prohibited name for asset: %s", owner, name)
	}
	if a.Name != "" && a.URI != "" {
		if err := timetabledef.CheckIdentifier(owner, uriField, uri); err != nil {
			return err
		}
	}
	if timetabledef.HasReservedScheme(uri) {
		return fmt.Errorf("%s: the URI scheme \"airflow\" is reserved", owner)
	}
	if a.Group != "" {
		if err := timetabledef.CheckIdentifier(owner, "Group", a.Group); err != nil {
			return err
		}
	}
	return nil
}

// AssetExpressionJSON returns the flat form of the asset, as Python's encoder writes it in a
// condition. An invalid asset returns a form that carries its error, which [Dag] reports.
func (a Asset) AssetExpressionJSON() map[string]any {
	fail := func(err error) map[string]any {
		return map[string]any{
			"__type":              "asset",
			timetabledef.ErrorKey: timetabledef.Carry(err.Error()),
		}
	}
	if err := a.check(); err != nil {
		return fail(err)
	}
	extra, err := timetabledef.CopyJSON("Extra", a.Extra)
	if err != nil {
		return fail(fmt.Errorf("airflow.Asset: %w", err))
	}
	if extra == nil {
		extra = map[string]any{}
	}
	form := map[string]any{"__type": "asset", "group": "asset", "extra": extra}
	if a.Name != "" {
		form["name"] = a.Name
	}
	if a.URI != "" {
		form["uri"] = a.URI
	}
	if a.Group != "" {
		form["group"] = a.Group
	}
	if len(a.Watchers) > 0 {
		watchers := make([]any, len(a.Watchers))
		for i, watcher := range a.Watchers {
			if watchers[i], err = watcher.form(); err != nil {
				return fail(err)
			}
		}
		form["watchers"] = watchers
	}
	if control := a.AccessControl; control != nil {
		controlForm, err := control.form()
		if err != nil {
			return fail(err)
		}
		if controlForm != nil {
			form["access_control"] = controlForm
		}
	}
	return form
}

// form returns the form of the control, or nil when it holds Python's defaults, which Python does
// not write.
func (c *AssetAccessControl) form() (map[string]any, error) {
	// Python checks producer_teams first.
	for _, field := range []struct {
		name  string
		teams []string
	}{{"ProducerTeams", c.ProducerTeams}, {"ConsumerTeams", c.ConsumerTeams}} {
		for _, team := range field.teams {
			if err := timetabledef.CheckUTF8("airflow.AssetAccessControl", field.name, team); err != nil {
				return nil, err
			}
			if timetabledef.IsBlank(team) {
				return nil, fmt.Errorf(
					"airflow.AssetAccessControl: each entry of %s must be a non-empty string",
					field.name,
				)
			}
		}
	}
	allowGlobal := c.AllowGlobal == nil || *c.AllowGlobal
	if len(c.ProducerTeams) == 0 && c.ConsumerTeams == nil && allowGlobal {
		return nil, nil
	}
	form := map[string]any{
		"producer_teams": stringList(c.ProducerTeams),
		"allow_global":   allowGlobal,
	}
	if c.ConsumerTeams != nil {
		form["consumer_teams"] = stringList(c.ConsumerTeams)
	}
	return form, nil
}

func stringList(items []string) []any {
	out := make([]any, len(items))
	for i, item := range items {
		out[i] = item
	}
	return out
}

func (w AssetWatcher) form() (map[string]any, error) {
	if w.Name == "" {
		return nil, errors.New("airflow.AssetWatcher: set Name")
	}
	if err := timetabledef.CheckUTF8("airflow.AssetWatcher", "Name", w.Name); err != nil {
		return nil, err
	}
	if isNil(w.Trigger) {
		return nil, errors.New("airflow.AssetWatcher: set Trigger, built with python.TriggerRef")
	}
	trigger, err := triggerForm(w.Trigger)
	if err != nil {
		return nil, fmt.Errorf("airflow.AssetWatcher: %w", err)
	}
	return map[string]any{"name": w.Name, "trigger": trigger}, nil
}

// triggerForm returns a copy of the form of trigger, or the reason it is not one Airflow reads.
func triggerForm(trigger Trigger) (map[string]any, error) {
	raw := trigger.TriggerJSON()
	if message := timetabledef.FirstError(raw); message != "" {
		return nil, errors.New(message)
	}
	copied, err := timetabledef.CopyJSON("trigger", raw)
	if err != nil {
		return nil, fmt.Errorf("%T: %w", trigger, err)
	}
	form, _ := copied.(map[string]any)
	classpath, _ := form["classpath"].(string)
	_, kwargsOK := form["kwargs"].(map[string]any)
	_, queueIsString := form["queue"].(string)
	_, hasQueue := form["queue"]
	if classpath == "" || !kwargsOK || (hasQueue && !queueIsString) || len(form) > 3 {
		return nil, fmt.Errorf(
			"%T returned a form that is not {classpath, kwargs, queue}; build it with python.TriggerRef",
			trigger,
		)
	}
	return form, nil
}

// AssetKey returns the name or the URI of the reference, whichever it holds.
func (r AssetRef) AssetKey() sdk.AssetKey { return sdk.AssetKey{Name: r.Name, URI: r.URI} }

// AssetExpressionJSON returns {"__type": "asset_ref", "name": ...} or {"__type": "asset_ref", "uri":
// ...}.
func (r AssetRef) AssetExpressionJSON() map[string]any {
	form := map[string]any{"__type": "asset_ref"}
	for _, field := range []struct{ name, value string }{{"Name", r.Name}, {"URI", r.URI}} {
		if err := timetabledef.CheckUTF8("airflow.AssetRef", field.name, field.value); err != nil {
			form[timetabledef.ErrorKey] = timetabledef.Carry(err.Error())
			return form
		}
	}
	switch {
	case r.Name != "" && r.URI != "":
		form[timetabledef.ErrorKey] = timetabledef.Carry(
			"airflow.AssetRef: set Name or URI, not both",
		)
	case r.Name != "":
		form["name"] = r.Name
	case r.URI != "":
		form["uri"] = r.URI
	default:
		form[timetabledef.ErrorKey] = timetabledef.Carry("airflow.AssetRef: set Name or URI")
	}
	return form
}

// AssetKey returns the alias name.
func (a AssetAlias) AssetKey() sdk.AssetKey { return sdk.AssetKey{AliasName: a.Name} }

// AssetExpressionJSON returns {"__type": "asset_alias", "name", "group"}.
func (a AssetAlias) AssetExpressionJSON() map[string]any {
	form := map[string]any{"__type": "asset_alias", "name": a.Name, "group": "asset"}
	err := timetabledef.CheckIdentifier("airflow.AssetAlias", "Name", a.Name)
	if err == nil && a.Group != "" {
		err = timetabledef.CheckIdentifier("airflow.AssetAlias", "Group", a.Group)
	}
	if err != nil {
		form[timetabledef.ErrorKey] = timetabledef.Carry(err.Error())
	}
	if a.Group != "" {
		form["group"] = a.Group
	}
	return form
}

// assetFormTypes are the values of "__type" that a form of an asset expression has.
var assetFormTypes = map[string]bool{
	"asset": true, "asset_alias": true, "asset_ref": true, "asset_all": true, "asset_any": true,
}

// expressionForm returns a copy of the form of expression, or the reason it is not a form Airflow
// reads. It does not look for a carried error, which [timetabledef.FirstError] finds.
func expressionForm(expression AssetExpression) (map[string]any, error) {
	copied, err := timetabledef.CopyJSON("form", expression.AssetExpressionJSON())
	if err != nil {
		return nil, fmt.Errorf("%T: %w", expression, err)
	}
	form, _ := copied.(map[string]any)
	if kind, _ := form["__type"].(string); !assetFormTypes[kind] {
		return nil, fmt.Errorf("%T returned %s", expression, timetabledef.BadAssetType(form))
	}
	return form, nil
}
