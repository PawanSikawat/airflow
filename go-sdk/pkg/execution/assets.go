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

package execution

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"unicode"

	"github.com/apache/airflow/go-sdk/internal/assetkey"
	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

// profile is one asset of a task as Airflow's AssetProfile lists it: a concrete asset with the URI
// Airflow stores, a reference by name or by URI, or an alias.
type profile = sdk.AssetKey

// foundAsset is the asset that a supervisor lookup of a reference found.
type foundAsset struct {
	name, uri string
	extra     map[string]any
}

// runAssets holds the assets of the task that is running: what Airflow says it declares, the lookups
// that need the supervisor, and the events that the task records. The run context carries the
// task's inlets, outlets and the assets its Dag is scheduled on, with the URIs that Airflow stores.
// The runtime cannot normalize a URI itself, so a URI that it builds is sent to the supervisor.
//
// It is made before the task's code runs and kept in the task's context and client. Every method
// takes one lock, which is never held while the author's code runs, though it is held across a
// request to the supervisor.
type runAssets struct {
	client *CoordinatorClient
	logger *slog.Logger

	mu                         sync.Mutex
	inlets, outlets, scheduled []profile
	// normalized is true when every URI is as Airflow stores it, which is so when the run context
	// carried the assets.
	normalized bool
	// lookups holds what a lookup of a reference found, by "name:<name>" and "uri:<uri>", and nil for
	// a reference that points at no asset.
	lookups        map[string]*foundAsset
	normalizedURIs map[string]string
	// recorders holds the accessor of each outlet that the task touched, in the order it did.
	recorders map[outletKey]*outletRecorder
	order     []outletKey
	// consumed are the events that caused the Dag run, as the run context lists them.
	consumed []sdk.TriggeringAssetEvent
}

// newRunAssets returns the assets of the run that details starts. The run context's task_assets
// come as Airflow stores them. Without them the assets are what declared says, which the supervisor
// normalizes when the task is prepared, and a task handler of a Python Dag has none to declare.
func newRunAssets(
	details *genmodels.StartupDetails,
	declared *bundle.DeclaredAssets,
	client *CoordinatorClient,
	logger *slog.Logger,
) (*runAssets, error) {
	assets := &runAssets{
		client:         client,
		logger:         logger,
		lookups:        map[string]*foundAsset{},
		normalizedURIs: map[string]string{},
		recorders:      map[outletKey]*outletRecorder{},
		consumed:       consumedEvents(details.TIContext.DagRun.ConsumedAssetEvents),
	}
	if wire := details.TIContext.TaskAssets; wire != nil {
		var err error
		for _, list := range []struct {
			into *[]profile
			from []genmodels.AssetProfile
		}{
			{&assets.inlets, wire.Inlets},
			{&assets.outlets, wire.Outlets},
			{&assets.scheduled, wire.ScheduleAssets},
		} {
			if *list.into, err = profilesOf(list.from); err != nil {
				return nil, err
			}
		}
		assets.normalized = true
		return assets, nil
	}
	if declared == nil {
		assets.normalized = true
		return assets, nil
	}
	assets.inlets = declaredProfiles(declared.Inlets)
	assets.outlets = declaredProfiles(declared.Outlets)
	assets.scheduled = declaredProfiles(declared.Schedule)
	return assets, nil
}

// declaredRunAssets holds only what the author declared, for the TaskStarted of a run whose
// task_assets cannot be read. It is not for a client, which has no requests to make with it.
func declaredRunAssets(declared *bundle.DeclaredAssets) *runAssets {
	assets := &runAssets{}
	if declared != nil {
		assets.inlets = declaredProfiles(declared.Inlets)
		assets.outlets = declaredProfiles(declared.Outlets)
	}
	return assets
}

// declaredProfiles copies what the author declared. The URI is as typed, and an asset that left out
// its name or its URI has taken the other, as Python's Asset does.
func declaredProfiles(keys []sdk.AssetKey) []profile { return slices.Clone(keys) }

func profilesOf(wire []genmodels.AssetProfile) ([]profile, error) {
	profiles := make([]profile, len(wire))
	for i, item := range wire {
		var err error
		if profiles[i], err = profileOf(item); err != nil {
			return nil, err
		}
	}
	return profiles, nil
}

// profileOf reads a profile that Airflow sent. A concrete asset that lacks its name or its URI takes
// the other, as Python's AssetUniqueKey.from_profile does.
func profileOf(wire genmodels.AssetProfile) (profile, error) {
	name, uri := ifaceString(wire.Name), ifaceString(wire.URI)
	switch {
	case wire.Type == "Asset" && (name != "" || uri != ""):
		if name == "" {
			name = uri
		}
		if uri == "" {
			uri = name
		}
		return profile{Name: name, URI: uri}, nil
	case wire.Type == "AssetNameRef" && name != "":
		return profile{Name: name}, nil
	case wire.Type == "AssetUriRef" && uri != "":
		return profile{URI: uri}, nil
	case wire.Type == "AssetAlias" && name != "":
		return profile{AliasName: name}, nil
	}
	text, _ := json.Marshal(map[string]any{"type": wire.Type, "name": wire.Name, "uri": wire.URI})
	return profile{}, fmt.Errorf("Airflow sent the task an asset it cannot read: %s", text)
}

// wire returns the profile as the run's final message lists it.
func wireProfile(p profile) genmodels.AssetProfile {
	switch assetkey.KindOf(p) {
	case assetkey.NameRef:
		return genmodels.AssetProfile{Type: "AssetNameRef", Name: p.Name}
	case assetkey.URIRef:
		return genmodels.AssetProfile{Type: "AssetUriRef", URI: p.URI}
	case assetkey.Alias:
		return genmodels.AssetProfile{Type: "AssetAlias", Name: p.AliasName}
	}
	return genmodels.AssetProfile{Type: "Asset", Name: p.Name, URI: p.URI}
}

// inactiveAssetsError is Airflow's report that an inlet or an outlet of the task is inactive: no Dag
// declares it any more. Python raises AirflowInactiveAssetInInletOrOutletException, an
// AirflowFailException, so the task fails without a retry.
type inactiveAssetsError struct{ inactive []profile }

func (e *inactiveAssetsError) Error() string {
	rendered := make([]string, len(e.inactive))
	for i, p := range e.inactive {
		// Python turns every profile into an AssetUniqueKey, so a reference reads as an asset with
		// both fields.
		name, uri := p.Name, p.URI
		switch assetkey.KindOf(p) {
		case assetkey.NameRef:
			uri = name
		case assetkey.URIRef:
			name = uri
		case assetkey.Alias:
			name, uri = p.AliasName, p.AliasName
		}
		rendered[i] = fmt.Sprintf("Asset(name=%s, uri=%s)", pythonRepr(name), pythonRepr(uri))
	}
	return "Task has the following inactive assets in its inlets or outlets: " +
		strings.Join(rendered, ", ")
}

// pythonRepr is repr of a Python str: single-quoted unless it holds a single quote and no double
// quote, with the escapes Python writes for what it does not print.
func pythonRepr(text string) string {
	quote := '\''
	if strings.ContainsRune(text, '\'') && !strings.ContainsRune(text, '"') {
		quote = '"'
	}
	var out strings.Builder
	out.WriteRune(quote)
	for _, r := range text {
		switch {
		case r == quote || r == '\\':
			out.WriteRune('\\')
			out.WriteRune(r)
		case r == '\n':
			out.WriteString(`\n`)
		case r == '\r':
			out.WriteString(`\r`)
		case r == '\t':
			out.WriteString(`\t`)
		case r != ' ' && !unicode.IsPrint(r):
			switch {
			case r < 0x100:
				fmt.Fprintf(&out, `\x%02x`, r)
			case r < 0x10000:
				fmt.Fprintf(&out, `\u%04x`, r)
			default:
				fmt.Fprintf(&out, `\U%08x`, r)
			}
		default:
			out.WriteRune(r)
		}
	}
	out.WriteRune(quote)
	return out.String()
}

// declares reports whether the task has any inlet or outlet, which is when it has anything to
// validate.
func (a *runAssets) declares() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.inlets) > 0 || len(a.outlets) > 0
}

// prepare gets the task ready to run, in Python's order: normalize what the run context did not,
// look up the asset of each inlet reference, then ask Airflow whether an asset is inactive. An
// outlet reference is not looked up here: it is resolved when the task first uses it.
//
// It returns an *inactiveAssetsError when Airflow reports an inactive asset, an error when an inlet
// reference points at no asset or a URI is not normalized, and the request's error when a request
// fails.
func (a *runAssets) prepare(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.normalizeDeclared(ctx); err != nil {
		return err
	}
	for _, inlet := range a.inlets {
		if !assetkey.IsRef(inlet) {
			continue
		}
		found, err := a.lookUp(ctx, inlet)
		if err != nil {
			return err
		}
		if found == nil {
			return fmt.Errorf("%s points at no asset", assetkey.Label(inlet))
		}
	}
	inactive, err := a.client.validateInletsAndOutlets(ctx)
	if err != nil {
		return err
	}
	if len(inactive) == 0 {
		return nil
	}
	profiles, err := profilesOf(inactive)
	if err != nil {
		return err
	}
	return &inactiveAssetsError{inactive: profiles}
}

// normalizeDeclared normalizes every concrete URI of the declared assets in one request, when the run
// context did not carry them. The caller holds the lock.
func (a *runAssets) normalizeDeclared(ctx context.Context) error {
	if a.normalized {
		return nil
	}
	var raw []string
	seen := map[string]bool{}
	for _, list := range [][]profile{a.inlets, a.outlets, a.scheduled} {
		for _, p := range list {
			if assetkey.KindOf(p) == assetkey.Concrete && !seen[p.URI] {
				seen[p.URI] = true
				raw = append(raw, p.URI)
			}
		}
	}
	if len(raw) > 0 {
		normalized, err := a.normalize(ctx, raw)
		if err != nil {
			return err
		}
		for uri, stored := range normalized {
			a.normalizedURIs[uri] = stored
		}
	}
	a.normalized = true
	for _, list := range [][]profile{a.inlets, a.outlets, a.scheduled} {
		for i, p := range list {
			if assetkey.KindOf(p) == assetkey.Concrete {
				list[i].URI = a.normalizedURIs[p.URI]
			}
		}
	}
	return nil
}

// normalize asks the supervisor for the URIs that Airflow stores for raw. The caller holds the lock.
func (a *runAssets) normalize(ctx context.Context, raw []string) (map[string]string, error) {
	reply, err := a.client.normalizeAssetURIs(ctx, raw)
	if err != nil {
		return nil, fmt.Errorf("normalizing the asset URIs: %s", supervisorMessage(err))
	}
	for _, uri := range raw {
		if _, ok := reply[uri]; !ok {
			return nil, fmt.Errorf("the supervisor did not normalize the asset URI %q", uri)
		}
	}
	return reply, nil
}

// lookUp returns the asset that ref points at, asked of the supervisor once per task instance, or nil
// when there is none. The caller holds the lock.
func (a *runAssets) lookUp(ctx context.Context, ref profile) (*foundAsset, error) {
	var key string
	switch assetkey.KindOf(ref) {
	case assetkey.NameRef:
		key = "name:" + ref.Name
	case assetkey.URIRef:
		key = "uri:" + ref.URI
	default:
		return nil, errors.New("internal error: " + assetkey.Label(ref) + " is not a reference")
	}
	if found, ok := a.lookups[key]; ok {
		return found, nil
	}
	var result *genmodels.AssetResult
	var err error
	if ref.Name != "" {
		result, err = a.client.getAssetByName(ctx, ref.Name)
	} else {
		result, err = a.client.getAssetByURI(ctx, ref.URI)
	}
	if err != nil {
		return nil, err
	}
	var found *foundAsset
	if result != nil {
		found = &foundAsset{name: result.Name, uri: result.URI, extra: extraOf(result.Extra)}
	}
	a.lookups[key] = found
	if found != nil {
		a.lookups["name:"+found.name] = found
		a.lookups["uri:"+found.uri] = found
	}
	return found, nil
}

func extraOf(extra *genmodels.Extra) map[string]any {
	out := map[string]any{}
	if extra == nil {
		return out
	}
	for key, value := range *extra {
		out[key] = value
	}
	return out
}
