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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/internal/contexttest"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

func doNothing(contexttest.Context) error { return nil }

// errorText returns the "error" attribute of the record that the run logged with msg.
func errorText(t *testing.T, recorder *logRecorder, msg string) string {
	t.Helper()
	for _, record := range recorder.records(t) {
		if record["msg"] == msg {
			text, _ := record["error"].(string)
			return text
		}
	}
	t.Fatalf("the run logged no %q", msg)
	return ""
}

var (
	ordersIn   = wireAsset("Asset", "orders", "s3://lake/orders")
	reportsOut = wireAsset("Asset", "reports", "s3://lake/reports")
	byName     = wireAsset("AssetNameRef", "orders", nil)
	byURI      = wireAsset("AssetUriRef", nil, "s3://lake/orders")
	anAlias    = wireAsset("AssetAlias", "exports", nil)
)

func TestAssetsStepValidatesTheAssetsOfTheRunContextOnce(t *testing.T) {
	supervisorReplies := replies{"ValidateInletsAndOutlets": body(noInactiveAssets())}
	for name, tc := range map[string]*genmodels.TaskAssets{
		"an inlet and an outlet": taskAssetsOf(
			[]genmodels.AssetProfile{ordersIn}, []genmodels.AssetProfile{reportsOut}, nil),
		"an outlet alone": taskAssetsOf(nil, []genmodels.AssetProfile{reportsOut}, nil),
		"an inlet alone":  taskAssetsOf([]genmodels.AssetProfile{ordersIn}, nil, nil),
	} {
		t.Run(name, func(t *testing.T) {
			result, recorder, supervisor := assetRun{
				fn: doNothing, assets: tc, replies: supervisorReplies,
			}.run(t)

			assert.IsType(t, genmodels.SucceedTask{}, result)
			// The run context carries the assets as Airflow stores them: nothing is normalized.
			assert.Equal(t, []string{"ValidateInletsAndOutlets"}, supervisor.types())
			assert.Equal(t, "550e8400-e29b-41d4-a716-446655440000", supervisor.sent()[0]["ti_id"])
			assert.Equal(
				t,
				[]string{"resolve", "construct", "assets", "execute"},
				recorder.steps(t),
			)
		})
	}
}

func TestAssetsStepIsSkippedForATaskWithNoInletAndNoOutlet(t *testing.T) {
	for name, tc := range map[string]*genmodels.TaskAssets{
		"no task_assets": nil,
		"empty lists":    taskAssetsOf(nil, nil, nil),
		// A Dag scheduled on an asset still has nothing to validate in its task.
		"only the schedule": taskAssetsOf(nil, nil, []genmodels.AssetProfile{ordersIn}),
	} {
		t.Run(name, func(t *testing.T) {
			result, recorder, supervisor := assetRun{fn: doNothing, assets: tc}.run(t)

			assert.IsType(t, genmodels.SucceedTask{}, result)
			assert.Empty(t, supervisor.types())
			assert.Equal(t, []string{"resolve", "construct", "execute"}, recorder.steps(t))
		})
	}
}

func TestAnInactiveAssetFailsTheTaskWithoutARetry(t *testing.T) {
	inactive := map[string]any{
		"type": "InactiveAssetsResult",
		"inactive_assets": []any{
			map[string]any{"type": "Asset", "name": "a", "uri": "b"},
			map[string]any{"type": "AssetNameRef", "name": "c"},
		},
	}
	for _, retry := range []bool{false, true} {
		result, recorder, supervisor := assetRun{
			fn:          doNothing,
			assets:      taskAssetsOf([]genmodels.AssetProfile{ordersIn}, nil, nil),
			shouldRetry: retry,
			replies:     replies{"ValidateInletsAndOutlets": body(inactive)},
		}.run(t)

		// Python raises an AirflowFailException, which no retry follows, whatever the task allows.
		requireFailed(t, result, false)
		assert.Equal(t, []string{"ValidateInletsAndOutlets"}, supervisor.types())
		assert.Equal(t,
			"Task has the following inactive assets in its inlets or outlets: "+
				"Asset(name='a', uri='b'), Asset(name='c', uri='c')",
			errorText(t, recorder, "Task failed"))
	}
}

func TestInactiveAssetsAreSpelledAsPythonSpellsThem(t *testing.T) {
	const head = "Task has the following inactive assets in its inlets or outlets: "
	for name, tc := range map[string]struct {
		inactive []profile
		want     string
	}{
		"an asset":            {[]profile{{Name: "a", URI: "b"}}, "Asset(name='a', uri='b')"},
		"a reference by name": {[]profile{{Name: "n"}}, "Asset(name='n', uri='n')"},
		"a reference by URI":  {[]profile{{URI: "s3://u"}}, "Asset(name='s3://u', uri='s3://u')"},
		"an alias":            {[]profile{{AliasName: "al"}}, "Asset(name='al', uri='al')"},
		"two":                 {[]profile{{Name: "a", URI: "b"}, {Name: "c", URI: "d"}}, "Asset(name='a', uri='b'), Asset(name='c', uri='d')"},
		"a single quote":      {[]profile{{Name: "it's", URI: "u"}}, `Asset(name="it's", uri='u')`},
		"both quotes":         {[]profile{{Name: `a'b"c`, URI: "u"}}, `Asset(name='a\'b"c', uri='u')`},
		"a backslash":         {[]profile{{Name: `a\b`, URI: "u"}}, `Asset(name='a\\b', uri='u')`},
		"control characters":  {[]profile{{Name: "a\n\r\t\x00\x7f", URI: "u"}}, `Asset(name='a\n\r\t\x00\x7f', uri='u')`},
		"a non-printing mark": {[]profile{{Name: "a" + string(rune(0x200b)) + string(rune(0xa0)) + string(rune(0x2028)), URI: "u"}}, "Asset(name='a" + `\u200b\xa0\u2028` + "', uri='u')"},
		"printable unicode":   {[]profile{{Name: "été", URI: "u"}}, "Asset(name='été', uri='u')"},
		"beyond the BMP":      {[]profile{{Name: "a" + string(rune(0xe0001)), URI: "u"}}, "Asset(name='a" + `\U000e0001` + "', uri='u')"},
		"an emoji":            {[]profile{{Name: "😀", URI: "u"}}, "Asset(name='😀', uri='u')"},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, head+tc.want, (&inactiveAssetsError{tc.inactive}).Error())
		})
	}
}

func TestAnInletReferenceIsLookedUpBeforeTheCheck(t *testing.T) {
	result, _, supervisor := assetRun{
		fn:     doNothing,
		assets: taskAssetsOf([]genmodels.AssetProfile{byName, byURI}, nil, nil),
		replies: replies{
			"GetAssetByName":           body(assetResult("orders", "s3://lake/orders", nil)),
			"GetAssetByUri":            body(assetResult("orders", "s3://lake/orders", nil)),
			"ValidateInletsAndOutlets": body(noInactiveAssets()),
		},
	}.run(t)

	assert.IsType(t, genmodels.SucceedTask{}, result)
	// The reference by URI is answered by the first lookup, which found that asset by its name.
	assert.Equal(t, []string{"GetAssetByName", "ValidateInletsAndOutlets"}, supervisor.types())
	assert.Equal(t, "orders", supervisor.sent()[0]["name"])
}

func TestAnInletReferenceByURIIsLookedUpByItsURI(t *testing.T) {
	_, _, supervisor := assetRun{
		fn:     doNothing,
		assets: taskAssetsOf([]genmodels.AssetProfile{byURI}, nil, nil),
		replies: replies{
			"GetAssetByUri":            body(assetResult("orders", "s3://lake/orders", nil)),
			"ValidateInletsAndOutlets": body(noInactiveAssets()),
		},
	}.run(t)

	assert.Equal(t, []string{"GetAssetByUri", "ValidateInletsAndOutlets"}, supervisor.types())
	assert.Equal(t, "s3://lake/orders", supervisor.sent()[0]["uri"])
}

func TestAnInletReferenceThatPointsAtNoAssetFailsTheTask(t *testing.T) {
	for name, tc := range map[string]struct {
		ref  genmodels.AssetProfile
		call string
		want string
	}{
		"by name": {byName, "GetAssetByName", `airflow.AssetRef{Name: "orders"} points at no asset`},
		"by URI":  {byURI, "GetAssetByUri", `airflow.AssetRef{URI: "s3://lake/orders"} points at no asset`},
	} {
		for _, retry := range []bool{false, true} {
			t.Run(name, func(t *testing.T) {
				result, recorder, supervisor := assetRun{
					fn:          doNothing,
					assets:      taskAssetsOf([]genmodels.AssetProfile{tc.ref}, nil, nil),
					shouldRetry: retry,
					replies:     replies{tc.call: refusal("ASSET_NOT_FOUND", nil)},
				}.run(t)

				// A reference that points at no asset is an error that follows the task's retries.
				requireFailed(t, result, retry)
				assert.Equal(t, []string{tc.call}, supervisor.types())
				if !retry {
					assert.Equal(t, tc.want, errorText(t, recorder, "Task failed"))
				}
			})
		}
	}
}

func TestAnOutletReferenceIsNotLookedUpBeforeTheTask(t *testing.T) {
	_, _, supervisor := assetRun{
		fn:      doNothing,
		assets:  taskAssetsOf(nil, []genmodels.AssetProfile{byName, byURI, anAlias}, nil),
		replies: replies{"ValidateInletsAndOutlets": body(noInactiveAssets())},
	}.run(t)

	assert.Equal(t, []string{"ValidateInletsAndOutlets"}, supervisor.types())
}

func TestErrorsOfTheAssetsStepFollowTheRetriesOfTheTask(t *testing.T) {
	inlets := []genmodels.AssetProfile{byName}
	for name, tc := range map[string]struct {
		replies replies
		want    string
	}{
		"a failed lookup": {
			replies{"GetAssetByName": refusal("GENERIC_ERROR", nil)},
			"GENERIC_ERROR",
		},
		"a failed check": {
			replies{
				"GetAssetByName":           body(assetResult("orders", "u", nil)),
				"ValidateInletsAndOutlets": refusal("API_SERVER_ERROR", map[string]any{"status_code": 500}),
			},
			"[API_SERVER_ERROR] map[status_code:500]",
		},
		"a reply of another type": {
			replies{
				"GetAssetByName":           body(assetResult("orders", "u", nil)),
				"ValidateInletsAndOutlets": body(map[string]any{"type": "OKResponse"}),
			},
			`ValidateInletsAndOutlets: unexpected response type "OKResponse"`,
		},
	} {
		for _, retry := range []bool{false, true} {
			t.Run(name, func(t *testing.T) {
				result, recorder, _ := assetRun{
					fn: doNothing, assets: taskAssetsOf(inlets, nil, nil),
					shouldRetry: retry, replies: tc.replies,
				}.run(t)

				requireFailed(t, result, retry)
				if !retry {
					assert.Equal(t, tc.want, errorText(t, recorder, "Task failed"))
				}
			})
		}
	}
}

func TestDeclaredAssetsAreNormalizedInOneRequestWhenTheRunContextHasNone(t *testing.T) {
	declared := &bundle.DeclaredAssets{
		Inlets:   []sdk.AssetKey{{Name: "orders", URI: "S3://lake/orders"}, {Name: "ref"}},
		Outlets:  []sdk.AssetKey{{Name: "reports", URI: "S3://lake/reports"}, {AliasName: "al"}},
		Schedule: []sdk.AssetKey{{Name: "orders", URI: "S3://lake/orders"}, {Name: "x", URI: "y"}},
	}
	result, _, supervisor := assetRun{
		fn: doNothing, declared: declared,
		replies: replies{
			"NormalizeAssetUris": body(normalizedURIs(map[string]any{
				"S3://lake/orders": "s3://lake/orders", "S3://lake/reports": "s3://lake/reports", "y": "y",
			})),
			"GetAssetByName":           body(assetResult("ref", "z", nil)),
			"ValidateInletsAndOutlets": body(noInactiveAssets()),
		},
	}.run(t)

	assert.IsType(t, genmodels.SucceedTask{}, result)
	assert.Equal(
		t,
		[]string{
			"NormalizeAssetUris",
			"GetAssetByName",
			"ValidateInletsAndOutlets",
		},
		supervisor.types(),
	)
	// Every distinct URI of the inlets, outlets and schedule, once, in the order they appear.
	assert.Equal(t,
		[]any{"S3://lake/orders", "S3://lake/reports", "y"}, supervisor.sent()[0]["uris"])
}

func TestAScheduleAloneSendsNothing(t *testing.T) {
	declared := &bundle.DeclaredAssets{Schedule: []sdk.AssetKey{{Name: "orders", URI: "S3://x"}}}
	result, _, supervisor := assetRun{fn: doNothing, declared: declared}.run(t)

	assert.IsType(t, genmodels.SucceedTask{}, result)
	assert.Empty(t, supervisor.types())
}

func TestATaskHandlerWithoutTaskAssetsHasNoAssets(t *testing.T) {
	// A task handler of a Python Dag has nothing declared in the bundle, and an Airflow that sends no
	// task_assets has nothing to tell.
	result, _, supervisor := assetRun{fn: doNothing}.run(t)

	assert.IsType(t, genmodels.SucceedTask{}, result)
	assert.Empty(t, supervisor.types())
}

func TestNormalizationFailuresFailTheTask(t *testing.T) {
	declared := &bundle.DeclaredAssets{Outlets: []sdk.AssetKey{{Name: "orders", URI: "bad uri"}}}
	for name, tc := range map[string]struct {
		reply func(map[string]any) (map[string]any, map[string]any)
		want  string
	}{
		"the supervisor refuses": {
			refusal("GENERIC_ERROR", map[string]any{"message": "Invalid URI: bad uri"}),
			"normalizing the asset URIs: Invalid URI: bad uri",
		},
		"the supervisor refuses without a message": {
			refusal("GENERIC_ERROR", nil),
			"normalizing the asset URIs: GENERIC_ERROR",
		},
		"the reply lacks the URI": {
			body(normalizedURIs(map[string]any{})),
			`the supervisor did not normalize the asset URI "bad uri"`,
		},
	} {
		for _, retry := range []bool{false, true} {
			t.Run(name, func(t *testing.T) {
				result, recorder, supervisor := assetRun{
					fn: doNothing, declared: declared, shouldRetry: retry,
					replies: replies{"NormalizeAssetUris": tc.reply},
				}.run(t)

				requireFailed(t, result, retry)
				assert.Equal(t, []string{"NormalizeAssetUris"}, supervisor.types())
				if !retry {
					assert.Equal(t, tc.want, errorText(t, recorder, "Task failed"))
				}
			})
		}
	}
}

func TestAnAssetOfTheRunContextThatTheSDKCannotReadFailsTheTaskWithoutARetry(t *testing.T) {
	for name, bad := range map[string]genmodels.AssetProfile{
		"an asset with neither field": wireAsset("Asset", nil, nil),
		"an empty name":               wireAsset("Asset", "", ""),
		"a reference with no name":    wireAsset("AssetNameRef", nil, "u"),
		"a reference with no URI":     wireAsset("AssetUriRef", "n", nil),
		"an alias with no name":       wireAsset("AssetAlias", nil, nil),
		"an unknown type":             wireAsset("Dataset", "n", "u"),
	} {
		t.Run(name, func(t *testing.T) {
			result, recorder, supervisor := assetRun{
				fn: doNothing, shouldRetry: true,
				assets: taskAssetsOf([]genmodels.AssetProfile{bad}, nil, nil),
			}.run(t)

			// The same run context arrives on every try.
			requireFailed(t, result, false)
			assert.Empty(t, supervisor.types())
			assert.Contains(t, errorText(t, recorder, "Task failed"),
				"Airflow sent the task an asset it cannot read: ")
		})
	}
	// The text names every field of the profile.
	_, recorder, _ := assetRun{
		fn: doNothing, assets: taskAssetsOf([]genmodels.AssetProfile{wireAsset("Asset", nil, nil)}, nil, nil),
	}.run(t)
	assert.Equal(
		t,
		`Airflow sent the task an asset it cannot read: {"name":null,"type":"Asset","uri":null}`,
		errorText(t, recorder, "Task failed"),
	)
}

func TestAnAssetWithOnlyANameOrOnlyAURIIsReadAsPythonReadsIt(t *testing.T) {
	for name, tc := range map[string]struct {
		wire genmodels.AssetProfile
		want sdk.AssetKey
	}{
		"only a name": {wireAsset("Asset", "n", nil), sdk.AssetKey{Name: "n", URI: "n"}},
		"only a URI":  {wireAsset("Asset", nil, "u"), sdk.AssetKey{Name: "u", URI: "u"}},
		"both":        {wireAsset("Asset", "n", "u"), sdk.AssetKey{Name: "n", URI: "u"}},
		"empty name":  {wireAsset("Asset", "", "u"), sdk.AssetKey{Name: "u", URI: "u"}},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := profileOf(tc.wire)

			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestAGateChecksItsAssetsBeforeItDecides(t *testing.T) {
	gate := bundle.NewFixedCountLoopGate()
	for name, tc := range map[string]struct {
		replies replies
		retry   bool
		want    any
	}{
		"active": {
			replies{"ValidateInletsAndOutlets": body(noInactiveAssets())}, false, genmodels.SucceedTask{},
		},
		"inactive, whatever the retries": {
			replies{"ValidateInletsAndOutlets": body(map[string]any{
				"type": "InactiveAssetsResult", "inactive_assets": []any{map[string]any{
					"type": "Asset", "name": "a", "uri": "b",
				}},
			})}, true, genmodels.TaskState{},
		},
		"a failed request follows the retries": {
			replies{"ValidateInletsAndOutlets": refusal("GENERIC_ERROR", nil)}, true, genmodels.RetryTask{},
		},
	} {
		t.Run(name, func(t *testing.T) {
			b := assetBundle{testBundle: testBundle{"test_dag": testDag{"task": gate}}}
			details := newStartupDetails("task")
			details.TIContext.Loop = loopAt(1, 3)
			details.TIContext.ShouldRetry = tc.retry
			details.TIContext.TaskAssets = taskAssetsOf(
				nil,
				[]genmodels.AssetProfile{reportsOut},
				nil,
			)
			supervisor := &lifecycleSupervisor{reply: tc.replies.answer}

			result := RunTask(
				context.Background(), b, details, supervisor.comm(t), discardLogger(),
			)

			assert.IsType(t, tc.want, result)
			assert.Equal(t, []string{"ValidateInletsAndOutlets"}, supervisor.types())
		})
	}
}

func TestATriggerTaskChecksItsAssetsBeforeItTriggers(t *testing.T) {
	triggerTestEnv(t, nil)
	run := func(reply replies, retry bool) (any, []string) {
		b := assetBundle{testBundle: testBundle{"test_dag": testDag{
			"task": &bundle.TriggerTask{Spec: bundle.TriggerSpec{DagID: "downstream"}},
		}}}
		details := newStartupDetails("task")
		details.TIContext.ShouldRetry = retry
		details.TIContext.TaskAssets = taskAssetsOf(nil, []genmodels.AssetProfile{reportsOut}, nil)
		supervisor := &lifecycleSupervisor{reply: reply.answer}
		result := RunTask(context.Background(), b, details, supervisor.comm(t), discardLogger())
		return result, supervisor.types()
	}

	result, types := run(replies{"ValidateInletsAndOutlets": body(noInactiveAssets())}, false)
	assert.IsType(t, genmodels.SucceedTask{}, result)
	assert.Equal(t, "ValidateInletsAndOutlets", types[0])
	assert.Contains(t, types, "TriggerDagRun")

	inactive := body(map[string]any{
		"type": "InactiveAssetsResult", "inactive_assets": []any{map[string]any{
			"type": "AssetAlias", "name": "x",
		}},
	})
	result, types = run(replies{"ValidateInletsAndOutlets": inactive}, true)
	assert.IsType(t, genmodels.TaskState{}, result)
	assert.Equal(t, []string{"ValidateInletsAndOutlets"}, types)
}

func TestAGateThatSucceedsReportsItsOutletsAndEventsWithItsDecision(t *testing.T) {
	for name, tc := range map[string]struct {
		loop *genmodels.LoopContext
		stop bool
	}{
		"continuing": {loopAt(2, 3), false},
		"stopping":   {loopAt(3, 3), true},
	} {
		t.Run(name, func(t *testing.T) {
			b := assetBundle{testBundle: testBundle{"test_dag": testDag{
				"task": bundle.NewFixedCountLoopGate(),
			}}}
			details := newStartupDetails("task")
			details.TIContext.Loop = tc.loop
			details.TIContext.TaskAssets = taskAssetsOf(
				nil,
				[]genmodels.AssetProfile{reportsOut},
				nil,
			)
			supervisor := &lifecycleSupervisor{reply: replies{
				"ValidateInletsAndOutlets": body(noInactiveAssets()),
			}.answer}

			result := RunTask(context.Background(), b, details, supervisor.comm(t), discardLogger())

			succeeded, ok := result.(genmodels.SucceedTask)
			require.True(t, ok, "%T", result)
			assert.Equal(t, &genmodels.LoopDecisionPayload{Stop: tc.stop}, succeeded.LoopDecision)
			assert.Equal(t, &genmodels.TaskOutlets{reportsOut}, succeeded.TaskOutlets)
			assert.Equal(t, &genmodels.OutletEvents{}, succeeded.OutletEvents)
		})
	}
}

func TestATriggerTaskReportsItsOutletsWhenItSucceeds(t *testing.T) {
	triggerTestEnv(t, nil)
	resumed := genmodels.NextKwargs{"event": []any{
		dagStateTriggerClasspath, map[string]any{"run_ids": []any{"r1"}, "r1": "success"},
	}}
	for name, adjust := range map[string]func(*genmodels.StartupDetails){
		"firing and forgetting": func(*genmodels.StartupDetails) {},
		"resuming after its wait": func(d *genmodels.StartupDetails) {
			d.TIContext.NextMethod = "execute_complete"
			d.TIContext.NextKwargs = &resumed
		},
	} {
		t.Run(name, func(t *testing.T) {
			b := assetBundle{testBundle: testBundle{"test_dag": testDag{
				"task": &bundle.TriggerTask{Spec: bundle.TriggerSpec{DagID: "downstream"}},
			}}}
			details := newStartupDetails("task")
			details.TIContext.TaskAssets = taskAssetsOf(
				nil,
				[]genmodels.AssetProfile{reportsOut},
				nil,
			)
			adjust(details)
			supervisor := &lifecycleSupervisor{reply: replies{
				"ValidateInletsAndOutlets": body(noInactiveAssets()),
			}.answer}

			result := RunTask(context.Background(), b, details, supervisor.comm(t), discardLogger())

			succeeded, ok := result.(genmodels.SucceedTask)
			require.True(t, ok, "%T", result)
			assert.Equal(t, &genmodels.TaskOutlets{reportsOut}, succeeded.TaskOutlets)
			assert.Equal(t, &genmodels.OutletEvents{}, succeeded.OutletEvents)
		})
	}
}
