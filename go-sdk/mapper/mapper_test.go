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

package mapper_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/internal/timetabledef"
	"github.com/apache/airflow/go-sdk/internal/timetabledef/snapshottest"
	"github.com/apache/airflow/go-sdk/mapper"
	"github.com/apache/airflow/go-sdk/python"
)

const base = "airflow.partition_mappers."

func form(m airflow.PartitionMapper) map[string]any { return m.PartitionMapperJSON() }

func errorOf(m airflow.PartitionMapper) string { return timetabledef.FirstError(form(m)) }

func typed(path string, kwargs map[string]any) map[string]any {
	return map[string]any{"__type": base + path, "__kwargs": kwargs}
}

func TestTheSimpleMappers(t *testing.T) {
	for name, tc := range map[string]struct {
		mapper airflow.PartitionMapper
		want   map[string]any
	}{
		"identity":                 {mapper.Identity(), typed("identity.IdentityMapper", map[string]any{})},
		"identity with a maximum":  {mapper.Identity(mapper.Options{MaxDownstreamKeys: 3}), typed("identity.IdentityMapper", map[string]any{"max_downstream_keys": int64(3)})},
		"a maximum of 1":           {mapper.Identity(mapper.Options{MaxDownstreamKeys: 1}), typed("identity.IdentityMapper", map[string]any{"max_downstream_keys": int64(1)})},
		"a maximum of 0 is unset":  {mapper.Identity(mapper.Options{}), typed("identity.IdentityMapper", map[string]any{})},
		"fixed key":                {mapper.FixedKey("all"), typed("fixed_key.FixedKeyMapper", map[string]any{"downstream_key": "all"})},
		"fixed key with a maximum": {mapper.FixedKey("all", mapper.Options{MaxDownstreamKeys: 2}), typed("fixed_key.FixedKeyMapper", map[string]any{"downstream_key": "all", "max_downstream_keys": int64(2)})},
		"allowed key":              {mapper.AllowedKey([]string{"eu", "us", "eu"}), typed("allowed_key.AllowedKeyMapper", map[string]any{"allowed_keys": []any{"eu", "us", "eu"}})},
		"allowed key of none":      {mapper.AllowedKey(nil), typed("allowed_key.AllowedKeyMapper", map[string]any{"allowed_keys": []any{}})},
	} {
		t.Run(name, func(t *testing.T) { assert.Equal(t, tc.want, form(tc.mapper)) })
	}
}

func TestTemporalMappers(t *testing.T) {
	for class, build := range map[string]func(...mapper.TemporalOptions) airflow.PartitionMapper{
		"StartOfHour": mapper.StartOfHour, "StartOfDay": mapper.StartOfDay, "StartOfWeek": mapper.StartOfWeek,
		"StartOfMonth": mapper.StartOfMonth, "StartOfQuarter": mapper.StartOfQuarter, "StartOfYear": mapper.StartOfYear,
	} {
		path := "temporal." + class + "Mapper"
		assert.Equal(t, typed(path, map[string]any{}), form(build()), class)
		assert.Equal(t, typed(path, map[string]any{}), form(build(mapper.TemporalOptions{})), class)
		assert.Equal(t, typed(path, map[string]any{
			"timezone": "Europe/Amsterdam", "input_format": "%Y%m%d", "output_format": "%Y-%m",
			"max_downstream_keys": int64(5),
		}), form(build(mapper.TemporalOptions{
			Options: mapper.Options{MaxDownstreamKeys: 5}, Timezone: "Europe/Amsterdam",
			InputFormat: "%Y%m%d", OutputFormat: "%Y-%m",
		})), class)
		assert.Equal(
			t,
			typed(path, map[string]any{"timezone": "Mars/Olympus"}),
			form(
				build(mapper.TemporalOptions{Timezone: "Mars/Olympus"}),
			),
			"%s sends a timezone as typed",
			class,
		)
		assert.Equal(t, "mapper."+class+": Timezone cannot be empty",
			errorOf(build(mapper.TemporalOptions{Timezone: " "})), class)
		assert.Equal(
			t,
			"mapper."+class+": MaxDownstreamKeys must be positive, not -1",
			errorOf(
				build(mapper.TemporalOptions{Options: mapper.Options{MaxDownstreamKeys: -1}}),
			),
			class,
		)
	}
}

func TestChainAndProduct(t *testing.T) {
	two := []airflow.PartitionMapper{mapper.StartOfHour(), mapper.FixedKey("all")}
	twoForms := []any{form(two[0]), form(two[1])}

	assert.Equal(
		t,
		typed("chain.ChainMapper", map[string]any{"mappers": twoForms}),
		form(mapper.Chain(two)),
	)
	assert.Equal(
		t,
		typed(
			"chain.ChainMapper",
			map[string]any{"mappers": twoForms, "max_downstream_keys": int64(10)},
		),
		form(mapper.Chain(two, mapper.Options{MaxDownstreamKeys: 10})),
	)
	assert.Equal(
		t,
		typed("product.ProductMapper", map[string]any{"mappers": twoForms}),
		form(mapper.Product(two)),
	)
	assert.Equal(t, typed("product.ProductMapper", map[string]any{
		"mappers": twoForms, "delimiter": "/", "max_downstream_keys": int64(4),
	}), form(mapper.Product(two, mapper.ProductOptions{Delimiter: "/", Options: mapper.Options{MaxDownstreamKeys: 4}})))

	three := append(two, mapper.Identity())
	assert.Equal(
		t,
		3,
		len(form(mapper.Chain(three))["__kwargs"].(map[string]any)["mappers"].([]any)),
	)
	nested := mapper.Chain([]airflow.PartitionMapper{mapper.Chain(two), mapper.Identity()})
	assert.Empty(t, errorOf(nested))

	var typedNil *timetabledef.Mapper
	for n, mappers := range map[int][]airflow.PartitionMapper{0: nil, 1: two[:1]} {
		want := fmt.Sprintf("mapper.Chain: needs two or more mappers, not %d", n)
		assert.Equal(t, want, errorOf(mapper.Chain(mappers)))
		assert.Equal(
			t,
			fmt.Sprintf("mapper.Product: needs two or more mappers, not %d", n),
			errorOf(mapper.Product(mappers)),
		)
	}
	assert.Equal(t, "mapper.Chain: mappers[1]: the partition mapper is nil",
		errorOf(mapper.Chain([]airflow.PartitionMapper{mapper.Identity(), nil})))
	assert.Equal(t, "mapper.Product: mappers[0]: the partition mapper is nil",
		errorOf(mapper.Product([]airflow.PartitionMapper{typedNil, mapper.Identity()})))
	assert.Equal(t, "mapper.Chain: MaxDownstreamKeys must be positive, not -2",
		errorOf(mapper.Chain(two, mapper.Options{MaxDownstreamKeys: -2})))
	assert.Equal(
		t,
		"mapper.Product: MaxDownstreamKeys must be positive, not -2",
		errorOf(
			mapper.Product(
				two,
				mapper.ProductOptions{Options: mapper.Options{MaxDownstreamKeys: -2}},
			),
		),
	)
}

func TestSimpleMapperErrors(t *testing.T) {
	assert.Equal(t, "mapper.FixedKey: downstreamKey cannot be empty", errorOf(mapper.FixedKey("")))
	assert.Equal(t, "mapper.FixedKey: MaxDownstreamKeys must be positive, not -1",
		errorOf(mapper.FixedKey("a", mapper.Options{MaxDownstreamKeys: -1})))
	assert.Equal(t, "mapper.Identity: MaxDownstreamKeys must be positive, not -1",
		errorOf(mapper.Identity(mapper.Options{MaxDownstreamKeys: -1})))
	assert.Equal(t, "mapper.AllowedKey: MaxDownstreamKeys must be positive, not -9",
		errorOf(mapper.AllowedKey([]string{"a"}, mapper.Options{MaxDownstreamKeys: -9})))
}

func TestWindowsAndWaitPolicies(t *testing.T) {
	up := mapper.StartOfDay()
	for class, window := range map[string]func(...mapper.WindowOptions) mapper.Window{
		"HourWindow": mapper.HourWindow, "DayWindow": mapper.DayWindow, "WeekWindow": mapper.WeekWindow,
		"MonthWindow": mapper.MonthWindow, "QuarterWindow": mapper.QuarterWindow, "YearWindow": mapper.YearWindow,
	} {
		forward := form(mapper.Rollup(mapper.RollupSpec{Upstream: up, Window: window()}))
		backward := form(mapper.Rollup(mapper.RollupSpec{
			Upstream: up, Window: window(mapper.WindowOptions{Direction: mapper.Backward}),
		}))
		assert.Equal(t, typed("window."+class, map[string]any{}),
			forward["__kwargs"].(map[string]any)["window"], class)
		assert.Equal(t, typed("window."+class, map[string]any{"direction": "backward"}),
			backward["__kwargs"].(map[string]any)["window"], class)
		assert.Equal(t, typed("window."+class, map[string]any{}),
			form(mapper.Rollup(mapper.RollupSpec{
				Upstream: up, Window: window(mapper.WindowOptions{Direction: mapper.Forward}),
			}))["__kwargs"].(map[string]any)["window"], "%s: an explicit Forward is Python's default, which is not written", class)
	}

	segments := form(mapper.Rollup(mapper.RollupSpec{
		Upstream: mapper.FixedKey("all"), Window: mapper.SegmentWindow([]string{"eu", "us", "eu"}),
		WaitPolicy: mapper.WaitForAll(),
	}))["__kwargs"].(map[string]any)
	assert.Equal(
		t,
		typed("window.SegmentWindow", map[string]any{"segments": []any{"eu", "us", "eu"}}),
		segments["window"],
	)
	assert.Equal(t, typed("wait_policy.WaitForAll", map[string]any{}), segments["wait_policy"])

	count := func(n int) any {
		return form(mapper.Rollup(mapper.RollupSpec{
			Upstream: up, Window: mapper.DayWindow(), WaitPolicy: mapper.MinimumCount(n),
		}))["__kwargs"].(map[string]any)["wait_policy"]
	}
	for _, n := range []int{20, 1, -2} {
		assert.Equal(
			t,
			typed("wait_policy.MinimumCount", map[string]any{"n": int64(n)}),
			count(n),
			n,
		)
	}
}

func TestWindowAndPolicyErrors(t *testing.T) {
	rollup := func(window mapper.Window, policy mapper.WaitPolicy) airflow.PartitionMapper {
		return mapper.Rollup(
			mapper.RollupSpec{Upstream: mapper.FixedKey("a"), Window: window, WaitPolicy: policy},
		)
	}
	assert.Equal(t, "mapper.SegmentWindow: segments needs at least one segment",
		errorOf(rollup(mapper.SegmentWindow(nil), nil)))
	assert.Equal(t, "mapper.SegmentWindow: segment 2 cannot be empty",
		errorOf(rollup(mapper.SegmentWindow([]string{"a", ""}), nil)))
	assert.Equal(
		t,
		"mapper.MinimumCount: n cannot be 0, which is degenerate; use WaitForAll() to wait for every key",
		errorOf(rollup(mapper.SegmentWindow([]string{"a"}), mapper.MinimumCount(0))),
	)
}

// readsKinds is the result of building Python's RollupMapper over every upstream mapper and window:
// O is accepted and x is a TypeError, in the order Hour, Day, Week, Month, Quarter, Year, Segment.
var readsKinds = map[string]string{
	"Identity": "xxxxxxO", "FixedKey": "xxxxxxO", "AllowedKey": "xxxxxxO",
	"StartOfHour": "OOOOOOx", "StartOfDay": "OOOOOOx", "StartOfWeek": "OOOOOOx",
	"StartOfMonth": "OOOOOOx", "StartOfQuarter": "OOOOOOx", "StartOfYear": "OOOOOOx",
	"Chain": "xxxxxxO", "ChainOfDates": "xxxxxxO", "Product": "xxxxxxO", "Rollup": "xxxxxxO", "FanOut": "xxxxxxO",
}

func upstreams() map[string]airflow.PartitionMapper {
	return map[string]airflow.PartitionMapper{
		"Identity": mapper.Identity(), "FixedKey": mapper.FixedKey("k"), "AllowedKey": mapper.AllowedKey([]string{"a"}),
		"StartOfHour": mapper.StartOfHour(), "StartOfDay": mapper.StartOfDay(), "StartOfWeek": mapper.StartOfWeek(),
		"StartOfMonth": mapper.StartOfMonth(), "StartOfQuarter": mapper.StartOfQuarter(), "StartOfYear": mapper.StartOfYear(),
		"Chain": mapper.Chain(
			[]airflow.PartitionMapper{mapper.Identity(), mapper.FixedKey("k")},
		),
		"ChainOfDates": mapper.Chain(
			[]airflow.PartitionMapper{mapper.StartOfDay(), mapper.StartOfHour()},
		),
		"Product": mapper.Product(
			[]airflow.PartitionMapper{mapper.Identity(), mapper.FixedKey("k")},
		),
		"Rollup": mapper.Rollup(
			mapper.RollupSpec{Upstream: mapper.StartOfHour(), Window: mapper.DayWindow()},
		),
		"FanOut": mapper.FanOut(
			mapper.FanOutSpec{Upstream: mapper.StartOfDay(), Window: mapper.DayWindow()},
		),
	}
}

func TestRollupPairsAWindowWithAnUpstreamThatReadsTheSameKind(t *testing.T) {
	windows := []struct {
		name  string
		build mapper.Window
	}{
		{"HourWindow", mapper.HourWindow()},
		{"DayWindow", mapper.DayWindow()},
		{"WeekWindow", mapper.WeekWindow()},
		{"MonthWindow", mapper.MonthWindow()},
		{"QuarterWindow", mapper.QuarterWindow()},
		{"YearWindow", mapper.YearWindow()},
		{"SegmentWindow", mapper.SegmentWindow([]string{"a"})},
	}
	for name, upstream := range upstreams() {
		for i, window := range windows {
			message := errorOf(
				mapper.Rollup(mapper.RollupSpec{Upstream: upstream, Window: window.build}),
			)
			if readsKinds[name][i] == 'O' {
				assert.Empty(t, message, "%s with %s", name, window.name)
				continue
			}
			windowKind, upstreamKind := "dates", "text"
			if window.name == "SegmentWindow" {
				windowKind, upstreamKind = "text", "dates"
			}
			assert.Equal(
				t,
				fmt.Sprintf(
					"mapper.Rollup: Window %s reads %s but Upstream %s reads %s; pair them",
					window.name,
					windowKind,
					strings.TrimSuffix(name, "OfDates"), // both chains are a Chain to the author
					upstreamKind,
				),
				message,
				"%s with %s",
				name,
				window.name,
			)
		}
	}
}

func TestRollupLeavesAPluginMapperToAirflow(t *testing.T) {
	for name, plugin := range map[string]airflow.PartitionMapper{
		"a python reference": python.PartitionMapperRef("my_plugin.mappers.FiscalQuarter", nil),
		"a foreign mapper": foreignMapper{
			map[string]any{"__type": "my_plugin.A", "__kwargs": map[string]any{}},
		},
	} {
		for _, window := range []mapper.Window{mapper.DayWindow(), mapper.SegmentWindow([]string{"a"})} {
			assert.Empty(
				t,
				errorOf(mapper.Rollup(mapper.RollupSpec{Upstream: plugin, Window: window})),
				name,
			)
		}
	}
}

func TestFanOutChecksNothingAboutThePairingAndNeedsADownstreamForTwoWindows(t *testing.T) {
	for name, upstream := range upstreams() {
		assert.Empty(t, errorOf(mapper.FanOut(mapper.FanOutSpec{
			Upstream: upstream, Window: mapper.DayWindow(),
		})), name, "Python checks nothing when a fan-out is built")
	}
	for _, window := range []mapper.Window{mapper.HourWindow(), mapper.SegmentWindow([]string{"a"})} {
		message := errorOf(
			mapper.FanOut(mapper.FanOutSpec{Upstream: mapper.StartOfHour(), Window: window}),
		)
		assert.Contains(t, message, "mapper.FanOut: Downstream is required for ")
		assert.Empty(t, errorOf(mapper.FanOut(mapper.FanOutSpec{
			Upstream: mapper.StartOfHour(), Window: window, Downstream: mapper.Identity(),
		})))
	}
	assert.Equal(
		t,
		"mapper.FanOut: Downstream is required for HourWindow",
		errorOf(
			mapper.FanOut(
				mapper.FanOutSpec{Upstream: mapper.StartOfHour(), Window: mapper.HourWindow()},
			),
		),
	)
	assert.Equal(
		t,
		"mapper.FanOut: Downstream is required for SegmentWindow",
		errorOf(
			mapper.FanOut(
				mapper.FanOutSpec{
					Upstream: mapper.Identity(),
					Window:   mapper.SegmentWindow([]string{"a"}),
				},
			),
		),
	)
}

func TestFanOutAndRollupForms(t *testing.T) {
	assert.Equal(t, typed("temporal.FanOutMapper", map[string]any{
		"upstream_mapper":     form(mapper.StartOfWeek()),
		"window":              typed("window.WeekWindow", map[string]any{"direction": "backward"}),
		"downstream_mapper":   form(mapper.Identity()),
		"max_downstream_keys": int64(7),
	}), form(mapper.FanOut(mapper.FanOutSpec{
		Options: mapper.Options{MaxDownstreamKeys: 7}, Upstream: mapper.StartOfWeek(),
		Window:     mapper.WeekWindow(mapper.WindowOptions{Direction: mapper.Backward}),
		Downstream: mapper.Identity(),
	})))
	assert.Equal(t, typed("base.RollupMapper", map[string]any{
		"upstream_mapper":     form(mapper.StartOfMonth()),
		"window":              typed("window.MonthWindow", map[string]any{}),
		"wait_policy":         typed("wait_policy.MinimumCount", map[string]any{"n": int64(-2)}),
		"max_downstream_keys": int64(2),
	}), form(mapper.Rollup(mapper.RollupSpec{
		Options: mapper.Options{MaxDownstreamKeys: 2}, Upstream: mapper.StartOfMonth(),
		Window: mapper.MonthWindow(), WaitPolicy: mapper.MinimumCount(-2),
	})))
}

func TestRollupAndFanOutRefuseWhatIsMissing(t *testing.T) {
	assert.Equal(t, "mapper.Rollup: Upstream: the partition mapper is nil",
		errorOf(mapper.Rollup(mapper.RollupSpec{Window: mapper.DayWindow()})))
	assert.Equal(t, "mapper.Rollup: Window is required, built with a function of package mapper",
		errorOf(mapper.Rollup(mapper.RollupSpec{Upstream: mapper.StartOfDay()})))
	assert.Equal(t, "mapper.FanOut: Upstream: the partition mapper is nil",
		errorOf(mapper.FanOut(mapper.FanOutSpec{Window: mapper.DayWindow()})))
	assert.Equal(t, "mapper.FanOut: Window is required, built with a function of package mapper",
		errorOf(mapper.FanOut(mapper.FanOutSpec{Upstream: mapper.StartOfDay()})))
	assert.Equal(t, "mapper.Rollup: MaxDownstreamKeys must be positive, not -3",
		errorOf(mapper.Rollup(mapper.RollupSpec{
			Options: mapper.Options{
				MaxDownstreamKeys: -3,
			}, Upstream: mapper.StartOfDay(), Window: mapper.DayWindow(),
		})))
	assert.Equal(t, "mapper.FanOut: MaxDownstreamKeys must be positive, not -3",
		errorOf(mapper.FanOut(mapper.FanOutSpec{
			Options: mapper.Options{
				MaxDownstreamKeys: -3,
			}, Upstream: mapper.StartOfDay(), Window: mapper.DayWindow(),
		})))
}

type foreignMapper struct{ form map[string]any }

func (f foreignMapper) PartitionMapperJSON() map[string]any { return f.form }

func TestAMapperFromAnotherPackageIsCheckedForItsShape(t *testing.T) {
	ok := foreignMapper{map[string]any{"__type": "a.B", "__kwargs": map[string]any{"x": 1}}}
	got := form(mapper.Chain([]airflow.PartitionMapper{ok, mapper.Identity()}))["__kwargs"].(map[string]any)["mappers"]
	assert.Equal(
		t,
		map[string]any{"__type": "a.B", "__kwargs": map[string]any{"x": int64(1)}},
		got.([]any)[0],
	)

	assert.Equal(
		t,
		`mapper.Chain: mappers[0]: mapper_test.foreignMapper returned a form that is not {"__type", "__kwargs"}; `+
			"build it with the mapper or python package",
		errorOf(
			mapper.Chain(
				[]airflow.PartitionMapper{
					foreignMapper{map[string]any{"__type": "a.B"}},
					mapper.Identity(),
				},
			),
		),
	)
	assert.Equal(
		t,
		`mapper.Chain: mappers[0]: mapper_test.foreignMapper: form["__kwargs"]["c"] holds chan int, which JSON cannot hold`+
			"; use a string, a number, a bool, nil, a slice or a map with string keys",
		errorOf(mapper.Chain([]airflow.PartitionMapper{
			foreignMapper{
				map[string]any{"__type": "a.B", "__kwargs": map[string]any{"c": make(chan int)}},
			}, mapper.Identity(),
		})),
	)
}

// builtMappers use every option of every mapper, window and wait policy.
var builtMappers = func() []airflow.PartitionMapper {
	one := mapper.Options{MaxDownstreamKeys: 1}
	every := mapper.TemporalOptions{
		Timezone: "UTC", InputFormat: "x", OutputFormat: "y", Options: one,
	}
	backward := mapper.WindowOptions{Direction: mapper.Backward}
	up, win := mapper.StartOfHour(), mapper.DayWindow(backward)
	two := []airflow.PartitionMapper{mapper.Identity(), mapper.FixedKey("k")}
	return []airflow.PartitionMapper{
		mapper.Identity(one), mapper.FixedKey("k", one), mapper.AllowedKey([]string{"a"}, one),
		mapper.StartOfHour(every), mapper.StartOfDay(every), mapper.StartOfWeek(every),
		mapper.StartOfMonth(every), mapper.StartOfQuarter(every), mapper.StartOfYear(every),
		mapper.Chain(two, one),
		mapper.Product(two, mapper.ProductOptions{Delimiter: "/", Options: one}),
		mapper.Rollup(mapper.RollupSpec{
			Upstream: up, Window: win, WaitPolicy: mapper.MinimumCount(3), Options: one,
		}),
		mapper.Rollup(mapper.RollupSpec{
			Upstream: mapper.Identity(), Window: mapper.SegmentWindow([]string{"a"}),
			WaitPolicy: mapper.WaitForAll(),
		}),
		mapper.FanOut(mapper.FanOutSpec{
			Upstream: up, Window: mapper.HourWindow(backward), Downstream: mapper.Identity(), Options: one,
		}),
		mapper.FanOut(mapper.FanOutSpec{
			Upstream: up, Window: mapper.WeekWindow(backward), Downstream: mapper.Identity(),
		}),
		mapper.FanOut(mapper.FanOutSpec{Upstream: up, Window: mapper.MonthWindow(backward)}),
		mapper.FanOut(mapper.FanOutSpec{Upstream: up, Window: mapper.QuarterWindow(backward)}),
		mapper.FanOut(mapper.FanOutSpec{Upstream: up, Window: mapper.YearWindow(backward)}),
	}
}()

func TestEveryMapperOnlyUsesParametersThatAirflowReads(t *testing.T) {
	snapshot := snapshottest.Load(t)
	for _, m := range builtMappers {
		snapshottest.RequireKnownParameters(t, snapshot, form(m))
	}
}

func TestEveryParameterOfABuiltMapperClassIsSent(t *testing.T) {
	var forms []any
	for _, m := range builtMappers {
		forms = append(forms, form(m))
	}
	snapshottest.RequireEveryParameterSent(
		t, snapshottest.Load(t), "airflow.partition_mappers.", nil, forms...,
	)
}

func TestInvalidUTF8IsRefusedNamingTheField(t *testing.T) {
	bad := "\xff"
	for name, tc := range map[string]struct {
		mapper airflow.PartitionMapper
		want   string
	}{
		"FixedKey downstreamKey": {
			mapper.FixedKey(bad), "mapper.FixedKey: downstreamKey is not valid UTF-8",
		},
		"AllowedKey allowedKeys": {
			mapper.AllowedKey([]string{"eu", bad}), "mapper.AllowedKey: allowedKeys[1] is not valid UTF-8",
		},
		"a Timezone": {
			mapper.StartOfDay(mapper.TemporalOptions{Timezone: bad}),
			"mapper.StartOfDay: Timezone is not valid UTF-8",
		},
		"an InputFormat": {
			mapper.StartOfDay(mapper.TemporalOptions{InputFormat: bad}),
			"mapper.StartOfDay: InputFormat is not valid UTF-8",
		},
		"an OutputFormat": {
			mapper.StartOfDay(mapper.TemporalOptions{OutputFormat: bad}),
			"mapper.StartOfDay: OutputFormat is not valid UTF-8",
		},
		"a Product Delimiter": {
			mapper.Product(
				[]airflow.PartitionMapper{mapper.Identity(), mapper.Identity()},
				mapper.ProductOptions{Delimiter: bad},
			),
			"mapper.Product: Delimiter is not valid UTF-8",
		},
		"a SegmentWindow segment": {
			mapper.FanOut(mapper.FanOutSpec{
				Upstream:   mapper.Identity(),
				Window:     mapper.SegmentWindow([]string{"eu", bad}),
				Downstream: mapper.Identity(),
			}),
			"mapper.SegmentWindow: segment 2 is not valid UTF-8",
		},
	} {
		t.Run(name, func(t *testing.T) { assert.Equal(t, tc.want, errorOf(tc.mapper)) })
	}
}

func TestAWindowRefusesADirectionThatIsNeitherForwardNorBackward(t *testing.T) {
	for _, direction := range []mapper.Direction{5, -1} {
		window := mapper.DayWindow(mapper.WindowOptions{Direction: direction})
		fanOut := mapper.FanOut(mapper.FanOutSpec{Upstream: mapper.StartOfDay(), Window: window})

		assert.Equal(
			t,
			fmt.Sprintf(
				"mapper.DayWindow: Direction %d is neither mapper.Forward nor mapper.Backward",
				direction,
			),
			errorOf(fanOut),
		)
	}
	for _, direction := range []mapper.Direction{mapper.Forward, mapper.Backward} {
		window := mapper.DayWindow(mapper.WindowOptions{Direction: direction})
		assert.Empty(
			t,
			errorOf(
				mapper.FanOut(mapper.FanOutSpec{Upstream: mapper.StartOfDay(), Window: window}),
			),
		)
	}
}
