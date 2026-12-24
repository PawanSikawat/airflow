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
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/mapper"
	"github.com/apache/airflow/go-sdk/schedule"
)

// conformanceCall is a `type:` node of test_dags.yaml: the class of Python's airflow.sdk that a
// timetable or a partition mapper is built with, and its positional and keyword arguments.
type conformanceCall struct {
	class  string
	args   []*yaml.Node
	kwargs map[string]*yaml.Node
	label  string
}

func readConformanceCall(t *testing.T, node *yaml.Node, label string) conformanceCall {
	t.Helper()
	require.Equal(t, yaml.MappingNode, node.Kind, "%s: not a mapping", label)
	call := conformanceCall{kwargs: map[string]*yaml.Node{}, label: label}
	for i := 0; i < len(node.Content); i += 2 {
		key, value := node.Content[i].Value, node.Content[i+1]
		switch key {
		case "type":
			call.class = value.Value
		case "args":
			call.args = value.Content
		case "kwargs":
			for j := 0; j < len(value.Content); j += 2 {
				call.kwargs[value.Content[j].Value] = value.Content[j+1]
			}
		default:
			require.Failf(t, "unknown key", "%s: %q is not type, args or kwargs", label, key)
		}
	}
	require.NotEmpty(t, call.class, "%s: no type", label)
	return call
}

// kwarg removes and returns the keyword argument, or nil when it is not given.
func (c conformanceCall) kwarg(name string) *yaml.Node {
	node := c.kwargs[name]
	delete(c.kwargs, name)
	return node
}

// done fails when the call has a keyword the interpreter did not read, so that a new key of
// test_dags.yaml is never ignored quietly.
func (c conformanceCall) done(t *testing.T) {
	t.Helper()
	for name := range c.kwargs {
		require.Failf(t, "unread keyword", "%s: %s is not a keyword the Go SDK sets", c.label, name)
	}
}

func conformanceString(t *testing.T, node *yaml.Node, label string) string {
	t.Helper()
	require.NotNil(t, node, label)
	var value string
	require.NoError(t, node.Decode(&value), label)
	return value
}

// conformanceDuration reads a number of seconds tagged !timedelta.
func conformanceDuration(t *testing.T, node *yaml.Node, label string) time.Duration {
	t.Helper()
	require.Equal(t, "!timedelta", node.Tag, "%s: not a !timedelta", label)
	seconds, err := strconv.ParseFloat(node.Value, 64)
	require.NoError(t, err, label)
	return time.Duration(seconds * float64(time.Second))
}

func conformanceTime(t *testing.T, node *yaml.Node, label string) time.Time {
	t.Helper()
	require.Equal(t, "!datetime", node.Tag, "%s: not a !datetime", label)
	moment, err := time.Parse(time.RFC3339, node.Value)
	require.NoError(t, err, label)
	return moment
}

// conformanceRunImmediately reads run_immediately, which is a bool or a !timedelta.
func conformanceRunImmediately(
	t *testing.T, node *yaml.Node, label string,
) schedule.RunImmediately {
	t.Helper()
	switch {
	case node == nil:
		return schedule.RunImmediately{}
	case node.Tag == "!timedelta":
		return schedule.RunImmediately{Within: conformanceDuration(t, node, label)}
	}
	var always bool
	require.NoError(t, node.Decode(&always), label)
	return schedule.RunImmediately{Always: always}
}

// conformanceTimetable builds the timetable that a `schedule` node of test_dags.yaml describes.
func conformanceTimetable(
	t *testing.T, node *yaml.Node, assets map[string]airflow.AssetLike, label string,
) airflow.Timetable {
	t.Helper()
	if len(node.Content) == 2 && node.Content[0].Value == "assets" {
		// A schedule of {assets: <condition>} runs on the condition alone.
		return schedule.Asset(conformanceCondition(t, node.Content[1], assets, label+": schedule"))
	}
	call := readConformanceCall(t, node, label+": schedule")
	var timetable airflow.Timetable
	switch call.class {
	case "CronTriggerTimetable":
		timetable = schedule.Cron(
			conformanceString(t, call.args[0], call.label),
			conformanceString(t, call.kwarg("timezone"), call.label+": timezone"),
			schedule.CronOptions{
				Interval: conformanceOptionalDuration(t, call.kwarg("interval"), call.label),
				RunImmediately: conformanceRunImmediately(
					t,
					call.kwarg("run_immediately"),
					call.label,
				),
			})
	case "CronDataIntervalTimetable":
		timetable = schedule.CronDataInterval(
			conformanceString(t, call.args[0], call.label),
			conformanceString(t, call.kwarg("timezone"), call.label+": timezone"))
	case "MultipleCronTriggerTimetable":
		expressions := make([]string, len(call.args))
		for i, arg := range call.args {
			expressions[i] = conformanceString(t, arg, call.label)
		}
		timetable = schedule.MultipleCron(
			expressions, conformanceString(t, call.kwarg("timezone"), call.label+": timezone"),
			schedule.CronOptions{
				Interval: conformanceOptionalDuration(t, call.kwarg("interval"), call.label),
				RunImmediately: conformanceRunImmediately(
					t,
					call.kwarg("run_immediately"),
					call.label,
				),
			})
	case "CronPartitionTimetable":
		options := schedule.CronPartitionOptions{
			RunImmediately: conformanceRunImmediately(t, call.kwarg("run_immediately"), call.label),
		}
		if offset := call.kwarg("run_offset"); offset != nil {
			var value int
			require.NoError(t, offset.Decode(&value), call.label)
			options.RunOffset = &value
		}
		if format := call.kwarg("key_format"); format != nil {
			options.KeyFormat = conformanceString(t, format, call.label)
		}
		timetable = schedule.CronPartition(
			conformanceString(t, call.args[0], call.label),
			conformanceString(t, call.kwarg("timezone"), call.label+": timezone"), options)
	case "DeltaTriggerTimetable":
		timetable = schedule.Delta(
			conformanceDuration(t, call.args[0], call.label),
			schedule.DeltaOptions{
				Interval: conformanceOptionalDuration(t, call.kwarg("interval"), call.label),
			})
	case "DeltaDataIntervalTimetable":
		timetable = schedule.DeltaDataInterval(conformanceDuration(t, call.args[0], call.label))
	case "EventsTimetable":
		dates := make([]time.Time, len(call.args[0].Content))
		for i, date := range call.args[0].Content {
			dates[i] = conformanceTime(t, date, call.label)
		}
		options := schedule.EventsOptions{}
		if restrict := call.kwarg("restrict_to_events"); restrict != nil {
			require.NoError(t, restrict.Decode(&options.RestrictToEvents), call.label)
		}
		if description := call.kwarg("description"); description != nil {
			options.Description = conformanceString(t, description, call.label)
		}
		timetable = schedule.Events(dates, options)
	case "AssetTriggeredTimetable":
		timetable = schedule.Asset(
			conformanceAssetsKwarg(t, call, assets), schedule.AssetOptions{
				BatchAssetEvents: conformanceOptionalBool(
					t,
					call.kwarg("batch_asset_events"),
					call.label,
				),
			})
	case "AssetOrTimeSchedule":
		timetable = schedule.AssetOrTime(
			conformanceAssetsKwarg(t, call, assets),
			conformanceTimetable(t, call.kwarg("timetable"), assets, call.label),
			schedule.AssetOptions{
				BatchAssetEvents: conformanceOptionalBool(
					t,
					call.kwarg("batch_asset_events"),
					call.label,
				),
			})
	case "AssetAndTimeSchedule":
		timetable = schedule.AssetAndTime(
			conformanceAssetsKwarg(t, call, assets),
			conformanceTimetable(t, call.kwarg("timetable"), assets, call.label))
	case "PartitionedAssetTimetable":
		options := schedule.PartitionedAssetOptions{
			BatchAssetEvents: conformanceOptionalBool(
				t,
				call.kwarg("batch_asset_events"),
				call.label,
			),
		}
		if def := call.kwarg("default_partition_mapper"); def != nil {
			options.DefaultMapper = conformanceMapper(t, def, call.label)
		}
		if config := call.kwarg("partition_mapper_config"); config != nil {
			require.Len(t, config.Content, 2, call.label)
			require.Equal(t, "asset_map", config.Content[0].Value, call.label)
			for _, pair := range config.Content[1].Content {
				require.Len(t, pair.Content, 2, call.label)
				key := pair.Content[0].Value
				asset, ok := assets[key]
				require.True(t, ok, "%s: no asset %q", call.label, key)
				options.Mappers = append(options.Mappers, schedule.AssetMapper{
					Asset: asset, Mapper: conformanceMapper(t, pair.Content[1], call.label),
				})
			}
		}
		timetable = schedule.PartitionedAsset(conformanceAssetsKwarg(t, call, assets), options)
	case "OnceTimetable":
		timetable = schedule.Once()
	case "ContinuousTimetable":
		timetable = schedule.Continuous()
	case "NullTimetable":
		timetable = schedule.None()
	case "PartitionedAtRuntime":
		timetable = schedule.PartitionedAtRuntime()
	default:
		require.Failf(
			t,
			"unknown timetable",
			"%s: the Go SDK has no builder for %s",
			label,
			call.class,
		)
	}
	call.done(t)
	return timetable
}

func conformanceOptionalDuration(t *testing.T, node *yaml.Node, label string) time.Duration {
	t.Helper()
	if node == nil {
		return 0
	}
	return conformanceDuration(t, node, label)
}

// conformanceAssetsKwarg reads the `assets` keyword of an asset timetable, which is written as
// {assets: <condition>}.
func conformanceAssetsKwarg(
	t *testing.T, call conformanceCall, assets map[string]airflow.AssetLike,
) airflow.AssetExpression {
	t.Helper()
	node := call.kwarg("assets")
	require.NotNil(t, node, "%s: no assets", call.label)
	require.Len(t, node.Content, 2, call.label)
	require.Equal(t, "assets", node.Content[0].Value, call.label)
	return conformanceCondition(t, node.Content[1], assets, call.label)
}

// conformanceCondition reads a condition: the key of an asset, {all: [...]} or {any: [...]}.
func conformanceCondition(
	t *testing.T, node *yaml.Node, assets map[string]airflow.AssetLike, label string,
) airflow.AssetExpression {
	t.Helper()
	if node.Kind == yaml.ScalarNode {
		asset, ok := assets[node.Value]
		require.True(t, ok, "%s: no asset %q", label, node.Value)
		return asset
	}
	require.Equal(t, yaml.MappingNode, node.Kind, label)
	require.Len(t, node.Content, 2, label)
	items := make([]airflow.AssetExpression, len(node.Content[1].Content))
	for i, item := range node.Content[1].Content {
		items[i] = conformanceCondition(t, item, assets, label)
	}
	switch node.Content[0].Value {
	case "all":
		return airflow.AllOf(items...)
	case "any":
		return airflow.AnyOf(items...)
	}
	require.Failf(t, "unknown condition", "%s: %q is not all or any", label, node.Content[0].Value)
	return nil
}

func conformanceOptionalBool(t *testing.T, node *yaml.Node, label string) *bool {
	t.Helper()
	if node == nil {
		return nil
	}
	var value bool
	require.NoError(t, node.Decode(&value), label)
	return &value
}

// conformanceMapper builds the partition mapper that a `type:` node describes.
func conformanceMapper(t *testing.T, node *yaml.Node, label string) airflow.PartitionMapper {
	t.Helper()
	call := readConformanceCall(t, node, label)
	options := mapper.Options{}
	if maxKeys := call.kwarg("max_downstream_keys"); maxKeys != nil {
		require.NoError(t, maxKeys.Decode(&options.MaxDownstreamKeys), call.label)
	}
	temporal := func() mapper.TemporalOptions {
		opts := mapper.TemporalOptions{Options: options}
		if node := call.kwarg("timezone"); node != nil {
			opts.Timezone = conformanceString(t, node, call.label)
		}
		if node := call.kwarg("input_format"); node != nil {
			opts.InputFormat = conformanceString(t, node, call.label)
		}
		if node := call.kwarg("output_format"); node != nil {
			opts.OutputFormat = conformanceString(t, node, call.label)
		}
		return opts
	}
	nested := func(nodes []*yaml.Node) []airflow.PartitionMapper {
		mappers := make([]airflow.PartitionMapper, len(nodes))
		for i, item := range nodes {
			mappers[i] = conformanceMapper(t, item, call.label)
		}
		return mappers
	}
	var built airflow.PartitionMapper
	switch call.class {
	case "IdentityMapper":
		built = mapper.Identity(options)
	case "FixedKeyMapper":
		built = mapper.FixedKey(conformanceString(t, call.args[0], call.label), options)
	case "AllowedKeyMapper":
		var keys []string
		require.NoError(t, call.kwarg("allowed_keys").Decode(&keys), call.label)
		built = mapper.AllowedKey(keys, options)
	case "StartOfHourMapper":
		built = mapper.StartOfHour(temporal())
	case "StartOfDayMapper":
		built = mapper.StartOfDay(temporal())
	case "StartOfWeekMapper":
		built = mapper.StartOfWeek(temporal())
	case "StartOfMonthMapper":
		built = mapper.StartOfMonth(temporal())
	case "StartOfQuarterMapper":
		built = mapper.StartOfQuarter(temporal())
	case "StartOfYearMapper":
		built = mapper.StartOfYear(temporal())
	case "ChainMapper":
		built = mapper.Chain(nested(call.args), options)
	case "ProductMapper":
		opts := mapper.ProductOptions{Options: options}
		if delimiter := call.kwarg("delimiter"); delimiter != nil {
			opts.Delimiter = conformanceString(t, delimiter, call.label)
		}
		built = mapper.Product(nested(call.args), opts)
	case "RollupMapper":
		spec := mapper.RollupSpec{
			Options:  options,
			Upstream: conformanceMapper(t, call.kwarg("upstream_mapper"), call.label),
			Window:   conformanceWindow(t, call.kwarg("window"), call.label),
		}
		if policy := call.kwarg("wait_policy"); policy != nil {
			spec.WaitPolicy = conformanceWaitPolicy(t, policy, call.label)
		}
		built = mapper.Rollup(spec)
	case "FanOutMapper":
		spec := mapper.FanOutSpec{
			Options:  options,
			Upstream: conformanceMapper(t, call.kwarg("upstream_mapper"), call.label),
			Window:   conformanceWindow(t, call.kwarg("window"), call.label),
		}
		if down := call.kwarg("downstream_mapper"); down != nil {
			spec.Downstream = conformanceMapper(t, down, call.label)
		}
		built = mapper.FanOut(spec)
	default:
		require.Failf(
			t,
			"unknown mapper",
			"%s: the Go SDK has no builder for %s",
			label,
			call.class,
		)
	}
	call.done(t)
	return built
}

func conformanceWindow(t *testing.T, node *yaml.Node, label string) mapper.Window {
	t.Helper()
	call := readConformanceCall(t, node, label)
	opts := mapper.WindowOptions{}
	if direction := call.kwarg("direction"); direction != nil && direction.Value == "backward" {
		opts.Direction = mapper.Backward
	}
	var window mapper.Window
	switch call.class {
	case "HourWindow":
		window = mapper.HourWindow(opts)
	case "DayWindow":
		window = mapper.DayWindow(opts)
	case "WeekWindow":
		window = mapper.WeekWindow(opts)
	case "MonthWindow":
		window = mapper.MonthWindow(opts)
	case "QuarterWindow":
		window = mapper.QuarterWindow(opts)
	case "YearWindow":
		window = mapper.YearWindow(opts)
	case "SegmentWindow":
		var segments []string
		require.NoError(t, call.args[0].Decode(&segments), call.label)
		window = mapper.SegmentWindow(segments)
	default:
		require.Failf(
			t,
			"unknown window",
			"%s: the Go SDK has no builder for %s",
			label,
			call.class,
		)
	}
	call.done(t)
	return window
}

func conformanceWaitPolicy(t *testing.T, node *yaml.Node, label string) mapper.WaitPolicy {
	t.Helper()
	call := readConformanceCall(t, node, label)
	var policy mapper.WaitPolicy
	switch call.class {
	case "WaitForAll":
		policy = mapper.WaitForAll()
	case "MinimumCount":
		var n int
		require.NoError(t, call.args[0].Decode(&n), call.label)
		policy = mapper.MinimumCount(n)
	default:
		require.Failf(
			t,
			"unknown wait policy",
			"%s: the Go SDK has no builder for %s",
			label,
			call.class,
		)
	}
	call.done(t)
	return policy
}
