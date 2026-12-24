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

// Package mapper builds the partition mappers of a partitioned asset schedule: the rules that turn
// the partition key of an asset event into the key of the Dag run it triggers. Give one to
// schedule.PartitionedAsset.
//
// The builders check what needs no Python: that a count is positive, that a key is not empty, that
// two or more mappers are chained, and that a rollup pairs a window with an upstream mapper that
// reads the same kind of key. Airflow checks the rest, and a plugin's mapper comes from
// [python.PartitionMapperRef].
//
// A builder that fails a check returns a mapper that carries the error, and [airflow.Dag] panics
// with it.
package mapper

import (
	"fmt"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/apache/airflow/go-sdk/internal/timetabledef"
)

const base = "airflow.partition_mappers."

// Window is the range of upstream keys that a rollup or a fan-out covers. [HourWindow],
// [DayWindow], [WeekWindow], [MonthWindow], [QuarterWindow], [YearWindow] and [SegmentWindow]
// return one.
type Window interface{ window() }

// WaitPolicy says how many upstream keys a rollup waits for. [WaitForAll] and [MinimumCount]
// return one.
type WaitPolicy interface{ waitPolicy() }

type windowValue struct {
	form       map[string]any
	name       string
	readsDates bool
}

func (windowValue) window() {}

type waitValue struct{ form map[string]any }

func (waitValue) waitPolicy() {}

// Options are the arguments that every mapper takes.
type Options struct {
	// MaxDownstreamKeys limits how many downstream keys one upstream key can map to. 0 means unset,
	// and a negative number is refused.
	MaxDownstreamKeys int
}

// TemporalOptions are the optional arguments of the mappers that read a date, such as [StartOfDay].
type TemporalOptions struct {
	Options
	// Timezone is the timezone the date is read in, such as "Europe/Amsterdam". "" takes Python's
	// default, UTC. Airflow refuses a name it does not know.
	Timezone string
	// InputFormat is the strptime format of the upstream key. "" takes Python's default,
	// "%Y-%m-%dT%H:%M:%S".
	InputFormat string
	// OutputFormat is the strftime format of the downstream key. "" takes the mapper's own default.
	OutputFormat string
}

// ProductOptions are the optional arguments of [Product].
type ProductOptions struct {
	Options
	// Delimiter joins the keys of the mappers. "" takes Python's default, "|".
	Delimiter string
}

// RollupSpec is the arguments of [Rollup].
type RollupSpec struct {
	Options
	// Upstream maps the keys of the events. Its kind has to match the Window: a mapper that reads a
	// date with a window of dates, one that reads text with a [SegmentWindow].
	Upstream airflow.PartitionMapper
	// Window is the range of upstream keys that make one downstream key.
	Window Window
	// WaitPolicy says how many of them to wait for. nil is [WaitForAll].
	WaitPolicy WaitPolicy
}

// FanOutSpec is the arguments of [FanOut].
type FanOutSpec struct {
	Options
	// Upstream maps the key of the event.
	Upstream airflow.PartitionMapper
	// Window is the range of downstream keys that one upstream key makes. A window matches the
	// upstream mapper's granularity, such as [StartOfDay] with [DayWindow], which Airflow does not
	// check.
	Window Window
	// Downstream maps each key of the window. It is required for [HourWindow] and [SegmentWindow],
	// and the others have a default that Airflow picks from the window.
	Downstream airflow.PartitionMapper
}

// Direction is which way a window counts from the key.
type Direction int

const (
	// Forward is the default.
	Forward Direction = iota
	// Backward counts back from the key.
	Backward
)

// WindowOptions are the optional arguments of the windows that read dates.
type WindowOptions struct {
	// Direction is Forward or Backward, and a window refuses any other value. Forward is Python's
	// default, so the SDK leaves it out of what it sends, which Airflow reads the same.
	Direction Direction
}

func built(
	class, name string, kwargs map[string]any, readsDates *bool, isRollup bool,
) *timetabledef.Mapper {
	return &timetabledef.Mapper{
		Wire:       map[string]any{"__type": base + class, "__kwargs": kwargs},
		Name:       name,
		ReadsDates: readsDates,
		IsRollup:   isRollup,
	}
}

func failed(name string, err error) *timetabledef.Mapper {
	return &timetabledef.Mapper{Wire: timetabledef.ErrorForm(err.Error()), Name: name}
}

var (
	dates = boolPointer(true)
	text  = boolPointer(false)
)

func boolPointer(v bool) *bool { return &v }

// maxKeys adds max_downstream_keys to kwargs for the options of the mappers named method.
func maxKeys(method string, kwargs map[string]any, options []Options) error {
	for _, option := range options {
		if option.MaxDownstreamKeys < 0 {
			return fmt.Errorf(
				"%s: MaxDownstreamKeys must be positive, not %d",
				method,
				option.MaxDownstreamKeys,
			)
		}
		if option.MaxDownstreamKeys > 0 {
			kwargs["max_downstream_keys"] = int64(option.MaxDownstreamKeys)
		}
	}
	return nil
}

// Identity keeps the key as it is.
func Identity(opts ...Options) airflow.PartitionMapper {
	const method = "mapper.Identity"
	kwargs := map[string]any{}
	if err := maxKeys(method, kwargs, opts); err != nil {
		return failed("Identity", err)
	}
	return built("identity.IdentityMapper", "Identity", kwargs, text, false)
}

// FixedKey maps every key to downstreamKey.
func FixedKey(downstreamKey string, opts ...Options) airflow.PartitionMapper {
	const method = "mapper.FixedKey"
	if downstreamKey == "" {
		return failed("FixedKey", fmt.Errorf("%s: downstreamKey cannot be empty", method))
	}
	if err := timetabledef.CheckUTF8(method, "downstreamKey", downstreamKey); err != nil {
		return failed("FixedKey", err)
	}
	kwargs := map[string]any{"downstream_key": downstreamKey}
	if err := maxKeys(method, kwargs, opts); err != nil {
		return failed("FixedKey", err)
	}
	return built("fixed_key.FixedKeyMapper", "FixedKey", kwargs, text, false)
}

// AllowedKey keeps a key that is one of allowedKeys, and Airflow refuses any other.
func AllowedKey(allowedKeys []string, opts ...Options) airflow.PartitionMapper {
	const method = "mapper.AllowedKey"
	keys := make([]any, len(allowedKeys))
	for i, key := range allowedKeys {
		if err := timetabledef.CheckUTF8(method, fmt.Sprintf("allowedKeys[%d]", i), key); err != nil {
			return failed("AllowedKey", err)
		}
		keys[i] = key
	}
	kwargs := map[string]any{"allowed_keys": keys}
	if err := maxKeys(method, kwargs, opts); err != nil {
		return failed("AllowedKey", err)
	}
	return built("allowed_key.AllowedKeyMapper", "AllowedKey", kwargs, text, false)
}

func temporal(
	class, name string, opts []TemporalOptions,
) airflow.PartitionMapper {
	method := "mapper." + name
	kwargs := map[string]any{}
	for _, opt := range opts {
		for _, field := range []struct{ name, value string }{
			{"Timezone", opt.Timezone},
			{"InputFormat", opt.InputFormat},
			{"OutputFormat", opt.OutputFormat},
		} {
			if err := timetabledef.CheckUTF8(method, field.name, field.value); err != nil {
				return failed(name, err)
			}
		}
		if opt.Timezone != "" {
			if timetabledef.IsBlank(opt.Timezone) {
				return failed(name, fmt.Errorf("%s: Timezone cannot be empty", method))
			}
			kwargs["timezone"] = opt.Timezone
		}
		if opt.InputFormat != "" {
			kwargs["input_format"] = opt.InputFormat
		}
		if opt.OutputFormat != "" {
			kwargs["output_format"] = opt.OutputFormat
		}
		if err := maxKeys(method, kwargs, []Options{opt.Options}); err != nil {
			return failed(name, err)
		}
	}
	return built("temporal."+class, name, kwargs, dates, false)
}

// StartOfHour maps a date to the start of its hour.
func StartOfHour(opts ...TemporalOptions) airflow.PartitionMapper {
	return temporal("StartOfHourMapper", "StartOfHour", opts)
}

// StartOfDay maps a date to the start of its day.
func StartOfDay(opts ...TemporalOptions) airflow.PartitionMapper {
	return temporal("StartOfDayMapper", "StartOfDay", opts)
}

// StartOfWeek maps a date to the start of its week.
func StartOfWeek(opts ...TemporalOptions) airflow.PartitionMapper {
	return temporal("StartOfWeekMapper", "StartOfWeek", opts)
}

// StartOfMonth maps a date to the start of its month.
func StartOfMonth(opts ...TemporalOptions) airflow.PartitionMapper {
	return temporal("StartOfMonthMapper", "StartOfMonth", opts)
}

// StartOfQuarter maps a date to the start of its quarter.
func StartOfQuarter(opts ...TemporalOptions) airflow.PartitionMapper {
	return temporal("StartOfQuarterMapper", "StartOfQuarter", opts)
}

// StartOfYear maps a date to the start of its year.
func StartOfYear(opts ...TemporalOptions) airflow.PartitionMapper {
	return temporal("StartOfYearMapper", "StartOfYear", opts)
}

// mapperForms returns the forms of mappers, or the reason one is not usable.
func mapperForms(method string, mappers []airflow.PartitionMapper) ([]any, error) {
	if len(mappers) < 2 {
		return nil, fmt.Errorf("%s: needs two or more mappers, not %d", method, len(mappers))
	}
	forms := make([]any, len(mappers))
	for i, value := range mappers {
		inner, err := timetabledef.MapperFrom(value)
		if err != nil {
			return nil, fmt.Errorf("%s: mappers[%d]: %w", method, i, err)
		}
		forms[i] = inner.Wire
	}
	return forms, nil
}

// Chain applies the mappers one after another, each to the key the one before made. Two or more.
func Chain(mappers []airflow.PartitionMapper, opts ...Options) airflow.PartitionMapper {
	const method = "mapper.Chain"
	forms, err := mapperForms(method, mappers)
	if err != nil {
		return failed("Chain", err)
	}
	kwargs := map[string]any{"mappers": forms}
	if err := maxKeys(method, kwargs, opts); err != nil {
		return failed("Chain", err)
	}
	return built("chain.ChainMapper", "Chain", kwargs, text, false)
}

// Product applies every mapper to the key and joins the results with a delimiter. Two or more.
func Product(mappers []airflow.PartitionMapper, opts ...ProductOptions) airflow.PartitionMapper {
	const method = "mapper.Product"
	forms, err := mapperForms(method, mappers)
	if err != nil {
		return failed("Product", err)
	}
	kwargs := map[string]any{"mappers": forms}
	for _, opt := range opts {
		if err := timetabledef.CheckUTF8(method, "Delimiter", opt.Delimiter); err != nil {
			return failed("Product", err)
		}
		if opt.Delimiter != "" {
			kwargs["delimiter"] = opt.Delimiter
		}
		if err := maxKeys(method, kwargs, []Options{opt.Options}); err != nil {
			return failed("Product", err)
		}
	}
	return built("product.ProductMapper", "Product", kwargs, text, false)
}

// operand returns the mapper and the window of a rollup or a fan-out, or the reason one is missing.
func operand(
	method string, upstream airflow.PartitionMapper, window Window,
) (*timetabledef.Mapper, windowValue, error) {
	up, err := timetabledef.MapperFrom(upstream)
	if err != nil {
		return nil, windowValue{}, fmt.Errorf("%s: Upstream: %w", method, err)
	}
	win, ok := window.(windowValue)
	if !ok {
		return nil, windowValue{}, fmt.Errorf(
			"%s: Window is required, built with a function of package mapper",
			method,
		)
	}
	return up, win, nil
}

func kind(readsDates bool) string {
	if readsDates {
		return "dates"
	}
	return "text"
}

// Rollup waits for the keys of a window and makes one downstream key of them. The window and the
// upstream mapper read the same kind of key, as Python's RollupMapper checks when it is built: a
// mapper that reads a date, such as [StartOfDay], goes with a window of dates, and one that reads
// text, such as [FixedKey], with a [SegmentWindow]. A mapper from [Chain], [Product] or
// [python.PartitionMapperRef] has no known kind and is not checked.
func Rollup(spec RollupSpec) airflow.PartitionMapper {
	const method = "mapper.Rollup"
	up, win, err := operand(method, spec.Upstream, spec.Window)
	if err != nil {
		return failed("Rollup", err)
	}
	if up.ReadsDates != nil && *up.ReadsDates != win.readsDates {
		return failed(
			"Rollup",
			fmt.Errorf("%s: Window %s reads %s but Upstream %s reads %s; pair them",
				method, win.name, kind(win.readsDates), up.Name, kind(*up.ReadsDates)),
		)
	}
	kwargs := map[string]any{"upstream_mapper": up.Wire, "window": win.form}
	if spec.WaitPolicy != nil {
		policy, ok := spec.WaitPolicy.(waitValue)
		if !ok {
			return failed("Rollup", fmt.Errorf(
				"%s: WaitPolicy is not one that package mapper built", method))
		}
		kwargs["wait_policy"] = policy.form
	}
	if err := maxKeys(method, kwargs, []Options{spec.Options}); err != nil {
		return failed("Rollup", err)
	}
	return built("base.RollupMapper", "Rollup", kwargs, text, true)
}

// FanOut makes the keys of a window from one upstream key. Unlike [Rollup] it does not check that
// the window matches the upstream mapper, and a mismatch fails on every key when Airflow runs it.
func FanOut(spec FanOutSpec) airflow.PartitionMapper {
	const method = "mapper.FanOut"
	up, win, err := operand(method, spec.Upstream, spec.Window)
	if err != nil {
		return failed("FanOut", err)
	}
	if spec.Downstream == nil && (win.name == "HourWindow" || win.name == "SegmentWindow") {
		return failed("FanOut", fmt.Errorf("%s: Downstream is required for %s", method, win.name))
	}
	kwargs := map[string]any{"upstream_mapper": up.Wire, "window": win.form}
	if spec.Downstream != nil {
		down, err := timetabledef.MapperFrom(spec.Downstream)
		if err != nil {
			return failed("FanOut", fmt.Errorf("%s: Downstream: %w", method, err))
		}
		kwargs["downstream_mapper"] = down.Wire
	}
	if err := maxKeys(method, kwargs, []Options{spec.Options}); err != nil {
		return failed("FanOut", err)
	}
	return built("temporal.FanOutMapper", "FanOut", kwargs, text, false)
}

func dateWindow(class string, opts []WindowOptions) Window {
	kwargs := map[string]any{}
	for _, opt := range opts {
		switch opt.Direction {
		case Forward:
		case Backward:
			kwargs["direction"] = "backward"
		default:
			return windowValue{
				form: timetabledef.ErrorForm(fmt.Sprintf(
					"mapper.%s: Direction %d is neither mapper.Forward nor mapper.Backward",
					class,
					opt.Direction,
				)),
				name:       class,
				readsDates: true,
			}
		}
	}
	return windowValue{
		form:       map[string]any{"__type": base + "window." + class, "__kwargs": kwargs},
		name:       class,
		readsDates: true,
	}
}

// HourWindow is the hour that a key falls in.
func HourWindow(opts ...WindowOptions) Window { return dateWindow("HourWindow", opts) }

// DayWindow is the day that a key falls in.
func DayWindow(opts ...WindowOptions) Window { return dateWindow("DayWindow", opts) }

// WeekWindow is the week that a key falls in.
func WeekWindow(opts ...WindowOptions) Window { return dateWindow("WeekWindow", opts) }

// MonthWindow is the month that a key falls in.
func MonthWindow(opts ...WindowOptions) Window { return dateWindow("MonthWindow", opts) }

// QuarterWindow is the quarter that a key falls in.
func QuarterWindow(opts ...WindowOptions) Window { return dateWindow("QuarterWindow", opts) }

// YearWindow is the year that a key falls in.
func YearWindow(opts ...WindowOptions) Window { return dateWindow("YearWindow", opts) }

// SegmentWindow is a fixed list of segments, such as regions. It needs at least one, and none is
// empty. A [Rollup] over it waits for each of them.
func SegmentWindow(segments []string) Window {
	const method = "mapper.SegmentWindow"
	list := make([]any, len(segments))
	for i, segment := range segments {
		list[i] = segment
	}
	form := map[string]any{
		"__type": base + "window.SegmentWindow", "__kwargs": map[string]any{"segments": list},
	}
	switch {
	case len(segments) == 0:
		form = timetabledef.ErrorForm(method + ": segments needs at least one segment")
	default:
		for i, segment := range segments {
			if err := timetabledef.CheckUTF8(method, fmt.Sprintf("segment %d", i+1), segment); err != nil {
				form = timetabledef.ErrorForm(err.Error())
				break
			}
			if segment == "" {
				form = timetabledef.ErrorForm(
					fmt.Sprintf("%s: segment %d cannot be empty", method, i+1),
				)
				break
			}
		}
	}
	return windowValue{form: form, name: "SegmentWindow"}
}

// WaitForAll makes a rollup wait for every key of its window. It is the default.
func WaitForAll() WaitPolicy {
	return waitValue{map[string]any{
		"__type": base + "wait_policy.WaitForAll", "__kwargs": map[string]any{},
	}}
}

// MinimumCount makes a rollup wait for n keys, or for all but n when n is negative. n cannot be 0.
func MinimumCount(n int) WaitPolicy {
	form := map[string]any{
		"__type": base + "wait_policy.MinimumCount", "__kwargs": map[string]any{"n": int64(n)},
	}
	if n == 0 {
		form = timetabledef.ErrorForm(
			"mapper.MinimumCount: n cannot be 0, which is degenerate; use WaitForAll() to wait for every key",
		)
	}
	return waitValue{form}
}
