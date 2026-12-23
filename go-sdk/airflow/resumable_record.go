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
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"reflect"
	"time"

	"github.com/apache/airflow/go-sdk/sdk"
)

// durableRecordKey is the task state key of the durable execution record, which Airflow reads to
// show what each try of the task did with its job. The record is the one that Python's
// ResumableJobMixin writes, so the banner on the task logs page shows a Go task as it shows a
// Python one.
const durableRecordKey = "__airflow_durable__"

// durableTimeLayout is how the record writes submitted_at: UTC, in milliseconds. Python writes
// microseconds and +00:00, and Airflow reads both.
const durableTimeLayout = "2006-01-02T15:04:05.000Z"

// durableDecision is what a try did with its job, as the record names it.
type durableDecision string

const (
	decisionSubmitted        durableDecision = "submitted"
	decisionResubmitted      durableDecision = "resubmitted"
	decisionReconnected      durableDecision = "reconnected"
	decisionAlreadySucceeded durableDecision = "already_succeeded"
	decisionResumed          durableDecision = "resumed"
)

// The states a record entry has, besides null.
const (
	recordRunning = "running"
	recordSuccess = "success"
	recordFailed  = "failed"
)

// record writes the entry of this try to the durable execution record. It only feeds the UI, so
// it never fails the task: an error, or a panic of the ID's own encoding, is logged as a warning.
//
// A record that cannot be read is not rewritten. Writing only this try over it would erase the
// tries before it, and the submitted_at that a later try's saved_seconds is computed from, as one
// failed read of a transient error would. Python skips the write in that case too.
func (e *resumableEngine[ID]) record(
	decision durableDecision,
	id ID,
	status string,
	previous *ID,
) {
	defer func() {
		if r := recover(); r != nil {
			e.warnRecord(fmt.Errorf("panic: %v", r))
		}
	}()
	if err := e.writeRecord(decision, id, status, previous); err != nil {
		e.warnRecord(err)
	}
}

func (e *resumableEngine[ID]) warnRecord(err error) {
	e.log.WarnContext(e.actx, "Could not record durable execution history", "error", err)
}

func (e *resumableEngine[ID]) writeRecord(
	decision durableDecision,
	id ID,
	status string,
	previous *ID,
) error {
	stored, err := e.store.Get(e.actx, durableRecordKey)
	var tries []any
	switch {
	case err == nil:
		tries = triesOf(stored)
	case errors.Is(err, sdk.TaskStateNotFound):
	default:
		return fmt.Errorf("reading the record: %w", err)
	}

	now := e.env.now().UTC()
	tryNumber := e.actx.TaskInstance().TryNumber
	// One entry per try: this try's earlier entry, such as reconnected and running, is replaced.
	tries = withoutTry(tries, tryNumber)

	var submittedAt, savedSeconds any
	switch decision {
	case decisionSubmitted, decisionResubmitted:
		submittedAt = now.Format(durableTimeLayout)
	default:
		if at, ok := submittedAtOf(tries, id); ok {
			submittedAt = at
			if decision == decisionReconnected && status == recordSuccess {
				if started, err := time.Parse(time.RFC3339Nano, at); err == nil {
					savedSeconds = now.Sub(started).Seconds()
				}
			}
		}
	}

	entry := map[string]any{
		"try_number":    tryNumber,
		"decision":      string(decision),
		"external_id":   id,
		"status":        nullIfEmpty(status),
		"submitted_at":  submittedAt,
		"saved_seconds": savedSeconds,
	}
	// An ID of 0 or "" is an ID, so it is kept: only a nil previous is no previous.
	if previous != nil {
		entry["previous_external_id"] = *previous
	}
	return e.store.Set(e.actx, durableRecordKey, map[string]any{"tries": append(tries, entry)})
}

func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// triesOf returns the entries of a stored record that are objects. A record of any other shape has
// none, and is written over, as the record only feeds the UI.
func triesOf(stored any) []any {
	record, ok := stored.(map[string]any)
	if !ok {
		return nil
	}
	list, ok := record["tries"].([]any)
	if !ok {
		return nil
	}
	var tries []any
	for _, entry := range list {
		if _, isObject := entry.(map[string]any); isObject {
			tries = append(tries, entry)
		}
	}
	return tries
}

// withoutTry returns tries without the entries of try number tryNumber. The store may read the
// number back as any integer or float type.
func withoutTry(tries []any, tryNumber int) []any {
	var kept []any
	for _, entry := range tries {
		number, ok := ratOf(entry.(map[string]any)["try_number"])
		if ok && number.Cmp(new(big.Rat).SetInt64(int64(tryNumber))) == 0 {
			continue
		}
		kept = append(kept, entry)
	}
	return kept
}

// submittedAtOf returns the submitted_at of the latest entry for the same ID that has one.
func submittedAtOf[ID any](tries []any, id ID) (string, bool) {
	for i := len(tries) - 1; i >= 0; i-- {
		entry := tries[i].(map[string]any)
		at, ok := entry["submitted_at"].(string)
		if ok && at != "" && sameJSON(entry["external_id"], id) {
			return at, true
		}
	}
	return "", false
}

// sameJSON reports whether a and b encode to the same JSON, as Python's == compares the IDs it
// decoded: a struct, a map and a string compare by what they encode to, and the numbers 1 and 1.0
// are equal. A value that does not encode is not equal to anything, so a job that returns such an
// ID is stored under a new one and fails loudly there.
func sameJSON(a, b any) bool {
	left, err := normalizeJSON(a)
	if err != nil {
		return false
	}
	right, err := normalizeJSON(b)
	if err != nil {
		return false
	}
	return equalJSON(left, right)
}

// normalizeJSON returns value as the JSON it encodes to, decoded: maps, slices, strings, bools,
// nil and json.Number.
func normalizeJSON(value any) (any, error) {
	blob, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(blob))
	dec.UseNumber()
	var decoded any
	if err := dec.Decode(&decoded); err != nil {
		return nil, err
	}
	return decoded, nil
}

// equalJSON compares two values that normalizeJSON returned. A decoded value is a tree, so the
// walk ends.
func equalJSON(a, b any) bool {
	switch left := a.(type) {
	case json.Number:
		right, ok := b.(json.Number)
		if !ok {
			return false
		}
		x, okLeft := new(big.Rat).SetString(left.String())
		y, okRight := new(big.Rat).SetString(right.String())
		if !okLeft || !okRight {
			return left == right
		}
		return x.Cmp(y) == 0
	case map[string]any:
		right, ok := b.(map[string]any)
		if !ok || len(left) != len(right) {
			return false
		}
		for key, value := range left {
			other, present := right[key]
			if !present || !equalJSON(value, other) {
				return false
			}
		}
		return true
	case []any:
		right, ok := b.([]any)
		if !ok || len(left) != len(right) {
			return false
		}
		for i := range left {
			if !equalJSON(left[i], right[i]) {
				return false
			}
		}
		return true
	default:
		return a == b
	}
}

// ratOf returns a number that the store handed back, whatever Go type it has, and whether v is one.
func ratOf(v any) (*big.Rat, bool) {
	switch number := v.(type) {
	case json.Number:
		return new(big.Rat).SetString(number.String())
	case nil:
		return nil, false
	}
	value := reflect.ValueOf(v)
	switch {
	case value.CanInt():
		return new(big.Rat).SetInt64(value.Int()), true
	case value.CanUint():
		return new(big.Rat).SetUint64(value.Uint()), true
	case value.CanFloat():
		rat := new(big.Rat).SetFloat64(value.Float()) // nil for NaN and the infinities
		return rat, rat != nil
	}
	return nil, false
}
