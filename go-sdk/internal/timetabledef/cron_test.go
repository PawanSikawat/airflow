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

package timetabledef

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// shapes holds, for expressions probed with croniter 6 and Airflow's own presets, whether the shape
// check accepts them. It accepts whatever croniter accepts, and also an expression whose values
// croniter refuses (a minute of 60, a weekday of 5L), which Airflow refuses when it parses the Dag.
// "@once" and "@continuous" are schedules of a Dag and not cron expressions.
var shapes = map[string]bool{
	"* * * * *":        true,
	"0 3 * * *":        true,
	"0 0 1 */3 *":      true,
	"*/5 * * * *":      true,
	"1-5/2 * * * *":    true,
	"0 0 * * MON-FRI":  true,
	"0 0 * * mon":      true,
	"0 0 1 JAN *":      true,
	"0 0 L * *":        true,
	"0 0 * * 5L":       true, // croniter refuses the values, so Airflow does at parse
	"0 0 15W * *":      true,
	"0 0 LW * *":       false,
	"0 0 * * 1#2":      true,
	"R * * * *":        true,
	"R(0-30) * * * *":  true,
	"H * * * *":        false,
	"0 0 * * * *":      true,
	"0 0 * * * * 2026": true,
	"0 0 * * * * * *":  false,
	"* * * *":          false,
	"every day":        false,
	"@daily":           true,
	"@DAILY":           true,
	"@Daily":           true,
	"@midnight":        true,
	"@annually":        true,
	"@quarterly":       true,
	"@QUARTERLY":       false,
	"@hourly":          true,
	"@once":            false,
	"@continuous":      false,
	"@reboot":          false,
	" 0 3 * * *":       true,
	"0 3 * * * ":       true,
	"0\t3 * * *":       true,
	"0 3\n* * *":       true,
	"0\u00a03 * * *":   false,
	"99 99 99 99 99":   true, // croniter refuses the values, so Airflow does at parse
	"0 0 ? * *":        true,
	"0 0 * * ?":        true,
	"*/0 * * * *":      true, // croniter refuses the values, so Airflow does at parse
	"0 0 L-3 * *":      true, // croniter refuses the values, so Airflow does at parse
	"5/10 * * * *":     true,
	"0,15,30 * * * *":  true,
	"0-59 * * * *":     true,
	"60 * * * *":       true, // croniter refuses the values, so Airflow does at parse
	"0 24 * * *":       true, // croniter refuses the values, so Airflow does at parse
	"a b c d e":        false,
	"0 0 * JAN-MAR *":  true,
}

func TestIsCronExpressionAcceptsWhatCroniterReadsAndRefusesProse(t *testing.T) {
	for expression, want := range shapes {
		assert.Equal(t, want, IsCronExpression(expression), "%q", expression)
	}
}

func TestIsCronExpressionSplitsOnASCIIWhiteSpaceOnly(t *testing.T) {
	assert.True(t, IsCronExpression("0\t3\n*\r*\v*"))
	assert.True(t, IsCronExpression("\f0 3 * * *\f"))
	assert.False(
		t,
		IsCronExpression("0\u00a03 * * *"),
		"croniter does not split on a no-break space",
	)
	assert.False(t, IsCronExpression("0\u20033 * * *"))
}

func TestIsCronExpressionTakesCorePresetsAsTypedAndCroniterAliasesInAnyCase(t *testing.T) {
	for _, accepted := range []string{"@daily", "@DAILY", "@Midnight", "@ANNUALLY", "@quarterly"} {
		assert.True(t, IsCronExpression(accepted), accepted)
	}
	for _, refused := range []string{"@QUARTERLY", "@Quarterly", "@reboot", "@daily ", " @daily"} {
		assert.False(t, IsCronExpression(refused), refused)
	}
}
