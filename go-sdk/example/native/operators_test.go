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

package main

import (
	"context"
	"log/slog"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/apache/airflow/go-sdk/airflow"
)

// The example Dags panic when they are built wrong, so registering them is the test.
func TestTheOperatorExampleDagsRegister(t *testing.T) {
	for _, build := range []func() *airflow.DagRef{
		newOperatorsDag, newOperatorsErrorsDag, newOperatorsTimeoutDag, newOperatorsStopDag,
	} {
		assert.NotPanics(t, func() { airflow.Bundle().Register(build()) })
	}
}

// TestWaiterOnKillRunsBesideExecuteWithoutARace runs Execute and OnKill on two goroutines, as the
// runtime does when the task is stopped. Run it with -race.
func TestWaiterOnKillRunsBesideExecuteWithoutARace(t *testing.T) {
	for range 50 {
		ctx, cancel := context.WithCancel(t.Context())
		actx := airflow.NewContext(
			ctx,
			slog.New(slog.DiscardHandler),
			&fakeClient{},
			airflow.TaskInstance{},
			airflow.DagRun{},
		)
		w := &waiter{}
		var wg sync.WaitGroup
		wg.Go(func() { _, _ = w.Execute(actx, waiterArgs{}) })
		wg.Go(func() { w.OnKill(actx) })
		cancel()
		wg.Wait()
	}
}

func TestTheProviderExampleDagsRegister(t *testing.T) {
	for _, build := range []func() *airflow.DagRef{newProvidersDag, newProvidersErrorsDag} {
		assert.NotPanics(t, func() { airflow.Bundle().Register(build()) })
	}
}
