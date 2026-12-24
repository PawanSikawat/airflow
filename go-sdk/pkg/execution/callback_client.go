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
	"fmt"

	"github.com/apache/airflow/go-sdk/sdk"
)

// callbackClient is the sdk.Client of a callback that runs through execute_callback, outside the
// run of a task. The supervisor that hosts it serves reads of Variables, Connections and XComs, so
// those pass to the coordinator client, which has no task instance. Everything that would change
// something returns an error and sends nothing.
type callbackClient struct {
	reads *CoordinatorClient
}

var _ sdk.Client = callbackClient{}

// newCallbackClient returns the client of a callback that runs through execute_callback, over comm.
func newCallbackClient(comm *CoordinatorComm) callbackClient {
	return callbackClient{reads: NewCoordinatorClient(comm, "")}
}

func notInCallback(method string) error {
	return fmt.Errorf(
		"airflow: %s is not available in a callback that runs outside a task's own run, because the "+
			"supervisor that hosts it serves reads of Variables, Connections and XComs only",
		method,
	)
}

func (c callbackClient) GetVariable(ctx context.Context, key string) (string, error) {
	return c.reads.GetVariable(ctx, key)
}

func (c callbackClient) UnmarshalJSONVariable(ctx context.Context, key string, pointer any) error {
	return c.reads.UnmarshalJSONVariable(ctx, key, pointer)
}

func (callbackClient) SetVariable(context.Context, string, string, string) error {
	return notInCallback("SetVariable")
}

func (callbackClient) DeleteVariable(context.Context, string) error {
	return notInCallback("DeleteVariable")
}

func (c callbackClient) GetConnection(ctx context.Context, connID string) (sdk.Connection, error) {
	return c.reads.GetConnection(ctx, connID)
}

func (c callbackClient) GetXCom(
	ctx context.Context,
	dagID, runID, taskID string,
	mapIndex *int,
	key string,
	value any,
) (any, error) {
	return c.reads.GetXCom(ctx, dagID, runID, taskID, mapIndex, key, value)
}

func (callbackClient) PushXCom(context.Context, sdk.TaskInstance, string, any) error {
	return notInCallback("PushXCom")
}

func (callbackClient) TaskStateStore() sdk.TaskStateStore { return refusedStateStore{} }

// refusedStateStore is the task state store of a callback that has no task instance.
type refusedStateStore struct{}

func (refusedStateStore) Get(context.Context, string) (any, error) {
	return nil, notInCallback("TaskStateStore().Get")
}

func (refusedStateStore) UnmarshalJSONValue(context.Context, string, any) error {
	return notInCallback("TaskStateStore().UnmarshalJSONValue")
}

func (refusedStateStore) Set(context.Context, string, any, ...sdk.SetOption) error {
	return notInCallback("TaskStateStore().Set")
}

func (refusedStateStore) Delete(context.Context, string) error {
	return notInCallback("TaskStateStore().Delete")
}

func (refusedStateStore) Clear(context.Context) error {
	return notInCallback("TaskStateStore().Clear")
}
