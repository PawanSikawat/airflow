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
	"errors"
	"fmt"

	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
)

// supervisorMessage returns the message that the supervisor gave with a refusal, or the error as it
// is.
func supervisorMessage(err error) string {
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		if detail, ok := apiErr.Detail.(map[string]any); ok {
			if message, ok := detail["message"].(string); ok && message != "" {
				return message
			}
		}
	}
	return err.Error()
}

// isAPIError reports whether err is the supervisor's ErrorResponse with the given code.
func isAPIError(err error, code string) bool {
	var apiErr *APIError
	return errors.As(err, &apiErr) && apiErr.Err == code
}

// assetCall sends request and decodes a reply of type want into result. A reply of another type is
// an error that names call.
//
// It sets no limit of its own: the supervisor bounds each of these calls itself, an HTTP call by
// the worker's execution_api_timeout and the sidecar that normalizes a URI by its own limit, and
// ctx ends the wait when the task's does. A limit here could only fire early, for example while a
// listener hook slows the supervisor down.
func (c *CoordinatorClient) assetCall(
	ctx context.Context,
	call, want string,
	request, result any,
) error {
	resp, err := c.comm.Communicate(ctx, request)
	if err != nil {
		return err
	}
	if got := peekBodyType(resp); got != want {
		return fmt.Errorf("%s: unexpected response type %q", call, got)
	}
	if err := decodeBody(resp, result); err != nil {
		return fmt.Errorf("%s: decoding the result: %w", call, err)
	}
	return nil
}

// getAssetByName asks the supervisor for the asset named name, and returns nil when Airflow has no
// active asset of that name.
func (c *CoordinatorClient) getAssetByName(
	ctx context.Context,
	name string,
) (*genmodels.AssetResult, error) {
	var result genmodels.AssetResult
	err := c.assetCall(ctx, "GetAssetByName", genmodels.TypeAssetResult,
		genmodels.GetAssetByName{Name: name}, &result)
	if isAPIError(err, string(genmodels.ErrorTypeASSETNOTFOUND)) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// getAssetByURI asks the supervisor for the asset with the URI uri, and returns nil when Airflow has
// no active asset with it.
func (c *CoordinatorClient) getAssetByURI(
	ctx context.Context,
	uri string,
) (*genmodels.AssetResult, error) {
	var result genmodels.AssetResult
	err := c.assetCall(ctx, "GetAssetByUri", genmodels.TypeAssetResult,
		genmodels.GetAssetByURI{URI: uri}, &result)
	if isAPIError(err, string(genmodels.ErrorTypeASSETNOTFOUND)) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// validateInletsAndOutlets asks the supervisor which assets among the inlets and outlets of the task
// instance no Dag declares any more.
func (c *CoordinatorClient) validateInletsAndOutlets(
	ctx context.Context,
) ([]genmodels.AssetProfile, error) {
	var result genmodels.InactiveAssetsResult
	err := c.assetCall(ctx, "ValidateInletsAndOutlets", genmodels.TypeInactiveAssetsResult,
		genmodels.ValidateInletsAndOutlets{TIID: c.tiID}, &result)
	if err != nil || result.InactiveAssets == nil {
		return nil, err
	}
	return *result.InactiveAssets, nil
}

// normalizeAssetURIs asks the supervisor for the URI that Airflow stores for each of uris, by the URI
// as it was sent.
func (c *CoordinatorClient) normalizeAssetURIs(
	ctx context.Context,
	uris []string,
) (map[string]string, error) {
	var result genmodels.NormalizedAssetUris
	err := c.assetCall(ctx, "NormalizeAssetUris", genmodels.TypeNormalizedAssetUris,
		genmodels.NormalizeAssetUris{Uris: uris}, &result)
	if err != nil {
		return nil, err
	}
	return result.Uris, nil
}
