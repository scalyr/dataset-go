/*
 * Copyright 2026 SentinelOne, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package client

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
)

// A valid response padded to a given size: the padding is JSON whitespace,
// so only the size limit can reject it.
func callWithResponseSize(t *testing.T, size int) (*add_events.AddEventsResponse, error) {
	t.Helper()
	body := []byte(`{"status":"success"}`)
	body = append(body, bytes.Repeat([]byte(" "), size-len(body))...)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(body)
	}))
	defer server.Close()

	client := &DataSetClient{Client: server.Client(), Logger: zap.NewNop(), addEventsEndpointUrl: server.URL}
	req, err := http.NewRequest(http.MethodPost, server.URL, nil)
	require.NoError(t, err)
	resp := &add_events.AddEventsResponse{}
	return resp, client.apiCall(req, resp)
}

func TestApiCallRejectsOversizedResponse(t *testing.T) {
	_, err := callWithResponseSize(t, maxResponseBodySize+1)
	assert.ErrorContains(t, err, errMsgUnableToReadResponse)
	assert.ErrorContains(t, err, "larger than")
}

func TestApiCallAcceptsResponseAtLimit(t *testing.T) {
	resp, err := callWithResponseSize(t, maxResponseBodySize)
	require.NoError(t, err)
	assert.Equal(t, "success", resp.Status)
}
