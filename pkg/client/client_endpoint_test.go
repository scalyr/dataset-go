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
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/scalyr/dataset-go/pkg/buffer_config"
	"github.com/scalyr/dataset-go/pkg/config"
	"github.com/scalyr/dataset-go/pkg/server_host_config"
)

// The exporter passes dataset_url to NewClient unchanged, so NewClient is
// where a malformed endpoint must fail, without returning a client.
func TestNewClientRejectsMalformedEndpoint(t *testing.T) {
	cases := map[string]struct {
		endpoint string
		message  string
	}{
		"no scheme": {endpoint: "app.scalyr.com", message: "http or https"},
		"query":     {endpoint: "https://app.scalyr.com?x=1", message: "query or a fragment"},
		"fragment":  {endpoint: "https://app.scalyr.com#a", message: "query or a fragment"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := config.NewDefaultDataSetConfig()
			cfg.Endpoint = tc.endpoint
			cfg.Tokens = config.DataSetTokens{WriteLog: "w"}
			c, err := NewClient(&cfg, &http.Client{}, zap.NewNop(), nil, nil)
			require.Error(t, err)
			assert.ErrorContains(t, err, tc.message)
			assert.Nil(t, c)
		})
	}
}

// The config literal the exporter's convert() builds, with an httptest URL as
// in its tests, must still construct a client.
func TestNewClientAcceptsExporterShapedConfig(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	defer server.Close()
	cfg := &config.DataSetConfig{
		Endpoint:           server.URL,
		Tokens:             config.DataSetTokens{WriteLog: "w"},
		BufferSettings:     buffer_config.NewDefaultDataSetBufferSettings(),
		ServerHostSettings: server_host_config.DataSetServerHostSettings{UseHostName: true},
	}
	c, err := NewClient(cfg, server.Client(), zap.NewNop(), nil, nil)
	require.NoError(t, err)
	require.NotNil(t, c)
	assert.Equal(t, server.URL+"/api/addEvents", c.addEventsEndpointUrl)
	require.NoError(t, c.Shutdown())
}
