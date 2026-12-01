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
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
	"github.com/scalyr/dataset-go/pkg/meter_config"
)

func TestNewClientRejectsNilConfig(t *testing.T) {
	client, err := NewClient(nil, &http.Client{}, zap.NewNop(), nil, nil)
	assert.Nil(t, client)
	assert.EqualError(t, err, errMsgNilConfig)
}

// A nil logger means no logs, a nil HTTP client means a default one, and a
// meter config holding no meter means no metrics. The client must still send
// events.
func TestNewClientWithoutLoggerOrMeterSendsEvents(t *testing.T) {
	var nilMeter metric.Meter
	cases := map[string]struct {
		logger      *zap.Logger
		meterConfig *meter_config.MeterConfig
		noHTTP      bool
	}{
		"nil logger":                     {logger: nil},
		"nil http client":                {logger: zap.NewNop(), noHTTP: true},
		"meter config with nil pointer":  {logger: zap.NewNop(), meterConfig: meter_config.NewMeterConfig(nil, "e", "n")},
		"meter config with nil meter":    {logger: zap.NewNop(), meterConfig: meter_config.NewMeterConfig(&nilMeter, "e", "n")},
		"nil logger and nil meter value": {logger: nil, meterConfig: meter_config.NewMeterConfig(&nilMeter, "e", "n")},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			rec := &oversizedRecorder{}
			server := httptest.NewServer(rec.handler(t))
			defer server.Close()

			cfg := newDataSetConfig(server.URL, *newBufferSettings(), *newDataSetServerHostSettings())
			httpClient := &http.Client{}
			if tc.noHTTP {
				httpClient = nil
			}
			client, err := NewClient(cfg, httpClient, tc.logger, nil, tc.meterConfig)
			require.NoError(t, err)
			require.NotNil(t, client.Logger)

			require.NoError(t, client.AddEvents([]*add_events.EventBundle{smallBundle("sent")}))
			require.NoError(t, client.Shutdown())

			rec.mu.Lock()
			defer rec.mu.Unlock()
			assert.Equal(t, []string{"sent"}, rec.messages)
		})
	}
}
