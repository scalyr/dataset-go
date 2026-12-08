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
	"math"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
	"github.com/scalyr/dataset-go/pkg/buffer"
	"github.com/scalyr/dataset-go/pkg/buffer_config"
)

// Session info comes from the groupBy attributes, so it can hold values that
// JSON cannot encode. The buffer is then used without session info, and the
// problem is logged.
func TestInitBufferWithUnserialisableSessionInfo(t *testing.T) {
	infos := map[string]add_events.SessionInfo{
		"NaN":      {"serverHost": "h", "value": math.NaN()},
		"Inf":      {"serverHost": "h", "value": math.Inf(1)},
		"channel":  {"serverHost": "h", "value": make(chan int)},
		"function": {"serverHost": "h", "value": func() {}},
	}
	for name, info := range infos {
		t.Run(name, func(t *testing.T) {
			logs := &logRecorder{}
			cfg := newDataSetConfig("https://example.com", *newBufferSettings(), *newDataSetServerHostSettings())
			client, err := NewClient(cfg, &http.Client{}, logs.logger(), nil, nil)
			require.NoError(t, err)
			shutdownAtEnd(t, client)

			buf := buffer.NewEmptyBuffer("session", "token")
			client.initBuffer(buf, &info)

			assert.Nil(t, buf.SessionInfo())
			status, err := buf.AddBundle(smallBundle("still usable"))
			require.NoError(t, err)
			assert.Equal(t, buffer.Added, status)

			var errorsLogged []map[string]interface{}
			for _, e := range logs.entries(t) {
				if e["msg"] == "Cannot initialize buffer, using it without session info" {
					errorsLogged = append(errorsLogged, e)
				}
			}
			require.Len(t, errorsLogged, 1)
			assert.Equal(t, "error", errorsLogged[0]["level"])
			assert.Equal(t, "session", errorsLogged[0]["session"])
			assert.Contains(t, errorsLogged[0]["error"], "sessionInfo cannot be converted to JSON")
		})
	}
}

func TestInitBufferWithValidSessionInfo(t *testing.T) {
	cfg := newDataSetConfig("https://example.com", *newBufferSettings(), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)
	shutdownAtEnd(t, client)

	info := add_events.SessionInfo{"serverHost": "h"}
	buf := buffer.NewEmptyBuffer("session", "token")
	client.initBuffer(buf, &info)

	assert.Equal(t, &info, buf.SessionInfo())
}

// The fallback buffer must still build a valid payload and reach the server.
// The Error is logged once per session start, not once per event or buffer.
func TestAddEventsWithUnserialisableGroupByValueIsSent(t *testing.T) {
	rec := &oversizedRecorder{}
	server := httptest.NewServer(rec.handler(t))
	defer server.Close()
	logs := &logRecorder{}
	cfg := newDataSetConfig(server.URL,
		*newBufferSettings(buffer_config.WithGroupBy([]string{"value"})),
		*newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, logs.logger(), nil, nil)
	require.NoError(t, err)
	for _, m := range []string{"first", "second"} {
		b := smallBundle(m)
		b.Event.Attrs["value"] = math.NaN()
		require.NoError(t, client.AddEvents([]*add_events.EventBundle{b}))
	}
	require.NoError(t, client.Shutdown())

	assert.Equal(t, uint64(2), client.Statistics().Events.Processed())
	rec.mu.Lock()
	defer rec.mu.Unlock()
	assert.Empty(t, rec.decodeErrors)
	assert.ElementsMatch(t, []string{"first", "second"}, rec.messages)
	var errorsLogged []map[string]interface{}
	for _, e := range logs.entries(t) {
		if e["msg"] == "Cannot initialize buffer, using it without session info" {
			errorsLogged = append(errorsLogged, e)
		}
	}
	require.Len(t, errorsLogged, 1)
	assert.NotEmpty(t, errorsLogged[0]["session"])
}
