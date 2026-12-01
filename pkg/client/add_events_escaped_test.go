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
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
	"github.com/scalyr/dataset-go/pkg/buffer"
)

// An attribute whose JSON escaping makes the event larger than the buffer must
// be trimmed once and sent. Before, the session goroutine kept re-trimming it:
// it stopped reading its channel, so every later AddEvents and Shutdown hung,
// and then the process died of a stack overflow.
func TestAddEventsWithEscapedOversizedAttributeDoesNotHang(t *testing.T) {
	escaped := map[string]func() map[string]interface{}{
		"key": func() map[string]interface{} {
			return map[string]interface{}{"message": "escaped", strings.Repeat("<", 1_200_000): "v"}
		},
		"value": func() map[string]interface{} {
			return map[string]interface{}{"message": strings.Repeat("a", buffer.LimitBufferSize-2000) + strings.Repeat("<", 4000)}
		},
	}

	for name, attrs := range escaped {
		t.Run(name, func(t *testing.T) {
			rec := &oversizedRecorder{}
			server := httptest.NewServer(rec.handler(t))
			defer server.Close()

			logs := &logRecorder{}
			cfg := newDataSetConfig(server.URL, *newBufferSettings(), *newDataSetServerHostSettings())
			client, err := NewClient(cfg, &http.Client{}, logs.logger(), nil, nil)
			require.NoError(t, err)

			escapedBundle := smallBundle("")
			escapedBundle.Event.Attrs = attrs()
			require.NoError(t, client.AddEvents([]*add_events.EventBundle{escapedBundle}))
			// the same session keeps accepting events
			require.NoError(t, client.AddEvents([]*add_events.EventBundle{smallBundle("after")}))

			done := make(chan error, 1)
			go func() { done <- client.Shutdown() }()
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(time.Minute):
				t.Fatal("Shutdown did not return: the session goroutine is stuck")
			}

			stats := client.Statistics()
			assert.Equal(t, uint64(2), stats.Events.Enqueued())
			assert.Equal(t, uint64(2), stats.Events.Processed())
			assert.Equal(t, uint64(0), stats.Events.Dropped())
			assert.Equal(t, uint64(0), stats.Events.Broken())

			rec.mu.Lock()
			defer rec.mu.Unlock()
			assert.Empty(t, rec.decodeErrors)
			assert.Contains(t, rec.messages, "after")
			assert.Len(t, rec.messages, 2)
			for _, size := range rec.payloadSizes {
				assert.Less(t, size, 6*1024*1024)
			}
		})
	}
}
