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
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
	"github.com/scalyr/dataset-go/pkg/buffer"
)

// sessionRecorder keeps the session, session info and event messages of every
// request it receives.
type sessionRecorder struct {
	mu       sync.Mutex
	requests []add_events.AddEventsRequest
	sizes    []int
}

// handler runs on the server's goroutine, so it uses assert, not require.
func (r *sessionRecorder) handler(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		raw, err := io.ReadAll(req.Body)
		if !assert.NoError(t, err) {
			return
		}
		reader, err := gzip.NewReader(bytes.NewReader(raw))
		if !assert.NoError(t, err) {
			return
		}
		payload, err := io.ReadAll(reader)
		if !assert.NoError(t, err) {
			return
		}
		parsed := add_events.AddEventsRequest{}
		assert.NoError(t, json.Unmarshal(payload, &parsed))
		r.mu.Lock()
		r.requests = append(r.requests, parsed)
		r.sizes = append(r.sizes, len(payload))
		r.mu.Unlock()
		_, err = w.Write([]byte(`{"status":"success","bytesCharged":42}`))
		assert.NoError(t, err)
	}
}

// A groupBy value larger than the buffer goes into the session info, which is
// not trimmed with the events, so every event of its session used to be
// dropped. Now the session info is trimmed, and the key, built from the full
// value, still tells sessions apart whose values differ only after the cut.
func TestAddEventsTrimsOversizedGroupByValue(t *testing.T) {
	rec := &sessionRecorder{}
	server := httptest.NewServer(rec.handler(t))
	defer server.Close()

	cfg := newDataSetConfig(server.URL, *newBufferSettings(), *newDataSetServerHostSettings())
	cfg.BufferSettings.GroupBy = []string{"v"}
	logs := &logRecorder{}
	client, err := NewClient(cfg, &http.Client{}, logs.logger(), nil, nil)
	require.NoError(t, err)

	prefix := strings.Repeat("x", buffer.LimitBufferSize)
	values := map[string]string{"one": prefix + "1", "two": prefix + "2", "small": "small"}
	for message, value := range values {
		bundle := smallBundle(message)
		bundle.Event.Attrs["v"] = value
		require.NoError(t, client.AddEvents([]*add_events.EventBundle{bundle}))
	}
	require.NoError(t, client.Shutdown())

	stats := client.Statistics()
	assert.Equal(t, uint64(3), stats.Events.Processed())
	assert.Equal(t, uint64(0), stats.Events.Dropped())
	assert.Equal(t, uint64(2), stats.Sessions.SessionInfoTrimmed())
	assert.True(t, logs.has(sessionInfoTrimmedMsg))

	rec.mu.Lock()
	defer rec.mu.Unlock()
	sessionOf := map[string]string{}
	for i, r := range rec.requests {
		assert.Less(t, rec.sizes[i], buffer.LimitBufferSize)
		require.NotNil(t, r.SessionInfo)
		v, ok := (*r.SessionInfo)["v"].(string)
		require.True(t, ok)
		for _, ev := range r.Events {
			message, _ := ev.Attrs["message"].(string)
			sessionOf[message] = r.Session
			if message == "small" {
				assert.Equal(t, "small", v)
			} else {
				assert.True(t, strings.HasPrefix(prefix, v), "the value is cut, not replaced")
				assert.LessOrEqual(t, len(v), buffer.MaxSessionInfoSize)
			}
		}
	}
	require.Len(t, sessionOf, 3, "every event is sent")
	assert.NotEqual(t, sessionOf["one"], sessionOf["two"])
}
