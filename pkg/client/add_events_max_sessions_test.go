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
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
	"github.com/scalyr/dataset-go/pkg/buffer_config"
)

func bundleForHost(host, message string) *add_events.EventBundle {
	b := smallBundle(message)
	b.Event.ServerHost = host
	return b
}

// Senders control serverHost and logfile, and each distinct value opens a
// session with its own goroutine and buffer. Above MaxSessions, events for new
// sessions are dropped and counted, while existing sessions keep working.
func TestAddEventsDropsEventsAboveMaxSessions(t *testing.T) {
	rec := &oversizedRecorder{}
	server := httptest.NewServer(rec.handler(t))
	defer server.Close()

	logs := &logRecorder{}
	cfg := newDataSetConfig(server.URL, *newBufferSettings(
		buffer_config.WithMaxSessions(2),
	), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, logs.logger(), nil, nil)
	require.NoError(t, err)

	require.NoError(t, client.AddEvents([]*add_events.EventBundle{
		bundleForHost("host-1", "host-1 first"),
		bundleForHost("host-2", "host-2 first"),
	}))
	// every host above the limit is dropped, but warned about only once
	for i := 3; i <= 7; i++ {
		host := fmt.Sprintf("host-%d", i)
		require.NoError(t, client.AddEvents([]*add_events.EventBundle{bundleForHost(host, host)}))
	}
	// the open sessions still accept events
	require.NoError(t, client.AddEvents([]*add_events.EventBundle{bundleForHost("host-1", "host-1 second")}))
	require.NoError(t, client.Shutdown())

	rec.mu.Lock()
	defer rec.mu.Unlock()
	assert.ElementsMatch(t, []string{"host-1 first", "host-2 first", "host-1 second"}, rec.messages)
	assert.Equal(t, uint64(8), client.statistics.EventsEnqueued())
	assert.Equal(t, uint64(3), client.statistics.EventsProcessed())
	assert.Equal(t, uint64(5), client.statistics.EventsDropped())
	assert.Equal(t, uint64(2), client.statistics.SessionsOpened())

	var warnings []map[string]interface{}
	for _, e := range logs.entries(t) {
		if e["msg"] == "Too many sessions, dropping events for new sessions" {
			warnings = append(warnings, e)
		}
	}
	require.Len(t, warnings, 1)
	assert.Equal(t, "warn", warnings[0]["level"])
	assert.Equal(t, float64(2), warnings[0]["maxSessions"])
}

// A struct literal without MaxSessions, as contrib builds it, gets the default.
func TestAddEventsDefaultMaxSessions(t *testing.T) {
	cfg := newDataSetConfig("https://example.com", *newBufferSettings(), *newDataSetServerHostSettings())
	cfg.BufferSettings.MaxSessions = 0
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)
	assert.Equal(t, buffer_config.DefaultMaxSessions, client.Config.BufferSettings.EffectiveMaxSessions())
}
