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
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
)

// The collector creates and shuts down clients when its config is reloaded, so
// every goroutine a client starts must stop once Shutdown returns.
func TestShutdownStopsAllGoroutines(t *testing.T) {
	rec := &oversizedRecorder{}
	server := httptest.NewServer(rec.handler(t))
	defer server.Close()
	httpClient := &http.Client{}

	baseline := runtime.NumGoroutine()

	cfg := newDataSetConfig(server.URL, *newBufferSettings(), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, httpClient, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)
	require.NoError(t, client.AddEvents([]*add_events.EventBundle{
		bundleForHost("host-1", "host-1"),
		bundleForHost("host-2", "host-2"),
		bundleForHost("host-3", "host-3"),
	}))
	require.NoError(t, client.Shutdown())
	httpClient.CloseIdleConnections()

	if !waitFor(t, 10*time.Second, func() bool { return runtime.NumGoroutine() <= baseline }) {
		buf := make([]byte, 1<<20)
		t.Fatalf("goroutines left after Shutdown: %d, before NewClient: %d\n%s",
			runtime.NumGoroutine(), baseline, buf[:runtime.Stack(buf, true)])
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	assert.ElementsMatch(t, []string{"host-1", "host-2", "host-3"}, rec.messages)
}

// An AddEvents that passed the finished check before Shutdown can still
// publish after the session manager is closed. That event is counted as
// dropped, so the statistics add up.
func TestPubAfterShutdownIsCountedAsDropped(t *testing.T) {
	cfg := newDataSetConfig("https://example.com", *newBufferSettings(), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)
	require.NoError(t, client.Shutdown())

	client.sessionManager.Pub("late-key", "late-value")
	assert.Equal(t, uint64(1), client.statistics.EventsDropped())
}
