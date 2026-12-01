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
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
)

// goroutinesOf returns the stacks of the goroutines whose stack shows one of
// addrs, the client and its session manager. The receiver is the first
// argument of their functions, so a stack trace prints it.
func goroutinesOf(addrs ...string) []string {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	var found []string
	for _, g := range strings.Split(string(buf), "\n\n") {
		for _, addr := range addrs {
			if strings.Contains(g, "("+addr) {
				found = append(found, g)
				break
			}
		}
	}
	return found
}

// The collector creates and shuts down clients when its config is reloaded, so
// every goroutine a client starts must stop once Shutdown returns. Other tests
// leave clients running, so this looks for this client's goroutines only.
func TestShutdownStopsAllGoroutines(t *testing.T) {
	rec := &oversizedRecorder{}
	server := httptest.NewServer(rec.handler(t))
	defer server.Close()

	cfg := newDataSetConfig(server.URL, *newBufferSettings(), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)
	addrs := []string{fmt.Sprintf("%p", client), fmt.Sprintf("%p", client.sessionManager)}
	require.NoError(t, client.AddEvents([]*add_events.EventBundle{
		bundleForHost("host-1", "host-1"),
		bundleForHost("host-2", "host-2"),
		bundleForHost("host-3", "host-3"),
	}))
	// the sweeper, mainLoop, the manager and three sessions
	require.GreaterOrEqual(t, len(goroutinesOf(addrs...)), 6)
	require.NoError(t, client.Shutdown())

	var left []string
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	deadline := time.After(10 * time.Second)
	for left = goroutinesOf(addrs...); len(left) > 0; left = goroutinesOf(addrs...) {
		select {
		case <-tick.C:
		case <-deadline:
			t.Fatalf("%d goroutines left after Shutdown:\n%s", len(left), strings.Join(left, "\n\n"))
		}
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

// When its channel is closed, a session publishes what it has buffered before
// it returns, whichever case of its select sees the close.
func TestSessionPublishesBufferWhenChannelCloses(t *testing.T) {
	rec := &oversizedRecorder{}
	server := httptest.NewServer(rec.handler(t))
	defer server.Close()

	cfg := newDataSetConfig(server.URL, *newBufferSettings(), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)

	bundle := bundleForHost("host-1", "buffered")
	event := NewEventWithMeta(bundle, cfg.BufferSettings.GroupBy, client.serverHost, false)
	ch := make(chan interface{})
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		client.processEvents("direct-key", ch)
	}()
	ch <- event
	close(ch)
	select {
	case <-returned:
	case <-time.After(10 * time.Second):
		t.Fatal("the session did not return after its channel was closed")
	}
	assert.Equal(t, uint64(1), client.statistics.EventsProcessed())
}
