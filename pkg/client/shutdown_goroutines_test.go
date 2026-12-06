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
	"github.com/scalyr/dataset-go/pkg/buffer"
	"github.com/scalyr/dataset-go/pkg/buffer_config"
)

// goroutinesOf returns the stacks of the goroutines whose stack shows one of
// addrs, the client and its session manager. The receiver is the first
// argument of their functions, so a stack trace prints it. This is best effort:
// a goroutine that holds the client only through a closure is not found, which
// is why the test first checks that it finds the ones it expects.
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

// pollStacks waits on a ticker, with a deadline, until done holds for the
// number of goroutines of addrs.
func pollStacks(t *testing.T, addrs []string, done func(int) bool, failure string) {
	t.Helper()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	deadline := time.After(10 * time.Second)
	for found := goroutinesOf(addrs...); !done(len(found)); found = goroutinesOf(addrs...) {
		select {
		case <-tick.C:
		case <-deadline:
			t.Fatalf("%s: %d goroutines\n%s", failure, len(found), strings.Join(found, "\n\n"))
		}
	}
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
	// the sweeper, mainLoop, the manager and three sessions. A session's
	// goroutine may not have started yet when AddEvents returns.
	pollStacks(t, addrs, func(n int) bool { return n >= 6 }, "the client's goroutines were not found")
	require.NoError(t, client.Shutdown())
	pollStacks(t, addrs, func(n int) bool { return n == 0 }, "goroutines left after Shutdown")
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
	defer func() { assert.NoError(t, client.Shutdown()) }()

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

// An AddEvents still publishing when Shutdown closes the session manager loses
// events. It must return an error, so the collector does not treat the batch as
// sent, and the statistics must still add up.
func TestAddEventsRacingShutdownReportsDrops(t *testing.T) {
	received := make(chan struct{}, 100)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		received <- struct{}{}
		<-release
		_, _ = w.Write([]byte(`{"status":"success"}`))
	}))
	defer server.Close()
	defer close(release)

	cfg := newDataSetConfig(server.URL, *newBufferSettings(
		buffer_config.WithRetryShutdownTimeout(buffer_config.MinimalRetryShutdownTimeout),
	), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)

	// two events fill a buffer, so the session publishes while AddEvents runs
	big := strings.Repeat("x", buffer.ShouldSentBufferSize/2+1)
	bundles := make([]*add_events.EventBundle, 0, 8)
	for i := 0; i < 8; i++ {
		bundles = append(bundles, bundleForHost("host-1", fmt.Sprintf("m-%d-%s", i, big)))
	}
	addErr := make(chan error, 1)
	go func() { addErr <- client.AddEvents(bundles) }()
	<-received // AddEvents is past the finished check, and mainLoop is stuck
	_ = client.Shutdown()
	err = <-addErr

	stats := client.statistics
	require.Greater(t, stats.EventsDropped(), uint64(0))
	assert.ErrorContains(t, err, "shut down while adding events")
	assert.Equal(t, uint64(len(bundles)), stats.EventsEnqueued())
	assert.Equal(t, stats.EventsEnqueued(), stats.EventsProcessed()+stats.EventsDropped()+stats.EventsBroken())
}

// An AddEvents that finished before Shutdown started reports no error, even
// though Shutdown later closes the session manager.
func TestAddEventsBeforeShutdownReturnsNil(t *testing.T) {
	rec := &oversizedRecorder{}
	server := httptest.NewServer(rec.handler(t))
	defer server.Close()

	cfg := newDataSetConfig(server.URL, *newBufferSettings(), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)
	require.NoError(t, client.AddEvents([]*add_events.EventBundle{bundleForHost("host-1", "host-1")}))
	require.NoError(t, client.Shutdown())
	assert.True(t, client.sessionsClosed.Load())
	assert.Equal(t, uint64(0), client.statistics.EventsDropped())
	assert.Equal(t, uint64(1), client.statistics.EventsProcessed())
	// a call after Shutdown is rejected by the finished check, before it
	// publishes anything
	err = client.AddEvents([]*add_events.EventBundle{bundleForHost("host-1", "late")})
	assert.ErrorContains(t, err, "client has finished")
	assert.Equal(t, uint64(1), client.statistics.EventsEnqueued())
}
